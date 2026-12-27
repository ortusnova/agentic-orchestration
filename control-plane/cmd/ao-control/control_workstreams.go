package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func buildStoryDispatcher(
	cfg Config,
	catalog *workclass.Catalog,
	wcResolver *apihttp.TenantWorkClassResolver,
	st *store.Store,
	tokenSvc *tokens.Service,
	resolvedControlToken string,
	log *slog.Logger,
) (*dispatcher.Dispatcher, *dispatcher.Handler, error) {
	if !cfg.DispatcherEnable {
		return nil, nil, nil
	}
	if tokenSvc == nil {
		return nil, nil, fmt.Errorf("story dispatcher requires -control-token or -control-token-file")
	}
	hatchetTrig, err := dispatcher.NewHTTPHatchetTrigger(dispatcher.HTTPHatchetConfig{
		BaseURL:   cfg.HatchetURL,
		Tenant:    cfg.HatchetTenant,
		Token:     cfg.HatchetToken.Expose(),
		TokenFile: cfg.HatchetTokenFile,
	})
	if err != nil {
		return nil, nil, err
	}
	ledger := newStoreStoryLedgerAdapter(st)
	var wcResolveFn func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	if wcResolver != nil {
		wcResolveFn = func(ctx context.Context, tenantID string) (*workclass.Catalog, error) {
			return wcResolver.ResolveCatalog(ctx, domain.TenantID(tenantID))
		}
	}
	disp, err := dispatcher.New(dispatcher.Config{
		DeployEnv:         cfg.DeployEnv,
		Catalog:           catalog,
		WorkClassResolver: wcResolveFn,
		Ledger:            ledger,
		Tokens:            &tenantAwareTokenMinter{tokens: tokenSvc, ledger: ledger},
		Hatchet:           hatchetTrig,
		Locker:            st,
		PollInterval:      cfg.DispatcherInterval,
		OnAttemptDispatched: func(ctx context.Context, tenantID string, story dispatcher.StoryRecord, outcome dispatcher.DispatchOutcome) {
			if st == nil || strings.TrimSpace(tenantID) == "" {
				return
			}
			now := time.Now().UTC()
			_ = st.WithTx(ctx, domain.TenantID(tenantID), func(repos store.Repos) error {
				_, _ = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
					ID:         domain.WorkstreamID(outcome.WorkstreamID),
					Kind:       "engineering",
					Status:     domain.WorkstreamStatusRunning,
					Repository: story.Repository,
					Branch:     story.Branch,
					GoalID:     story.GoalID,
					StoryID:    domain.StoryID(story.StoryID),
					Metadata: map[string]any{
						"workclass_id":    outcome.WorkClassID,
						"workflow_run_id": outcome.WorkflowRunID,
						"attempt":         outcome.Attempt,
					},
				})
				_, err := repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
					WorkstreamID:  domain.WorkstreamID(outcome.WorkstreamID),
					StoryID:       domain.StoryID(story.StoryID),
					AttemptNumber: max(1, outcome.Attempt),
					WorkflowRunID: outcome.WorkflowRunID,
					WorkClass:     outcome.WorkClassID,
					Status:        domain.ExecutionAttemptRunning,
					StartedAt:     now,
				})
				return err
			})
		},
		Logger: log,
	})
	if err != nil {
		return nil, nil, err
	}
	h, err := dispatcher.NewHandler(dispatcher.HandlerConfig{
		Dispatcher:    disp,
		ControlTokens: []string{resolvedControlToken},
		Logger:        log,
	})
	if err != nil {
		return nil, nil, err
	}
	return disp, h, nil
}

func buildWorkstreamHandlers(
	cfg Config,
	st *store.Store,
	policyEval *workclass.PolicyEvaluator,
	wcResolver *apihttp.TenantWorkClassResolver,
	budgetProv workstream.BudgetProvider,
	approvalStore workstream.PendingApprovalStore,
	tokenSvc *tokens.Service,
	resolvedControlToken string,
	log *slog.Logger,
) (*workstream.IntakeHandler, *workstream.MCPServer, error) {
	var hatchetClient *workstream.HTTPHatchetClient
	if (cfg.EventIntakeEnable || strings.TrimSpace(cfg.WorkstreamSpawnMCPPath) != "") &&
		(strings.TrimSpace(cfg.HatchetURL) != "" || strings.TrimSpace(cfg.HatchetGRPCURL) != "") {
		hc, err := workstream.NewHTTPHatchetClient(workstream.HTTPHatchetConfig{
			BaseURL:   cfg.HatchetURL,
			GRPCURL:   cfg.HatchetGRPCURL,
			Tenant:    cfg.HatchetTenant,
			Token:     cfg.HatchetToken,
			TokenFile: cfg.HatchetTokenFile,
		})
		if err != nil {
			return nil, nil, err
		}
		hatchetClient = hc
	}

	var wsIntrospect workstream.IntrospectFunc
	if tokenSvc != nil {
		wsIntrospect = func(ctx context.Context, tok string) (*workstream.TokenGrant, error) {
			g, iErr := tokenSvc.Introspect(ctx, tok)
			if iErr != nil || g == nil {
				return nil, iErr
			}
			return &workstream.TokenGrant{
				TenantID:     g.TenantID,
				Job:          g.Job,
				Attempt:      g.Attempt,
				Flow:         g.Flow,
				WorkstreamID: g.WorkstreamID,
				WorkClass:    g.WorkClass,
				SpawnDepth:   g.SpawnDepth,
				AllowedMCP:   g.AllowedMCP,
			}, nil
		}
	}

	var wsWCResolveFn func(ctx context.Context, tenantID string) (*workclass.Catalog, error)
	if wcResolver != nil {
		wsWCResolveFn = func(ctx context.Context, tenantID string) (*workclass.Catalog, error) {
			return wcResolver.ResolveCatalog(ctx, domain.TenantID(tenantID))
		}
	}

	var wsSpawnMCP *workstream.MCPServer
	if path := strings.TrimSpace(cfg.WorkstreamSpawnMCPPath); path != "" && tokenSvc != nil {
		spawnerCfg := workstream.SpawnerConfig{
			Policy:            policyEval,
			WorkClassResolver: wsWCResolveFn,
			Budget:            budgetProv,
			Approvals:         approvalStore,
			DeployEnv:         cfg.DeployEnv,
			OnWorkstreamSpawned: func(ctx context.Context, resp workstream.SpawnWorkstreamResponse, req workstream.SpawnWorkstreamRequest) {
				if st == nil || strings.TrimSpace(resp.TenantID) == "" {
					return
				}
				now := time.Now().UTC()
				_ = st.WithTx(ctx, domain.TenantID(resp.TenantID), func(repos store.Repos) error {
					_, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
						ID:                 domain.WorkstreamID(resp.WorkstreamID),
						Kind:               firstNonEmpty(resp.DeliverableAdapter, resp.WorkClassID),
						Status:             domain.WorkstreamStatusQueued,
						Repository:         req.Repo,
						ParentWorkstreamID: domain.WorkstreamID(resp.ParentWorkstreamID),
						GoalID:             req.GoalID,
						Metadata: map[string]any{
							"workclass_id":    resp.WorkClassID,
							"workflow_name":   resp.WorkflowName,
							"workflow_run_id": resp.WorkflowRunID,
							"spawn_depth":     resp.SpawnDepth,
							"title":           req.Title,
							"change_id":       req.ChangeID,
						},
					})
					if err != nil {
						return err
					}
					_, err = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
						WorkstreamID:  domain.WorkstreamID(resp.WorkstreamID),
						AttemptNumber: 1,
						WorkflowRunID: resp.WorkflowRunID,
						WorkClass:     resp.WorkClassID,
						Status:        domain.ExecutionAttemptQueued,
						StartedAt:     now,
					})
					return err
				})
			},
			Logger: log,
		}
		if hatchetClient != nil {
			spawnerCfg.Submitter = hatchetClient
		}
		srv, err := workstream.NewMCPServer(workstream.MCPConfig{
			RoutePath:     path,
			AllowedFlows:  cfg.WorkstreamSpawnAllowedFlow,
			SpawnerConfig: spawnerCfg,
			Authenticator: &workstream.IntrospectAuthenticator{
				IdentityHeader: cfg.Egress.IdentityHeader,
				AllowedFlows:   cfg.WorkstreamSpawnAllowedFlow,
				Introspect:     wsIntrospect,
			},
			Logger: log,
		})
		if err != nil {
			return nil, nil, err
		}
		wsSpawnMCP = srv
	}

	var intakeHandler *workstream.IntakeHandler
	if cfg.EventIntakeEnable {
		intakeTokenTenant := ""
		if raw := strings.TrimSpace(cfg.EventIntakeTokenTenant); raw != "" {
			tid := domain.TenantID(raw).Normalized()
			if err := tid.Validate(); err != nil {
				return nil, nil, fmt.Errorf("-event-intake-token-tenant: %w", err)
			}
			intakeTokenTenant = string(tid)
		}
		intakeCfg := workstream.IntakeConfig{
			TokenFile:             cfg.EventIntakeTokenFile,
			TokenTenant:           intakeTokenTenant,
			UseControlToken:       cfg.EventIntakeTokenFile == "" && !cfg.EventIntakeAllowMTLS && !cfg.EventIntakeRequireMTLS && len(cfg.EventIntakeMTLSIDs) == 0,
			Introspect:            wsIntrospect,
			AllowMTLS:             cfg.EventIntakeAllowMTLS,
			RequireMTLS:           cfg.EventIntakeRequireMTLS,
			AllowedMTLSIdentities: cfg.EventIntakeMTLSIDs,
			Cooldown:              cfg.EventIntakeCooldown,
			DeployEnv:             cfg.DeployEnv,
			Logger:                log,
		}
		if intakeCfg.UseControlToken && intakeCfg.TokenFile == "" {
			intakeCfg.Token = secret.New(resolvedControlToken)
		}
		if hatchetClient != nil {
			intakeCfg.Emitter = hatchetClient
		}
		if wsSpawnMCP != nil {
			if trec, ok := wsSpawnMCP.Spawner().RuntimeState().(workstream.TenantSpawnRecorder); ok {
				intakeCfg.OnEvent = func(_ context.Context, ev workstream.NormalizedEvent) {
					if (ev.EventType == workstream.EventWorkstreamCompleted || ev.EventType == workstream.EventWorkstreamFailed) && ev.WorkstreamID != "" {
						trec.RecordCompleteForTenant(ev.TenantID, ev.WorkstreamID)
					}
				}
			}
		}
		ih, err := workstream.NewIntakeHandler(intakeCfg)
		if err != nil {
			return nil, nil, err
		}
		intakeHandler = ih
	}

	return intakeHandler, wsSpawnMCP, nil
}

func buildROMCPRouter(
	cfg Config,
	st *store.Store,
	planningProvider romcp.PlanningStateProvider,
	egressUsageProvider romcp.EgressUsageProvider,
	tenantEgressUsageProvider romcp.TenantEgressUsageProvider,
	tokenSvc *tokens.Service,
	resolvedControlToken string,
	log *slog.Logger,
) (*romcp.Router, error) {
	if cfg.ReadOnlyMCP == nil {
		return nil, nil
	}
	roCfg := *cfg.ReadOnlyMCP
	if roCfg.Logger == nil {
		roCfg.Logger = log
	}
	roCfg.FactoryState.PlanningProvider = planningProvider
	if roCfg.FactoryState.TenantEgressUsageProvider == nil && tenantEgressUsageProvider != nil {
		roCfg.FactoryState.TenantEgressUsageProvider = tenantEgressUsageProvider
	}
	if roCfg.FactoryState.EgressUsageProvider == nil && egressUsageProvider != nil {
		roCfg.FactoryState.EgressUsageProvider = egressUsageProvider
	} else if roCfg.FactoryState.EgressUsageURL == "" && strings.TrimSpace(cfg.SplitEgressURL) != "" {
		roCfg.FactoryState.EgressUsageURL = strings.TrimRight(cfg.SplitEgressURL, "/") + egress.UsagePath
		roCfg.FactoryState.EgressUsageToken = secret.New(resolvedControlToken)
	}
	if roCfg.FactoryState.TenantRepoAllowFn == nil && st != nil {
		roCfg.FactoryState.TenantRepoAllowFn = func(ctx context.Context, tenantID, repo string) (bool, error) {
			tid := domain.TenantID(tenantID).Normalized()
			if tid.Validate() == nil {
				var repos []domain.RepositoryRecord
				if err := st.Read(ctx, tid, func(r store.Repos) error {
					var lerr error
					repos, lerr = r.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
					return lerr
				}); err != nil {
					return false, err
				}
				want := strings.ToLower(strings.TrimSpace(repo))
				for _, rec := range repos {
					if strings.ToLower(strings.TrimSpace(rec.Slug)) == want {
						return true, nil
					}
				}
			}
			return false, nil
		}
	}
	if roCfg.FactoryState.HatchetURL == "" && strings.TrimSpace(cfg.HatchetURL) != "" {
		roCfg.FactoryState.HatchetURL = cfg.HatchetURL
		roCfg.FactoryState.HatchetTenant = cfg.HatchetTenant
		roCfg.FactoryState.HatchetToken = cfg.HatchetToken
		roCfg.FactoryState.HatchetTokenFile = cfg.HatchetTokenFile
	}
	if roCfg.FactoryState.ListHatchetRunsFn == nil && strings.TrimSpace(roCfg.FactoryState.HatchetURL) != "" &&
		(strings.TrimSpace(roCfg.FactoryState.HatchetToken.Expose()) != "" || strings.TrimSpace(roCfg.FactoryState.HatchetTokenFile) != "") {
		if lister, lerr := apihttp.NewHatchetRunsLister(apihttp.HatchetClientConfig{
			BaseURL:   roCfg.FactoryState.HatchetURL,
			Tenant:    roCfg.FactoryState.HatchetTenant,
			Token:     roCfg.FactoryState.HatchetToken.Expose(),
			TokenFile: roCfg.FactoryState.HatchetTokenFile,
		}); lerr == nil {
			roCfg.FactoryState.ListHatchetRunsFn = lister
		}
	}
	if roCfg.FactoryState.ListPRsFn == nil && strings.TrimSpace(cfg.ForgeURL) != "" && strings.TrimSpace(cfg.ForgeKind) != "" {
		if tok, terr := resolveForgeToken(cfg); terr == nil {
			if lister, lerr := apihttp.NewForgePRsLister(domain.ForgeKind(strings.ToLower(strings.TrimSpace(cfg.ForgeKind))), cfg.ForgeURL, tok, nil); lerr == nil {
				roCfg.FactoryState.ListPRsFn = lister
			}
		}
	}
	if roCfg.Authenticator == nil {
		var internalTokens []secret.Secret
		if resolvedControlToken != "" {
			internalTokens = append(internalTokens, secret.New(resolvedControlToken))
		}
		var introspectFn func(ctx context.Context, token string) (*romcp.TokenGrant, error)
		if tokenSvc != nil {
			introspectFn = func(ctx context.Context, token string) (*romcp.TokenGrant, error) {
				g, err := tokenSvc.Introspect(ctx, token)
				if err != nil || g == nil {
					return nil, err
				}
				return &romcp.TokenGrant{
					TenantID:     g.TenantID,
					Job:          g.Job,
					Attempt:      g.Attempt,
					Flow:         g.Flow,
					WorkstreamID: g.WorkstreamID,
					AllowedMCP:   g.AllowedMCP,
				}, nil
			}
		}
		roCfg.Authenticator = &romcp.IntrospectAuthenticator{
			IdentityHeader: cfg.Egress.IdentityHeader,
			AllowedFlows:   roCfg.AllowedFlows,
			InternalTokens: internalTokens,
			Introspect:     introspectFn,
		}
	}
	return romcp.NewRouter(roCfg)
}
