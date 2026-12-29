package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/admin"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	webui "github.com/ortusnova/agentic-orchestration/control-plane/internal/web_ui"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type controlRuntime struct {
	handler      http.Handler
	store        *store.Store
	tokenSvc     *tokens.Service
	controlToken string
	bgTasks      []func(ctx context.Context)
	closeFns     []func()
}

func (c *controlRuntime) startBackground(ctx context.Context, wg *sync.WaitGroup) {
	for _, fn := range c.bgTasks {
		wg.Go(func() { fn(ctx) })
	}
}

func (c *controlRuntime) Close() {
	for _, fn := range slices.Backward(c.closeFns) {
		fn()
	}
	if c.store != nil {
		_ = c.store.Close()
	}
}

// buildControlRuntime initializes the full control-plane module graph for
// --role=control or --role=all. When egressGate or acpGW are non-nil (in
// --role=all), in-process adapters are wired directly; in split --role=control
// mode, standard-library HTTP adapters talk to --egress-url / --acp-url.
func buildControlRuntime(
	ctx context.Context,
	cfg Config,
	resolvedControlToken string,
	egressGate *egress.Gate,
	acpGW *acpgateway.Gateway,
	forgeHTTPClient *http.Client,
	log *slog.Logger,
) (*controlRuntime, error) {
	rt := &controlRuntime{controlToken: resolvedControlToken}

	// 1. Open CNPG PostgreSQL or pure-Go SQLite store and run embedded migrations.
	// Retry transient Postgres startup errors (CNPG DatabaseRole/Database reconciliation)
	// within startupProbe bounds instead of dropping into kubelet CrashLoopBackOff.
	st, err := store.Open(ctx, store.Config{
		DatabaseURL:         cfg.DatabaseURL,
		SQLitePath:          cfg.SQLitePath,
		ConnectRetryTimeout: 90 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("control store: %w", err)
	}
	rt.store = st

	cleanupOnErr := func() {
		rt.Close()
	}

	// Fail closed before serving HTTP if no immutable is_platform_admin=true
	// superadmin platform tenant has been provisioned via `ao-control install`.
	if _, err := admin.VerifyBootstrapped(ctx, st); err != nil {
		cleanupOnErr()
		return nil, err
	}

	// 2. Canonical WorkClass catalog (defaults to embedded presets when no overlay given).
	catalog := cfg.WorkClasses
	if catalog == nil {
		catalog, err = workclass.LoadPresets()
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("load workclass presets: %w", err)
		}
	}
	policyEval := workclass.NewPolicyEvaluator(catalog)

	// 3. Build Authenticator supporting all 4 coexisting modes (Authentik proxy, OIDC, Local, Bearer).
	authCfg, err := cfg.buildAuthConfig()
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("auth config: %w", err)
	}
	authCfg.SystemStore = st
	auth, err := apihttp.NewAuthenticator(authCfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("authenticator: %w", err)
	}

	resolvedWorkerToken, err := cfg.resolveWorkerToken()
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("resolve worker token: %w", err)
	}

	// 4. Secret redactor & optional OTLP exporters.
	redactor := apihttp.NewSecretRedactor(resolvedControlToken, resolvedWorkerToken, cfg.ForgeToken.Expose(), cfg.HatchetToken.Expose(), cfg.EscalationToken.Expose())
	var spanEmitter apihttp.SpanEmitter
	var interactiveOTLP apihttp.OTLPSpanExporter
	if ep := strings.TrimSpace(cfg.OTLPEndpoint); ep != "" {
		spanEmitter = apihttp.NewOTLPHTTPExporter(apihttp.OTLPHTTPExporterConfig{
			Endpoint:  ep,
			DeployEnv: cfg.DeployEnv,
			Redactor:  redactor,
			Logger:    log,
		})
		interactiveOTLP = apihttp.NewHTTPOTLPInteractiveExporter(ep, nil, nil, log)
	}
	obsMW, closeObs := apihttp.NewObservabilityMiddleware(cfg.OTLPEndpoint, nil, "ao-control", cfg.DeployEnv, log)
	rt.closeFns = append(rt.closeFns, func() { _ = closeObs() })

	// Tenant-aware DB WorkClass catalog resolver shared across dispatcher,
	// remote tasks, and workstream spawner.
	wcResolver := apihttp.NewTenantWorkClassResolver(st, catalog)

	// 5. Files policy engine (optional files-policy.json + signing secret).
	fpEngine, err := buildFilesPolicyEngine(cfg, catalog, resolvedControlToken)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("files policy: %w", err)
	}

	// 6. Attempt tokens service (/api/v1/tokens/*) & optional forge minters
	// (per-user OpenBao GitHub custody + org-wide GitHub App installation minter).
	var tokenSvc *tokens.Service
	var ghAppMinter tokens.ForgeMinter
	if resolvedControlToken != "" {
		var minters []tokens.ForgeMinter
		if strings.TrimSpace(cfg.ACP.OpenBao.Addr) != "" {
			baoMinter, bErr := tokens.NewOpenBaoForgeMinter(tokens.OpenBaoForgeConfig{
				Addr:       cfg.ACP.OpenBao.Addr,
				TokenFile:  cfg.ACP.OpenBao.TokenFile,
				Mount:      cfg.ACP.OpenBao.Mount,
				PathPrefix: cfg.ACP.OpenBao.PathPrefix,
				Namespace:  cfg.ACP.OpenBao.Namespace,
				CAFile:     cfg.ACP.OpenBao.CAFile,
				AllowHTTP:  cfg.ACP.OpenBao.AllowHTTP,
			})
			if bErr != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("openbao forge minter: %w", bErr)
			}
			minters = append(minters, baoMinter)
		}
		if strings.TrimSpace(cfg.GitHubAppID) != "" && cfg.GitHubAppInstallationID > 0 && strings.TrimSpace(cfg.GitHubAppPrivateKeyFile) != "" {
			minter, mErr := tokens.NewGitHubAppMinter(tokens.GitHubAppConfig{
				AppID:          cfg.GitHubAppID,
				InstallationID: cfg.GitHubAppInstallationID,
				PrivateKeyFile: cfg.GitHubAppPrivateKeyFile,
				BaseURL:        cfg.GitHubAppBaseURL,
			})
			if mErr != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("github app minter: %w", mErr)
			}
			ghAppMinter = minter
			minters = append(minters, minter)
		}
		forgeMinter := tokens.NewCompositeForgeMinter(minters...)
		var workerTokens []secret.Secret
		if resolvedWorkerToken != "" {
			workerTokens = []secret.Secret{secret.New(resolvedWorkerToken)}
		}
		tokenSvc, err = tokens.NewService(tokens.Config{
			ControlTokens: []secret.Secret{secret.New(resolvedControlToken)},
			WorkerTokens:  workerTokens,
			Store:         tokens.NewSQLStore(st),
			ForgeMinter:   forgeMinter,
			Logger:        log,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("tokens service: %w", err)
		}
		rt.tokenSvc = tokenSvc
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			ticker := time.NewTicker(5 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-bgCtx.Done():
					return
				case <-ticker.C:
					if removed, serr := tokenSvc.SweepExpired(bgCtx); serr != nil && bgCtx.Err() == nil {
						log.Warn("token sweep failed", slog.String("error", serr.Error()))
					} else if removed > 0 {
						log.Debug("swept expired attempt tokens", slog.Int("removed", removed))
					}
				}
			}
		})
	}

	// 7. Declarative ProjectRegistry + internal pkg/openspec PlanSyncer goroutine.
	hatchetReader, err := buildHatchetReader(cfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("hatchet reader: %w", err)
	}
	projectsCfg := apihttp.ProjectsFromWorkClassCatalog(catalog, cfg.SpecStorePath)
	projReg, err := apihttp.NewProjectRegistry(apihttp.ProjectRegistryConfig{
		Projects:      projectsCfg,
		Store:         st,
		PlanSyncStore: st,
		Hatchet:       hatchetReader,
		Logger:        log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("project registry: %w", err)
	}
	if planSyncTask, psErr := buildPlanSyncBackgroundTask(cfg, st, catalog, projectsCfg, projReg, log); psErr != nil {
		cleanupOnErr()
		return nil, psErr
	} else if planSyncTask != nil {
		rt.bgTasks = append(rt.bgTasks, planSyncTask)
	}

	// 8. Optional EscalationEmitter.
	escalations, err := buildEscalationEmitter(cfg, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("escalation emitter: %w", err)
	}

	// 9. Optional ForgeSyncService & SpecPRClient.
	forgeSyncSvc, specPRClient, err := buildForgeServices(cfg, st, forgeHTTPClient, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("forge sync: %w", err)
	}
	if forgeSyncSvc != nil && forgeSyncSvc.HasDynamicTargets() {
		interval := cfg.ForgeSyncInterval
		if interval <= 0 {
			interval = 60 * time.Second
		}
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			_ = forgeSyncSvc.RunPollLoop(bgCtx, interval)
		})
	}

	// 10. WorkLedgerRouter (stories, forge sync, spec-prs, planning snapshot & hygiene PR writer, goals, inbox, projects graph + SSE).
	hygienePRClient := buildHygienePRClient(cfg, specPRClient, ghAppMinter, forgeHTTPClient)
	workLedger, err := apihttp.NewWorkLedgerRouter(apihttp.WorkLedgerConfig{
		Auth:                  auth,
		Store:                 st,
		PlanSyncStore:         st,
		Projects:              projReg,
		ForgeSync:             forgeSyncSvc,
		SpecPRClient:          specPRClient,
		HygienePRClient:       hygienePRClient,
		Escalations:           escalations,
		InternalToken:         resolvedControlToken,
		RequireMFA:            cfg.RequireMFA,
		RequireReasonOnReject: cfg.RequireReasonOnReject,
		Logger:                log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("work ledger router: %w", err)
	}

	// 11. Egress + ACP clients (in-process in --role=all; HTTP adapters in --role=control).
	egressClient, acpStatusClient, acpGatewayClient, budgetProvider, egressUsageProvider, tenantEgressUsageProvider, err := buildCrossRoleClients(
		cfg, st, resolvedControlToken, egressGate, acpGW,
	)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}

	// 12. RemoteTaskService (/api/v1/remote-tasks*, /mcp/remote, /mcp/workstream).
	remoteTaskDisp, err := buildRemoteTaskDispatcher(cfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("remote task dispatcher: %w", err)
	}
	remoteTasks := apihttp.NewRemoteTaskService(apihttp.RemoteTaskConfig{
		Store:             st,
		Evaluator:         policyEval,
		Catalog:           catalog,
		WorkClassResolver: wcResolver.ResolveCatalog,
		Dispatcher:        remoteTaskDisp,
		ProviderCatalog:   acpGatewayClient,
		SpanEmitter:       spanEmitter,
		Redactor:          redactor,
		DeployEnv:         cfg.DeployEnv,
		Logger:            log,
	})

	// 13. Bundles & Checkpoints storage (/api/v1/bundles/*, /api/v1/checkpoints/*, /api/v1/workspaces/snapshots*, /v1/workstreams/*/sessions*, /v1/snapshots*).
	bundlesStore, bundlesHandler, err := buildBundlesHandler(cfg, st, tokenSvc, resolvedControlToken, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("bundles handler: %w", err)
	}
	var snapshotStore apihttp.WorkspaceSnapshotStore
	if bundlesStore != nil {
		snapshotStore = &bundlesSnapshotStoreAdapter{store: bundlesStore}
	}

	// 14. Hatchet lease client, InteractiveSessionManager & IdleSessionReaper.
	hatchetLease, err := buildHatchetLeaseClient(cfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("hatchet lease client: %w", err)
	}
	var workerLister apihttp.WorkspaceWorkerLister
	if wl, ok := hatchetLease.(apihttp.WorkspaceWorkerLister); ok {
		workerLister = wl
	}
	liveInteractive := strings.TrimSpace(cfg.HatchetURL) != "" ||
		strings.TrimSpace(cfg.SplitEgressURL) != "" ||
		strings.TrimSpace(cfg.SplitACPURL) != "" ||
		egressGate != nil ||
		acpGW != nil
	sessMgr, err := apihttp.NewInteractiveSessionManager(apihttp.InteractiveSessionConfig{
		Store:               st,
		Escalations:         st,
		FilesPolicy:         fpEngine,
		Catalog:             catalog,
		Hatchet:             hatchetLease,
		OTLP:                interactiveOTLP,
		DisableEchoFallback: liveInteractive,
		DeployEnv:           cfg.DeployEnv,
		DefaultModel:        cfg.DefaultInteractiveModel,
		SnapshotStore:       snapshotStore,
		Logger:              log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("interactive session manager: %w", err)
	}
	if promptRunner := buildInteractivePromptRunner(st, sessMgr); promptRunner != nil {
		sessMgr.SetPromptRunner(promptRunner)
	}
	reaper, err := apihttp.NewIdleSessionReaper(apihttp.IdleSessionReaperConfig{
		Manager:  sessMgr,
		Interval: cfg.ReaperInterval,
		Logger:   log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("idle session reaper: %w", err)
	}
	rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
		_ = reaper.Run(bgCtx)
	})

	// 15. Optional CI Rehearsal poller & POST /api/v1/ci/rehearse.
	ciPoller, err := buildCIRehearsalPoller(cfg, st, resolvedControlToken, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("ci rehearsal: %w", err)
	}
	if ciPoller != nil {
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			if runErr := ciPoller.Run(bgCtx); runErr != nil && bgCtx.Err() == nil {
				log.Warn("ci rehearsal poller stopped", slog.String("error", runErr.Error()))
			}
		})
	}

	// 16. Optional Story Dispatcher (/api/v1/dispatcher/*).
	disp, dispHandler, err := buildStoryDispatcher(cfg, catalog, wcResolver, st, tokenSvc, resolvedControlToken, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("story dispatcher: %w", err)
	}
	if disp != nil {
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			if runErr := disp.Run(bgCtx); runErr != nil && bgCtx.Err() == nil {
				log.Warn("story dispatcher stopped", slog.String("error", runErr.Error()))
			}
		})
	}

	// 17. Workstream event intake (/v1/events/intake) & durable HITL approval store.
	approvalStore := &storeApprovalAdapter{
		store: st,
	}
	intakeHandler, wsSpawnMCP, err := buildWorkstreamHandlers(
		cfg, st, policyEval, wcResolver, budgetProvider, approvalStore, tokenSvc, resolvedControlToken, log,
	)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("workstream handlers: %w", err)
	}

	// 18. Read-only MCP (romcp) wired in-process to WorkLedgerRouter via tenant-bridging PlanningStateProvider.
	planningAdapter := &romcpPlanningStateAdapter{
		provider: workLedger,
	}
	roRouter, err := buildROMCPRouter(cfg, st, planningAdapter, egressUsageProvider, tenantEgressUsageProvider, tokenSvc, resolvedControlToken, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("readonly mcp: %w", err)
	}

	// 19. Embedded pruned Svelte SPA fallback handler.
	webUIHandler, err := webui.NewEmbeddedHandler()
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("embedded web_ui: %w", err)
	}

	// 20. Mount EVERY control-plane module cleanly on one ServeMux!
	mux := mountControlRoutes(controlRouteDeps{
		cfg:                  cfg,
		st:                   st,
		catalog:              catalog,
		auth:                 auth,
		resolvedControlToken: resolvedControlToken,
		resolvedWorkerToken:  resolvedWorkerToken,
		redactor:             redactor,
		spanEmitter:          spanEmitter,
		fpEngine:             fpEngine,
		tokenSvc:             tokenSvc,
		projReg:              projReg,
		workLedger:           workLedger,
		egressClient:         egressClient,
		acpStatusClient:      acpStatusClient,
		acpGatewayClient:     acpGatewayClient,
		remoteTasks:          remoteTasks,
		sessMgr:              sessMgr,
		snapshotStore:        snapshotStore,
		workerLister:         workerLister,
		bundlesHandler:       bundlesHandler,
		ciPoller:             ciPoller,
		dispHandler:          dispHandler,
		intakeHandler:        intakeHandler,
		wsSpawnMCP:           wsSpawnMCP,
		roRouter:             roRouter,
		webUIHandler:         webUIHandler,
		log:                  log,
	})

	rt.handler = obsMW(mux)
	return rt, nil
}
