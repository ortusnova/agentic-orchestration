package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	webui "github.com/ortusnova/agentic-orchestration/control-plane/internal/web_ui"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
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
	log *slog.Logger,
) (*controlRuntime, error) {
	rt := &controlRuntime{controlToken: resolvedControlToken}

	// 1. Open CNPG PostgreSQL or pure-Go SQLite store and run embedded migrations 001..005.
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

	defaultTenantID := domain.TenantID(cfg.DefaultTenantID).Normalized()
	if !cfg.MultiTenant && defaultTenantID.IsEmpty() {
		defaultTenantID = domain.DefaultTenantID
	}
	if !cfg.MultiTenant || !defaultTenantID.IsEmpty() {
		if err := defaultTenantID.Validate(); err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("default tenant id: %w", err)
		}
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
	authCfg.MultiTenant = cfg.MultiTenant
	authCfg.DefaultTenantID = defaultTenantID
	auth, err := apihttp.NewAuthenticator(authCfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("authenticator: %w", err)
	}

	// 4. Secret redactor & optional OTLP exporters.
	redactor := apihttp.NewSecretRedactor(resolvedControlToken, cfg.ForgeToken, cfg.HatchetToken, cfg.EscalationToken)
	var spanEmitter apihttp.SpanEmitter
	var interactiveOTLP apihttp.OTLPSpanExporter
	if ep := strings.TrimSpace(cfg.OTLPEndpoint); ep != "" {
		spanEmitter = apihttp.NewOTLPHTTPExporter(apihttp.OTLPHTTPExporterConfig{
			Endpoint: ep,
			Logger:   log,
		})
		interactiveOTLP = apihttp.NewHTTPOTLPInteractiveExporter(ep, nil, nil, log)
	}

	// 5. Files policy engine (optional files-policy.json + signing secret).
	fpEngine, err := buildFilesPolicyEngine(cfg, catalog, resolvedControlToken)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("files policy: %w", err)
	}

	// 6. Attempt tokens service (/api/v1/tokens/*) & optional GitHub App forge minter.
	var tokenSvc *tokens.Service
	if resolvedControlToken != "" {
		var forgeMinter tokens.ForgeMinter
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
			forgeMinter = minter
		}
		tokenSvc, err = tokens.NewService(tokens.Config{
			ControlTokens:   []string{resolvedControlToken},
			Store:           tokens.NewSQLStore(st),
			ForgeMinter:     forgeMinter,
			MultiTenant:     cfg.MultiTenant,
			DefaultTenantID: string(defaultTenantID),
			Logger:          log,
		})
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("tokens service: %w", err)
		}
		rt.tokenSvc = tokenSvc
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
		TenantID:      defaultTenantID,
		MultiTenant:   cfg.MultiTenant,
		Hatchet:       hatchetReader,
		Logger:        log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("project registry: %w", err)
	}
	if strings.TrimSpace(cfg.SpecStorePath) != "" {
		projSlug := "default"
		if len(projectsCfg) > 0 && projectsCfg[0].Slug != "" {
			projSlug = projectsCfg[0].Slug
		}
		specRepoURL, specRepoBranch := resolveSpecStoreRemote(cfg, catalog)
		gitToken, err := specStoreGitToken(cfg, specRepoURL)
		if err != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("resolve spec-store forge token: %w", err)
		}
		planSyncTenant := defaultTenantID
		if planSyncTenant.IsEmpty() {
			planSyncTenant = domain.DefaultTenantID
		}
		syncer, sErr := store.NewPlanSyncer(st, store.PlanSyncConfig{
			TenantID:     planSyncTenant,
			Project:      projSlug,
			StoreRoot:    cfg.SpecStorePath,
			RepoURL:      specRepoURL,
			RepoBranch:   specRepoBranch,
			GitToken:     gitToken,
			PollInterval: cfg.PlanSyncInterval,
			OnSynced: func(summary store.PlanSyncSummary) {
				rebuildTenant := summary.TenantID.Normalized()
				if rebuildTenant.IsEmpty() {
					rebuildTenant = planSyncTenant
				}
				_, _ = projReg.Rebuild(apihttp.ContextWithTenantID(context.Background(), rebuildTenant), projSlug)
			},
			Logger: log,
		})
		if sErr != nil {
			cleanupOnErr()
			return nil, fmt.Errorf("plan syncer: %w", sErr)
		}
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			if runErr := syncer.RunLoop(bgCtx); runErr != nil && bgCtx.Err() == nil {
				log.Warn("plan syncer stopped", slog.String("error", runErr.Error()))
			}
		})
	}

	// 8. Optional EscalationEmitter.
	escalations, err := buildEscalationEmitter(cfg, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("escalation emitter: %w", err)
	}

	// 9. Optional ForgeSyncService & SpecPRClient.
	forgeSyncSvc, specPRClient, err := buildForgeServices(cfg, st, projReg, defaultTenantID, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("forge sync: %w", err)
	}
	if forgeSyncSvc != nil && len(forgeSyncSvc.ConfiguredRepositories()) > 0 {
		interval := cfg.ForgeSyncInterval
		if interval <= 0 {
			interval = 60 * time.Second
		}
		rt.bgTasks = append(rt.bgTasks, func(bgCtx context.Context) {
			_ = forgeSyncSvc.RunPollLoop(bgCtx, interval)
		})
	} else if strings.TrimSpace(cfg.ForgeURL) != "" && strings.TrimSpace(cfg.ForgeKind) != "" {
		log.Warn("forge sync configured without repositories; pass -forge-repos to enable PR delivery polling",
			slog.String("forge_kind", cfg.ForgeKind),
			slog.String("forge_url", cfg.ForgeURL),
		)
	}

	// 10. WorkLedgerRouter (stories, forge sync, spec-prs, planning snapshot, goals, inbox, projects graph + SSE).
	workLedger, err := apihttp.NewWorkLedgerRouter(apihttp.WorkLedgerConfig{
		Auth:                  auth,
		Store:                 st,
		PlanSyncStore:         st,
		Projects:              projReg,
		ForgeSync:             forgeSyncSvc,
		SpecPRClient:          specPRClient,
		Escalations:           escalations,
		InternalToken:         resolvedControlToken,
		MultiTenant:           cfg.MultiTenant,
		DefaultTenantID:       defaultTenantID,
		RequireMFA:            cfg.RequireMFA,
		RequireReasonOnReject: cfg.RequireReasonOnReject,
		Logger:                log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("work ledger router: %w", err)
	}

	// 11. RemoteTaskService (/api/v1/remote-tasks*, /mcp/remote, /mcp/workstream).
	remoteTaskDisp, err := buildRemoteTaskDispatcher(cfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("remote task dispatcher: %w", err)
	}
	remoteTasks := apihttp.NewRemoteTaskService(apihttp.RemoteTaskConfig{
		Store:           st,
		Evaluator:       policyEval,
		Catalog:         catalog,
		Dispatcher:      remoteTaskDisp,
		SpanEmitter:     spanEmitter,
		Redactor:        redactor,
		DeployEnv:       cfg.DeployEnv,
		MultiTenant:     cfg.MultiTenant,
		DefaultTenantID: defaultTenantID,
		Logger:          log,
	})

	// 12. Egress + ACP clients (in-process in --role=all; HTTP adapters in --role=control).
	egressClient, acpStatusClient, acpGatewayClient, budgetProvider, egressUsageProvider, err := buildCrossRoleClients(
		cfg, resolvedControlToken, egressGate, acpGW,
	)
	if err != nil {
		cleanupOnErr()
		return nil, err
	}

	// 13. Hatchet lease client, InteractiveSessionManager & IdleSessionReaper.
	hatchetLease, err := buildHatchetLeaseClient(cfg)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("hatchet lease client: %w", err)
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
		MultiTenant:         cfg.MultiTenant,
		DefaultTenantID:     defaultTenantID,
		Logger:              log,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("interactive session manager: %w", err)
	}
	if promptRunner, prErr := buildInteractivePromptRunner(cfg, resolvedControlToken, egressGate, sessMgr); prErr != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("interactive prompt runner: %w", prErr)
	} else if promptRunner != nil {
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

	// 14. Bundles & Checkpoints storage (/api/v1/bundles/*, /api/v1/checkpoints/*).
	bundlesHandler, err := buildBundlesHandler(cfg, st, tokenSvc, resolvedControlToken, log)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("bundles handler: %w", err)
	}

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
	disp, dispHandler, err := buildStoryDispatcher(cfg, catalog, st, tokenSvc, defaultTenantID, resolvedControlToken, log)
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
		store:           st,
		multiTenant:     cfg.MultiTenant,
		defaultTenantID: defaultTenantID,
	}
	intakeHandler, wsSpawnMCP, err := buildWorkstreamHandlers(
		cfg, policyEval, budgetProvider, approvalStore, tokenSvc, defaultTenantID, resolvedControlToken, log,
	)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("workstream handlers: %w", err)
	}

	// 18. Read-only MCP (romcp) wired in-process to WorkLedgerRouter via tenant-bridging PlanningStateProvider.
	planningAdapter := &romcpPlanningStateAdapter{
		provider:        workLedger,
		multiTenant:     cfg.MultiTenant,
		defaultTenantID: defaultTenantID,
	}
	roRouter, err := buildROMCPRouter(cfg, planningAdapter, egressUsageProvider, tokenSvc, defaultTenantID, resolvedControlToken, log)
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
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeProbeJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"role":   string(cfg.Role),
		})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := st.Ping(pingCtx); err != nil {
			writeProbeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status": "not_ready",
				"error":  "database unreachable",
			})
			return
		}
		writeProbeJSON(w, http.StatusOK, map[string]any{
			"status":  "ready",
			"role":    string(cfg.Role),
			"dialect": string(st.Dialect()),
		})
	})

	auth.RegisterAuthRoutes(mux)
	workLedger.RegisterRoutes(mux)
	apihttp.RegisterCatalogRoutes(mux, auth, apihttp.CatalogRouteDeps{
		Store:      st,
		RequireMFA: cfg.RequireMFA,
		Logger:     log,
	})
	apihttp.RegisterRemoteTaskRoutes(mux, auth, remoteTasks)
	apihttp.RegisterAORoutes(mux, auth, apihttp.AORouteDeps{
		Store:                  st,
		Relay:                  newHTTPWorkstreamRelay(st, cfg.MultiTenant, defaultTenantID),
		RemoteTasks:            remoteTasks,
		RequireMFAForApprovals: cfg.RequireMFA,
		Redactor:               redactor,
		Logger:                 log,
	})
	apihttp.RegisterEgressRoutes(mux, auth, apihttp.EgressRouteDeps{
		Egress: egressClient,
		ACP:    acpStatusClient,
		CheckProject: func(_ context.Context, slug string) (bool, bool, error) {
			_, ok := projReg.GetConfig(slug)
			return ok, false, nil
		},
		Redactor: redactor,
		Logger:   log,
	})
	apihttp.RegisterMCPRoutes(mux, auth, apihttp.MCPRouteDeps{
		RemoteTasks: remoteTasks,
		SpanEmitter: spanEmitter,
		Redactor:    redactor,
		Logger:      log,
	})
	apihttp.RegisterInteractiveSessionRoutes(mux, auth, apihttp.InteractiveSessionRouteDeps{
		Manager:     sessMgr,
		FilesPolicy: fpEngine,
		CallbackTokens: &sessionCallbackTokenVerifier{
			tokens:          tokenSvc,
			sharedToken:     resolvedControlToken,
			multiTenant:     cfg.MultiTenant,
			defaultTenantID: defaultTenantID,
		},
		Logger: log,
	})
	apihttp.RegisterProviderAuthRoutes(mux, auth, apihttp.ProviderAuthRouteDeps{
		Store:           st,
		ACPGateway:      acpGatewayClient,
		FilesPolicy:     fpEngine,
		DefaultModel:    cfg.DefaultInteractiveModel,
		MultiTenant:     cfg.MultiTenant,
		DefaultTenantID: defaultTenantID,
		Logger:          log,
	})
	apihttp.RegisterACPWebSocketRoutes(mux, auth, apihttp.ACPWebSocketRouteDeps{
		Manager: sessMgr,
		Logger:  log,
	})

	if tokenSvc != nil {
		tokenSvc.RegisterRoutes(mux)
	}
	if bundlesHandler != nil {
		bundlesHandler.RegisterRoutes(mux)
	}
	if ciPoller != nil {
		ciPoller.RegisterRoutes(mux)
	}
	if dispHandler != nil {
		dispHandler.RegisterRoutes(mux)
	}
	if intakeHandler != nil {
		mux.Handle(workstream.EventIntakePath, intakeHandler)
	}
	if wsSpawnMCP != nil {
		mux.Handle(wsSpawnMCP.RoutePath(), wsSpawnMCP)
	}
	if roRouter != nil {
		prefix := roRouter.Prefix()
		roHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Support both canonical /mcp/ro/{openobserve-ro,cluster-ro,factory-state}
			// and short aliases /mcp/ro/{openobserve,cluster}.
			switch r.URL.Path {
			case prefix + "/openobserve":
				clone := r.Clone(r.Context())
				clone.URL.Path = prefix + "/" + romcp.ServerNameOpenObserve
				roRouter.ServeHTTP(w, clone)
				return
			case prefix + "/cluster":
				clone := r.Clone(r.Context())
				clone.URL.Path = prefix + "/" + romcp.ServerNameCluster
				roRouter.ServeHTTP(w, clone)
				return
			default:
				roRouter.ServeHTTP(w, r)
			}
		})
		mux.Handle(prefix+"/", roHandler)
	}

	// SPA fallback at /
	mux.Handle("/", webUIHandler)

	rt.handler = mux
	return rt, nil
}

func buildFilesPolicyEngine(cfg Config, catalog *workclass.Catalog, resolvedControlToken string) (*filespolicy.Engine, error) {
	var pol filespolicy.PolicyConfig
	if path := strings.TrimSpace(cfg.FilesPolicyFile); path != "" {
		loaded, err := filespolicy.LoadPolicyFile(path)
		if err != nil {
			return nil, err
		}
		pol = loaded
	}
	if len(pol.SessionProfiles) == 0 {
		pol.SessionProfiles = filespolicy.DefaultSessionProfiles()
	}
	secret := firstNonEmpty(cfg.FilesSigningSecret, resolvedControlToken)
	if secret == "" {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			return nil, fmt.Errorf("generate ephemeral files signing secret: %w", err)
		}
		secret = hex.EncodeToString(buf)
	}
	return filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        pol,
		Catalog:       catalog,
		SigningSecret: secret,
	})
}

func buildEscalationEmitter(cfg Config, log *slog.Logger) (*apihttp.EscalationEmitter, error) {
	var backend apihttp.EscalationBackend
	var err error
	switch {
	case strings.TrimSpace(cfg.EscalationWebhookURL) != "":
		backend, err = apihttp.NewWebhookEscalationBackend(cfg.EscalationWebhookURL, cfg.EscalationToken, nil)
	case strings.TrimSpace(cfg.EscalationNtfyURL) != "":
		backend, err = apihttp.NewNtfyEscalationBackend(cfg.EscalationNtfyURL, cfg.EscalationToken, nil)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return apihttp.NewEscalationEmitter(apihttp.EscalationEmitterConfig{
		Backend: backend,
		Logger:  log,
	})
}

func buildForgeServices(cfg Config, st *store.Store, projReg *apihttp.ProjectRegistry, defaultTenantID domain.TenantID, log *slog.Logger) (*apihttp.ForgeSyncService, apihttp.SpecPRClient, error) {
	tok := strings.TrimSpace(cfg.ForgeToken)
	if tok == "" && strings.TrimSpace(cfg.ForgeTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.ForgeTokenFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read forge token file: %w", err)
		}
		tok = s
	}
	fk := domain.ForgeKind(strings.ToLower(strings.TrimSpace(cfg.ForgeKind)))
	var forgeClient apihttp.ForgeClient
	var specPRClient apihttp.SpecPRClient
	if strings.TrimSpace(cfg.ForgeURL) != "" && fk != "" {
		fc, err := apihttp.NewHTTPForgeClient(fk, cfg.ForgeURL, tok, nil)
		if err != nil {
			return nil, nil, err
		}
		forgeClient = fc
		sc, err := apihttp.NewHTTPSpecPRClient(fk, cfg.ForgeURL, tok, nil)
		if err != nil {
			return nil, nil, err
		}
		specPRClient = sc
	}
	if forgeClient == nil && strings.TrimSpace(cfg.ForgeWebhookSecret) == "" && len(cfg.ForgeRepos) == 0 {
		return nil, specPRClient, nil
	}
	var forgeTenantID domain.TenantID
	if !cfg.MultiTenant {
		forgeTenantID = defaultTenantID
	}
	svc, err := apihttp.NewForgeSyncService(apihttp.ForgeSyncConfig{
		Store:         st,
		Client:        forgeClient,
		ForgeKind:     fk,
		WebhookSecret: cfg.ForgeWebhookSecret,
		Repositories:  cfg.ForgeRepos,
		TenantID:      forgeTenantID,
		MultiTenant:   cfg.MultiTenant,
		OnDeliveriesChanged: func(_ []string) {
			if cfg.MultiTenant {
				return
			}
			rebuildCtx := apihttp.ContextWithTenantID(context.Background(), defaultTenantID)
			for _, slug := range projReg.ValidateProjectSlugs() {
				_, _ = projReg.Rebuild(rebuildCtx, slug)
			}
		},
		Logger: log,
	})
	if err != nil {
		return nil, nil, err
	}
	return svc, specPRClient, nil
}

func buildCrossRoleClients(
	cfg Config,
	resolvedControlToken string,
	egressGate *egress.Gate,
	acpGW *acpgateway.Gateway,
) (
	apihttp.EgressUsageClient,
	apihttp.ACPStatusClient,
	apihttp.ACPGatewayClient,
	workstream.BudgetProvider,
	romcp.EgressUsageProvider,
	error,
) {
	var (
		egClient     apihttp.EgressUsageClient
		acpStatus    apihttp.ACPStatusClient
		acpGWClient  apihttp.ACPGatewayClient
		budgetProv   workstream.BudgetProvider
		roEgressProv romcp.EgressUsageProvider
	)

	if egressGate != nil {
		egClient = &inProcessEgressClient{gate: egressGate}
		budgetProv = &inProcessBudgetProvider{gate: egressGate}
		roEgressProv = func(_ context.Context, job, workstreamID string) (any, error) {
			return egressGate.UsageSnapshot(job, workstreamID), nil
		}
	} else if strings.TrimSpace(cfg.SplitEgressURL) != "" {
		tok := resolvedControlToken
		if strings.TrimSpace(cfg.SplitEgressTokenFile) != "" {
			s, err := readTrimmedSecret(cfg.SplitEgressTokenFile)
			if err != nil {
				return nil, nil, nil, nil, nil, fmt.Errorf("read egress token file: %w", err)
			}
			tok = s
		}
		hc, err := apihttp.NewHTTPEgressUsageClient(cfg.SplitEgressURL, tok, nil)
		if err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("split egress client: %w", err)
		}
		egClient = hc
		budgetProv = &httpBudgetProvider{baseURL: cfg.SplitEgressURL, token: tok}
		roEgressProv = func(ctx context.Context, job, workstreamID string) (any, error) {
			return hc.Usage(ctx, job, workstreamID)
		}
	}

	if acpGW != nil {
		inProc := &inProcessACPClient{gw: acpGW, controlToken: resolvedControlToken}
		acpStatus = inProc
		acpGWClient = inProc
	} else if strings.TrimSpace(cfg.SplitACPURL) != "" {
		tok := resolvedControlToken
		if strings.TrimSpace(cfg.SplitACPTokenFile) != "" {
			s, err := readTrimmedSecret(cfg.SplitACPTokenFile)
			if err != nil {
				return nil, nil, nil, nil, nil, fmt.Errorf("read acp token file: %w", err)
			}
			tok = s
		}
		stClient, err := apihttp.NewHTTPACPStatusClient(cfg.SplitACPURL, tok, nil)
		if err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("split acp status client: %w", err)
		}
		gwClient, err := apihttp.NewHTTPACPGatewayClient(apihttp.HTTPACPGatewayConfig{
			BaseURL:      cfg.SplitACPURL,
			ControlToken: tok,
		})
		if err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("split acp gateway client: %w", err)
		}
		acpStatus = stClient
		acpGWClient = gwClient
	}

	return egClient, acpStatus, acpGWClient, budgetProv, roEgressProv, nil
}

// buildInteractivePromptRunner wires live interactive prompt execution so
// ExecutePrompt forwards to the session's registered acp-broker when available
// and executes real LLM inference through ao-egress (/v1/llm/chat/completions)
// without ever silently falling back to a synthetic echo stub.
func buildInteractivePromptRunner(
	cfg Config,
	resolvedControlToken string,
	egressGate *egress.Gate,
	sessMgr *apihttp.InteractiveSessionManager,
) (apihttp.PromptRunner, error) {
	egressBase := strings.TrimRight(strings.TrimSpace(cfg.SplitEgressURL), "/")
	if egressGate == nil && egressBase == "" {
		return nil, nil
	}
	egressTok := resolvedControlToken
	if egressGate == nil && strings.TrimSpace(cfg.SplitEgressTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.SplitEgressTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read egress token file: %w", err)
		}
		egressTok = s
	}
	httpClient := &http.Client{Timeout: 2 * time.Minute}

	return func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error) {
		if strings.TrimSpace(sess.BrokerURL) != "" && sessMgr != nil {
			brokerRes, brokerErr := sessMgr.ForwardPromptToBroker(ctx, sess, promptText, onUpdate)
			if brokerErr == nil && hasPositiveUsage(brokerRes["usage"]) {
				return brokerRes, nil
			}
			// If the broker itself returned a prompt error (not merely missing
			// egress config inside an offline broker), propagate it fail-closed.
			if brokerErr != nil && !strings.Contains(brokerErr.Error(), "broker_unreachable") {
				return nil, brokerErr
			}
		}

		model := strings.TrimSpace(sess.Model)
		if model == "" {
			model = strings.TrimSpace(cfg.DefaultInteractiveModel)
		}
		if model == "" {
			model = "default"
		}
		reqBody, err := json.Marshal(map[string]any{
			"model": model,
			"messages": []map[string]string{
				{"role": "user", "content": promptText},
			},
			"stream": false,
		})
		if err != nil {
			return nil, err
		}

		var statusCode int
		var rawResp []byte
		if egressGate != nil {
			httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://in-process"+egress.GatewayChatPath, bytes.NewReader(reqBody))
			if err != nil {
				return nil, err
			}
			httpReq.Header.Set("Content-Type", "application/json")
			httpReq.Header.Set("Accept", "application/json")
			httpReq.Header.Set("X-Ortus-Session-Mode", apihttp.SessionModeInteractive)
			if egressTok != "" {
				httpReq.Header.Set("Authorization", "Bearer "+egressTok)
			}
			rec := newInProcessResponseRecorder()
			egressGate.ServeHTTP(rec, httpReq)
			statusCode = rec.status
			rawResp = rec.body.Bytes()
		} else {
			endpoint := egressBase + egress.GatewayChatPath
			if strings.HasSuffix(egressBase, "/v1/llm") {
				endpoint = egressBase + "/chat/completions"
			}
			httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody)) // #nosec G704 -- operator-configured split egress URL
			if err != nil {
				return nil, err
			}
			httpReq.Header.Set("Content-Type", "application/json")
			httpReq.Header.Set("Accept", "application/json")
			httpReq.Header.Set("X-Ortus-Session-Mode", apihttp.SessionModeInteractive)
			if egressTok != "" {
				httpReq.Header.Set("Authorization", "Bearer "+egressTok)
			}
			resp, err := httpClient.Do(httpReq) // #nosec G704 -- operator-configured split egress URL
			if err != nil {
				return nil, fmt.Errorf("interactive prompt egress request failed: %w", err)
			}
			defer func() { _ = resp.Body.Close() }()
			statusCode = resp.StatusCode
			rawResp, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20))
			if err != nil {
				return nil, fmt.Errorf("interactive prompt read egress response: %w", err)
			}
		}

		if statusCode < 200 || statusCode >= 300 {
			return nil, fmt.Errorf("interactive prompt egress HTTP %d: %s", statusCode, strings.TrimSpace(string(rawResp)))
		}
		var parsed struct {
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Message      struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
			Usage struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(rawResp, &parsed); err != nil {
			return nil, fmt.Errorf("interactive prompt decode egress response: %w", err)
		}
		reply := ""
		if len(parsed.Choices) > 0 {
			reply = parsed.Choices[0].Message.Content
		}
		usageMap := map[string]any{
			"inputTokens":  parsed.Usage.PromptTokens,
			"outputTokens": parsed.Usage.CompletionTokens,
			"totalTokens":  parsed.Usage.PromptTokens + parsed.Usage.CompletionTokens,
		}
		if onUpdate != nil {
			onUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": reply},
				"usage": map[string]any{
					"input_tokens":  parsed.Usage.PromptTokens,
					"output_tokens": parsed.Usage.CompletionTokens,
				},
			})
		}
		return map[string]any{
			"stopReason": "end_turn",
			"output":     reply,
			"usage":      usageMap,
		}, nil
	}, nil
}

func hasPositiveUsage(v any) bool {
	u, ok := v.(map[string]any)
	if !ok || len(u) == 0 {
		return false
	}
	for _, k := range []string{"inputTokens", "outputTokens", "totalTokens", "input_tokens", "output_tokens"} {
		switch n := u[k].(type) {
		case int:
			if n > 0 {
				return true
			}
		case int64:
			if n > 0 {
				return true
			}
		case float64:
			if n > 0 {
				return true
			}
		}
	}
	return false
}

type inProcessResponseRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newInProcessResponseRecorder() *inProcessResponseRecorder {
	return &inProcessResponseRecorder{
		header: make(http.Header),
		status: http.StatusOK,
	}
}

func (r *inProcessResponseRecorder) Header() http.Header         { return r.header }
func (r *inProcessResponseRecorder) WriteHeader(code int)        { r.status = code }
func (r *inProcessResponseRecorder) Write(p []byte) (int, error) { return r.body.Write(p) }

func buildHatchetReader(cfg Config) (apihttp.HatchetReader, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" || strings.TrimSpace(cfg.HatchetTenant) == "" {
		return nil, nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken)
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return newHTTPHatchetReader(cfg.HatchetURL, cfg.HatchetTenant, tok), nil
}

func resolveForgeToken(cfg Config) (string, error) {
	tok := strings.TrimSpace(cfg.ForgeToken)
	if tok == "" && strings.TrimSpace(cfg.ForgeTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.ForgeTokenFile)
		if err != nil {
			return "", err
		}
		tok = s
	}
	return tok, nil
}

// specStoreGitToken returns the configured forge token only when specRepoURL
// targets the same Git host as the configured forge, preventing credential
// leakage (and bogus 401s against anonymous public mirrors) across hosts.
func specStoreGitToken(cfg Config, specRepoURL string) (string, error) {
	rawURL := strings.TrimSpace(specRepoURL)
	if rawURL == "" || strings.HasPrefix(rawURL, "/") {
		return "", nil
	}
	parsedRepo, err := url.Parse(rawURL)
	if err != nil || parsedRepo.Hostname() == "" {
		return "", nil
	}
	repoHost := strings.ToLower(parsedRepo.Hostname())
	forgeKind := strings.ToLower(strings.TrimSpace(cfg.ForgeKind))
	forgeHost := ""
	if strings.TrimSpace(cfg.ForgeURL) != "" {
		if parsedForge, ferr := url.Parse(strings.TrimSpace(cfg.ForgeURL)); ferr == nil {
			forgeHost = strings.ToLower(parsedForge.Hostname())
		}
	}
	sameHost := false
	switch {
	case forgeHost != "" && repoHost == forgeHost:
		sameHost = true
	case (forgeKind == "github" || forgeHost == "api.github.com") && repoHost == "github.com":
		sameHost = true
	case forgeKind == "" && forgeHost == "" && repoHost == "github.com":
		sameHost = true
	}
	if !sameHost {
		return "", nil
	}
	return resolveForgeToken(cfg)
}

func resolveSpecStoreRemote(cfg Config, catalog *workclass.Catalog) (string, string) {
	repo := strings.TrimSpace(cfg.SpecStoreRepo)
	branch := strings.TrimSpace(cfg.SpecStoreBranch)
	if catalog != nil {
		if ps := catalog.PlanningStore(); ps != nil {
			if repo == "" {
				repo = strings.TrimSpace(ps.Repo)
			}
			if branch == "" {
				branch = strings.TrimSpace(ps.Branch)
			}
		}
	}
	if branch == "" {
		branch = "main"
	}
	if repo == "" {
		return "", branch
	}
	if strings.Contains(repo, "://") || strings.HasPrefix(repo, "/") {
		return repo, branch
	}
	// Owner/repo slug -> HTTP(S) git remote URL.
	return forgeGitCloneURL(cfg, repo), branch
}

func buildRemoteTaskDispatcher(cfg Config) (apihttp.TaskDispatcher, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" || strings.TrimSpace(cfg.HatchetTenant) == "" {
		return nil, nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken)
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return newHTTPHatchetTaskDispatcher(cfg.HatchetURL, cfg.HatchetTenant, tok), nil
}

func buildHatchetLeaseClient(cfg Config) (apihttp.HatchetLeaseClient, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" {
		return apihttp.NewLocalHatchetLeaseClient(), nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken)
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return apihttp.NewHTTPHatchetLeaseClient(apihttp.HTTPHatchetLeaseConfig{
		BaseURL:   cfg.HatchetURL,
		Tenant:    cfg.HatchetTenant,
		Token:     tok,
		DeployEnv: cfg.DeployEnv,
	})
}

func buildBundlesHandler(cfg Config, st *store.Store, tokenSvc *tokens.Service, resolvedControlToken string, log *slog.Logger) (*bundles.Handler, error) {
	var bStore bundles.Store
	var err error
	switch {
	case strings.TrimSpace(cfg.BundlesS3Endpoint) != "" && strings.TrimSpace(cfg.BundlesS3Bucket) != "":
		bStore, err = bundles.NewS3Store(bundles.S3StoreConfig{
			Endpoint:        cfg.BundlesS3Endpoint,
			Bucket:          cfg.BundlesS3Bucket,
			Region:          cfg.BundlesS3Region,
			AccessKeyID:     cfg.BundlesS3Access,
			SecretAccessKey: cfg.BundlesS3Secret,
		})
	case strings.TrimSpace(cfg.BundlesDir) != "":
		bStore, err = bundles.NewLocalStore(bundles.LocalStoreConfig{RootDir: cfg.BundlesDir})
	default:
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var introspect func(ctx context.Context, tok string) (bool, error)
	if tokenSvc != nil {
		introspect = func(ctx context.Context, tok string) (bool, error) {
			g, iErr := tokenSvc.Introspect(ctx, tok)
			return g != nil, iErr
		}
	}
	var authTokens []string
	if resolvedControlToken != "" {
		authTokens = []string{resolvedControlToken}
	}
	if len(authTokens) == 0 && introspect == nil {
		return nil, nil
	}
	return bundles.NewHandler(bundles.HandlerConfig{
		Store:        bStore,
		AuthTokens:   authTokens,
		Introspect:   introspect,
		SeedOnDemand: newOnDemandBundleSeeder(cfg, st, bStore, log),
		Logger:       log,
	})
}

func buildCIRehearsalPoller(cfg Config, st *store.Store, resolvedControlToken string, log *slog.Logger) (*cirehearsal.Poller, error) {
	if !cfg.CIRehearsalEnable {
		return nil, nil
	}
	if strings.TrimSpace(cfg.GitHubAppID) == "" || cfg.GitHubAppInstallationID <= 0 || strings.TrimSpace(cfg.GitHubAppPrivateKeyFile) == "" {
		return nil, fmt.Errorf("ci rehearsal requires -github-app-id, -github-app-installation-id, and -github-app-key-file")
	}
	ghClient, err := cirehearsal.NewGitHubAppClient(cirehearsal.GitHubAppConfig{
		AppID:          cfg.GitHubAppID,
		InstallationID: cfg.GitHubAppInstallationID,
		PrivateKeyFile: cfg.GitHubAppPrivateKeyFile,
		BaseURL:        cfg.GitHubAppBaseURL,
	})
	if err != nil {
		return nil, err
	}
	hatchetDisp, err := cirehearsal.NewHTTPHatchetDispatcher(cirehearsal.HatchetDispatcherConfig{
		BaseURL:    cfg.HatchetURL,
		Tenant:     cfg.HatchetTenant,
		Token:      cfg.HatchetToken,
		TokenFile:  cfg.HatchetTokenFile,
		RunURLBase: cfg.CIRehearsalRunURLBase,
	})
	if err != nil {
		return nil, err
	}
	repos := make([]cirehearsal.RepoConfig, 0, len(cfg.CIRehearsalRepos))
	for _, r := range cfg.CIRehearsalRepos {
		key := strings.ToLower(strings.TrimSpace(r))
		repos = append(repos, cirehearsal.RepoConfig{
			Repository:    r,
			Baseline:      cfg.CIRehearsalBaseline,
			BoundaryPaths: cfg.CIRehearsalBoundaryPaths[key],
			Timeout:       cfg.CIRehearsalTimeout,
		})
	}
	return cirehearsal.NewPoller(cirehearsal.PollerConfig{
		DeployEnv:          cfg.DeployEnv,
		Repositories:       repos,
		PollInterval:       cfg.CIRehearsalInterval,
		RehearsalTimeout:   cfg.CIRehearsalTimeout,
		GitHub:             ghClient,
		Dispatcher:         hatchetDisp,
		WorkerLister:       hatchetDisp,
		RefreshDispatcher:  hatchetDisp,
		BaselineName:       cfg.CIRehearsalBaseline,
		BaselineHashRepo:   cfg.CIRehearsalBaselineHashRepo,
		BaselineHashRef:    cfg.CIRehearsalBaselineHashRef,
		BaselineHashPath:   cfg.CIRehearsalBaselineHashPath,
		MaxRefreshFailures: cfg.CIRehearsalMaxRefreshFailures,
		Waiter:             hatchetDisp,
		Locker:             newCIRehearsalPollLocker(st, cfg.DeployEnv),
		AsyncWait:          true,
		ControlTokens:      []string{resolvedControlToken},
		Logger:             log,
	})
}

func ciRehearsalPollLockKey(deployEnv string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("ao-control:cirehearsal:poller:"))
	_, _ = h.Write([]byte(strings.TrimSpace(deployEnv)))
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

func newCIRehearsalPollLocker(st *store.Store, deployEnv string) cirehearsal.PollLocker {
	if st != nil {
		return &storePollLocker{
			store:   st,
			lockKey: ciRehearsalPollLockKey(deployEnv),
		}
	}
	return &localPollLocker{}
}

type localPollLocker struct {
	mu sync.Mutex
}

func (l *localPollLocker) TryLock(_ context.Context) (func(), bool, error) {
	if !l.mu.TryLock() {
		return nil, false, nil
	}
	var once sync.Once
	return func() { once.Do(l.mu.Unlock) }, true, nil
}

type storePollLocker struct {
	store   *store.Store
	lockKey int64
}

func (l *storePollLocker) TryLock(ctx context.Context) (func(), bool, error) {
	return l.store.TryAdvisoryLock(ctx, l.lockKey)
}

func buildStoryDispatcher(
	cfg Config,
	catalog *workclass.Catalog,
	st *store.Store,
	tokenSvc *tokens.Service,
	defaultTenantID domain.TenantID,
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
		Token:     cfg.HatchetToken,
		TokenFile: cfg.HatchetTokenFile,
	})
	if err != nil {
		return nil, nil, err
	}
	ledger := newStoreStoryLedgerAdapter(st, cfg.MultiTenant, defaultTenantID)
	disp, err := dispatcher.New(dispatcher.Config{
		DeployEnv:    cfg.DeployEnv,
		Catalog:      catalog,
		Ledger:       ledger,
		Tokens:       &tenantAwareTokenMinter{tokens: tokenSvc, ledger: ledger, multiTenant: cfg.MultiTenant, defaultTenantID: defaultTenantID},
		Hatchet:      hatchetTrig,
		PollInterval: cfg.DispatcherInterval,
		Logger:       log,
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
	policyEval *workclass.PolicyEvaluator,
	budgetProv workstream.BudgetProvider,
	approvalStore workstream.PendingApprovalStore,
	tokenSvc *tokens.Service,
	defaultTenantID domain.TenantID,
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

	var wsSpawnMCP *workstream.MCPServer
	if path := strings.TrimSpace(cfg.WorkstreamSpawnMCPPath); path != "" && tokenSvc != nil {
		spawnerCfg := workstream.SpawnerConfig{
			Policy:          policyEval,
			Budget:          budgetProv,
			Approvals:       approvalStore,
			MultiTenant:     cfg.MultiTenant,
			DefaultTenantID: string(defaultTenantID),
			DeployEnv:       cfg.DeployEnv,
			Logger:          log,
		}
		if hatchetClient != nil {
			spawnerCfg.Submitter = hatchetClient
		}
		srv, err := workstream.NewMCPServer(workstream.MCPConfig{
			RoutePath:       path,
			AllowedFlows:    cfg.WorkstreamSpawnAllowedFlow,
			MultiTenant:     cfg.MultiTenant,
			DefaultTenantID: string(defaultTenantID),
			SpawnerConfig:   spawnerCfg,
			Authenticator: &workstream.IntrospectAuthenticator{
				IdentityHeader:  cfg.Egress.IdentityHeader,
				AllowedFlows:    cfg.WorkstreamSpawnAllowedFlow,
				Introspect:      wsIntrospect,
				MultiTenant:     cfg.MultiTenant,
				DefaultTenantID: string(defaultTenantID),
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
		intakeCfg := workstream.IntakeConfig{
			TokenFile:             cfg.EventIntakeTokenFile,
			UseControlToken:       cfg.EventIntakeTokenFile == "" && !cfg.EventIntakeAllowMTLS && !cfg.EventIntakeRequireMTLS && len(cfg.EventIntakeMTLSIDs) == 0,
			Introspect:            wsIntrospect,
			MultiTenant:           cfg.MultiTenant,
			DefaultTenantID:       string(defaultTenantID),
			AllowMTLS:             cfg.EventIntakeAllowMTLS,
			RequireMTLS:           cfg.EventIntakeRequireMTLS,
			AllowedMTLSIdentities: cfg.EventIntakeMTLSIDs,
			Cooldown:              cfg.EventIntakeCooldown,
			DeployEnv:             cfg.DeployEnv,
			Logger:                log,
		}
		if intakeCfg.UseControlToken && intakeCfg.TokenFile == "" {
			intakeCfg.Token = resolvedControlToken
		}
		if hatchetClient != nil {
			intakeCfg.Emitter = hatchetClient
		}
		if wsSpawnMCP != nil {
			if rec, ok := wsSpawnMCP.Spawner().RuntimeState().(workstream.SpawnRecorder); ok {
				intakeCfg.OnEvent = func(_ context.Context, ev workstream.NormalizedEvent) {
					if (ev.EventType == workstream.EventWorkstreamCompleted || ev.EventType == workstream.EventWorkstreamFailed) && ev.WorkstreamID != "" {
						rec.RecordComplete(ev.WorkstreamID)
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
	planningProvider romcp.PlanningStateProvider,
	egressUsageProvider romcp.EgressUsageProvider,
	tokenSvc *tokens.Service,
	defaultTenantID domain.TenantID,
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
	roCfg.MultiTenant = cfg.MultiTenant
	roCfg.DefaultTenantID = string(defaultTenantID)
	roCfg.FactoryState.PlanningProvider = planningProvider
	if roCfg.FactoryState.EgressUsageProvider == nil && egressUsageProvider != nil {
		roCfg.FactoryState.EgressUsageProvider = egressUsageProvider
	} else if roCfg.FactoryState.EgressUsageURL == "" && strings.TrimSpace(cfg.SplitEgressURL) != "" {
		roCfg.FactoryState.EgressUsageURL = strings.TrimRight(cfg.SplitEgressURL, "/") + egress.UsagePath
		roCfg.FactoryState.EgressUsageToken = resolvedControlToken
	}
	if roCfg.FactoryState.HatchetURL == "" && strings.TrimSpace(cfg.HatchetURL) != "" {
		roCfg.FactoryState.HatchetURL = cfg.HatchetURL
		roCfg.FactoryState.HatchetTenant = cfg.HatchetTenant
		roCfg.FactoryState.HatchetToken = cfg.HatchetToken
		roCfg.FactoryState.HatchetTokenFile = cfg.HatchetTokenFile
	}
	if roCfg.Authenticator == nil {
		var internalTokens []string
		if resolvedControlToken != "" {
			internalTokens = append(internalTokens, resolvedControlToken)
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
			IdentityHeader:  cfg.Egress.IdentityHeader,
			AllowedFlows:    roCfg.AllowedFlows,
			InternalTokens:  internalTokens,
			Introspect:      introspectFn,
			MultiTenant:     cfg.MultiTenant,
			DefaultTenantID: string(defaultTenantID),
		}
	}
	return romcp.NewRouter(roCfg)
}

func writeProbeJSON(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
