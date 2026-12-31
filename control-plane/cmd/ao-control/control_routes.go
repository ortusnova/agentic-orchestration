package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/dispatcher"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type controlRouteDeps struct {
	cfg                  Config
	st                   *store.Store
	catalog              *workclass.Catalog
	auth                 *apihttp.Authenticator
	resolvedControlToken string
	resolvedWorkerToken  string
	redactor             *apihttp.SecretRedactor
	spanEmitter          apihttp.SpanEmitter
	fpEngine             *filespolicy.Engine
	tokenSvc             *tokens.Service
	projReg              *apihttp.ProjectRegistry
	workLedger           *apihttp.WorkLedgerRouter
	egressClient         apihttp.EgressUsageClient
	acpStatusClient      apihttp.ACPStatusClient
	acpGatewayClient     apihttp.ACPGatewayClient
	remoteTasks          *apihttp.RemoteTaskService
	sessMgr              *apihttp.InteractiveSessionManager
	snapshotStore        apihttp.WorkspaceSnapshotStore
	workerLister         apihttp.WorkspaceWorkerLister
	bundlesHandler       *bundles.Handler
	ciPoller             *cirehearsal.Poller
	dispHandler          *dispatcher.Handler
	intakeHandler        *workstream.IntakeHandler
	wsSpawnMCP           *workstream.MCPServer
	roRouter             *romcp.Router
	webUIHandler         http.Handler
	log                  *slog.Logger
}

func mountControlRoutes(d controlRouteDeps) *http.ServeMux {
	cfg := d.cfg
	st := d.st
	catalog := d.catalog
	auth := d.auth
	resolvedControlToken := d.resolvedControlToken
	resolvedWorkerToken := d.resolvedWorkerToken
	redactor := d.redactor
	projReg := d.projReg
	wsSpawnMCP := d.wsSpawnMCP
	roRouter := d.roRouter
	log := d.log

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

	platformAdminCheck := buildPlatformAdminCheck(cfg)
	tenantSvc := service.NewTenantService(st, platformAdminCheck)
	catalogSvc := service.NewCatalogService(st, catalog)
	onboardingSvc := service.NewOnboardingService(st, st, catalog, tenantSvc)
	auth.RegisterAuthRoutes(mux)
	apihttp.RegisterTenantRoutes(mux, auth, apihttp.TenantRouteDeps{
		SystemStore:        st,
		TenantService:      tenantSvc,
		RequireMFA:         cfg.RequireMFA,
		PlatformAdminCheck: platformAdminCheck,
		Logger:             log,
	})
	apihttp.RegisterOnboardingRoutes(mux, auth, apihttp.OnboardingRouteDeps{
		Store:              st,
		SystemStore:        st,
		OnboardingService:  onboardingSvc,
		WorkClassCatalog:   catalog,
		RequireMFA:         cfg.RequireMFA,
		PlatformAdminCheck: platformAdminCheck,
		Logger:             log,
	})
	d.workLedger.RegisterRoutes(mux)
	apihttp.RegisterCatalogRoutes(mux, auth, apihttp.CatalogRouteDeps{
		Store:            st,
		CatalogService:   catalogSvc,
		WorkClassCatalog: catalog,
		RequireMFA:       cfg.RequireMFA,
		Logger:           log,
	})
	// Internal control-token-authenticated provider_routes lookup for split
	// --role=egress and --role=acp pods (zero DB credentials on egress/acp).
	mux.HandleFunc("GET /api/v1/internal/provider-routes", func(w http.ResponseWriter, r *http.Request) {
		if resolvedControlToken == "" {
			http.Error(w, `{"error":"control token not configured"}`, http.StatusServiceUnavailable)
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		gotTok, ok := strings.CutPrefix(authz, "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(gotTok)), []byte(resolvedControlToken)) != 1 {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		tid := domain.TenantID(r.URL.Query().Get("tenant_id")).Normalized()
		if err := tid.Validate(); err != nil {
			http.Error(w, `{"error":"valid tenant_id query param is required"}`, http.StatusBadRequest)
			return
		}
		routes, err := catalogSvc.ListProviderRoutes(r.Context(), tid, store.ProviderRouteFilter{
			Alias:       strings.TrimSpace(r.URL.Query().Get("alias")),
			EnabledOnly: true,
		})
		if err != nil {
			http.Error(w, `{"error":"provider routes lookup failed"}`, http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"provider_routes": routes})
	})
	apihttp.RegisterRemoteTaskRoutes(mux, auth, d.remoteTasks)
	goalGateSvc := service.NewGoalGateService(st)
	apihttp.RegisterAORoutes(mux, auth, apihttp.AORouteDeps{
		Store:                  st,
		GoalGateService:        goalGateSvc,
		Relay:                  newHTTPWorkstreamRelay(st),
		RemoteTasks:            d.remoteTasks,
		RequireMFAForApprovals: cfg.RequireMFA,
		RequireReasonOnReject:  cfg.RequireReasonOnReject,
		OnGateResolved:         newOnGateResolvedHandler(goalGateSvc, log),
		Redactor:               redactor,
		Logger:                 log,
	})
	apihttp.RegisterEgressRoutes(mux, auth, apihttp.EgressRouteDeps{
		Egress: d.egressClient,
		ACP:    d.acpStatusClient,
		CheckProject: func(pCtx context.Context, slug string) (bool, bool, error) {
			if p, ok := apihttp.PrincipalFromContext(pCtx); ok && !p.TenantID.IsEmpty() {
				_, found := projReg.ResolveForTenant(pCtx, p.TenantID, slug)
				return found, false, nil
			}
			_, ok := projReg.GetConfig(slug)
			return ok, false, nil
		},
		RequireApproverForOverrides: true,
		RequireMFA:                  cfg.RequireMFA,
		Redactor:                    redactor,
		Logger:                      log,
	})
	var wsWorkerHandler http.Handler
	if wsSpawnMCP != nil && wsSpawnMCP.RoutePath() == "/mcp/workstream" {
		wsWorkerHandler = wsSpawnMCP
	}
	apihttp.RegisterMCPRoutes(mux, auth, apihttp.MCPRouteDeps{
		RemoteTasks:             d.remoteTasks,
		WorkstreamWorkerHandler: wsWorkerHandler,
		WorkerIdentityHeader:    cfg.Egress.IdentityHeader,
		SpanEmitter:             d.spanEmitter,
		Redactor:                redactor,
		Logger:                  log,
	})
	var otlpControlTokens []string
	if resolvedControlToken != "" {
		otlpControlTokens = append(otlpControlTokens, resolvedControlToken)
	}
	if resolvedWorkerToken != "" {
		otlpControlTokens = append(otlpControlTokens, resolvedWorkerToken)
	}
	var otlpIntrospect func(ctx context.Context, tok string) (*apihttp.OTLPRelayGrant, error)
	if d.tokenSvc != nil {
		otlpIntrospect = func(iCtx context.Context, tok string) (*apihttp.OTLPRelayGrant, error) {
			g, iErr := d.tokenSvc.Introspect(iCtx, tok)
			if iErr != nil || g == nil {
				return nil, iErr
			}
			return &apihttp.OTLPRelayGrant{
				TenantID:     g.TenantID,
				Principal:    g.Principal,
				WorkstreamID: g.WorkstreamID,
				Job:          g.Job,
				Attempt:      g.Attempt,
				Flow:         g.Flow,
			}, nil
		}
	}
	apihttp.RegisterOTLPRelayRoutes(mux, apihttp.OTLPRelayConfig{
		UpstreamEndpoint: cfg.OTLPEndpoint,
		DeployEnv:        cfg.DeployEnv,
		ControlTokens:    otlpControlTokens,
		IntrospectGrant:  otlpIntrospect,
		Authenticator:    auth,
		Redactor:         redactor,
		Logger:           log,
	})
	apihttp.RegisterInteractiveSessionRoutes(mux, auth, apihttp.InteractiveSessionRouteDeps{
		Manager:                      d.sessMgr,
		FilesPolicy:                  d.fpEngine,
		SnapshotStore:                d.snapshotStore,
		MaxSnapshotBytes:             cfg.WorkspaceSnapshotMaxBytes,
		MaxSnapshotUncompressedBytes: cfg.WorkspaceSnapshotMaxUncompressedBytes,
		DeployEnv:                    cfg.DeployEnv,
		WorkerLister:                 d.workerLister,
		CallbackTokens: &sessionCallbackTokenVerifier{
			tokens: d.tokenSvc,
		},
		Logger: log,
	})
	apihttp.RegisterProviderAuthRoutes(mux, auth, apihttp.ProviderAuthRouteDeps{
		Store:        st,
		ACPGateway:   d.acpGatewayClient,
		FilesPolicy:  d.fpEngine,
		DefaultModel: cfg.DefaultInteractiveModel,
		Logger:       log,
	})
	apihttp.RegisterACPWebSocketRoutes(mux, auth, apihttp.ACPWebSocketRouteDeps{
		Manager: d.sessMgr,
		Logger:  log,
	})

	if d.tokenSvc != nil {
		d.tokenSvc.RegisterRoutes(mux)
	}
	if d.bundlesHandler != nil {
		d.bundlesHandler.RegisterRoutes(mux)
	}
	if d.ciPoller != nil {
		d.ciPoller.RegisterRoutes(mux)
	}
	if d.dispHandler != nil {
		d.dispHandler.RegisterRoutes(mux)
	}
	if d.intakeHandler != nil {
		mux.Handle(workstream.EventIntakePath, d.intakeHandler)
	}
	if wsSpawnMCP != nil && wsSpawnMCP.RoutePath() != "/mcp/workstream" {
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
	mux.Handle("/", d.webUIHandler)
	return mux
}

func writeProbeJSON(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// buildPlatformAdminCheck authorizes cross-tenant platform administration
// (provisioning new tenants or bootstrapping other tenants). An empty
// -platform-admin-groups list fails closed (approvers on the immutable
// is_platform_admin=true platform tenant are authorized via TenantService).
func buildPlatformAdminCheck(cfg Config) func(domain.Principal) bool {
	if len(cfg.PlatformAdminGroups) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(cfg.PlatformAdminGroups))
	for _, g := range cfg.PlatformAdminGroups {
		if norm := strings.ToLower(strings.TrimSpace(g)); norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	return func(p domain.Principal) bool {
		if !p.CanApprove() {
			return false
		}
		for _, g := range p.Groups {
			if _, ok := allowed[strings.ToLower(strings.TrimSpace(g))]; ok {
				return true
			}
		}
		return false
	}
}
