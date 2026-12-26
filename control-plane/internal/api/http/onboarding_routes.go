package apihttp

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const maxOnboardingBodyBytes = 256 << 10 // 256 KiB

// OnboardingRouteDeps configures the API-first customer & user onboarding endpoints.
type OnboardingRouteDeps struct {
	Store              store.TenantTxRunner
	SystemStore        SystemStore
	OnboardingService  *service.OnboardingService
	WorkClassCatalog   *workclass.Catalog
	Observability      ports.ObservabilityProvider
	RequireMFA         bool
	PlatformAdminCheck func(p domain.Principal) bool
	Logger             *slog.Logger
}

type onboardingHandler struct {
	svc *service.OnboardingService
	log *slog.Logger
}

// RegisterOnboardingRoutes mounts the API-first onboarding endpoints shared by
// any UI wizard and scriptable CLI:
//   - GET  /api/v1/onboarding/status
//   - POST /api/v1/onboarding/bootstrap
func RegisterOnboardingRoutes(mux *http.ServeMux, auth *Authenticator, deps OnboardingRouteDeps) {
	if mux == nil || auth == nil {
		return
	}
	sysStore := deps.SystemStore
	if sysStore == nil {
		sysStore = auth.cfg.systemStore
	}
	svc := deps.OnboardingService
	if svc == nil && deps.Store != nil {
		tenantSvc := service.NewTenantService(sysStore, deps.PlatformAdminCheck)
		svc = service.NewOnboardingService(deps.Store, sysStore, deps.WorkClassCatalog, tenantSvc)
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &onboardingHandler{
		svc: svc,
		log: log,
	}

	protect := func(fn http.HandlerFunc, role domain.Role, requireMFA, requireCSRF bool, action string) http.Handler {
		return auth.Protect(fn, RouteSecurityOptions{
			Role:          role,
			RequireMFA:    requireMFA,
			RequireCSRF:   requireCSRF,
			Action:        action,
			Observability: deps.Observability,
		})
	}

	mux.Handle("GET /api/v1/onboarding/status", protect(h.handleStatus, domain.RoleOperator, false, false, "onboarding.status"))
	mux.Handle("POST /api/v1/onboarding/bootstrap", protect(h.handleBootstrap, domain.RoleApprover, deps.RequireMFA, true, "onboarding.bootstrap"))
}

func (h *onboardingHandler) handleStatus(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "onboarding store not configured")
		return
	}
	p, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	status, err := h.svc.BuildStatus(r.Context(), p, tid)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

type onboardingStatusResponse = service.OnboardingStatus
type onboardingStepDTO = service.OnboardingStep

type onboardingTenantPayload struct {
	ID     domain.TenantID     `json:"id"`
	Slug   string              `json:"slug"`
	Name   string              `json:"name"`
	Status domain.TenantStatus `json:"status"`
}

type onboardingMembershipPayload struct {
	Issuer  string        `json:"issuer"`
	Subject string        `json:"subject"`
	Roles   []domain.Role `json:"roles"`
}

type onboardingRepoPayload struct {
	ID            string           `json:"id"`
	ProjectID     string           `json:"project_id"`
	ProjectSlug   string           `json:"project_slug"`
	ForgeKind     domain.ForgeKind `json:"forge_kind"`
	Slug          string           `json:"slug"`
	DefaultBranch string           `json:"default_branch"`
	Metadata      map[string]any   `json:"metadata"`
}

type onboardingBootstrapRequest struct {
	Tenant         *onboardingTenantPayload      `json:"tenant,omitempty"`
	Memberships    []onboardingMembershipPayload `json:"memberships,omitempty"`
	Projects       []projectPayload              `json:"projects,omitempty"`
	Repositories   []onboardingRepoPayload       `json:"repositories,omitempty"`
	WorkClasses    []workClassPayload            `json:"workclasses,omitempty"`
	Quotas         []quotaWindowPayload          `json:"quotas,omitempty"`
	ProviderRoutes []providerRoutePayload        `json:"provider_routes,omitempty"`
}

func (h *onboardingHandler) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "onboarding store not configured")
		return
	}
	p, activeTID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req onboardingBootstrapRequest
	if err := decodeBoundedJSON(r.Body, maxOnboardingBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	svcReq := service.OnboardingBootstrapRequest{
		Memberships:    make([]domain.TenantMembership, 0, len(req.Memberships)),
		Projects:       make([]domain.ProjectRecord, 0, len(req.Projects)),
		Repositories:   make([]service.OnboardingRepoInput, 0, len(req.Repositories)),
		WorkClasses:    make([]domain.WorkClassRecord, 0, len(req.WorkClasses)),
		Quotas:         make([]domain.QuotaWindow, 0, len(req.Quotas)),
		ProviderRoutes: make([]domain.ProviderRoute, 0, len(req.ProviderRoutes)),
	}
	if req.Tenant != nil {
		svcReq.Tenant = &service.UpsertTenantRequest{
			ID:     req.Tenant.ID,
			Slug:   req.Tenant.Slug,
			Name:   req.Tenant.Name,
			Status: req.Tenant.Status,
		}
	}
	for _, m := range req.Memberships {
		svcReq.Memberships = append(svcReq.Memberships, domain.TenantMembership{
			Issuer:  m.Issuer,
			Subject: m.Subject,
			Roles:   m.Roles,
		})
	}
	for _, pp := range req.Projects {
		svcReq.Projects = append(svcReq.Projects, domain.ProjectRecord{
			ID:            pp.ID,
			Slug:          pp.Slug,
			Name:          pp.Name,
			Description:   pp.Description,
			DefaultBranch: pp.DefaultBranch,
			SpecStorePath: pp.SpecStorePath,
			Metadata:      pp.Metadata,
		})
	}
	for _, rp := range req.Repositories {
		svcReq.Repositories = append(svcReq.Repositories, service.OnboardingRepoInput{
			ID:            rp.ID,
			ProjectID:     rp.ProjectID,
			ProjectSlug:   rp.ProjectSlug,
			ForgeKind:     rp.ForgeKind,
			Slug:          rp.Slug,
			DefaultBranch: rp.DefaultBranch,
			Metadata:      rp.Metadata,
		})
	}
	for _, wp := range req.WorkClasses {
		enabled := true
		if wp.Enabled != nil {
			enabled = *wp.Enabled
		}
		svcReq.WorkClasses = append(svcReq.WorkClasses, domain.WorkClassRecord{
			ID:          wp.ID,
			Name:        wp.Name,
			Description: wp.Description,
			ConfigJSON:  wp.ConfigJSON,
			Enabled:     enabled,
		})
	}
	for _, qp := range req.Quotas {
		svcReq.Quotas = append(svcReq.Quotas, domain.QuotaWindow{
			ID:          qp.ID,
			Scope:       qp.Scope,
			ScopeID:     qp.ScopeID,
			Period:      qp.Period,
			LimitUSD:    qp.LimitUSD,
			SpentUSD:    qp.SpentUSD,
			LimitTokens: qp.LimitTokens,
			SpentTokens: qp.SpentTokens,
			WindowStart: qp.WindowStart,
			WindowEnd:   qp.WindowEnd,
		})
	}
	for _, pr := range req.ProviderRoutes {
		enabled := true
		if pr.Enabled != nil {
			enabled = *pr.Enabled
		}
		svcReq.ProviderRoutes = append(svcReq.ProviderRoutes, domain.ProviderRoute{
			ID:            pr.ID,
			Alias:         strings.TrimSpace(pr.Alias),
			Provider:      strings.TrimSpace(pr.Provider),
			Model:         strings.TrimSpace(pr.Model),
			BillingMode:   strings.TrimSpace(pr.BillingMode),
			Priority:      pr.Priority,
			Enabled:       enabled,
			FallbackAlias: strings.TrimSpace(pr.FallbackAlias),
			Metadata:      pr.Metadata,
		})
	}

	res, err := h.svc.Bootstrap(r.Context(), p, activeTID, svcReq)
	if err != nil {
		writeDomainError(w, err)
		return
	}

	h.log.Info("onboarding bootstrap applied",
		slog.String("tenant_id", string(res.TenantID)),
		slog.String("actor", p.CanonicalID()),
		slog.Int("projects", len(res.Projects)),
		slog.Int("repositories", len(res.Repositories)),
	)

	writeJSON(w, http.StatusOK, res)
}
