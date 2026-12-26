package apihttp

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const maxOnboardingBodyBytes = 256 << 10 // 256 KiB

// OnboardingRouteDeps configures the API-first customer & user onboarding endpoints.
type OnboardingRouteDeps struct {
	Store              store.TenantTxRunner
	SystemStore        SystemStore
	WorkClassCatalog   *workclass.Catalog
	Observability      ports.ObservabilityProvider
	RequireMFA         bool
	PlatformAdminCheck func(p domain.Principal) bool
	Logger             *slog.Logger
}

type onboardingHandler struct {
	auth               *Authenticator
	store              store.TenantTxRunner
	systemStore        SystemStore
	workClassCatalog   *workclass.Catalog
	platformAdminCheck func(p domain.Principal) bool
	log                *slog.Logger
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
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &onboardingHandler{
		auth:               auth,
		store:              deps.Store,
		systemStore:        sysStore,
		workClassCatalog:   deps.WorkClassCatalog,
		platformAdminCheck: deps.PlatformAdminCheck,
		log:                log,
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

func (h *onboardingHandler) isPlatformAdmin(p domain.Principal) bool {
	return h.platformAdminCheck != nil && h.platformAdminCheck(p)
}

type onboardingStepDTO struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"` // done | pending | optional
	Detail string `json:"detail"`
}

type onboardingStatusResponse struct {
	Tenant              *domain.Tenant      `json:"tenant,omitempty"`
	TenantID            domain.TenantID     `json:"tenant_id"`
	Ready               bool                `json:"ready"`
	IsPlatformAdmin     bool                `json:"is_platform_admin"`
	MembershipsCount    int                 `json:"memberships_count"`
	ProjectsCount       int                 `json:"projects_count"`
	RepositoriesCount   int                 `json:"repositories_count"`
	WorkClassesCount    int                 `json:"workclasses_count"`
	QuotasCount         int                 `json:"quotas_count"`
	ProviderRoutesCount int                 `json:"provider_routes_count"`
	Steps               []onboardingStepDTO `json:"steps"`
}

func (h *onboardingHandler) buildStatus(ctx context.Context, p domain.Principal, tid domain.TenantID) (onboardingStatusResponse, error) {
	var (
		tenantRec    *domain.Tenant
		memberships  []domain.TenantMembership
		projects     []domain.ProjectRecord
		repositories []domain.RepositoryRecord
		workclasses  []domain.WorkClassRecord
		quotas       []domain.QuotaWindow
		routes       []domain.ProviderRoute
	)

	if h.systemStore != nil {
		if err := h.systemStore.System(ctx, func(sys system.Repos) error {
			if t, err := sys.Tenants.GetTenant(ctx, tid); err == nil {
				tenantRec = &t
			} else if !domain.IsCode(err, domain.ErrCodeNotFound) {
				return err
			}
			m, err := sys.Tenants.ListMembershipsForTenant(ctx, tid)
			if err != nil {
				return err
			}
			memberships = m
			return nil
		}); err != nil {
			return onboardingStatusResponse{}, err
		}
	}

	if h.store != nil {
		if err := h.store.Read(ctx, tid, func(repos store.Repos) error {
			var err error
			if projects, err = repos.Catalog.ListProjects(ctx, store.ProjectFilter{}); err != nil {
				return err
			}
			if repositories, err = repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{}); err != nil {
				return err
			}
			if workclasses, err = repos.Catalog.ListWorkClasses(ctx, store.WorkClassFilter{}); err != nil {
				return err
			}
			if routes, err = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{}); err != nil {
				return err
			}
			if quotas, err = repos.Metering.ListQuotaWindows(ctx, store.QuotaWindowFilter{}); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return onboardingStatusResponse{}, err
		}
	}

	tenantActive := tenantRec != nil && tenantRec.Status == domain.TenantStatusActive
	tenantStep := onboardingStepDTO{
		ID:     "tenant",
		Title:  "Provision active tenant",
		Status: "pending",
		Detail: fmt.Sprintf("tenant %q not provisioned", tid),
	}
	if tenantActive {
		tenantStep.Status = "done"
		tenantStep.Detail = fmt.Sprintf("tenant %q (%s) is active", tenantRec.ID, tenantRec.Name)
	}

	memberStep := onboardingStepDTO{
		ID:     "memberships",
		Title:  "Assign user memberships & RBAC roles",
		Status: "optional",
		Detail: "no explicit tenant_memberships rows (relying on IdP group claims)",
	}
	if len(memberships) > 0 {
		memberStep.Status = "done"
		memberStep.Detail = fmt.Sprintf("%d user membership(s) configured", len(memberships))
	}

	projStep := onboardingStepDTO{
		ID:     "projects",
		Title:  "Register at least one project",
		Status: "pending",
		Detail: "no projects registered yet",
	}
	if len(projects) > 0 {
		projStep.Status = "done"
		projStep.Detail = fmt.Sprintf("%d project(s) registered", len(projects))
	}

	repoStep := onboardingStepDTO{
		ID:     "repositories",
		Title:  "Bind target repositories",
		Status: "pending",
		Detail: "no repositories bound yet",
	}
	if len(repositories) > 0 {
		repoStep.Status = "done"
		repoStep.Detail = fmt.Sprintf("%d repository binding(s) active", len(repositories))
	}

	wcStep := onboardingStepDTO{
		ID:     "workclasses",
		Title:  "Configure WorkClass overlays",
		Status: "optional",
		Detail: "using built-in WorkClass presets",
	}
	if len(workclasses) > 0 {
		wcStep.Status = "done"
		wcStep.Detail = fmt.Sprintf("%d tenant WorkClass overlay(s) configured", len(workclasses))
	}

	quotaStep := onboardingStepDTO{
		ID:     "quotas",
		Title:  "Configure tenant spend/token quotas",
		Status: "optional",
		Detail: "no explicit tenant quota windows configured",
	}
	if len(quotas) > 0 {
		quotaStep.Status = "done"
		quotaStep.Detail = fmt.Sprintf("%d quota window(s) configured", len(quotas))
	}

	routeStep := onboardingStepDTO{
		ID:     "provider_routes",
		Title:  "Configure LLM/ACP provider routes",
		Status: "optional",
		Detail: "using control-plane default gateway routes",
	}
	if len(routes) > 0 {
		routeStep.Status = "done"
		routeStep.Detail = fmt.Sprintf("%d tenant provider route(s) configured", len(routes))
	}

	ready := (tenantActive || h.systemStore == nil) && len(projects) > 0 && len(repositories) > 0

	return onboardingStatusResponse{
		Tenant:              tenantRec,
		TenantID:            tid,
		Ready:               ready,
		IsPlatformAdmin:     h.isPlatformAdmin(p),
		MembershipsCount:    len(memberships),
		ProjectsCount:       len(projects),
		RepositoriesCount:   len(repositories),
		WorkClassesCount:    len(workclasses),
		QuotasCount:         len(quotas),
		ProviderRoutesCount: len(routes),
		Steps: []onboardingStepDTO{
			tenantStep,
			memberStep,
			projStep,
			repoStep,
			wcStep,
			quotaStep,
			routeStep,
		},
	}, nil
}

func (h *onboardingHandler) handleStatus(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "onboarding store not configured")
		return
	}
	p, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	status, err := h.buildStatus(r.Context(), p, tid)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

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
	if h.store == nil {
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

	targetTID := activeTID
	if req.Tenant != nil && !req.Tenant.ID.Normalized().IsEmpty() {
		targetTID = req.Tenant.ID.Normalized()
	}
	if err := targetTID.Validate(); err != nil {
		writeDomainError(w, err)
		return
	}

	platformAdmin := h.isPlatformAdmin(p)
	if !h.auth.MultiTenant() {
		singleTenant := h.auth.DefaultTenantID()
		if targetTID != singleTenant {
			writeError(w, http.StatusConflict, "single_tenant_mode",
				fmt.Sprintf("single-tenant mode allows only tenant %q; enable -multi-tenant to bootstrap additional tenants", singleTenant))
			return
		}
	} else if !platformAdmin && targetTID != activeTID {
		writeError(w, http.StatusForbidden, "tenant_forbidden", "only platform admins may bootstrap another tenant")
		return
	}

	// Validate all WorkClass overlays fail-closed before mutating any state.
	for _, wc := range req.WorkClasses {
		if err := ValidateWorkClassRecordPolicy(h.workClassCatalog, wc.Name, wc.ConfigJSON); err != nil {
			writeDomainError(w, err)
			return
		}
	}

	var (
		savedTenant      *domain.Tenant
		savedMemberships = make([]domain.TenantMembership, 0, len(req.Memberships))
	)
	if h.systemStore != nil && (req.Tenant != nil || len(req.Memberships) > 0) {
		if err := h.systemStore.System(r.Context(), func(sys system.Repos) error {
			if req.Tenant != nil {
				if h.auth.MultiTenant() && !platformAdmin {
					existing, getErr := sys.Tenants.GetTenant(r.Context(), targetTID)
					if getErr != nil {
						return domain.NewError(domain.ErrCodeForbidden, "only platform admins may provision new tenants")
					}
					if req.Tenant.Status != "" && req.Tenant.Status != existing.Status {
						return domain.NewError(domain.ErrCodeForbidden, "only platform admins may change tenant status")
					}
				}
				slug := strings.TrimSpace(req.Tenant.Slug)
				if slug == "" {
					slug = string(targetTID)
				}
				name := strings.TrimSpace(req.Tenant.Name)
				if name == "" {
					name = slug
				}
				status := req.Tenant.Status
				if status == "" {
					status = domain.TenantStatusActive
				}
				t, err := sys.Tenants.UpsertTenant(r.Context(), domain.Tenant{
					ID:     targetTID,
					Slug:   slug,
					Name:   name,
					Status: status,
				})
				if err != nil {
					return err
				}
				savedTenant = &t
			}
			for _, m := range req.Memberships {
				saved, err := sys.Tenants.UpsertMembership(r.Context(), domain.TenantMembership{
					Issuer:   strings.TrimSpace(m.Issuer),
					Subject:  strings.TrimSpace(m.Subject),
					TenantID: targetTID,
					Roles:    m.Roles,
				})
				if err != nil {
					return err
				}
				savedMemberships = append(savedMemberships, saved)
			}
			return nil
		}); err != nil {
			writeDomainError(w, err)
			return
		}
	}

	var (
		savedProjects    = make([]domain.ProjectRecord, 0, len(req.Projects))
		savedRepos       = make([]domain.RepositoryRecord, 0, len(req.Repositories))
		savedWorkClasses = make([]domain.WorkClassRecord, 0, len(req.WorkClasses))
		savedQuotas      = make([]domain.QuotaWindow, 0, len(req.Quotas))
		savedRoutes      = make([]domain.ProviderRoute, 0, len(req.ProviderRoutes))
	)

	if err := h.store.WithTx(r.Context(), targetTID, func(repos store.Repos) error {
		existingProjects, err := repos.Catalog.ListProjects(r.Context(), store.ProjectFilter{})
		if err != nil {
			return err
		}
		projByID := make(map[string]domain.ProjectRecord, len(existingProjects))
		projBySlug := make(map[string]domain.ProjectRecord, len(existingProjects))
		for _, ep := range existingProjects {
			projByID[ep.ID] = ep
			projBySlug[strings.ToLower(ep.Slug)] = ep
		}

		for _, pp := range req.Projects {
			id := strings.TrimSpace(pp.ID)
			slug := strings.TrimSpace(pp.Slug)
			rec := domain.ProjectRecord{
				ID:            id,
				Slug:          slug,
				Name:          strings.TrimSpace(pp.Name),
				Description:   strings.TrimSpace(pp.Description),
				DefaultBranch: strings.TrimSpace(pp.DefaultBranch),
				SpecStorePath: strings.TrimSpace(pp.SpecStorePath),
				Metadata:      pp.Metadata,
			}
			var existing domain.ProjectRecord
			found := false
			if id != "" {
				existing, found = projByID[id]
			}
			if !found && slug != "" {
				existing, found = projBySlug[strings.ToLower(slug)]
			}
			var saved domain.ProjectRecord
			if found {
				rec.ID = existing.ID
				saved, err = repos.Catalog.UpdateProject(r.Context(), rec)
			} else {
				saved, err = repos.Catalog.CreateProject(r.Context(), rec)
			}
			if err != nil {
				return err
			}
			projByID[saved.ID] = saved
			projBySlug[strings.ToLower(saved.Slug)] = saved
			savedProjects = append(savedProjects, saved)
		}

		existingRepos, err := repos.Catalog.ListRepositories(r.Context(), store.RepositoryFilter{})
		if err != nil {
			return err
		}
		repoByID := make(map[string]domain.RepositoryRecord, len(existingRepos))
		repoBySlug := make(map[string]domain.RepositoryRecord, len(existingRepos))
		for _, er := range existingRepos {
			repoByID[er.ID] = er
			repoBySlug[strings.ToLower(er.Slug)] = er
		}

		for _, rp := range req.Repositories {
			projectID := strings.TrimSpace(rp.ProjectID)
			if projectID == "" && strings.TrimSpace(rp.ProjectSlug) != "" {
				if pRec, ok := projBySlug[strings.ToLower(strings.TrimSpace(rp.ProjectSlug))]; ok {
					projectID = pRec.ID
				}
			}
			if projectID == "" && len(savedProjects) == 1 {
				projectID = savedProjects[0].ID
			}
			rec := domain.RepositoryRecord{
				ID:            strings.TrimSpace(rp.ID),
				ProjectID:     projectID,
				ForgeKind:     rp.ForgeKind,
				Slug:          strings.TrimSpace(rp.Slug),
				DefaultBranch: strings.TrimSpace(rp.DefaultBranch),
				Metadata:      rp.Metadata,
			}
			var existing domain.RepositoryRecord
			found := false
			if rec.ID != "" {
				existing, found = repoByID[rec.ID]
			}
			if !found && rec.Slug != "" {
				existing, found = repoBySlug[strings.ToLower(rec.Slug)]
			}
			var saved domain.RepositoryRecord
			if found {
				rec.ID = existing.ID
				saved, err = repos.Catalog.UpdateRepository(r.Context(), rec)
			} else {
				saved, err = repos.Catalog.CreateRepository(r.Context(), rec)
			}
			if err != nil {
				return err
			}
			repoByID[saved.ID] = saved
			repoBySlug[strings.ToLower(saved.Slug)] = saved
			savedRepos = append(savedRepos, saved)
		}

		existingWCs, err := repos.Catalog.ListWorkClasses(r.Context(), store.WorkClassFilter{})
		if err != nil {
			return err
		}
		wcByID := make(map[string]domain.WorkClassRecord, len(existingWCs))
		wcByName := make(map[string]domain.WorkClassRecord, len(existingWCs))
		for _, ew := range existingWCs {
			wcByID[ew.ID] = ew
			wcByName[strings.ToLower(ew.Name)] = ew
		}

		for _, wp := range req.WorkClasses {
			enabled := true
			if wp.Enabled != nil {
				enabled = *wp.Enabled
			}
			rec := domain.WorkClassRecord{
				ID:          strings.TrimSpace(wp.ID),
				Name:        strings.TrimSpace(wp.Name),
				Description: strings.TrimSpace(wp.Description),
				ConfigJSON:  strings.TrimSpace(wp.ConfigJSON),
				Enabled:     enabled,
			}
			var existing domain.WorkClassRecord
			found := false
			if rec.ID != "" {
				existing, found = wcByID[rec.ID]
			}
			if !found && rec.Name != "" {
				existing, found = wcByName[strings.ToLower(rec.Name)]
			}
			var saved domain.WorkClassRecord
			if found {
				rec.ID = existing.ID
				saved, err = repos.Catalog.UpdateWorkClass(r.Context(), rec)
			} else {
				saved, err = repos.Catalog.CreateWorkClass(r.Context(), rec)
			}
			if err != nil {
				return err
			}
			savedWorkClasses = append(savedWorkClasses, saved)
		}

		for _, qp := range req.Quotas {
			scopeID := strings.TrimSpace(qp.ScopeID)
			if scopeID == "" && strings.EqualFold(strings.TrimSpace(qp.Scope), "tenant") {
				scopeID = string(targetTID)
			}
			saved, err := repos.Metering.UpsertQuotaWindow(r.Context(), domain.QuotaWindow{
				ID:          strings.TrimSpace(qp.ID),
				Scope:       strings.TrimSpace(qp.Scope),
				ScopeID:     scopeID,
				Period:      strings.TrimSpace(qp.Period),
				LimitUSD:    qp.LimitUSD,
				SpentUSD:    qp.SpentUSD,
				LimitTokens: qp.LimitTokens,
				SpentTokens: qp.SpentTokens,
				WindowStart: qp.WindowStart,
				WindowEnd:   qp.WindowEnd,
			})
			if err != nil {
				return err
			}
			savedQuotas = append(savedQuotas, saved)
		}

		existingRoutes, err := repos.Catalog.ListProviderRoutes(r.Context(), store.ProviderRouteFilter{})
		if err != nil {
			return err
		}
		routeByKey := make(map[string]domain.ProviderRoute, len(existingRoutes))
		for _, er := range existingRoutes {
			k := strings.ToLower(er.Alias + "|" + er.Provider + "|" + er.Model)
			routeByKey[k] = er
		}
		for _, pr := range req.ProviderRoutes {
			k := strings.ToLower(strings.TrimSpace(pr.Alias) + "|" + strings.TrimSpace(pr.Provider) + "|" + strings.TrimSpace(pr.Model))
			if existing, ok := routeByKey[k]; ok {
				savedRoutes = append(savedRoutes, existing)
				continue
			}
			enabled := true
			if pr.Enabled != nil {
				enabled = *pr.Enabled
			}
			saved, err := repos.Catalog.CreateProviderRoute(r.Context(), domain.ProviderRoute{
				ID:            strings.TrimSpace(pr.ID),
				Alias:         strings.TrimSpace(pr.Alias),
				Provider:      strings.TrimSpace(pr.Provider),
				Model:         strings.TrimSpace(pr.Model),
				BillingMode:   strings.TrimSpace(pr.BillingMode),
				Priority:      pr.Priority,
				Enabled:       enabled,
				FallbackAlias: strings.TrimSpace(pr.FallbackAlias),
				Metadata:      pr.Metadata,
			})
			if err != nil {
				return err
			}
			routeByKey[k] = saved
			savedRoutes = append(savedRoutes, saved)
		}

		return nil
	}); err != nil {
		writeDomainError(w, err)
		return
	}

	status, err := h.buildStatus(r.Context(), p, targetTID)
	if err != nil {
		writeDomainError(w, err)
		return
	}

	h.log.Info("onboarding bootstrap applied",
		slog.String("tenant_id", string(targetTID)),
		slog.String("actor", p.CanonicalID()),
		slog.Int("projects", len(savedProjects)),
		slog.Int("repositories", len(savedRepos)),
	)

	writeJSON(w, http.StatusOK, map[string]any{
		"tenant":          savedTenant,
		"tenant_id":       targetTID,
		"memberships":     savedMemberships,
		"projects":        savedProjects,
		"repositories":    savedRepos,
		"workclasses":     savedWorkClasses,
		"quotas":          savedQuotas,
		"provider_routes": savedRoutes,
		"status":          status,
	})
}
