package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// OnboardingStep reports the completion status of one tenant onboarding milestone.
type OnboardingStep struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status"` // done | pending | optional
	Detail string `json:"detail"`
}

// OnboardingStatus summarizes a tenant's provisioning and catalog readiness.
type OnboardingStatus struct {
	Tenant              *domain.Tenant   `json:"tenant,omitempty"`
	TenantID            domain.TenantID  `json:"tenant_id"`
	Ready               bool             `json:"ready"`
	IsPlatformAdmin     bool             `json:"is_platform_admin"`
	MembershipsCount    int              `json:"memberships_count"`
	ProjectsCount       int              `json:"projects_count"`
	RepositoriesCount   int              `json:"repositories_count"`
	WorkClassesCount    int              `json:"workclasses_count"`
	QuotasCount         int              `json:"quotas_count"`
	ProviderRoutesCount int              `json:"provider_routes_count"`
	Steps               []OnboardingStep `json:"steps"`
}

// OnboardingRepoInput configures a repository created or updated during bootstrap.
type OnboardingRepoInput struct {
	ID            string
	ProjectID     string
	ProjectSlug   string
	ForgeKind     domain.ForgeKind
	Slug          string
	DefaultBranch string
	Metadata      map[string]any
}

// OnboardingBootstrapRequest carries all tenant/catalog entities to provision
// idempotently in one onboarding call.
type OnboardingBootstrapRequest struct {
	Tenant         *UpsertTenantRequest
	Memberships    []domain.TenantMembership
	Projects       []domain.ProjectRecord
	Repositories   []OnboardingRepoInput
	WorkClasses    []domain.WorkClassRecord
	Quotas         []domain.QuotaWindow
	ProviderRoutes []domain.ProviderRoute
}

// OnboardingBootstrapResult reports every entity saved by Bootstrap plus the
// refreshed OnboardingStatus.
type OnboardingBootstrapResult struct {
	Tenant         *domain.Tenant            `json:"tenant"`
	TenantID       domain.TenantID           `json:"tenant_id"`
	Memberships    []domain.TenantMembership `json:"memberships"`
	Projects       []domain.ProjectRecord    `json:"projects"`
	Repositories   []domain.RepositoryRecord `json:"repositories"`
	WorkClasses    []domain.WorkClassRecord  `json:"workclasses"`
	Quotas         []domain.QuotaWindow      `json:"quotas"`
	ProviderRoutes []domain.ProviderRoute    `json:"provider_routes"`
	Status         OnboardingStatus          `json:"status"`
}

// OnboardingService is the transport-agnostic, DI-injectable core domain
// service orchestrating tenant readiness checks and idempotent onboarding.
type OnboardingService struct {
	store            store.TenantTxRunner
	sys              SystemStore
	workClassCatalog *workclass.Catalog
	tenants          *TenantService
}

// NewOnboardingService constructs an OnboardingService.
func NewOnboardingService(st store.TenantTxRunner, sys SystemStore, baseCatalog *workclass.Catalog, tenants *TenantService) *OnboardingService {
	if tenants == nil && sys != nil {
		tenants = NewTenantService(sys, nil)
	}
	return &OnboardingService{
		store:            st,
		sys:              sys,
		workClassCatalog: baseCatalog,
		tenants:          tenants,
	}
}

func (s *OnboardingService) isPlatformAdmin(ctx context.Context, p domain.Principal) bool {
	return s != nil && s.tenants != nil && s.tenants.IsPlatformAdmin(ctx, p)
}

// BuildStatus computes the current onboarding readiness status for tid.
func (s *OnboardingService) BuildStatus(ctx context.Context, actor domain.Principal, tid domain.TenantID) (OnboardingStatus, error) {
	if s == nil || s.store == nil {
		return OnboardingStatus{}, domain.NewError(domain.ErrCodeStoreClosed, "onboarding store not configured")
	}
	var (
		tenantRec    *domain.Tenant
		memberships  []domain.TenantMembership
		projects     []domain.ProjectRecord
		repositories []domain.RepositoryRecord
		workclasses  []domain.WorkClassRecord
		quotas       []domain.QuotaWindow
		routes       []domain.ProviderRoute
	)

	if s.sys != nil {
		if err := s.sys.System(ctx, func(sys system.Repos) error {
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
			return OnboardingStatus{}, err
		}
	}

	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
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
		return OnboardingStatus{}, err
	}

	tenantActive := tenantRec != nil && tenantRec.Status == domain.TenantStatusActive
	tenantStep := OnboardingStep{
		ID:     "tenant",
		Title:  "Provision active tenant",
		Status: "pending",
		Detail: fmt.Sprintf("tenant %q not provisioned", tid),
	}
	if tenantActive {
		tenantStep.Status = "done"
		tenantStep.Detail = fmt.Sprintf("tenant %q (%s) is active", tenantRec.ID, tenantRec.Name)
	}

	memberStep := OnboardingStep{
		ID:     "memberships",
		Title:  "Assign user memberships & RBAC roles",
		Status: "optional",
		Detail: "no explicit tenant_memberships rows (relying on IdP group claims)",
	}
	if len(memberships) > 0 {
		memberStep.Status = "done"
		memberStep.Detail = fmt.Sprintf("%d user membership(s) configured", len(memberships))
	}

	projStep := OnboardingStep{
		ID:     "projects",
		Title:  "Register at least one project",
		Status: "pending",
		Detail: "no projects registered yet",
	}
	if len(projects) > 0 {
		projStep.Status = "done"
		projStep.Detail = fmt.Sprintf("%d project(s) registered", len(projects))
	}

	repoStep := OnboardingStep{
		ID:     "repositories",
		Title:  "Bind target repositories",
		Status: "pending",
		Detail: "no repositories bound yet",
	}
	if len(repositories) > 0 {
		repoStep.Status = "done"
		repoStep.Detail = fmt.Sprintf("%d repository binding(s) active", len(repositories))
	}

	wcStep := OnboardingStep{
		ID:     "workclasses",
		Title:  "Configure WorkClass overlays",
		Status: "optional",
		Detail: "using built-in WorkClass presets",
	}
	if len(workclasses) > 0 {
		wcStep.Status = "done"
		wcStep.Detail = fmt.Sprintf("%d tenant WorkClass overlay(s) configured", len(workclasses))
	}

	quotaStep := OnboardingStep{
		ID:     "quotas",
		Title:  "Configure tenant spend/token quotas",
		Status: "optional",
		Detail: "no explicit tenant quota windows configured",
	}
	if len(quotas) > 0 {
		quotaStep.Status = "done"
		quotaStep.Detail = fmt.Sprintf("%d quota window(s) configured", len(quotas))
	}

	routeStep := OnboardingStep{
		ID:     "provider_routes",
		Title:  "Configure LLM/ACP provider routes",
		Status: "optional",
		Detail: "using control-plane default gateway routes",
	}
	if len(routes) > 0 {
		routeStep.Status = "done"
		routeStep.Detail = fmt.Sprintf("%d tenant provider route(s) configured", len(routes))
	}

	ready := (tenantActive || s.sys == nil) && len(projects) > 0 && len(repositories) > 0

	return OnboardingStatus{
		Tenant:              tenantRec,
		TenantID:            tid,
		Ready:               ready,
		IsPlatformAdmin:     s.isPlatformAdmin(ctx, actor),
		MembershipsCount:    len(memberships),
		ProjectsCount:       len(projects),
		RepositoriesCount:   len(repositories),
		WorkClassesCount:    len(workclasses),
		QuotasCount:         len(quotas),
		ProviderRoutesCount: len(routes),
		Steps: []OnboardingStep{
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

// Bootstrap idempotently provisions a tenant's catalog, quotas, WorkClasses,
// provider routes, and (when authorized) tenant/membership records.
func (s *OnboardingService) Bootstrap(ctx context.Context, actor domain.Principal, activeTID domain.TenantID, req OnboardingBootstrapRequest) (OnboardingBootstrapResult, error) {
	if s == nil || s.store == nil {
		return OnboardingBootstrapResult{}, domain.NewError(domain.ErrCodeStoreClosed, "onboarding store not configured")
	}

	targetTID := activeTID.Normalized()
	if req.Tenant != nil && !req.Tenant.ID.Normalized().IsEmpty() {
		targetTID = req.Tenant.ID.Normalized()
	}
	if err := targetTID.Validate(); err != nil {
		return OnboardingBootstrapResult{}, err
	}

	platformAdmin := s.isPlatformAdmin(ctx, actor)
	if !platformAdmin && targetTID != activeTID.Normalized() {
		return OnboardingBootstrapResult{}, domain.NewError(domain.ErrCodeForbidden, "only platform admins may bootstrap another tenant")
	}

	// Validate all WorkClass overlays fail-closed before mutating any state.
	for _, wc := range req.WorkClasses {
		if err := ValidateWorkClassRecordPolicy(s.workClassCatalog, wc.Name, wc.ConfigJSON); err != nil {
			return OnboardingBootstrapResult{}, err
		}
	}

	var (
		savedTenant      *domain.Tenant
		savedMemberships = make([]domain.TenantMembership, 0, len(req.Memberships))
	)
	if s.sys != nil && (req.Tenant != nil || len(req.Memberships) > 0) {
		if err := s.sys.System(ctx, func(sys system.Repos) error {
			if req.Tenant != nil {
				if !platformAdmin {
					existing, getErr := sys.Tenants.GetTenant(ctx, targetTID)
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
				t, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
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
				saved, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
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
			return OnboardingBootstrapResult{}, err
		}
	}

	var (
		savedProjects    = make([]domain.ProjectRecord, 0, len(req.Projects))
		savedRepos       = make([]domain.RepositoryRecord, 0, len(req.Repositories))
		savedWorkClasses = make([]domain.WorkClassRecord, 0, len(req.WorkClasses))
		savedQuotas      = make([]domain.QuotaWindow, 0, len(req.Quotas))
		savedRoutes      = make([]domain.ProviderRoute, 0, len(req.ProviderRoutes))
	)

	if err := s.store.WithTx(ctx, targetTID, func(repos store.Repos) error {
		existingProjects, err := repos.Catalog.ListProjects(ctx, store.ProjectFilter{})
		if err != nil {
			return err
		}
		projByID := make(map[domain.ProjectID]domain.ProjectRecord, len(existingProjects))
		projBySlug := make(map[string]domain.ProjectRecord, len(existingProjects))
		for _, ep := range existingProjects {
			projByID[ep.ID] = ep
			projBySlug[strings.ToLower(ep.Slug)] = ep
		}

		for _, pp := range req.Projects {
			id := pp.ID.Normalized()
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
				saved, err = repos.Catalog.UpdateProject(ctx, rec)
			} else {
				saved, err = repos.Catalog.CreateProject(ctx, rec)
			}
			if err != nil {
				return err
			}
			projByID[saved.ID] = saved
			projBySlug[strings.ToLower(saved.Slug)] = saved
			savedProjects = append(savedProjects, saved)
		}

		existingRepos, err := repos.Catalog.ListRepositories(ctx, store.RepositoryFilter{})
		if err != nil {
			return err
		}
		repoByID := make(map[domain.RepositoryID]domain.RepositoryRecord, len(existingRepos))
		repoBySlug := make(map[string]domain.RepositoryRecord, len(existingRepos))
		for _, er := range existingRepos {
			repoByID[er.ID] = er
			repoBySlug[strings.ToLower(er.Slug)] = er
		}

		for _, rp := range req.Repositories {
			projectID := domain.ProjectID(rp.ProjectID).Normalized()
			if projectID == "" && strings.TrimSpace(rp.ProjectSlug) != "" {
				if pRec, ok := projBySlug[strings.ToLower(strings.TrimSpace(rp.ProjectSlug))]; ok {
					projectID = pRec.ID
				}
			}
			if projectID == "" && len(savedProjects) == 1 {
				projectID = savedProjects[0].ID
			}
			rec := domain.RepositoryRecord{
				ID:            domain.RepositoryID(rp.ID).Normalized(),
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
				saved, err = repos.Catalog.UpdateRepository(ctx, rec)
			} else {
				saved, err = repos.Catalog.CreateRepository(ctx, rec)
			}
			if err != nil {
				return err
			}
			repoByID[saved.ID] = saved
			repoBySlug[strings.ToLower(saved.Slug)] = saved
			savedRepos = append(savedRepos, saved)
		}

		existingWCs, err := repos.Catalog.ListWorkClasses(ctx, store.WorkClassFilter{})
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
			rec := domain.WorkClassRecord{
				ID:          strings.TrimSpace(wp.ID),
				Name:        strings.TrimSpace(wp.Name),
				Description: strings.TrimSpace(wp.Description),
				ConfigJSON:  strings.TrimSpace(wp.ConfigJSON),
				Enabled:     wp.Enabled,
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
				saved, err = repos.Catalog.UpdateWorkClass(ctx, rec)
			} else {
				saved, err = repos.Catalog.CreateWorkClass(ctx, rec)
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
			saved, err := repos.Metering.UpsertQuotaWindow(ctx, domain.QuotaWindow{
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

		existingRoutes, err := repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{})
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
			saved, err := repos.Catalog.CreateProviderRoute(ctx, domain.ProviderRoute{
				ID:            pr.ID.Normalized(),
				Alias:         strings.TrimSpace(pr.Alias),
				Provider:      strings.TrimSpace(pr.Provider),
				Model:         strings.TrimSpace(pr.Model),
				BillingMode:   strings.TrimSpace(pr.BillingMode),
				Priority:      pr.Priority,
				Enabled:       pr.Enabled,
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
		return OnboardingBootstrapResult{}, err
	}

	status, err := s.BuildStatus(ctx, actor, targetTID)
	if err != nil {
		return OnboardingBootstrapResult{}, err
	}

	return OnboardingBootstrapResult{
		Tenant:         savedTenant,
		TenantID:       targetTID,
		Memberships:    savedMemberships,
		Projects:       savedProjects,
		Repositories:   savedRepos,
		WorkClasses:    savedWorkClasses,
		Quotas:         savedQuotas,
		ProviderRoutes: savedRoutes,
		Status:         status,
	}, nil
}
