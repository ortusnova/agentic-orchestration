package apihttp

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const maxCatalogBodyBytes = 128 << 10 // 128 KiB

// CatalogRouteDeps configures the catalog, WorkstreamFlow, and metering REST routes.
type CatalogRouteDeps struct {
	Store            store.TenantTxRunner
	CatalogService   *service.CatalogService
	WorkClassCatalog *workclass.Catalog
	Observability    ports.ObservabilityProvider
	RequireMFA       bool
	Logger           *slog.Logger
}

type catalogHandler struct {
	svc *service.CatalogService
	log *slog.Logger
}

// RegisterCatalogRoutes mounts the tenant-isolated WorkstreamFlow, catalog
// (projects, repositories, workclasses, provider-routes), and metering
// (usage, quotas) REST endpoints as thin HTTP controllers over CatalogService.
func RegisterCatalogRoutes(mux *http.ServeMux, auth *Authenticator, deps CatalogRouteDeps) {
	if mux == nil || auth == nil {
		return
	}
	svc := deps.CatalogService
	if svc == nil && deps.Store != nil {
		svc = service.NewCatalogService(deps.Store, deps.WorkClassCatalog)
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &catalogHandler{
		svc: svc,
		log: log,
	}

	tr := NewTypedRouter(mux, auth)
	obs := deps.Observability

	// WorkstreamFlow routes: operator read, planner write.
	tr.HandleTenantFunc("GET /api/v1/flows", RouteSecurity{Role: domain.RoleOperator, AuditAction: "flow.list", Observability: obs}, h.handleListFlows)
	tr.HandleTenantFunc("POST /api/v1/flows", RouteSecurity{Role: domain.RolePlanner, AuditAction: "flow.create", Observability: obs}, h.handleCreateFlow)
	tr.HandleTenantFunc("GET /api/v1/flows/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "flow.get", Observability: obs}, h.handleGetFlow)
	tr.HandleTenantFunc("PUT /api/v1/flows/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "flow.update", Observability: obs}, h.handleUpdateFlow)
	tr.HandleTenantFunc("DELETE /api/v1/flows/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "flow.delete", Observability: obs}, h.handleDeleteFlow)

	// Catalog project routes: operator read, planner write.
	tr.HandleTenantFunc("GET /api/v1/catalog/projects", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.project.list", Observability: obs}, h.handleListProjects)
	tr.HandleTenantFunc("POST /api/v1/catalog/projects", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.project.create", Observability: obs}, h.handleCreateProject)
	tr.HandleTenantFunc("GET /api/v1/catalog/projects/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.project.get", Observability: obs}, h.handleGetProject)
	tr.HandleTenantFunc("PUT /api/v1/catalog/projects/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.project.update", Observability: obs}, h.handleUpdateProject)
	tr.HandleTenantFunc("DELETE /api/v1/catalog/projects/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.project.delete", Observability: obs}, h.handleDeleteProject)

	// Catalog repository routes: operator read, planner write.
	tr.HandleTenantFunc("GET /api/v1/catalog/repositories", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.repository.list", Observability: obs}, h.handleListRepositories)
	tr.HandleTenantFunc("POST /api/v1/catalog/repositories", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.repository.create", Observability: obs}, h.handleCreateRepository)
	tr.HandleTenantFunc("GET /api/v1/catalog/repositories/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.repository.get", Observability: obs}, h.handleGetRepository)
	tr.HandleTenantFunc("PUT /api/v1/catalog/repositories/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.repository.update", Observability: obs}, h.handleUpdateRepository)
	tr.HandleTenantFunc("DELETE /api/v1/catalog/repositories/{id}", RouteSecurity{Role: domain.RolePlanner, AuditAction: "catalog.repository.delete", Observability: obs}, h.handleDeleteRepository)

	// Catalog workclass routes: operator read, approver write.
	tr.HandleTenantFunc("GET /api/v1/catalog/workclasses", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.workclass.list", Observability: obs}, h.handleListWorkClasses)
	tr.HandleTenantFunc("POST /api/v1/catalog/workclasses", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "catalog.workclass.create", Observability: obs}, h.handleCreateWorkClass)
	tr.HandleTenantFunc("GET /api/v1/catalog/workclasses/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.workclass.get", Observability: obs}, h.handleGetWorkClass)
	tr.HandleTenantFunc("PUT /api/v1/catalog/workclasses/{id}", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "catalog.workclass.update", Observability: obs}, h.handleUpdateWorkClass)
	tr.HandleTenantFunc("DELETE /api/v1/catalog/workclasses/{id}", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "catalog.workclass.delete", Observability: obs}, h.handleDeleteWorkClass)

	// Catalog provider-route routes: operator read, approver write.
	tr.HandleTenantFunc("GET /api/v1/catalog/provider-routes", RouteSecurity{Role: domain.RoleOperator, AuditAction: "catalog.provider_route.list", Observability: obs}, h.handleListProviderRoutes)
	tr.HandleTenantFunc("POST /api/v1/catalog/provider-routes", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "catalog.provider_route.create", Observability: obs}, h.handleCreateProviderRoute)
	tr.HandleTenantFunc("DELETE /api/v1/catalog/provider-routes/{id}", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "catalog.provider_route.delete", Observability: obs}, h.handleDeleteProviderRoute)

	// Metering usage & quota routes: operator read, approver write.
	tr.HandleTenantFunc("GET /api/v1/metering/usage", RouteSecurity{Role: domain.RoleOperator, AuditAction: "metering.usage.list", Observability: obs}, h.handleListUsage)
	tr.HandleTenantFunc("POST /api/v1/metering/usage", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "metering.usage.record", Observability: obs}, h.handleRecordUsage)
	tr.HandleTenantFunc("GET /api/v1/metering/quotas", RouteSecurity{Role: domain.RoleOperator, AuditAction: "metering.quota.list", Observability: obs}, h.handleListQuotas)
	tr.HandleTenantFunc("PUT /api/v1/metering/quotas", RouteSecurity{Role: domain.RoleApprover, RequireMFA: deps.RequireMFA, AuditAction: "metering.quota.upsert", Observability: obs}, h.handleUpsertQuota)
}

func (h *catalogHandler) ensureService(w http.ResponseWriter) bool {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "catalog store not configured")
		return false
	}
	return true
}

type flowPayload struct {
	ID               string            `json:"id"`
	Slug             string            `json:"slug"`
	Name             string            `json:"name"`
	Description      string            `json:"description"`
	WorkClass        string            `json:"workclass"`
	Steps            []domain.FlowStep `json:"steps"`
	Gates            []domain.FlowGate `json:"gates"`
	DefaultBudgetUSD float64           `json:"default_budget_usd"`
	Enabled          *bool             `json:"enabled"`
	Metadata         map[string]any    `json:"metadata"`
}

func (p flowPayload) toDomain(defaultEnabled bool) domain.WorkstreamFlow {
	enabled := defaultEnabled
	if p.Enabled != nil {
		enabled = *p.Enabled
	}
	return domain.WorkstreamFlow{
		ID:               domain.FlowID(p.ID).Normalized(),
		Slug:             strings.TrimSpace(p.Slug),
		Name:             strings.TrimSpace(p.Name),
		Description:      strings.TrimSpace(p.Description),
		WorkClass:        strings.TrimSpace(p.WorkClass),
		Steps:            p.Steps,
		Gates:            p.Gates,
		DefaultBudgetUSD: p.DefaultBudgetUSD,
		Enabled:          enabled,
		Metadata:         p.Metadata,
	}
}

func (h *catalogHandler) handleListFlows(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	flows, err := h.svc.ListFlows(r.Context(), tid, store.WorkstreamFlowFilter{
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		WorkClass:   strings.TrimSpace(q.Get("workclass")),
		Limit:       parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flows": flows})
}

func (h *catalogHandler) handleCreateFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req flowPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	created, err := h.svc.CreateFlow(r.Context(), tid, req.toDomain(true))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"flow": created})
}

func (h *catalogHandler) handleGetFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	flow, err := h.svc.GetFlow(r.Context(), tid, r.PathValue("id"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": flow})
}

func (h *catalogHandler) handleUpdateFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req flowPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	flow := req.toDomain(true)
	flow.ID = domain.FlowID(r.PathValue("id")).Normalized()
	updated, err := h.svc.UpdateFlow(r.Context(), tid, flow)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": updated})
}

func (h *catalogHandler) handleDeleteFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := h.svc.DeleteFlow(r.Context(), tid, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "not_found", "workstream flow not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

type projectPayload struct {
	ID            string         `json:"id"`
	Slug          string         `json:"slug"`
	Name          string         `json:"name"`
	Description   string         `json:"description"`
	DefaultBranch string         `json:"default_branch"`
	SpecStorePath string         `json:"spec_store_path"`
	Metadata      map[string]any `json:"metadata"`
}

func (h *catalogHandler) handleListProjects(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	projects, err := h.svc.ListProjects(r.Context(), tid, store.ProjectFilter{
		Limit: parseQueryLimit(r.URL.Query().Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"projects": projects})
}

func (h *catalogHandler) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req projectPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	created, err := h.svc.CreateProject(r.Context(), tid, domain.ProjectRecord{
		ID:            domain.ProjectID(req.ID).Normalized(),
		Slug:          strings.TrimSpace(req.Slug),
		Name:          strings.TrimSpace(req.Name),
		Description:   strings.TrimSpace(req.Description),
		DefaultBranch: strings.TrimSpace(req.DefaultBranch),
		SpecStorePath: strings.TrimSpace(req.SpecStorePath),
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"project": created})
}

func (h *catalogHandler) handleGetProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	proj, err := h.svc.GetProject(r.Context(), tid, r.PathValue("id"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": proj})
}

func (h *catalogHandler) handleUpdateProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req projectPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	updated, err := h.svc.UpdateProject(r.Context(), tid, domain.ProjectRecord{
		ID:            domain.ProjectID(r.PathValue("id")).Normalized(),
		Slug:          strings.TrimSpace(req.Slug),
		Name:          strings.TrimSpace(req.Name),
		Description:   strings.TrimSpace(req.Description),
		DefaultBranch: strings.TrimSpace(req.DefaultBranch),
		SpecStorePath: strings.TrimSpace(req.SpecStorePath),
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": updated})
}

func (h *catalogHandler) handleDeleteProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := h.svc.DeleteProject(r.Context(), tid, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "not_found", "project not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

type repositoryPayload struct {
	ID            string           `json:"id"`
	ProjectID     string           `json:"project_id"`
	ForgeKind     domain.ForgeKind `json:"forge_kind"`
	Slug          string           `json:"slug"`
	DefaultBranch string           `json:"default_branch"`
	Metadata      map[string]any   `json:"metadata"`
}

func (h *catalogHandler) handleListRepositories(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	repos, err := h.svc.ListRepositories(r.Context(), tid, store.RepositoryFilter{
		ProjectID: strings.TrimSpace(q.Get("project_id")),
		ForgeKind: domain.ForgeKind(strings.ToLower(strings.TrimSpace(q.Get("forge_kind")))),
		Limit:     parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repositories": repos})
}

func (h *catalogHandler) handleCreateRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req repositoryPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	created, err := h.svc.CreateRepository(r.Context(), tid, domain.RepositoryRecord{
		ID:            domain.RepositoryID(req.ID).Normalized(),
		ProjectID:     domain.ProjectID(req.ProjectID).Normalized(),
		ForgeKind:     req.ForgeKind,
		Slug:          strings.TrimSpace(req.Slug),
		DefaultBranch: strings.TrimSpace(req.DefaultBranch),
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"repository": created})
}

func (h *catalogHandler) handleGetRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	rec, err := h.svc.GetRepository(r.Context(), tid, r.PathValue("id"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repository": rec})
}

func (h *catalogHandler) handleUpdateRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req repositoryPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	updated, err := h.svc.UpdateRepository(r.Context(), tid, domain.RepositoryRecord{
		ID:            domain.RepositoryID(r.PathValue("id")).Normalized(),
		ProjectID:     domain.ProjectID(req.ProjectID).Normalized(),
		ForgeKind:     req.ForgeKind,
		Slug:          strings.TrimSpace(req.Slug),
		DefaultBranch: strings.TrimSpace(req.DefaultBranch),
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repository": updated})
}

func (h *catalogHandler) handleDeleteRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := h.svc.DeleteRepository(r.Context(), tid, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "not_found", "repository not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

type workClassPayload struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	ConfigJSON  string `json:"config_json"`
	Enabled     *bool  `json:"enabled"`
}

func (h *catalogHandler) handleListWorkClasses(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	items, err := h.svc.ListWorkClasses(r.Context(), tid, store.WorkClassFilter{
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		Limit:       parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclasses": items})
}

func (h *catalogHandler) handleCreateWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req workClassPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	created, err := h.svc.CreateWorkClass(r.Context(), tid, domain.WorkClassRecord{
		ID:          strings.TrimSpace(req.ID),
		Name:        strings.TrimSpace(req.Name),
		Description: strings.TrimSpace(req.Description),
		ConfigJSON:  strings.TrimSpace(req.ConfigJSON),
		Enabled:     enabled,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"workclass": created})
}

func (h *catalogHandler) handleGetWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	rec, err := h.svc.GetWorkClass(r.Context(), tid, r.PathValue("id"))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclass": rec})
}

func (h *catalogHandler) handleUpdateWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req workClassPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	updated, err := h.svc.UpdateWorkClass(r.Context(), tid, domain.WorkClassRecord{
		ID:          strings.TrimSpace(r.PathValue("id")),
		Name:        strings.TrimSpace(req.Name),
		Description: strings.TrimSpace(req.Description),
		ConfigJSON:  strings.TrimSpace(req.ConfigJSON),
		Enabled:     enabled,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclass": updated})
}

func (h *catalogHandler) handleDeleteWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := h.svc.DeleteWorkClass(r.Context(), tid, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "not_found", "workclass not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

type providerRoutePayload struct {
	ID            string         `json:"id"`
	Alias         string         `json:"alias"`
	Provider      string         `json:"provider"`
	Model         string         `json:"model"`
	BillingMode   string         `json:"billing_mode"`
	Priority      int            `json:"priority"`
	Enabled       *bool          `json:"enabled"`
	FallbackAlias string         `json:"fallback_alias"`
	Metadata      map[string]any `json:"metadata"`
}

func (h *catalogHandler) handleListProviderRoutes(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	routes, err := h.svc.ListProviderRoutes(r.Context(), tid, store.ProviderRouteFilter{
		Alias:       strings.TrimSpace(q.Get("alias")),
		Provider:    strings.TrimSpace(q.Get("provider")),
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		Limit:       parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"provider_routes": routes})
}

func (h *catalogHandler) handleCreateProviderRoute(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req providerRoutePayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	created, err := h.svc.CreateProviderRoute(r.Context(), tid, domain.ProviderRoute{
		ID:            domain.RouteID(req.ID).Normalized(),
		Alias:         strings.TrimSpace(req.Alias),
		Provider:      strings.TrimSpace(req.Provider),
		Model:         strings.TrimSpace(req.Model),
		BillingMode:   strings.TrimSpace(req.BillingMode),
		Priority:      req.Priority,
		Enabled:       enabled,
		FallbackAlias: strings.TrimSpace(req.FallbackAlias),
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"provider_route": created})
}

func (h *catalogHandler) handleDeleteProviderRoute(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	deleted, err := h.svc.DeleteProviderRoute(r.Context(), tid, id)
	if err != nil {
		writeDomainError(w, err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "not_found", "provider route not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

type usagePayload struct {
	ID           string         `json:"id"`
	WorkstreamID string         `json:"workstream_id"`
	SessionID    string         `json:"session_id"`
	Provider     string         `json:"provider"`
	Model        string         `json:"model"`
	BillingMode  string         `json:"billing_mode"`
	InputTokens  int64          `json:"input_tokens"`
	OutputTokens int64          `json:"output_tokens"`
	CachedTokens int64          `json:"cached_tokens"`
	CostUSD      float64        `json:"cost_usd"`
	RecordedAt   time.Time      `json:"recorded_at"`
	Metadata     map[string]any `json:"metadata"`
}

func (h *catalogHandler) handleListUsage(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	records, agg, err := h.svc.ListUsage(r.Context(), tid, store.UsageFilter{
		WorkstreamID: strings.TrimSpace(q.Get("workstream_id")),
		SessionID:    strings.TrimSpace(q.Get("session_id")),
		Provider:     strings.TrimSpace(q.Get("provider")),
		Model:        strings.TrimSpace(q.Get("model")),
		BillingMode:  strings.TrimSpace(q.Get("billing_mode")),
		Limit:        parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"records":   records,
		"aggregate": agg,
	})
}

func (h *catalogHandler) handleRecordUsage(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req usagePayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	created, err := h.svc.RecordUsage(r.Context(), tid, domain.UsageRecord{
		ID:           strings.TrimSpace(req.ID),
		WorkstreamID: domain.WorkstreamID(req.WorkstreamID).Normalized(),
		SessionID:    domain.SessionID(req.SessionID).Normalized(),
		Provider:     strings.TrimSpace(req.Provider),
		Model:        strings.TrimSpace(req.Model),
		BillingMode:  strings.TrimSpace(req.BillingMode),
		InputTokens:  req.InputTokens,
		OutputTokens: req.OutputTokens,
		CachedTokens: req.CachedTokens,
		CostUSD:      req.CostUSD,
		RecordedAt:   req.RecordedAt,
		Metadata:     req.Metadata,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"record": created})
}

type quotaWindowPayload struct {
	ID          string    `json:"id"`
	Scope       string    `json:"scope"`
	ScopeID     string    `json:"scope_id"`
	Period      string    `json:"period"`
	LimitUSD    float64   `json:"limit_usd"`
	SpentUSD    float64   `json:"spent_usd"`
	LimitTokens int64     `json:"limit_tokens"`
	SpentTokens int64     `json:"spent_tokens"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
}

func (h *catalogHandler) handleListQuotas(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	quotas, err := h.svc.ListQuotas(r.Context(), tid, store.QuotaWindowFilter{
		Scope:   strings.TrimSpace(q.Get("scope")),
		ScopeID: strings.TrimSpace(q.Get("scope_id")),
		Period:  strings.TrimSpace(q.Get("period")),
		Limit:   parseQueryLimit(q.Get("limit")),
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"quotas": quotas})
}

func (h *catalogHandler) handleUpsertQuota(w http.ResponseWriter, r *http.Request) {
	if !h.ensureService(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req quotaWindowPayload
	if !decodeRequestJSON(w, r, maxCatalogBodyBytes, &req, false) {
		return
	}
	saved, err := h.svc.UpsertQuota(r.Context(), tid, domain.QuotaWindow{
		ID:          strings.TrimSpace(req.ID),
		Scope:       strings.TrimSpace(req.Scope),
		ScopeID:     strings.TrimSpace(req.ScopeID),
		Period:      strings.TrimSpace(req.Period),
		LimitUSD:    req.LimitUSD,
		SpentUSD:    req.SpentUSD,
		LimitTokens: req.LimitTokens,
		SpentTokens: req.SpentTokens,
		WindowStart: req.WindowStart,
		WindowEnd:   req.WindowEnd,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"quota": saved})
}

func parseQueryLimit(raw string) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}
