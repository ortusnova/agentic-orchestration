package apihttp

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const maxCatalogBodyBytes = 128 << 10 // 128 KiB

// CatalogRouteDeps configures the catalog, WorkstreamFlow, and metering REST routes.
type CatalogRouteDeps struct {
	Store            store.TenantTxRunner
	WorkClassCatalog *workclass.Catalog
	Observability    ports.ObservabilityProvider
	RequireMFA       bool
	Logger           *slog.Logger
}

type catalogHandler struct {
	store            store.TenantTxRunner
	workClassCatalog *workclass.Catalog
	log              *slog.Logger
}

// RegisterCatalogRoutes mounts the tenant-isolated WorkstreamFlow, catalog
// (projects, repositories, workclasses), and metering (usage, quotas) REST
// endpoints on mux using the composable auth.Protect middleware pipeline.
func RegisterCatalogRoutes(mux *http.ServeMux, auth *Authenticator, deps CatalogRouteDeps) {
	if mux == nil || auth == nil {
		return
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &catalogHandler{
		store:            deps.Store,
		workClassCatalog: deps.WorkClassCatalog,
		log:              log,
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

	// WorkstreamFlow routes: operator read, planner write.
	mux.Handle("GET /api/v1/flows", protect(h.handleListFlows, domain.RoleOperator, false, false, "flow.list"))
	mux.Handle("POST /api/v1/flows", protect(h.handleCreateFlow, domain.RolePlanner, false, true, "flow.create"))
	mux.Handle("GET /api/v1/flows/{id}", protect(h.handleGetFlow, domain.RoleOperator, false, false, "flow.get"))
	mux.Handle("PUT /api/v1/flows/{id}", protect(h.handleUpdateFlow, domain.RolePlanner, false, true, "flow.update"))
	mux.Handle("DELETE /api/v1/flows/{id}", protect(h.handleDeleteFlow, domain.RolePlanner, false, true, "flow.delete"))

	// Catalog project routes: operator read, planner write.
	mux.Handle("GET /api/v1/catalog/projects", protect(h.handleListProjects, domain.RoleOperator, false, false, "catalog.project.list"))
	mux.Handle("POST /api/v1/catalog/projects", protect(h.handleCreateProject, domain.RolePlanner, false, true, "catalog.project.create"))
	mux.Handle("GET /api/v1/catalog/projects/{id}", protect(h.handleGetProject, domain.RoleOperator, false, false, "catalog.project.get"))
	mux.Handle("PUT /api/v1/catalog/projects/{id}", protect(h.handleUpdateProject, domain.RolePlanner, false, true, "catalog.project.update"))
	mux.Handle("DELETE /api/v1/catalog/projects/{id}", protect(h.handleDeleteProject, domain.RolePlanner, false, true, "catalog.project.delete"))

	// Catalog repository routes: operator read, planner write.
	mux.Handle("GET /api/v1/catalog/repositories", protect(h.handleListRepositories, domain.RoleOperator, false, false, "catalog.repository.list"))
	mux.Handle("POST /api/v1/catalog/repositories", protect(h.handleCreateRepository, domain.RolePlanner, false, true, "catalog.repository.create"))
	mux.Handle("GET /api/v1/catalog/repositories/{id}", protect(h.handleGetRepository, domain.RoleOperator, false, false, "catalog.repository.get"))
	mux.Handle("PUT /api/v1/catalog/repositories/{id}", protect(h.handleUpdateRepository, domain.RolePlanner, false, true, "catalog.repository.update"))
	mux.Handle("DELETE /api/v1/catalog/repositories/{id}", protect(h.handleDeleteRepository, domain.RolePlanner, false, true, "catalog.repository.delete"))

	// Catalog workclass routes: operator read, approver write.
	mux.Handle("GET /api/v1/catalog/workclasses", protect(h.handleListWorkClasses, domain.RoleOperator, false, false, "catalog.workclass.list"))
	mux.Handle("POST /api/v1/catalog/workclasses", protect(h.handleCreateWorkClass, domain.RoleApprover, deps.RequireMFA, true, "catalog.workclass.create"))
	mux.Handle("GET /api/v1/catalog/workclasses/{id}", protect(h.handleGetWorkClass, domain.RoleOperator, false, false, "catalog.workclass.get"))
	mux.Handle("PUT /api/v1/catalog/workclasses/{id}", protect(h.handleUpdateWorkClass, domain.RoleApprover, deps.RequireMFA, true, "catalog.workclass.update"))
	mux.Handle("DELETE /api/v1/catalog/workclasses/{id}", protect(h.handleDeleteWorkClass, domain.RoleApprover, deps.RequireMFA, true, "catalog.workclass.delete"))

	// Catalog provider-route routes: operator read, approver write.
	mux.Handle("GET /api/v1/catalog/provider-routes", protect(h.handleListProviderRoutes, domain.RoleOperator, false, false, "catalog.provider_route.list"))
	mux.Handle("POST /api/v1/catalog/provider-routes", protect(h.handleCreateProviderRoute, domain.RoleApprover, deps.RequireMFA, true, "catalog.provider_route.create"))
	mux.Handle("DELETE /api/v1/catalog/provider-routes/{id}", protect(h.handleDeleteProviderRoute, domain.RoleApprover, deps.RequireMFA, true, "catalog.provider_route.delete"))

	// Metering usage & quota routes: operator read, approver write.
	mux.Handle("GET /api/v1/metering/usage", protect(h.handleListUsage, domain.RoleOperator, false, false, "metering.usage.list"))
	mux.Handle("POST /api/v1/metering/usage", protect(h.handleRecordUsage, domain.RoleApprover, deps.RequireMFA, true, "metering.usage.record"))
	mux.Handle("GET /api/v1/metering/quotas", protect(h.handleListQuotas, domain.RoleOperator, false, false, "metering.quota.list"))
	mux.Handle("PUT /api/v1/metering/quotas", protect(h.handleUpsertQuota, domain.RoleApprover, deps.RequireMFA, true, "metering.quota.upsert"))
}

func (h *catalogHandler) ensureStore(w http.ResponseWriter) bool {
	if h.store == nil {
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
		ID:               strings.TrimSpace(p.ID),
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.WorkstreamFlowFilter{
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		WorkClass:   strings.TrimSpace(q.Get("workclass")),
		Limit:       parseQueryLimit(q.Get("limit")),
	}
	var flows []domain.WorkstreamFlow
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		flows, txErr = repos.Catalog.ListFlows(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flows": flows})
}

func (h *catalogHandler) handleCreateFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req flowPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var created domain.WorkstreamFlow
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Catalog.CreateFlow(r.Context(), req.toDomain(true))
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"flow": created})
}

func (h *catalogHandler) handleGetFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "flow id is required")
		return
	}
	var flow domain.WorkstreamFlow
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		flow, txErr = repos.Catalog.GetFlow(r.Context(), id)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": flow})
}

func (h *catalogHandler) handleUpdateFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "flow id is required")
		return
	}
	var req flowPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	flow := req.toDomain(true)
	flow.ID = id
	var updated domain.WorkstreamFlow
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Catalog.UpdateFlow(r.Context(), flow)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": updated})
}

func (h *catalogHandler) handleDeleteFlow(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "flow id is required")
		return
	}
	var deleted bool
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		deleted, txErr = repos.Catalog.DeleteFlow(r.Context(), id)
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	filter := store.ProjectFilter{
		Limit: parseQueryLimit(r.URL.Query().Get("limit")),
	}
	var projects []domain.ProjectRecord
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		projects, txErr = repos.Catalog.ListProjects(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"projects": projects})
}

func (h *catalogHandler) handleCreateProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req projectPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var created domain.ProjectRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Catalog.CreateProject(r.Context(), domain.ProjectRecord{
			ID:            strings.TrimSpace(req.ID),
			Slug:          strings.TrimSpace(req.Slug),
			Name:          strings.TrimSpace(req.Name),
			Description:   strings.TrimSpace(req.Description),
			DefaultBranch: strings.TrimSpace(req.DefaultBranch),
			SpecStorePath: strings.TrimSpace(req.SpecStorePath),
			Metadata:      req.Metadata,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"project": created})
}

func (h *catalogHandler) handleGetProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "project id is required")
		return
	}
	var proj domain.ProjectRecord
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		proj, txErr = repos.Catalog.GetProject(r.Context(), id)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": proj})
}

func (h *catalogHandler) handleUpdateProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "project id is required")
		return
	}
	var req projectPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var updated domain.ProjectRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Catalog.UpdateProject(r.Context(), domain.ProjectRecord{
			ID:            id,
			Slug:          strings.TrimSpace(req.Slug),
			Name:          strings.TrimSpace(req.Name),
			Description:   strings.TrimSpace(req.Description),
			DefaultBranch: strings.TrimSpace(req.DefaultBranch),
			SpecStorePath: strings.TrimSpace(req.SpecStorePath),
			Metadata:      req.Metadata,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": updated})
}

func (h *catalogHandler) handleDeleteProject(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "project id is required")
		return
	}
	var deleted bool
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		deleted, txErr = repos.Catalog.DeleteProject(r.Context(), id)
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.RepositoryFilter{
		ProjectID: strings.TrimSpace(q.Get("project_id")),
		ForgeKind: domain.ForgeKind(strings.ToLower(strings.TrimSpace(q.Get("forge_kind")))),
		Limit:     parseQueryLimit(q.Get("limit")),
	}
	var repos []domain.RepositoryRecord
	if err := h.store.Read(r.Context(), tid, func(txRepos store.Repos) error {
		var txErr error
		repos, txErr = txRepos.Catalog.ListRepositories(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repositories": repos})
}

func (h *catalogHandler) handleCreateRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req repositoryPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var created domain.RepositoryRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Catalog.CreateRepository(r.Context(), domain.RepositoryRecord{
			ID:            strings.TrimSpace(req.ID),
			ProjectID:     strings.TrimSpace(req.ProjectID),
			ForgeKind:     req.ForgeKind,
			Slug:          strings.TrimSpace(req.Slug),
			DefaultBranch: strings.TrimSpace(req.DefaultBranch),
			Metadata:      req.Metadata,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"repository": created})
}

func (h *catalogHandler) handleGetRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "repository id is required")
		return
	}
	var rec domain.RepositoryRecord
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		rec, txErr = repos.Catalog.GetRepository(r.Context(), id)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repository": rec})
}

func (h *catalogHandler) handleUpdateRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "repository id is required")
		return
	}
	var req repositoryPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var updated domain.RepositoryRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Catalog.UpdateRepository(r.Context(), domain.RepositoryRecord{
			ID:            id,
			ProjectID:     strings.TrimSpace(req.ProjectID),
			ForgeKind:     req.ForgeKind,
			Slug:          strings.TrimSpace(req.Slug),
			DefaultBranch: strings.TrimSpace(req.DefaultBranch),
			Metadata:      req.Metadata,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"repository": updated})
}

func (h *catalogHandler) handleDeleteRepository(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "repository id is required")
		return
	}
	var deleted bool
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		deleted, txErr = repos.Catalog.DeleteRepository(r.Context(), id)
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.WorkClassFilter{
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		Limit:       parseQueryLimit(q.Get("limit")),
	}
	var items []domain.WorkClassRecord
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		items, txErr = repos.Catalog.ListWorkClasses(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclasses": items})
}

func (h *catalogHandler) handleCreateWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req workClassPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := ValidateWorkClassRecordPolicy(h.workClassCatalog, req.Name, req.ConfigJSON); err != nil {
		writeDomainError(w, err)
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	var created domain.WorkClassRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Catalog.CreateWorkClass(r.Context(), domain.WorkClassRecord{
			ID:          strings.TrimSpace(req.ID),
			Name:        strings.TrimSpace(req.Name),
			Description: strings.TrimSpace(req.Description),
			ConfigJSON:  strings.TrimSpace(req.ConfigJSON),
			Enabled:     enabled,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"workclass": created})
}

func (h *catalogHandler) handleGetWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "workclass id is required")
		return
	}
	var rec domain.WorkClassRecord
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		rec, txErr = repos.Catalog.GetWorkClass(r.Context(), id)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclass": rec})
}

func (h *catalogHandler) handleUpdateWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "workclass id is required")
		return
	}
	var req workClassPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := ValidateWorkClassRecordPolicy(h.workClassCatalog, req.Name, req.ConfigJSON); err != nil {
		writeDomainError(w, err)
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	var updated domain.WorkClassRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Catalog.UpdateWorkClass(r.Context(), domain.WorkClassRecord{
			ID:          id,
			Name:        strings.TrimSpace(req.Name),
			Description: strings.TrimSpace(req.Description),
			ConfigJSON:  strings.TrimSpace(req.ConfigJSON),
			Enabled:     enabled,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workclass": updated})
}

func (h *catalogHandler) handleDeleteWorkClass(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "workclass id is required")
		return
	}
	var deleted bool
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		deleted, txErr = repos.Catalog.DeleteWorkClass(r.Context(), id)
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.ProviderRouteFilter{
		Alias:       strings.TrimSpace(q.Get("alias")),
		Provider:    strings.TrimSpace(q.Get("provider")),
		EnabledOnly: strings.EqualFold(strings.TrimSpace(q.Get("enabled")), "true"),
		Limit:       parseQueryLimit(q.Get("limit")),
	}
	var routes []domain.ProviderRoute
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		routes, txErr = repos.Catalog.ListProviderRoutes(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"provider_routes": routes})
}

func (h *catalogHandler) handleCreateProviderRoute(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req providerRoutePayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	var created domain.ProviderRoute
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Catalog.CreateProviderRoute(r.Context(), domain.ProviderRoute{
			ID:            strings.TrimSpace(req.ID),
			Alias:         strings.TrimSpace(req.Alias),
			Provider:      strings.TrimSpace(req.Provider),
			Model:         strings.TrimSpace(req.Model),
			BillingMode:   strings.TrimSpace(req.BillingMode),
			Priority:      req.Priority,
			Enabled:       enabled,
			FallbackAlias: strings.TrimSpace(req.FallbackAlias),
			Metadata:      req.Metadata,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"provider_route": created})
}

func (h *catalogHandler) handleDeleteProviderRoute(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "provider route id is required")
		return
	}
	var deleted bool
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		deleted, txErr = repos.Catalog.DeleteProviderRoute(r.Context(), id)
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.UsageFilter{
		WorkstreamID: strings.TrimSpace(q.Get("workstream_id")),
		SessionID:    strings.TrimSpace(q.Get("session_id")),
		Provider:     strings.TrimSpace(q.Get("provider")),
		Model:        strings.TrimSpace(q.Get("model")),
		BillingMode:  strings.TrimSpace(q.Get("billing_mode")),
		Limit:        parseQueryLimit(q.Get("limit")),
	}
	var (
		records []domain.UsageRecord
		agg     store.UsageAggregate
	)
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		records, txErr = repos.Metering.ListUsage(r.Context(), filter)
		if txErr != nil {
			return txErr
		}
		agg, txErr = repos.Metering.AggregateUsage(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"records":   records,
		"aggregate": agg,
	})
}

func (h *catalogHandler) handleRecordUsage(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req usagePayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var created domain.UsageRecord
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		created, txErr = repos.Metering.RecordUsage(r.Context(), domain.UsageRecord{
			ID:           strings.TrimSpace(req.ID),
			WorkstreamID: strings.TrimSpace(req.WorkstreamID),
			SessionID:    strings.TrimSpace(req.SessionID),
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
		return txErr
	}); err != nil {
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
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := store.QuotaWindowFilter{
		Scope:   strings.TrimSpace(q.Get("scope")),
		ScopeID: strings.TrimSpace(q.Get("scope_id")),
		Period:  strings.TrimSpace(q.Get("period")),
		Limit:   parseQueryLimit(q.Get("limit")),
	}
	var quotas []domain.QuotaWindow
	if err := h.store.Read(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		quotas, txErr = repos.Metering.ListQuotaWindows(r.Context(), filter)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"quotas": quotas})
}

func (h *catalogHandler) handleUpsertQuota(w http.ResponseWriter, r *http.Request) {
	if !h.ensureStore(w) {
		return
	}
	_, tid, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var req quotaWindowPayload
	if err := decodeBoundedJSON(r.Body, maxCatalogBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	var saved domain.QuotaWindow
	if err := h.store.WithTx(r.Context(), tid, func(repos store.Repos) error {
		var txErr error
		saved, txErr = repos.Metering.UpsertQuotaWindow(r.Context(), domain.QuotaWindow{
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
		return txErr
	}); err != nil {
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
