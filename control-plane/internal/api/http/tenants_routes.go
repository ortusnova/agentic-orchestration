package apihttp

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

const maxTenantBodyBytes = 32 << 10 // 32 KiB

// TenantRouteDeps configures the tenant & membership management HTTP routes.
type TenantRouteDeps struct {
	SystemStore        SystemStore
	TenantService      *service.TenantService
	Observability      ports.ObservabilityProvider
	RequireMFA         bool
	PlatformAdminCheck func(p domain.Principal) bool
	Logger             *slog.Logger
}

type tenantHandler struct {
	auth *Authenticator
	svc  *service.TenantService
	log  *slog.Logger
}

// RegisterTenantRoutes mounts the tenant and membership management REST API:
//   - GET    /api/v1/tenants
//   - POST   /api/v1/tenants
//   - GET    /api/v1/tenants/{id}/memberships
//   - POST   /api/v1/tenants/{id}/memberships
//   - DELETE /api/v1/tenants/{id}/memberships
func RegisterTenantRoutes(mux *http.ServeMux, auth *Authenticator, deps TenantRouteDeps) {
	if mux == nil || auth == nil {
		return
	}
	sysStore := deps.SystemStore
	if sysStore == nil {
		sysStore = auth.cfg.systemStore
	}
	svc := deps.TenantService
	if svc == nil && sysStore != nil {
		svc = service.NewTenantService(sysStore, deps.PlatformAdminCheck)
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &tenantHandler{
		auth: auth,
		svc:  svc,
		log:  log,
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

	mux.Handle("GET /api/v1/tenants", auth.RequireAuthenticated(http.HandlerFunc(h.handleListTenants)))
	mux.Handle("POST /api/v1/tenants", protect(h.handleUpsertTenant, domain.RoleApprover, deps.RequireMFA, true, "tenant.upsert"))
	mux.Handle("GET /api/v1/tenants/{id}/memberships", protect(h.handleListMemberships, domain.RoleApprover, false, false, "tenant.membership.list"))
	mux.Handle("POST /api/v1/tenants/{id}/memberships", protect(h.handleUpsertMembership, domain.RoleApprover, deps.RequireMFA, true, "tenant.membership.upsert"))
	mux.Handle("DELETE /api/v1/tenants/{id}/memberships", protect(h.handleDeleteMembership, domain.RoleApprover, deps.RequireMFA, true, "tenant.membership.delete"))
}

// accessibleTenantsForPrincipal returns the deduplicated list of active tenants
// accessible to p via the canonical core TenantService.
func (a *Authenticator) accessibleTenantsForPrincipal(ctx context.Context, p domain.Principal) []tenantOptionDTO {
	var sys SystemStore
	if a != nil {
		sys = a.cfg.systemStore
	}
	opts := service.NewTenantService(sys, nil).AccessibleTenants(ctx, p)
	out := make([]tenantOptionDTO, 0, len(opts))
	for _, opt := range opts {
		out = append(out, tenantOptionDTO{
			ID:     opt.ID,
			Slug:   opt.Slug,
			Name:   opt.Name,
			Status: opt.Status,
		})
	}
	return out
}

func (h *tenantHandler) handleListTenants(w http.ResponseWriter, r *http.Request) {
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return
	}
	tenants := h.auth.accessibleTenantsForPrincipal(r.Context(), p)
	writeJSON(w, http.StatusOK, map[string]any{
		"tenants":       tenants,
		"active_tenant": p.TenantID,
	})
}

func (h *tenantHandler) handleUpsertTenant(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return
	}
	var req struct {
		ID     domain.TenantID     `json:"id"`
		Slug   string              `json:"slug"`
		Name   string              `json:"name"`
		Status domain.TenantStatus `json:"status"`
	}
	if err := decodeBoundedJSON(r.Body, maxTenantBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	saved, err := h.svc.UpsertTenant(r.Context(), p, service.UpsertTenantRequest{
		ID:     req.ID,
		Slug:   req.Slug,
		Name:   req.Name,
		Status: req.Status,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenant": saved})
}

func (h *tenantHandler) handleListMemberships(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return
	}
	items, err := h.svc.ListMemberships(r.Context(), p, domain.TenantID(r.PathValue("id")))
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"memberships": items})
}

func (h *tenantHandler) handleUpsertMembership(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return
	}
	var req struct {
		Issuer  string        `json:"issuer"`
		Subject string        `json:"subject"`
		Roles   []domain.Role `json:"roles"`
	}
	if err := decodeBoundedJSON(r.Body, maxTenantBodyBytes, &req, false); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	saved, err := h.svc.UpsertMembership(r.Context(), p, domain.TenantID(r.PathValue("id")), domain.TenantMembership{
		Issuer:  req.Issuer,
		Subject: req.Subject,
		Roles:   req.Roles,
	})
	if err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"membership": saved})
}

func (h *tenantHandler) handleDeleteMembership(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return
	}
	issuer := strings.TrimSpace(r.URL.Query().Get("issuer"))
	subject := strings.TrimSpace(r.URL.Query().Get("subject"))
	if issuer == "" || subject == "" {
		var req struct {
			Issuer  string `json:"issuer"`
			Subject string `json:"subject"`
		}
		if err := decodeBoundedJSON(r.Body, maxTenantBodyBytes, &req, true); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", err.Error())
			return
		}
		if issuer == "" {
			issuer = strings.TrimSpace(req.Issuer)
		}
		if subject == "" {
			subject = strings.TrimSpace(req.Subject)
		}
	}
	target := domain.TenantID(r.PathValue("id")).Normalized()
	if err := h.svc.DeleteMembership(r.Context(), p, target, issuer, subject); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":   true,
		"tenant_id": target,
		"issuer":    issuer,
		"subject":   subject,
	})
}
