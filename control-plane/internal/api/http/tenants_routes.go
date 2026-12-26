package apihttp

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

const maxTenantBodyBytes = 32 << 10 // 32 KiB

// TenantRouteDeps configures the tenant & membership management HTTP routes.
type TenantRouteDeps struct {
	SystemStore   SystemStore
	Observability ports.ObservabilityProvider
	RequireMFA    bool
	// PlatformAdminCheck optionally authorizes cross-tenant / platform-level
	// tenant lifecycle operations (creating new tenants or modifying/suspending
	// other tenants) in multi-tenant mode. Nil fails closed so tenant-scoped
	// approvers can NEVER create, overwrite, or suspend other tenants.
	PlatformAdminCheck func(p domain.Principal) bool
	Logger             *slog.Logger
}

type tenantHandler struct {
	auth               *Authenticator
	systemStore        SystemStore
	platformAdminCheck func(p domain.Principal) bool
	log                *slog.Logger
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
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &tenantHandler{
		auth:               auth,
		systemStore:        sysStore,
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

	mux.Handle("GET /api/v1/tenants", auth.RequireAuthenticated(http.HandlerFunc(h.handleListTenants)))
	mux.Handle("POST /api/v1/tenants", protect(h.handleUpsertTenant, domain.RoleApprover, deps.RequireMFA, true, "tenant.upsert"))
	mux.Handle("GET /api/v1/tenants/{id}/memberships", protect(h.handleListMemberships, domain.RoleApprover, false, false, "tenant.membership.list"))
	mux.Handle("POST /api/v1/tenants/{id}/memberships", protect(h.handleUpsertMembership, domain.RoleApprover, deps.RequireMFA, true, "tenant.membership.upsert"))
	mux.Handle("DELETE /api/v1/tenants/{id}/memberships", protect(h.handleDeleteMembership, domain.RoleApprover, deps.RequireMFA, true, "tenant.membership.delete"))
}

// accessibleTenantsForPrincipal returns the deduplicated list of active tenants
// accessible to p (from tenant_memberships when configured, plus p.TenantID).
func (a *Authenticator) accessibleTenantsForPrincipal(ctx context.Context, p domain.Principal) []tenantOptionDTO {
	seen := make(map[domain.TenantID]struct{})
	out := make([]tenantOptionDTO, 0)
	add := func(opt tenantOptionDTO) {
		tid := opt.ID.Normalized()
		if tid.IsEmpty() {
			return
		}
		if _, dup := seen[tid]; dup {
			return
		}
		seen[tid] = struct{}{}
		opt.ID = tid
		if opt.Name == "" {
			opt.Name = string(tid)
		}
		if opt.Slug == "" {
			opt.Slug = string(tid)
		}
		out = append(out, opt)
	}

	if a != nil && a.cfg.systemStore != nil {
		_ = a.cfg.systemStore.System(ctx, func(sys system.Repos) error {
			// If principal has explicit memberships, surface all active member tenants.
			if strings.TrimSpace(p.Issuer) != "" && strings.TrimSpace(p.Subject) != "" {
				memberships, err := sys.Tenants.ListMembershipsForPrincipal(ctx, p.Issuer, p.Subject)
				if err == nil {
					for _, m := range memberships {
						t, getErr := sys.Tenants.GetTenant(ctx, m.TenantID)
						if getErr != nil || t.Status != domain.TenantStatusActive {
							continue
						}
						add(tenantOptionDTO{ID: t.ID, Slug: t.Slug, Name: t.Name, Status: t.Status})
					}
				}
			}
			// Always include the principal's active bound tenant if it exists.
			if !p.TenantID.IsEmpty() {
				if t, err := sys.Tenants.GetTenant(ctx, p.TenantID); err == nil && t.Status == domain.TenantStatusActive {
					add(tenantOptionDTO{ID: t.ID, Slug: t.Slug, Name: t.Name, Status: t.Status})
				}
			}
			return nil
		})
	}
	if !p.TenantID.IsEmpty() {
		add(tenantOptionDTO{ID: p.TenantID, Slug: string(p.TenantID), Name: string(p.TenantID), Status: domain.TenantStatusActive})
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

func (h *tenantHandler) isPlatformAdmin(p domain.Principal) bool {
	return h.platformAdminCheck != nil && h.platformAdminCheck(p)
}

func (h *tenantHandler) handleUpsertTenant(w http.ResponseWriter, r *http.Request) {
	if h.systemStore == nil {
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
	tid := req.ID.Normalized()
	if err := tid.Validate(); err != nil {
		writeDomainError(w, err)
		return
	}

	platformAdmin := h.isPlatformAdmin(p)
	if !h.auth.MultiTenant() {
		singleTenant := h.auth.DefaultTenantID()
		if tid != singleTenant {
			writeError(w, http.StatusConflict, "single_tenant_mode",
				fmt.Sprintf("single-tenant mode allows only tenant %q; enable -multi-tenant to provision additional tenants", singleTenant))
			return
		}
	} else if !platformAdmin {
		if p.TenantID.Normalized() != tid {
			writeError(w, http.StatusForbidden, "tenant_forbidden", "tenant approver cannot create, modify, or suspend another tenant; platform admin is required")
			return
		}
	}

	slug := strings.TrimSpace(req.Slug)
	if slug == "" {
		slug = string(tid)
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = slug
	}
	status := req.Status
	if status == "" {
		status = domain.TenantStatusActive
	}
	var saved domain.Tenant
	if err := h.systemStore.System(r.Context(), func(sys system.Repos) error {
		if h.auth.MultiTenant() && !platformAdmin {
			existing, getErr := sys.Tenants.GetTenant(r.Context(), tid)
			if getErr != nil {
				return domain.NewError(domain.ErrCodeForbidden, "only platform admins may provision new tenants")
			}
			if req.Status != "" && req.Status != existing.Status {
				return domain.NewError(domain.ErrCodeForbidden, "only platform admins may change tenant status")
			}
			status = existing.Status
		}
		var txErr error
		saved, txErr = sys.Tenants.UpsertTenant(r.Context(), domain.Tenant{
			ID:     tid,
			Slug:   slug,
			Name:   name,
			Status: status,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenant": saved})
}

func (h *tenantHandler) requireTenantAdminScope(w http.ResponseWriter, r *http.Request) (domain.TenantID, bool) {
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authenticated principal is required")
		return "", false
	}
	target := domain.TenantID(r.PathValue("id")).Normalized()
	if err := target.Validate(); err != nil {
		writeDomainError(w, err)
		return "", false
	}
	// In single-tenant mode, enforce the single-tenant-row invariant.
	// In multi-tenant mode, a non-platform-admin approver may only manage
	// memberships of their active verified tenant (preventing cross-tenant
	// privilege escalation).
	if !h.auth.MultiTenant() {
		singleTenant := h.auth.DefaultTenantID()
		if target != singleTenant {
			writeError(w, http.StatusConflict, "single_tenant_mode",
				fmt.Sprintf("single-tenant mode allows only tenant %q; enable -multi-tenant to manage additional tenants", singleTenant))
			return "", false
		}
	} else if !h.isPlatformAdmin(p) && p.TenantID.Normalized() != target {
		writeError(w, http.StatusForbidden, "tenant_forbidden", "approver can only manage memberships for their active verified tenant")
		return "", false
	}
	return target, true
}

func (h *tenantHandler) handleListMemberships(w http.ResponseWriter, r *http.Request) {
	if h.systemStore == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	target, ok := h.requireTenantAdminScope(w, r)
	if !ok {
		return
	}
	var items []domain.TenantMembership
	if err := h.systemStore.System(r.Context(), func(sys system.Repos) error {
		var txErr error
		items, txErr = sys.Tenants.ListMembershipsForTenant(r.Context(), target)
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	if items == nil {
		items = []domain.TenantMembership{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"memberships": items})
}

func (h *tenantHandler) handleUpsertMembership(w http.ResponseWriter, r *http.Request) {
	if h.systemStore == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	target, ok := h.requireTenantAdminScope(w, r)
	if !ok {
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
	var saved domain.TenantMembership
	if err := h.systemStore.System(r.Context(), func(sys system.Repos) error {
		var txErr error
		saved, txErr = sys.Tenants.UpsertMembership(r.Context(), domain.TenantMembership{
			Issuer:   strings.TrimSpace(req.Issuer),
			Subject:  strings.TrimSpace(req.Subject),
			TenantID: target,
			Roles:    req.Roles,
		})
		return txErr
	}); err != nil {
		writeDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"membership": saved})
}

func (h *tenantHandler) handleDeleteMembership(w http.ResponseWriter, r *http.Request) {
	if h.systemStore == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "tenant store not configured")
		return
	}
	target, ok := h.requireTenantAdminScope(w, r)
	if !ok {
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
	if issuer == "" || subject == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "issuer and subject are required")
		return
	}
	if err := h.systemStore.System(r.Context(), func(sys system.Repos) error {
		return sys.Tenants.DeleteMembership(r.Context(), issuer, subject, target)
	}); err != nil {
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
