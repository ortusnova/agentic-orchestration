package apihttp

import (
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// RouteSecurity declares the mandatory authentication, tenant-context, RBAC,
// MFA, CSRF/Origin, and observability policy for a tenant-scoped HTTP route
// registered through TypedRouter.HandleTenant / HandleTenantFunc.
//
// Fail-closed defaults:
//   - Authentication (RequireAuthenticated) is always enforced.
//   - Tenant context (RequireTenantContext) is enforced unless SkipTenantContext
//     is explicitly set for cross-tenant/bootstrap routes (e.g. GET /api/me,
//     GET /api/v1/tenants).
//   - CSRF/Origin verification (RequireCSRF) is automatically enforced on all
//     mutating methods (POST, PUT, PATCH, DELETE) unless CSRFExempt is set with
//     a non-empty CSRFExemptReason.
//   - Non-mutating methods that require Origin checks (e.g. WebSocket upgrades)
//     enable them via RequireOrigin: true.
type RouteSecurity struct {
	// Role restricts access to callers holding the required RBAC role.
	// Empty requires any authenticated principal.
	Role domain.Role
	// RequireMFA enforces RFC 8176 MFA/WebAuthn AMR step-up (requires RoleApprover).
	RequireMFA bool
	// RequireOrigin enforces Origin/CSRF validation even on non-mutating
	// methods such as GET WebSocket upgrades (e.g. GET /api/v1/acp).
	RequireOrigin bool
	// CSRFExempt disables automatic mux-level CSRF/Origin enforcement on
	// mutating methods ONLY for non-cookie routes. Requires a non-empty
	// CSRFExemptReason or registration panics fail-closed.
	CSRFExempt bool
	// CSRFExemptReason documents why a mutating route is exempt from mux-level
	// CSRF checks (mandatory whenever CSRFExempt is true).
	CSRFExemptReason string
	// SkipTenantContext disables RequireTenantContext ONLY for authenticated
	// cross-tenant/bootstrap routes (e.g. GET /api/me, GET /api/v1/tenants).
	SkipTenantContext bool
	// AuditAction optionally labels audit events and trace spans.
	AuditAction string
	// DeployEnv optionally stamps deploy.env on emitted spans.
	DeployEnv string
	// Observability optionally receives correlated trace spans and audit records.
	Observability ports.ObservabilityProvider
}

// TypedRouter wraps an *http.ServeMux and *Authenticator so every HTTP route in
// control-plane/internal/api/http must declare either an authenticated tenant
// security policy (HandleTenant / HandleTenantFunc) or an explicitly justified
// public/self-authenticated route (HandlePublic / HandlePublicFunc).
type TypedRouter struct {
	mux  *http.ServeMux
	auth *Authenticator
}

// NewTypedRouter constructs a TypedRouter backed by mux and auth.
// auth may be nil only when registering exclusively HandlePublic routes
// (for example standalone HMAC webhook or control-token OTLP routes); any
// HandleTenant call panics fail-closed when auth is nil.
func NewTypedRouter(mux *http.ServeMux, auth *Authenticator) *TypedRouter {
	return &TypedRouter{
		mux:  mux,
		auth: auth,
	}
}

// HandleTenant registers an authenticated HTTP route wrapped in the fail-closed
// auth, tenant-context, RBAC/MFA, automatic CSRF/Origin, and optional
// observability/audit middleware pipeline declared by sec.
//
// Panics at registration time if r/mux/auth/h is nil, pattern lacks an explicit
// HTTP method, CSRFExempt is set without a non-empty CSRFExemptReason,
// CSRFExempt conflicts with RequireOrigin, or RequireMFA is set without
// RoleApprover.
func (r *TypedRouter) HandleTenant(pattern string, sec RouteSecurity, h http.Handler) {
	if r == nil || r.mux == nil {
		panic("apihttp: TypedRouter.HandleTenant requires non-nil ServeMux")
	}
	if r.auth == nil {
		panic("apihttp: TypedRouter.HandleTenant requires non-nil Authenticator")
	}
	if h == nil {
		panic("apihttp: TypedRouter.HandleTenant requires non-nil handler")
	}
	method, ok := parseTypedRouteMethod(pattern)
	if !ok {
		panic("apihttp: TypedRouter.HandleTenant pattern must specify an HTTP method: " + pattern)
	}
	if sec.Role != "" && !domain.IsValidRole(sec.Role) {
		panic("apihttp: TypedRouter.HandleTenant invalid role: " + string(sec.Role))
	}
	if sec.CSRFExempt && strings.TrimSpace(sec.CSRFExemptReason) == "" {
		panic("apihttp: TypedRouter.HandleTenant with CSRFExempt requires non-empty CSRFExemptReason: " + pattern)
	}
	if sec.CSRFExempt && sec.RequireOrigin {
		panic("apihttp: TypedRouter.HandleTenant cannot set both CSRFExempt and RequireOrigin: " + pattern)
	}
	if sec.RequireMFA && sec.Role != domain.RoleApprover {
		panic("apihttp: TypedRouter.HandleTenant with RequireMFA requires RoleApprover: " + pattern)
	}

	requireCSRF := (isMutatingMethod(method) && !sec.CSRFExempt) || sec.RequireOrigin
	var wrapped http.Handler
	if !sec.SkipTenantContext {
		wrapped = r.auth.Protect(h, RouteSecurityOptions{
			Role:          sec.Role,
			RequireMFA:    sec.RequireMFA,
			RequireCSRF:   requireCSRF,
			Action:        sec.AuditAction,
			DeployEnv:     sec.DeployEnv,
			Observability: sec.Observability,
		})
	} else {
		wrapped = r.wrapWithoutTenantContext(h, sec, requireCSRF)
	}
	r.mux.Handle(pattern, wrapped)
}

// HandleTenantFunc registers an authenticated http.HandlerFunc via HandleTenant.
func (r *TypedRouter) HandleTenantFunc(pattern string, sec RouteSecurity, fn http.HandlerFunc) {
	if fn == nil {
		panic("apihttp: TypedRouter.HandleTenantFunc requires non-nil handler func")
	}
	r.HandleTenant(pattern, sec, fn)
}

// HandlePublic registers an explicitly justified public or self-authenticated
// HTTP route (such as auth discovery, OIDC callbacks, HMAC webhooks, or
// dual-auth callbacks that enforce custom token/CSRF verification internally).
//
// Panics at registration time if r/mux/h is nil, pattern lacks an explicit HTTP
// method, or justification is blank.
func (r *TypedRouter) HandlePublic(pattern, justification string, h http.Handler) {
	if r == nil || r.mux == nil {
		panic("apihttp: TypedRouter.HandlePublic requires non-nil ServeMux")
	}
	if strings.TrimSpace(justification) == "" {
		panic("apihttp: TypedRouter.HandlePublic requires non-empty justification: " + pattern)
	}
	if h == nil {
		panic("apihttp: TypedRouter.HandlePublic requires non-nil handler")
	}
	if _, ok := parseTypedRouteMethod(pattern); !ok {
		panic("apihttp: TypedRouter.HandlePublic pattern must specify an HTTP method: " + pattern)
	}
	r.mux.Handle(pattern, h)
}

// HandlePublicFunc registers an explicitly justified public http.HandlerFunc
// via HandlePublic.
func (r *TypedRouter) HandlePublicFunc(pattern, justification string, fn http.HandlerFunc) {
	if fn == nil {
		panic("apihttp: TypedRouter.HandlePublicFunc requires non-nil handler func")
	}
	r.HandlePublic(pattern, justification, fn)
}

func (r *TypedRouter) wrapWithoutTenantContext(h http.Handler, sec RouteSecurity, requireCSRF bool) http.Handler {
	mws := make([]Middleware, 0, 4)
	switch sec.Role {
	case "":
		// Any authenticated principal.
	case domain.RoleOperator:
		mws = append(mws, r.auth.RequireOperator)
	case domain.RolePlanner:
		mws = append(mws, r.auth.RequirePlanner)
	case domain.RoleApprover:
		mws = append(mws, r.auth.RequireApprover(sec.RequireMFA))
	default:
		mws = append(mws, r.auth.RequireRole(sec.Role))
	}
	if requireCSRF {
		mws = append(mws, r.auth.RequireCSRF)
	}
	if sec.Observability != nil && sec.AuditAction != "" {
		mws = append(mws, WithObservabilityAuditWithEnv(sec.Observability, sec.AuditAction, sec.DeployEnv))
	}
	return r.auth.RequireAuthenticated(Chain(h, mws...))
}

func parseTypedRouteMethod(pattern string) (string, bool) {
	trimmed := strings.TrimSpace(pattern)
	method, rest, hasSpace := strings.Cut(trimmed, " ")
	if !hasSpace || method == "" || strings.TrimSpace(rest) == "" {
		return "", false
	}
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost,
		http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method, true
	default:
		return "", false
	}
}
