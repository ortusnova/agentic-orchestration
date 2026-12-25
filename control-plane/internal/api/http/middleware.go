package apihttp

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// Middleware transforms an http.Handler into a wrapped http.Handler.
type Middleware func(http.Handler) http.Handler

// Chain composes middlewares around h so the first middleware in mws is the
// outermost wrapper (executes first on incoming requests).
//
// Example:
//
//	Chain(handler, auth.Authenticate, auth.RequireTenantContext, auth.RequireApprover(true), auth.RequireCSRF, WithAudit(obs, "story.approve"))
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	wrapped := h
	for _, mw := range slices.Backward(mws) {
		if mw != nil {
			wrapped = mw(wrapped)
		}
	}
	return wrapped
}

// RouteSecurityOptions declares the declarative security & observability
// middleware pipeline for a control-plane HTTP route:
//
//	Auth -> TenantContext -> RBAC/MFA -> CSRF -> Audit/Observability -> Handler
type RouteSecurityOptions struct {
	// Role restricts access to callers holding the required RBAC role.
	// Empty requires any authenticated principal.
	Role domain.Role
	// RequireMFA enforces RFC 8176 MFA/WebAuthn AMR step-up when Role == RoleApprover.
	RequireMFA bool
	// RequireCSRF enforces Origin/CSRF validation on cookie-authenticated mutations.
	RequireCSRF bool
	// Action labels audit events and trace spans (e.g. "story.approve", "flow.create").
	Action string
	// DeployEnv stamps deploy.env on emitted spans when non-empty.
	DeployEnv string
	// Observability optionally receives correlated trace spans and audit records.
	Observability ports.ObservabilityProvider
}

// Protect wraps h in the canonical fail-closed middleware pipeline described by
// opts: Auth -> TenantContext -> RBAC/MFA -> CSRF -> Observability/Audit.
func (a *Authenticator) Protect(h http.Handler, opts RouteSecurityOptions) http.Handler {
	if a == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "authenticator not configured")
		})
	}
	mws := make([]Middleware, 0, 6)
	mws = append(mws, a.RequireAuthenticated, a.RequireTenantContext)

	switch opts.Role {
	case "":
		// Any authenticated principal with verified tenant context.
	case domain.RoleOperator:
		mws = append(mws, a.RequireOperator)
	case domain.RolePlanner:
		mws = append(mws, a.RequirePlanner)
	case domain.RoleApprover:
		mws = append(mws, a.RequireApprover(opts.RequireMFA))
	default:
		mws = append(mws, a.RequireRole(opts.Role))
	}

	if opts.RequireCSRF {
		mws = append(mws, a.RequireCSRF)
	}
	if opts.Observability != nil && opts.Action != "" {
		mws = append(mws, WithObservabilityAuditWithEnv(opts.Observability, opts.Action, opts.DeployEnv))
	}
	return Chain(h, mws...)
}

// RequireTenantContext enforces that the authenticated request carries a valid,
// non-empty, verified domain.TenantID, storing it explicitly on r.Context() and
// failing closed with 403 tenant_required otherwise.
func (a *Authenticator) RequireTenantContext(next http.Handler) http.Handler {
	return a.RequireAuthenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, tid, ok := requirePrincipalTenant(w, r)
		if !ok {
			return
		}
		_ = p
		ctx := ContextWithTenantID(r.Context(), tid)
		next.ServeHTTP(w, r.WithContext(ctx))
	}))
}

// RequireCSRF enforces CSRF/Origin verification for cookie-authenticated
// state-changing requests (fail-closed 403 csrf_origin_mismatch).
func (a *Authenticator) RequireCSRF(next http.Handler) http.Handler {
	return a.RequireOrigin(next)
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusCaptureWriter) Flush() {
	if fl, ok := w.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (w *statusCaptureWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("hijacking not supported by underlying response writer")
	}
	return hj.Hijack()
}

// WithObservabilityAudit records a correlated ports.AuditEvent and emits a
// ports.TraceSpan for each handled HTTP request using the verified principal
// and TenantID from r.Context().
func WithObservabilityAudit(obs ports.ObservabilityProvider, action string) Middleware {
	return WithObservabilityAuditWithEnv(obs, action, "")
}

// WithObservabilityAuditWithEnv records a correlated ports.AuditEvent and emits
// a W3C traceparent-linked ports.TraceSpan carrying tenant.id, deploy.env,
// workstream.id, job.id, and attempt when present.
func WithObservabilityAuditWithEnv(obs ports.ObservabilityProvider, action, deployEnv string) Middleware {
	return func(next http.Handler) http.Handler {
		if obs == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now().UTC()
			tc := TraceContextFromRequest(r, "", "")
			rec := &statusCaptureWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			end := time.Now().UTC()

			p, _ := PrincipalFromContext(r.Context())
			tid, _ := tenantIDFromContext(r.Context(), "")
			if tid.IsEmpty() && !p.TenantID.IsEmpty() {
				tid = p.TenantID.Normalized()
			}
			traceID := tc.TraceID
			if traceID == "" {
				traceID = r.Header.Get("X-Request-Id")
			}

			obs.RecordAudit(r.Context(), ports.AuditEvent{
				Timestamp:  end,
				Action:     action,
				Method:     r.Method,
				Path:       r.URL.Path,
				StatusCode: rec.status,
				TenantID:   tid,
				Principal:  p.Subject,
				Roles:      p.Roles,
				TraceID:    traceID,
				RequestID:  tc.RequestID,
				Duration:   end.Sub(start),
			})

			spanErr := ""
			if rec.status >= 500 {
				spanErr = http.StatusText(rec.status)
			}
			attrs := map[string]any{
				"http.method":      r.Method,
				"http.route":       r.URL.Path,
				"http.status_code": rec.status,
				"ao.action":        action,
			}
			if !tid.IsEmpty() {
				attrs["tenant.id"] = string(tid)
			}
			if deployEnv != "" {
				attrs["deploy.env"] = deployEnv
			}
			if wsID := firstNonEmpty(r.PathValue("workstream_id"), r.PathValue("ws"), r.URL.Query().Get("workstream_id"), r.Header.Get("X-Workstream-ID")); wsID != "" {
				attrs["workstream.id"] = wsID
			}
			if jobID := firstNonEmpty(r.URL.Query().Get("job"), r.Header.Get("X-Job-ID")); jobID != "" {
				attrs["job.id"] = jobID
			}
			if attempt := firstNonEmpty(r.URL.Query().Get("attempt"), r.Header.Get("X-Attempt")); attempt != "" {
				attrs["attempt"] = attempt
			}
			_ = obs.EmitSpan(r.Context(), ports.TraceSpan{
				Name:        "http." + action,
				TraceID:     tc.TraceID,
				SpanID:      tc.SpanID,
				ParentID:    tc.ParentSpanID,
				TenantID:    tid,
				Principal:   p.Subject,
				StartTime:   start,
				EndTime:     end,
				StatusError: spanErr,
				Attributes:  attrs,
			})
		})
	}
}
