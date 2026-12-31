package apihttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
)

const (
	maxSessionBodyBytes    = 256 << 10
	defaultSSEHeartbeatDur = 15 * time.Second
)

// SessionCallbackIdentity describes an authenticated worker-daemon or acp-broker
// callback caller authorized for one interactive session.
type SessionCallbackIdentity struct {
	TenantID  domain.TenantID
	SessionID string
	WorkerID  string
	Principal domain.Principal
}

// CallbackTokenVerifier verifies scoped worker/session Bearer tokens on
// POST /api/v1/sessions/{id}/{broker,escalate,commands}.
type CallbackTokenVerifier interface {
	VerifySessionCallbackToken(ctx context.Context, sessionID, token string) (SessionCallbackIdentity, bool)
}

// StaticCallbackTokenVerifier verifies per-session or shared callback tokens
// using constant-time SHA-256 comparison.
type StaticCallbackTokenVerifier struct {
	// TenantID binds static callback tokens to an explicit tenant (required;
	// empty or invalid TenantID fails closed).
	TenantID domain.TenantID
	// SharedToken optionally accepts one control-plane callback bearer token.
	SharedToken string
	// SessionTokens optionally maps session_id -> scoped session bearer token.
	SessionTokens map[string]string
}

// VerifySessionCallbackToken implements CallbackTokenVerifier fail-closed.
func (v StaticCallbackTokenVerifier) VerifySessionCallbackToken(_ context.Context, sessionID, token string) (SessionCallbackIdentity, bool) {
	cand := strings.TrimSpace(token)
	if cand == "" {
		return SessionCallbackIdentity{}, false
	}
	tid := v.TenantID.Normalized()
	if err := tid.Validate(); err != nil {
		return SessionCallbackIdentity{}, false
	}
	candDigest := sha256.Sum256([]byte(cand))
	if expected, ok := v.SessionTokens[sessionID]; ok && strings.TrimSpace(expected) != "" {
		expDigest := sha256.Sum256([]byte(strings.TrimSpace(expected)))
		if subtle.ConstantTimeCompare(candDigest[:], expDigest[:]) == 1 {
			return SessionCallbackIdentity{
				TenantID:  tid,
				SessionID: sessionID,
				Principal: callbackServicePrincipal(sessionID, tid),
			}, true
		}
	}
	if shared := strings.TrimSpace(v.SharedToken); shared != "" {
		expDigest := sha256.Sum256([]byte(shared))
		if subtle.ConstantTimeCompare(candDigest[:], expDigest[:]) == 1 {
			return SessionCallbackIdentity{
				TenantID:  tid,
				SessionID: sessionID,
				Principal: callbackServicePrincipal(sessionID, tid),
			}, true
		}
	}
	return SessionCallbackIdentity{}, false
}

func callbackServicePrincipal(sessionID string, tenantID domain.TenantID) domain.Principal {
	p, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID.Normalized(),
		Issuer:     TokenIssuer,
		Subject:    "session-callback:" + sessionID,
		Username:   "session-callback",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodBearerToken,
	})
	if err != nil {
		return domain.Principal{}
	}
	return p
}

func isSessionCallbackPrincipal(principal domain.Principal, sessionID string) bool {
	if !principal.IsAuthenticated() || strings.TrimSpace(sessionID) == "" {
		return false
	}
	return principal.Issuer == TokenIssuer &&
		principal.AuthMethod == domain.AuthMethodBearerToken &&
		principal.Subject == "session-callback:"+strings.TrimSpace(sessionID)
}

// InteractiveSessionRouteDeps supplies dependencies for RegisterInteractiveSessionRoutes.
type InteractiveSessionRouteDeps struct {
	Manager                      *InteractiveSessionManager
	FilesPolicy                  *filespolicy.Engine
	CallbackTokens               CallbackTokenVerifier
	SnapshotStore                WorkspaceSnapshotStore
	MaxSnapshotBytes             int64
	MaxSnapshotUncompressedBytes int64
	DeployEnv                    string
	WorkerLister                 WorkspaceWorkerLister
	HeartbeatInterval            time.Duration
	Logger                       *slog.Logger
}

// InteractiveSessionRouter exposes the live /api/v1/sessions* HTTP & SSE routes
// plus mounted filespolicy validation and capability-grant endpoints.
type InteractiveSessionRouter struct {
	auth                         *Authenticator
	manager                      *InteractiveSessionManager
	fpHandler                    *filespolicy.HTTPHandler
	callbacks                    CallbackTokenVerifier
	snapshots                    WorkspaceSnapshotStore
	maxSnapshotBytesLimit        int64
	maxSnapshotUncompressedLimit int64
	deployEnv                    string
	workerLister                 WorkspaceWorkerLister
	heartbeat                    time.Duration
	log                          *slog.Logger

	snapshotSemMu sync.Mutex
	snapshotSems  map[domain.TenantID]chan struct{}
}

// RegisterInteractiveSessionRoutes mounts all interactive session REST, SSE,
// callback, and filespolicy routes on mux with Authenticator + RequireOrigin.
func RegisterInteractiveSessionRoutes(mux *http.ServeMux, auth *Authenticator, deps InteractiveSessionRouteDeps) *InteractiveSessionRouter {
	rt := NewInteractiveSessionRouter(auth, deps)
	rt.RegisterRoutes(mux)
	return rt
}

// NewInteractiveSessionRouter constructs an InteractiveSessionRouter.
func NewInteractiveSessionRouter(auth *Authenticator, deps InteractiveSessionRouteDeps) *InteractiveSessionRouter {
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	hb := deps.HeartbeatInterval
	if hb <= 0 {
		hb = defaultSSEHeartbeatDur
	}
	fpEngine := deps.FilesPolicy
	if fpEngine == nil && deps.Manager != nil {
		fpEngine = deps.Manager.FilesPolicy()
	}
	fpHandler := filespolicy.NewHTTPHandler(fpEngine, func(r *http.Request) (filespolicy.Caller, error) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok {
			return filespolicy.Caller{}, &filespolicy.PolicyError{
				Status:  http.StatusUnauthorized,
				Code:    "unauthenticated",
				Message: "authenticated identity is required",
			}
		}
		return callerFromPrincipal(p), nil
	}, log)

	return &InteractiveSessionRouter{
		auth:                         auth,
		manager:                      deps.Manager,
		fpHandler:                    fpHandler,
		callbacks:                    deps.CallbackTokens,
		snapshots:                    deps.SnapshotStore,
		maxSnapshotBytesLimit:        deps.MaxSnapshotBytes,
		maxSnapshotUncompressedLimit: deps.MaxSnapshotUncompressedBytes,
		deployEnv:                    strings.TrimSpace(deps.DeployEnv),
		workerLister:                 deps.WorkerLister,
		heartbeat:                    hb,
		log:                          log,
		snapshotSems:                 make(map[domain.TenantID]chan struct{}),
	}
}

// RegisterRoutes mounts all /api/v1/sessions* routes onto mux.
func (rt *InteractiveSessionRouter) RegisterRoutes(mux *http.ServeMux) {
	tr := NewTypedRouter(mux, rt.auth)

	// Exact filespolicy routes (authoritative principal groups resolved via Authenticator).
	tr.HandleTenantFunc("POST "+filespolicy.PathValidateBindings, RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.validate_bindings"}, rt.fpHandler.HandleValidateBindings)
	tr.HandleTenantFunc("POST "+filespolicy.PathCapabilityGrants, RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.capability_grant"}, rt.fpHandler.HandleMintCapabilityGrant)

	// Interactive session CRUD & lifecycle.
	tr.HandleTenantFunc("POST /api/v1/sessions", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.create"}, rt.handleCreateSession)
	tr.HandleTenantFunc("GET /api/v1/sessions", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.list"}, rt.handleListSessions)
	tr.HandleTenantFunc("GET /api/v1/sessions/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.get"}, rt.handleGetSession)
	tr.HandleTenantFunc("DELETE /api/v1/sessions/{id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.delete"}, rt.handleDeleteSession)
	tr.HandleTenantFunc("POST /api/v1/sessions/{id}/checkpoint", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.checkpoint"}, rt.handleCheckpointSession)
	tr.HandleTenantFunc("POST /api/v1/sessions/{id}/stop", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.stop"}, rt.handleStopSession)
	tr.HandleTenantFunc("POST /api/v1/sessions/{id}/grant", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.grant"}, rt.handleGrantSession)
	tr.HandleTenantFunc("GET /api/v1/sessions/{id}/events", RouteSecurity{Role: domain.RoleOperator, AuditAction: "session.events"}, rt.handleSessionEvents)
	tr.HandleTenantFunc("GET /api/v1/sessions/{id}/pty", RouteSecurity{Role: domain.RoleOperator, RequireOrigin: true, AuditAction: "session.pty"}, rt.handleSessionPTY)

	// Tenant-scoped local workspace snapshot, capabilities, and checkpoint archive endpoints
	// (Tier 1 Host-RO -> Sandbox-RW snapshot sync, Tier 2 local CoW discovery, and ao session diff/apply).
	tr.HandleTenantFunc("GET /api/v1/workspaces/capabilities", RouteSecurity{Role: domain.RoleOperator, AuditAction: "workspace.capabilities.get"}, rt.handleGetWorkspaceCapabilities)
	tr.HandleTenantFunc("HEAD /api/v1/workspaces/snapshots/{ref}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "workspace.snapshot.head"}, rt.handleHeadWorkspaceSnapshot)
	tr.HandleTenantFunc("POST /api/v1/workspaces/snapshots", RouteSecurity{Role: domain.RoleOperator, AuditAction: "workspace.snapshot.put"}, rt.handlePostWorkspaceSnapshot)
	tr.HandleTenantFunc("GET /api/v1/workspaces/snapshots/{ref}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "workspace.snapshot.get"}, rt.handleGetWorkspaceSnapshot)

	// Dual human-operator (CSRF + RBAC) and worker/acp-broker session bearer callback routes.
	tr.HandlePublicFunc("POST /api/v1/sessions/{id}/commands", "dual human CSRF+RBAC and worker session-token verification in handleSessionCommands", rt.handleSessionCommands)
	tr.HandlePublicFunc("POST /api/v1/sessions/{id}/escalate", "dual human CSRF+RBAC and worker session-token verification in handleSessionEscalate", rt.handleSessionEscalate)
	tr.HandlePublicFunc("POST /api/v1/sessions/{id}/broker", "dual human CSRF+RBAC and acp-broker session-token verification in handleSessionBroker", rt.handleSessionBroker)
}

func (rt *InteractiveSessionRouter) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	var body CreateSessionRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	res, err := rt.manager.Create(r.Context(), p, body)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (rt *InteractiveSessionRouter) handleListSessions(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	includeAll := parseBoolParam(q.Get("all"))
	sessions, err := rt.manager.List(r.Context(), p, SessionListOptions{
		Status:     strings.TrimSpace(q.Get("status")),
		Profile:    strings.TrimSpace(q.Get("profile")),
		IncludeAll: includeAll,
	})
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sessions":  sessions,
		"total":     len(sessions),
		"principal": p.CanonicalID(),
	})
}

func (rt *InteractiveSessionRouter) handleGetSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	sess, err := rt.manager.Get(r.Context(), p, sid)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": sess})
}

func (rt *InteractiveSessionRouter) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	res, err := rt.manager.Delete(r.Context(), p, sid)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (rt *InteractiveSessionRouter) handleCheckpointSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	var body struct {
		Hibernate bool `json:"hibernate"`
	}
	if !decodeJSONBody(w, r, &body, true) {
		return
	}
	res, err := rt.manager.Checkpoint(r.Context(), p, sid, body.Hibernate)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (rt *InteractiveSessionRouter) handleStopSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if !decodeJSONBody(w, r, &body, true) {
		return
	}
	res, err := rt.manager.Stop(r.Context(), p, sid, body.Reason)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (rt *InteractiveSessionRouter) handleGrantSession(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	var body GrantSessionRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	res, err := rt.manager.Grant(r.Context(), p, sid, body)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (rt *InteractiveSessionRouter) handleSessionCommands(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	p, authed := rt.authenticateCallbackOrOperator(w, r, sid)
	if !authed {
		return
	}
	var body BrokerCommandRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	res, err := rt.manager.RecordCommand(r.Context(), p, sid, body)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (rt *InteractiveSessionRouter) handleSessionEscalate(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	p, isCallback, authed := rt.authenticateCallbackOrOperatorEx(w, r, sid)
	if !authed {
		return
	}
	ctx := contextWithVerifiedPrincipal(r.Context(), p)
	// If called by a human operator (not a verified session callback), enforce owner/approver ACL.
	if !isCallback {
		if _, err := rt.manager.GetDomainSession(ctx, p, sid); err != nil {
			writeSessionErr(w, err)
			return
		}
	}
	var body SessionEscalationRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	res, err := rt.manager.Escalate(ctx, sid, body)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, res)
}

func (rt *InteractiveSessionRouter) handleSessionBroker(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}
	cbID, isCallback, p, authed := rt.authenticateBrokerCallback(w, r, sid)
	if !authed {
		return
	}
	ctx := contextWithVerifiedPrincipal(r.Context(), p)
	if !isCallback {
		if _, err := rt.manager.GetDomainSession(ctx, p, sid); err != nil {
			writeSessionErr(w, err)
			return
		}
	}
	var body BrokerCallbackRequest
	if !decodeJSONBody(w, r, &body, false) {
		return
	}
	// Fail closed against SSRF/CRLF injection: human operators may never
	// register or overwrite broker_url/http_url or viewer_token; only verified
	// worker/acp-broker session callback tokens are authorized to bind them.
	if !isCallback && (strings.TrimSpace(body.BrokerURL) != "" || strings.TrimSpace(body.HTTPURL) != "" || strings.TrimSpace(body.ViewerToken) != "") {
		writeError(w, http.StatusForbidden, "broker_callback_token_required", "only verified worker or sandbox broker callbacks may register broker_url or viewer_token")
		return
	}
	if body.WorkerID == "" && cbID.WorkerID != "" {
		body.WorkerID = cbID.WorkerID
	}
	res, err := rt.manager.HandleBrokerCallback(ctx, sid, body)
	if err != nil {
		writeSessionErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (rt *InteractiveSessionRouter) handleSessionEvents(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}

	rawLast := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if rawLast == "" {
		rawLast = strings.TrimSpace(r.URL.Query().Get("last_event_id"))
	}
	var afterSeq int64
	if rawLast != "" {
		parsed, err := strconv.ParseInt(rawLast, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_last_event_id", "Last-Event-ID must be an integer sequence number")
			return
		}
		if parsed > 0 {
			afterSeq = parsed
		}
	}

	follow := true
	if rawFollow := strings.TrimSpace(r.URL.Query().Get("follow")); rawFollow != "" {
		follow = parseBoolParam(rawFollow)
	}

	// Validate access and start subscription BEFORE sending 200 SSE headers.
	evCh, err := rt.manager.SubscribeEvents(r.Context(), p, sid, afterSeq, follow)
	if err != nil {
		writeSessionErr(w, err)
		return
	}

	flusher, canFlush := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, ": connected\n\n")
	if canFlush {
		flusher.Flush()
	}

	var hbTicker *time.Ticker
	var hbCh <-chan time.Time
	if follow && rt.heartbeat > 0 {
		hbTicker = time.NewTicker(rt.heartbeat)
		defer hbTicker.Stop()
		hbCh = hbTicker.C
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-hbCh:
			if _, werr := io.WriteString(w, ": heartbeat\n\n"); werr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		case ev, open := <-evCh:
			if !open {
				return
			}
			dataBytes, merr := json.Marshal(ev.Payload)
			if merr != nil {
				continue
			}
			if _, werr := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, ev.EventType, dataBytes); werr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}
	}
}

func (rt *InteractiveSessionRouter) authenticateCallbackOrOperator(w http.ResponseWriter, r *http.Request, sessionID string) (domain.Principal, bool) {
	p, _, ok := rt.authenticateCallbackOrOperatorEx(w, r, sessionID)
	return p, ok
}

func (rt *InteractiveSessionRouter) authenticateCallbackOrOperatorEx(w http.ResponseWriter, r *http.Request, sessionID string) (domain.Principal, bool, bool) {
	if cbID, ok := rt.tryVerifyCallbackToken(r, sessionID); ok {
		return cbID.Principal, true, true
	}
	p, ok := rt.requireOperatorWithOrigin(w, r)
	return p, false, ok
}

func (rt *InteractiveSessionRouter) authenticateBrokerCallback(w http.ResponseWriter, r *http.Request, sessionID string) (SessionCallbackIdentity, bool, domain.Principal, bool) {
	if cbID, ok := rt.tryVerifyCallbackToken(r, sessionID); ok {
		return cbID, true, cbID.Principal, true
	}
	p, ok := rt.requireOperatorWithOrigin(w, r)
	return SessionCallbackIdentity{}, false, p, ok
}

func (rt *InteractiveSessionRouter) tryVerifyCallbackToken(r *http.Request, sessionID string) (SessionCallbackIdentity, bool) {
	if rt.callbacks == nil {
		return SessionCallbackIdentity{}, false
	}
	tok := extractBearerHeader(r)
	if tok == "" {
		return SessionCallbackIdentity{}, false
	}
	cbID, ok := rt.callbacks.VerifySessionCallbackToken(r.Context(), sessionID, tok)
	if !ok {
		return SessionCallbackIdentity{}, false
	}
	if !cbID.Principal.IsAuthenticated() {
		cbID.Principal = callbackServicePrincipal(sessionID, cbID.TenantID)
	} else if cbID.Principal.TenantID.IsEmpty() && !cbID.TenantID.IsEmpty() {
		cbID.Principal.TenantID = cbID.TenantID.Normalized()
	}
	return cbID, true
}

func (rt *InteractiveSessionRouter) requireOperatorWithOrigin(w http.ResponseWriter, r *http.Request) (domain.Principal, bool) {
	if rt.auth == nil {
		writeError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
		return domain.Principal{}, false
	}
	var resolved domain.Principal
	var allowed bool
	handler := rt.auth.RequireOrigin(rt.auth.RequireOperator(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		p, ok := PrincipalFromContext(req.Context())
		if ok {
			resolved = p
			allowed = true
		}
	})))
	handler.ServeHTTP(w, r)
	return resolved, allowed
}

func (rt *InteractiveSessionRouter) ensureManager(w http.ResponseWriter) bool {
	if rt.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "sessions_unconfigured", "interactive session manager is not configured")
		return false
	}
	return true
}

func extractPathSessionID(w http.ResponseWriter, r *http.Request) (string, bool) {
	sid := strings.TrimSpace(r.PathValue("id"))
	if !isSafePathSegment(sid) {
		writeError(w, http.StatusBadRequest, "invalid_session_id", "invalid session id")
		return "", false
	}
	return sid, true
}

func extractBearerHeader(r *http.Request) string {
	raw := strings.TrimSpace(r.Header.Get("Authorization"))
	if raw == "" {
		return ""
	}
	scheme, tok, ok := strings.Cut(raw, " ")
	if !ok || !strings.EqualFold(scheme, "bearer") {
		return ""
	}
	return strings.TrimSpace(tok)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) bool {
	return decodeRequestJSON(w, r, maxSessionBodyBytes, dst, allowEmpty)
}

func parseBoolParam(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func writeSessionErr(w http.ResponseWriter, err error) {
	mapped := mapPolicyOrStoreErr(err)
	if se, ok := errors.AsType[*InteractiveSessionError](mapped); ok {
		writeJSON(w, se.Status, map[string]any{"error": se.Payload()})
		return
	}
	writeError(w, http.StatusInternalServerError, "internal_error", "internal session error")
}
