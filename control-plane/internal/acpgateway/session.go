package acpgateway

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	// SessionProtocol is the HTTP/1.1 Upgrade token spoken on GET /v1/acp/session.
	SessionProtocol = "acp-gateway-stdio/1"

	// HeaderDispatchID, HeaderJobID, HeaderAttempt, HeaderWorkstreamID,
	// HeaderPolicy, HeaderWorker, HeaderRole, HeaderHarness, and
	// HeaderSandboxToken carry session and sandbox metadata.
	HeaderDispatchID       = "X-Ortus-Dispatch-ID"
	HeaderJobID            = "X-Ortus-Job-ID"
	HeaderAttempt          = "X-Ortus-Attempt"
	HeaderWorkstreamID     = "X-Ortus-Workstream-ID"
	HeaderPolicy           = "X-Ortus-Policy"
	HeaderProvider         = "X-Ortus-Provider"
	HeaderModelRequest     = "X-Ortus-Model"
	HeaderWorker           = "X-Ortus-Worker"
	HeaderRole             = "X-Ortus-Role"
	HeaderHarness          = "X-Ortus-Harness"
	HeaderPrincipal        = "X-Ortus-Principal"
	HeaderTenantID         = "X-Ortus-Tenant-ID"
	HeaderDelegatedBy      = "X-Ortus-Delegated-By"
	HeaderPrincipalGroups  = "X-Ortus-Groups"
	HeaderSessionMode      = "X-Ortus-Session-Mode"
	HeaderCredentialOwner  = "X-Ortus-Credential-Owner" // #nosec G101 -- HTTP header name, not a credential
	HeaderSessionToken     = "X-Session-Token"          // #nosec G101 -- HTTP header name, not a credential
	HeaderKeepSandbox      = "X-Ortus-Keep-Sandbox"
	HeaderHandoffPrompt    = "X-Ortus-Handoff-Prompt"
	HeaderHandoffPromptB64 = "X-Ortus-Handoff-Prompt-B64"
	HeaderSandboxToken     = "X-Ortus-Sandbox-Token"   // #nosec G101 -- HTTP header name, not a credential
	HeaderProbeFallback    = "X-Ortus-Probe-Fallback"  // control-token-only synthetic fallback handoff probe

	// Fallback and provider signaling headers returned on 101 / 503.
	HeaderStopCause        = "X-ACP-Stop-Cause"
	HeaderFallbackHarness  = "X-ACP-Fallback-Harness"
	HeaderFallbackProvider = "X-ACP-Fallback-Provider"
	HeaderFallbackAdapter  = "X-ACP-Fallback-Adapter"
	HeaderFallbackModel    = "X-ACP-Fallback-Model"
	HeaderAgent            = "X-ACP-Agent"
	HeaderProviderResp     = "X-ACP-Provider"
	HeaderAdapter          = "X-ACP-Adapter"
	HeaderModel            = "X-ACP-Model"

	maxACPLineBytes = 10 << 20
)

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func (m rpcEnvelope) hasID() bool {
	s := strings.TrimSpace(string(m.ID))
	return s != "" && s != "null"
}

type sessionLine struct {
	raw []byte
	err error
}

// SessionConn represents an upgraded acp-gateway-stdio/1 client connection.
type SessionConn struct {
	Conn    net.Conn
	Reader  *bufio.Reader
	Headers http.Header
}

// Close closes the underlying session connection.
func (c *SessionConn) Close() error { return c.Conn.Close() }

// SessionRefusedError is returned by [DialSession] when the gateway rejects the
// upgrade (for example 503 with fallback signaling when the breaker is open).
type SessionRefusedError struct {
	Status  int
	Headers http.Header
	Body    []byte
}

func (e *SessionRefusedError) Error() string {
	return fmt.Sprintf("acp-gateway session: HTTP %d: %s", e.Status, strings.TrimSpace(string(e.Body)))
}

// DialSession opens an upgraded GET /v1/acp/session connection with
// Upgrade: acp-gateway-stdio/1.
func DialSession(ctx context.Context, rawURL string, header http.Header, tlsConfig *tls.Config) (*SessionConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway session: %w", err)
	}
	host := u.Host
	switch u.Scheme {
	case "http":
		if u.Port() == "" {
			host = net.JoinHostPort(u.Hostname(), "80")
		}
	case "https":
		if u.Port() == "" {
			host = net.JoinHostPort(u.Hostname(), "443")
		}
	default:
		return nil, errors.New("acp-gateway session: scheme must be http or https")
	}

	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway session: dial: %w", err)
	}
	if u.Scheme == "https" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsConfig != nil {
			cfg = tlsConfig.Clone()
		}
		if cfg.ServerName == "" {
			cfg.ServerName = u.Hostname()
		}
		cfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("acp-gateway session: tls: %w", err)
		}
		nc = tc
	}
	stop := context.AfterFunc(ctx, func() { _ = nc.Close() })
	defer stop()

	req := &http.Request{
		Method:     http.MethodGet,
		URL:        u,
		Host:       u.Host,
		Header:     http.Header{},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
	}
	for k, vs := range header {
		req.Header[k] = append([]string(nil), vs...)
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", SessionProtocol)
	if err := req.Write(nc); err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway session: write upgrade: %w", err)
	}
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway session: read upgrade response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, &SessionRefusedError{
			Status:  resp.StatusCode,
			Headers: resp.Header.Clone(),
			Body:    body,
		}
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), SessionProtocol) {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway session: server switched to %q, want %s", resp.Header.Get("Upgrade"), SessionProtocol)
	}
	if ctx.Err() != nil {
		_ = nc.Close()
		return nil, ctx.Err()
	}
	return &SessionConn{Conn: nc, Reader: br, Headers: resp.Header.Clone()}, nil
}

type acpBridgeSession struct {
	gw              *Gateway
	key             SandboxKey
	tenantID        string
	workstreamID    string
	traceID         string
	spanID          string
	parentSpanID    string
	outboundTP      string
	principal       PrincipalContext
	credAccess      CredentialAccess
	resolved        ResolvedPolicy
	lease           *SandboxLease
	driver          ACPAgentDriver
	conn            net.Conn
	reader          *bufio.Reader
	keepSandbox     bool
	preserveSandbox bool
	pendingHandoff  string
	probeFallback   string
	poolLease       *ACPSubLease
	poolFatal       bool

	writeMu   sync.Mutex
	permScope PermissionScope
	relay     *sandboxRelay
	agent     ACPAgentSession
	initRes   acpclient.InitializeResult

	mu          sync.Mutex
	sessionID   string
	sessionSent bool
	activeModel string

	usageMu         sync.Mutex
	turnUsage       billing.UsageTokens
	turnHasExplicit bool
	turnPromptBytes int64
	turnOutputBytes int64
	sessUsage       billing.UsageTokens
	sessCostUSD     *float64
	sessEstimated   bool
	lastQuotaSnap   *SubscriptionQuotaStatus
}

func (g *Gateway) serveACPSession(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeJSONError(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if !g.matchesWorkerOrControl(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="acp-gateway"`)
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), SessionProtocol) {
		w.Header().Set("Upgrade", SessionProtocol)
		http.Error(w, "acp session requires Upgrade: "+SessionProtocol, http.StatusUpgradeRequired)
		return
	}

	key, err := parseSandboxKeyFromRequest(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	workstreamID := cmp.Or(
		strings.TrimSpace(r.URL.Query().Get("workstream_id")),
		strings.TrimSpace(r.Header.Get(HeaderWorkstreamID)),
		key.JobID,
	)

	traceID, spanID, parentSpanID, outboundTP := childTraceContext(r)
	pc := parsePrincipalContextFromRequest(r)
	if err := pc.Validate(); err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrCrossUserAccess) || errors.Is(err, ErrDelegationDenied) || errors.Is(err, ErrGroupNotEntitled) {
			status = http.StatusForbidden
		}
		writeJSONError(w, status, err.Error())
		return
	}
	if pc.TenantID != "" {
		key.TenantID = pc.TenantID
	}
	handoffPrompt, err := parseHandoffPromptFromRequest(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid handoff prompt header: "+err.Error())
		return
	}
	keepSandbox := parseKeepSandboxFromRequest(r)
	probeFallback := strings.TrimSpace(r.Header.Get(HeaderProbeFallback))
	if probeFallback != "" {
		if !matchesTokenDigest(r, g.controlDigest) {
			writeJSONError(w, http.StatusForbidden, "probe fallback requires control token")
			return
		}
		if probeFallback != StopQuotaExceeded && probeFallback != StopAuthRequired {
			writeJSONError(w, http.StatusBadRequest, "invalid probe fallback stop_cause")
			return
		}
	}

	sc := SessionContext{
		TenantID:   pc.TenantID,
		Policy:     cmp.Or(strings.TrimSpace(r.URL.Query().Get("policy")), strings.TrimSpace(r.Header.Get(HeaderPolicy))),
		Provider:   cmp.Or(strings.TrimSpace(r.URL.Query().Get("provider")), strings.TrimSpace(r.Header.Get(HeaderProvider))),
		Model:      cmp.Or(strings.TrimSpace(r.URL.Query().Get("model")), strings.TrimSpace(r.Header.Get(HeaderModelRequest))),
		Workstream: workstreamID,
		JobID:      key.JobID,
		Worker:     cmp.Or(strings.TrimSpace(r.URL.Query().Get("worker")), strings.TrimSpace(r.Header.Get(HeaderWorker))),
		Role:       cmp.Or(strings.TrimSpace(r.URL.Query().Get("role")), strings.TrimSpace(r.Header.Get(HeaderRole))),
		Harness:    cmp.Or(strings.TrimSpace(r.URL.Query().Get("harness")), strings.TrimSpace(r.Header.Get(HeaderHarness))),
		Principal:  pc,
	}

	pol := g.policy.Current()
	resolved, err := pol.Resolve(sc)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if probeFallback != "" && resolved.FallbackProvider == "" {
		writeJSONError(w, http.StatusBadRequest, "resolved policy has no fallback_provider configured")
		return
	}

	credAccess, status, authErr := g.authorizeSessionAccess(r.Context(), pc, resolved.Agent)
	if authErr != nil {
		writeJSONError(w, status, authErr.Error())
		return
	}

	// Fast-fail when the scoped (tenant, provider, owner) breaker is open.
	if open, snap := g.checkBreaker(pc.TenantID, resolved, credAccess.CredentialOwnerUID, true); open {
		g.writeBreakerOpen(w, key, workstreamID, pc, resolved, snap, traceID, spanID, parentSpanID)
		return
	}

	drv, ok := g.drivers.Lookup(resolved.Agent.Driver)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "configured agent driver unavailable")
		return
	}

	if g.baseCtx.Err() != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "gateway shutting down")
		return
	}
	claimCtx, cancelClaim := context.WithCancel(r.Context())
	stopClaimCancel := g.bindShutdown(cancelClaim)
	lease, err := g.sandboxes.ClaimContext(claimCtx, key)
	stopClaimCancel()
	cancelClaim()
	if err != nil {
		switch {
		case errors.Is(err, ErrSandboxTenantMismatch):
			writeJSONError(w, http.StatusForbidden, err.Error())
		case errors.Is(err, ErrSandboxNotFound):
			writeJSONError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, ErrSandboxAlreadyClaimed):
			writeJSONError(w, http.StatusConflict, err.Error())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			writeJSONError(w, http.StatusServiceUnavailable, "sandbox registration cancelled or timed out")
		default:
			writeJSONError(w, http.StatusBadRequest, err.Error())
		}
		return
	}

	leaseTenant := lease.TenantID()
	if pc.TenantID != "" && leaseTenant != "" && pc.TenantID != leaseTenant {
		lease.Detach()
		writeJSONError(w, http.StatusForbidden, "sandbox registration belongs to a different tenant")
		return
	}
	tenantID, ok := resolveTenantID(cmp.Or(pc.TenantID, leaseTenant))
	if !ok {
		lease.Detach()
		writeJSONError(w, http.StatusForbidden, "session lacks required tenant_id")
		return
	}
	pc.TenantID = tenantID
	key.TenantID = tenantID
	sc.TenantID = tenantID
	sc.Principal = pc

	// Re-check tenant-scoped breaker when tenant was inherited from the sandbox lease.
	if open, snap := g.checkBreaker(tenantID, resolved, credAccess.CredentialOwnerUID, true); open {
		lease.Detach()
		g.writeBreakerOpen(w, key, workstreamID, pc, resolved, snap, traceID, spanID, parentSpanID)
		return
	}

	// Re-resolve if worker identity came from the claimed tunnel and wasn't in headers.
	if sc.Worker == "" && lease.Worker() != "" {
		sc.Worker = lease.Worker()
		if updated, rerr := pol.Resolve(sc); rerr == nil &&
			(updated.AgentName != resolved.AgentName || updated.Provider != resolved.Provider || updated.Model != resolved.Model) {
			nextDrv, dok := g.drivers.Lookup(updated.Agent.Driver)
			if !dok {
				lease.Release()
				writeJSONError(w, http.StatusInternalServerError, "configured agent driver unavailable")
				return
			}
			nextAccess, nextStatus, aerr := g.authorizeSessionAccess(r.Context(), pc, updated.Agent)
			if aerr != nil {
				lease.Release()
				writeJSONError(w, nextStatus, aerr.Error())
				return
			}
			if updated.Provider != resolved.Provider || nextAccess.CredentialOwnerUID != credAccess.CredentialOwnerUID {
				if open, snap := g.checkBreaker(tenantID, updated, nextAccess.CredentialOwnerUID, true); open {
					lease.Release()
					g.writeBreakerOpen(w, key, workstreamID, pc, updated, snap, traceID, spanID, parentSpanID)
					return
				}
			}
			resolved = updated
			drv = nextDrv
			credAccess = nextAccess
		}
	}

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		lease.Release()
		writeJSONError(w, http.StatusInternalServerError, "connection hijack failed")
		return
	}
	var headBuf strings.Builder
	headBuf.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	headBuf.WriteString("Connection: Upgrade\r\n")
	headBuf.WriteString("Upgrade: " + SessionProtocol + "\r\n")
	headBuf.WriteString(HeaderAgent + ": " + sanitizeHeaderVal(resolved.AgentName) + "\r\n")
	headBuf.WriteString(HeaderProviderResp + ": " + sanitizeHeaderVal(resolved.Provider) + "\r\n")
	headBuf.WriteString(HeaderAdapter + ": " + sanitizeHeaderVal(resolved.Adapter) + "\r\n")
	headBuf.WriteString(HeaderModel + ": " + sanitizeHeaderVal(resolved.Model) + "\r\n")
	headBuf.WriteString(HeaderFallbackHarness + ": " + sanitizeHeaderVal(resolved.FallbackHarness) + "\r\n")
	if resolved.FallbackProvider != "" {
		headBuf.WriteString(HeaderFallbackProvider + ": " + sanitizeHeaderVal(resolved.FallbackProvider) + "\r\n")
	}
	if resolved.FallbackAdapter != "" {
		headBuf.WriteString(HeaderFallbackAdapter + ": " + sanitizeHeaderVal(resolved.FallbackAdapter) + "\r\n")
	}
	if resolved.FallbackModel != "" {
		headBuf.WriteString(HeaderFallbackModel + ": " + sanitizeHeaderVal(resolved.FallbackModel) + "\r\n")
	}
	headBuf.WriteString("\r\n")
	if _, err := rw.WriteString(headBuf.String()); err != nil {
		_ = conn.Close()
		lease.Release()
		return
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		lease.Release()
		return
	}

	sess := &acpBridgeSession{
		gw:             g,
		key:            key,
		tenantID:       tenantID,
		workstreamID:   workstreamID,
		traceID:        traceID,
		spanID:         spanID,
		parentSpanID:   parentSpanID,
		outboundTP:     outboundTP,
		principal:      pc,
		credAccess:     credAccess,
		resolved:       resolved,
		lease:          lease,
		driver:         drv,
		conn:           conn,
		reader:         rw.Reader,
		keepSandbox:    keepSandbox,
		pendingHandoff: handoffPrompt,
		probeFallback:  probeFallback,
		activeModel:    resolved.Model,
	}
	g.totalSessions.Add(1)
	g.activeSessions.Add(1)
	g.sessionsWG.Add(1)
	defer func() {
		g.sessionsWG.Done()
		g.activeSessions.Add(-1)
	}()

	sessCtx, cancelSess := context.WithCancel(r.Context())
	stopSessCancel := g.bindShutdown(cancelSess)
	defer func() {
		stopSessCancel()
		cancelSess()
	}()
	sess.run(sessCtx)
}

func (g *Gateway) authorizeSessionAccess(ctx context.Context, pc PrincipalContext, agent AgentConfig) (CredentialAccess, int, error) {
	if agent.EffectiveScope() == ScopeOrg {
		access, err := AuthorizeProviderAccess(pc, agent, nil)
		if err != nil {
			return CredentialAccess{}, http.StatusForbidden, err
		}
		return access, http.StatusOK, nil
	}

	// ScopePersonal: enforce hard cross-user isolation and verify OpenBao
	// delegation opt-in for autonomous delegated_by runs before acquiring a
	// sandbox or spawning any subprocess.
	if pc.IsUser() {
		access, err := AuthorizeProviderAccess(pc, agent, nil)
		if err != nil {
			return CredentialAccess{}, http.StatusForbidden, err
		}
		if g.openBaoStore() == nil {
			return CredentialAccess{}, http.StatusServiceUnavailable, ErrOpenBaoNotConfigured
		}
		return access, http.StatusOK, nil
	}

	delUID, ok := ParseUserPrincipal(pc.DelegatedBy)
	if !ok {
		_, err := AuthorizeProviderAccess(pc, agent, nil)
		return CredentialAccess{}, http.StatusForbidden, err
	}
	store := g.openBaoStore()
	if store == nil {
		return CredentialAccess{}, http.StatusServiceUnavailable, ErrOpenBaoNotConfigured
	}
	meta, err := store.InspectMetadataForTenant(ctx, g.openBaoTenant(pc.TenantID), delUID, agent.EffectiveCredentialProvider())
	if err != nil {
		if errors.Is(err, ErrOpenBaoNotFound) {
			return CredentialAccess{}, http.StatusForbidden, fmt.Errorf("%w: no opted-in credential for %s/%s", ErrDelegationDenied, delUID, agent.EffectiveCredentialProvider())
		}
		if errors.Is(err, ErrMissingTenantID) {
			return CredentialAccess{}, http.StatusForbidden, err
		}
		return CredentialAccess{}, http.StatusServiceUnavailable, fmt.Errorf("acp-gateway openbao: %w", err)
	}
	access, err := AuthorizeProviderAccess(pc, agent, &meta.OptIn)
	if err != nil {
		return CredentialAccess{}, http.StatusForbidden, err
	}
	return access, http.StatusOK, nil
}

func (g *Gateway) writeBreakerOpen(w http.ResponseWriter, key SandboxKey, workstreamID string, pc PrincipalContext, resolved ResolvedPolicy, snap BreakerStatus, traceID, spanID, parentSpanID string) {
	g.fallbackSessions.Add(1)
	now := g.now().UTC()
	g.otlp.emit(OTLPEvent{
		Start:         now,
		End:           now,
		TenantID:      pc.TenantID,
		WorkstreamID:  workstreamID,
		JobID:         key.JobID,
		Attempt:       key.Attempt,
		TraceID:       traceID,
		SpanID:        spanID,
		ParentSpanID:  parentSpanID,
		Principal:     pc.Principal,
		DelegatedBy:   pc.DelegatedBy,
		SessionMode:   pc.EffectiveSessionMode(),
		Provider:      resolved.Provider,
		Adapter:       resolved.Adapter,
		Agent:         resolved.AgentName,
		Model:         resolved.Model,
		BillingMode:   resolved.BillingMode,
		Account:       resolved.Account,
		StopCause:     snap.StopCause,
		FallbackCount: 1,
		Errored:       true,
	})
	w.Header().Set(HeaderStopCause, snap.StopCause)
	w.Header().Set(HeaderFallbackHarness, resolved.FallbackHarness)
	if resolved.FallbackProvider != "" {
		w.Header().Set(HeaderFallbackProvider, resolved.FallbackProvider)
	}
	if resolved.FallbackAdapter != "" {
		w.Header().Set(HeaderFallbackAdapter, resolved.FallbackAdapter)
	}
	if resolved.FallbackModel != "" {
		w.Header().Set(HeaderFallbackModel, resolved.FallbackModel)
	}
	w.Header().Set(HeaderAgent, resolved.AgentName)
	w.Header().Set(HeaderProviderResp, resolved.Provider)
	w.Header().Set(HeaderAdapter, resolved.Adapter)
	w.Header().Set(HeaderModel, resolved.Model)
	if snap.RetryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(snap.RetryAfterSeconds, 10))
	}
	respBody := map[string]any{
		"error":               "acp circuit breaker open",
		"stop_cause":          snap.StopCause,
		"fallback_harness":    resolved.FallbackHarness,
		"agent":               resolved.AgentName,
		"provider":            resolved.Provider,
		"adapter":             resolved.Adapter,
		"model":               resolved.Model,
		"retry_after_seconds": snap.RetryAfterSeconds,
	}
	if resolved.FallbackProvider != "" {
		respBody["fallback_provider"] = resolved.FallbackProvider
		respBody["fallback_adapter"] = resolved.FallbackAdapter
		respBody["fallback_model"] = resolved.FallbackModel
	}
	writeJSON(w, http.StatusServiceUnavailable, respBody)
}

func (g *Gateway) checkBreaker(tenantID string, resolved ResolvedPolicy, ownerUID string, countBlocked bool) (bool, BreakerStatus) {
	scopeTenant := g.openBaoTenant(tenantID)
	if open, snap := g.scopedBreakers.CheckForTenant(scopeTenant, resolved.Provider, ownerUID, countBlocked); open {
		return true, snap
	}
	return false, BreakerStatus{TenantID: scopeTenant, State: BreakerStateClosed}
}

func (s *acpBridgeSession) run(parentCtx context.Context) {
	startTime := s.gw.now().UTC()
	ctx, cancel := context.WithCancel(ContextWithTenantID(parentCtx, s.tenantID))
	defer cancel()

	// Guarantee immediate token purge (or sandbox detach for handoff),
	// subprocess/pool release, workdir cleanup, and connection close on every
	// exit path.
	var workDir string
	defer func(cleanupCtx context.Context) {
		if sid := s.activeSessionID(); sid != "" && s.poolLease != nil {
			s.poolLease.UnregisterPermissionScope(sid)
			if !s.poolFatal && s.agent != nil {
				closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(cleanupCtx), 2*time.Second)
				if cerr := s.agent.CloseSession(closeCtx, sid); errors.Is(cerr, acpclient.ErrProcess) {
					s.poolFatal = true
				}
				closeCancel()
			}
		}
		s.permScope.Clear()
		if s.poolLease != nil {
			relCtx, relCancel := context.WithTimeout(context.WithoutCancel(cleanupCtx), 10*time.Second)
			s.poolLease.Release(relCtx, s.poolFatal)
			relCancel()
		} else if s.agent != nil {
			_ = s.agent.Stop()
		}
		if s.relay != nil {
			s.relay.Close()
		}
		if s.preserveSandbox || s.keepSandbox {
			s.lease.Detach()
		} else {
			s.lease.Release()
		}
		_ = s.conn.Close()
		if workDir != "" {
			_ = os.RemoveAll(workDir)
		}
	}(parentCtx)

	stopCause := "completed"
	var fallbackCount int64
	errored := false
	defer func() {
		model := s.currentModel()
		s.usageMu.Lock()
		u := s.sessUsage
		var costCopy *float64
		if s.sessCostUSD != nil {
			c := *s.sessCostUSD
			costCopy = &c
		}
		estimated := s.sessEstimated
		var quotaCopy *SubscriptionQuotaStatus
		if s.lastQuotaSnap != nil {
			q := *s.lastQuotaSnap
			if q.EstimatedQuotaUsedPct != nil {
				p := *q.EstimatedQuotaUsedPct
				q.EstimatedQuotaUsedPct = &p
			}
			quotaCopy = &q
		}
		s.usageMu.Unlock()

		ev := OTLPEvent{
			Start:            startTime,
			End:              s.gw.now().UTC(),
			TenantID:         s.tenantID,
			WorkstreamID:     s.workstreamID,
			JobID:            s.key.JobID,
			Attempt:          s.key.Attempt,
			TraceID:          s.traceID,
			SpanID:           s.spanID,
			ParentSpanID:     s.parentSpanID,
			Principal:        s.principal.Principal,
			DelegatedBy:      s.principal.DelegatedBy,
			SessionMode:      s.principal.EffectiveSessionMode(),
			Provider:         s.resolved.Provider,
			Adapter:          s.resolved.Adapter,
			Agent:            s.resolved.AgentName,
			Model:            model,
			BillingMode:      s.resolved.BillingMode,
			Account:          cmp.Or(s.resolved.Account, s.credAccess.CredentialOwnerUID),
			InputTokens:      u.InputTokens,
			OutputTokens:     u.OutputTokens,
			CacheReadTokens:  u.CacheReadTokens,
			CacheWriteTokens: u.CacheWriteTokens,
			TotalTokens:      u.Total(),
			CostUSD:          costCopy,
			Estimated:        estimated,
			StopCause:        stopCause,
			FallbackCount:    fallbackCount,
			Errored:          errored,
		}
		if quotaCopy != nil {
			ev.WindowTokens = quotaCopy.TotalTokens
			ev.WindowEstimatedTokens = quotaCopy.EstimatedWindowTokens
			ev.WindowSeconds = quotaCopy.WindowSeconds
			ev.QuotaUsedPct = quotaCopy.EstimatedQuotaUsedPct
			ev.CalibrationSamples = quotaCopy.CalibrationSamples
			ev.Confidence = quotaCopy.Confidence
		}
		s.gw.otlp.emit(ev)
	}()

	var err error
	relay, err := startSandboxRelay(ctx, s.lease, s.gw.log)
	if err != nil {
		stopCause = "error"
		errored = true
		s.gw.log.Error("acp-gateway session: start sandbox relay failed",
			slog.String("job_id", s.key.JobID),
			slog.Uint64("attempt", s.key.Attempt),
			slog.String("error", err.Error()),
		)
		return
	}
	s.relay = relay
	if s.probeFallback != "" {
		s.handleProbeFallback(s.probeFallback)
		stopCause = s.probeFallback
		fallbackCount = 1
		return
	}

	usePooledACPSub := s.resolved.Adapter == AdapterTypeACPSub && (s.resolved.Agent.Multiplexed || s.credAccess.CredentialOwnerUID != "")
	if usePooledACPSub {
		poolLease, perr := s.gw.acpSubPool.AcquireForTenant(ctx, s.gw.openBaoTenant(s.tenantID), s.credAccess.CredentialOwnerUID, s.resolved.Agent, s.driver, s.gw.proxy.URL())
		if perr != nil {
			if cause, fb := ClassifyFallback(perr); fb {
				s.handleFallback(nil, cause, perr)
				stopCause = cause
				fallbackCount = 1
				errored = true
				return
			}
			stopCause = "error"
			errored = true
			s.gw.log.Error("acp-gateway session: acquire pooled acp-sub failed",
				slog.String("job_id", s.key.JobID),
				slog.Uint64("attempt", s.key.Attempt),
				slog.String("provider", s.resolved.Provider),
				slog.String("error", acpclient.RedactSecrets(perr.Error())),
			)
			return
		}
		s.poolLease = poolLease
		s.agent = poolLease.Agent()
		s.initRes = poolLease.InitResult()
	} else {
		workDir, err = os.MkdirTemp(s.gw.workBaseDir, "acp-session-*")
		if err != nil {
			stopCause = "error"
			errored = true
			s.gw.log.Error("acp-gateway session: create workdir failed",
				slog.String("job_id", s.key.JobID),
				slog.Uint64("attempt", s.key.Attempt),
				slog.String("error", err.Error()),
			)
			return
		}

		pol := s.gw.policy.Current()
		var policyEgressURL string
		if pol != nil {
			policyEgressURL = pol.LLMGatewayURL
		}
		egressURL := cmp.Or(s.resolved.Agent.EgressURL, policyEgressURL, s.gw.egressURL)

		agent, err := s.driver.Start(ctx, DriverStartOptions{
			Agent:             s.resolved.Agent,
			WorkDir:           workDir,
			ProxyURL:          s.gw.proxy.URL(),
			EgressURL:         egressURL,
			EgressToken:       s.gw.egressToken,
			EgressHTTPClient:  s.gw.egressHTTPClient,
			Principal:         s.principal,
			Provider:          s.resolved.Provider,
			Model:             s.resolved.Model,
			TraceParent:       s.outboundTP,
			Logger:            s.gw.log,
			OnUpdate:          s.onUpdate,
			PermissionHandler: s.permScope.Evaluate,
		})
		if err != nil {
			if cause, fb := ClassifyFallback(err); fb {
				s.handleFallback(nil, cause, err)
				stopCause = cause
				fallbackCount = 1
				errored = true
				return
			}
			stopCause = "error"
			errored = true
			s.gw.log.Error("acp-gateway session: start agent failed",
				slog.String("job_id", s.key.JobID),
				slog.Uint64("attempt", s.key.Attempt),
				slog.String("agent", s.resolved.AgentName),
				slog.String("error", acpclient.RedactSecrets(err.Error())),
			)
			return
		}
		s.agent = agent

		initRes, err := agent.Initialize(ctx)
		if err != nil {
			if cause, fb := ClassifyFallback(err); fb {
				s.handleFallback(nil, cause, err)
				stopCause = cause
				fallbackCount = 1
				errored = true
				return
			}
			stopCause = "error"
			errored = true
			s.gw.log.Error("acp-gateway session: initialize failed",
				slog.String("job_id", s.key.JobID),
				slog.Uint64("attempt", s.key.Attempt),
				slog.String("error", acpclient.RedactSecrets(err.Error())),
			)
			return
		}
		if !initRes.AgentCapabilities.MCPCapabilities.HTTP {
			stopCause = "error"
			errored = true
			s.gw.log.Error("acp-gateway session: agent does not support HTTP MCP servers",
				slog.String("job_id", s.key.JobID),
				slog.Uint64("attempt", s.key.Attempt),
				slog.String("agent", s.resolved.AgentName),
			)
			return
		}
		s.initRes = initRes
	}

	// Start line reader goroutine so session/cancel can interrupt an active prompt.
	linesCh := make(chan sessionLine, 8)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(linesCh)
		for {
			raw, rerr := readBoundedLine(s.reader, maxACPLineBytes)
			sl := sessionLine{raw: raw, err: rerr}
			select {
			case linesCh <- sl:
			case <-ctx.Done():
				return
			}
			if rerr != nil {
				return
			}
		}
	}()
	defer func() {
		cancel()
		_ = s.conn.Close()
		<-readerDone
	}()

	var deferred []sessionLine
	for {
		var sl sessionLine
		var ok bool
		if len(deferred) > 0 {
			sl = deferred[0]
			deferred = deferred[1:]
		} else {
			select {
			case sl, ok = <-linesCh:
				if !ok {
					return
				}
			case <-ctx.Done():
				stopCause = "cancelled"
				return
			}
		}
		if sl.err != nil {
			if errors.Is(sl.err, io.EOF) {
				return
			}
			stopCause = "error"
			errored = true
			return
		}
		if len(bytes.TrimSpace(sl.raw)) == 0 {
			continue
		}

		var msg rpcEnvelope
		if err := json.Unmarshal(sl.raw, &msg); err != nil || msg.Method == "" {
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32700, "invalid json-rpc request", nil)
			}
			continue
		}

		var handleErr error
		switch msg.Method {
		case "initialize":
			handleErr = s.handleInitialize(msg)
		case "session/new":
			handleErr = s.handleNewSession(ctx, msg)
		case "session/set_model":
			handleErr = s.handleSetModel(ctx, msg)
		case "session/set_config_option":
			handleErr = s.handleSetConfigOption(ctx, msg)
		case "session/prompt":
			handleErr = s.handlePrompt(ctx, msg, linesCh, &deferred)
		case "session/cancel":
			if sid := s.activeSessionID(); sid != "" {
				_ = s.agent.Cancel(sid)
			}
		case "session/close", "session/delete":
			handleErr = s.handleCloseSession(ctx, msg)
		default:
			if msg.hasID() {
				handleErr = s.writeRPCError(msg.ID, -32601, "method not found", nil)
			}
		}

		if handleErr != nil {
			if cause, fb := ClassifyFallback(handleErr); fb {
				s.handleFallback(msg.ID, cause, handleErr)
				stopCause = cause
				fallbackCount = 1
				errored = true
				return
			}
			if s.gw != nil && s.gw.log != nil {
				s.gw.log.Warn("acp-gateway session: request failed",
					slog.String("method", msg.Method),
					slog.String("tenant_id", s.tenantID),
					slog.String("job_id", s.key.JobID),
					slog.String("error", acpclient.RedactSecrets(handleErr.Error())),
				)
			}
			if s.poolLease != nil && errors.Is(handleErr, acpclient.ErrProcess) {
				s.poolFatal = true
			}
			stopCause = "error"
			errored = true
			return
		}
	}
}

func (s *acpBridgeSession) handleProbeFallback(cause string) {
	// Detach the live sandbox lease BEFORE sending gateway/fallback so the
	// caller can immediately re-claim the exact same live sandbox using the
	// signaled fallback provider without tripping the shared production breaker.
	s.preserveSandbox = true
	s.lease.Detach()
	s.gw.fallbackSessions.Add(1)

	s.gw.log.Info("acp-gateway session: probe fallback triggered",
		slog.String("job_id", s.key.JobID),
		slog.Uint64("attempt", s.key.Attempt),
		slog.String("provider", s.resolved.Provider),
		slog.String("adapter", s.resolved.Adapter),
		slog.String("agent", s.resolved.AgentName),
		slog.String("model", s.resolved.Model),
		slog.String("stop_cause", cause),
		slog.String("fallback_harness", s.resolved.FallbackHarness),
		slog.String("fallback_provider", s.resolved.FallbackProvider),
	)

	fbData := map[string]any{
		"stop_cause":        cause,
		"fallback_harness":  s.resolved.FallbackHarness,
		"agent":             s.resolved.AgentName,
		"provider":          s.resolved.Provider,
		"adapter":           s.resolved.Adapter,
		"model":             s.resolved.Model,
		"sandbox_preserved": true,
		"probe":             true,
	}
	if s.resolved.FallbackProvider != "" {
		fbData["fallback_provider"] = s.resolved.FallbackProvider
		fbData["fallback_adapter"] = s.resolved.FallbackAdapter
		fbData["fallback_model"] = s.resolved.FallbackModel
	}
	_ = s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"method":  "gateway/fallback",
		"params":  fbData,
	})
}

func (s *acpBridgeSession) handleFallback(reqID json.RawMessage, cause string, err error) {
	// If this session can fall back across adapters against the same live
	// sandbox, detach the lease BEFORE sending gateway/fallback so acp-broker
	// can immediately claim the same live sandbox with zero race.
	sandboxPreserved := s.keepSandbox || s.resolved.FallbackProvider != ""
	if sandboxPreserved {
		s.preserveSandbox = true
		s.lease.Detach()
	}

	// Tear down non-pooled subprocesses immediately; for pooled multiplexed
	// acp-sub processes, mark the lease fatal so it drains and evicts cleanly.
	if s.poolLease != nil {
		s.poolFatal = true
		if sid := s.activeSessionID(); sid != "" {
			s.poolLease.UnregisterPermissionScope(sid)
		}
	} else if s.agent != nil {
		_ = s.agent.Stop()
	}

	pol := s.gw.policy.Current()
	cooldown := DefaultQuotaCooldown
	if cause == StopAuthRequired {
		cooldown = DefaultAuthCooldown
		if pol != nil && pol.Breaker.AuthCooldown > 0 {
			cooldown = pol.Breaker.AuthCooldown
		}
	} else if pol != nil && pol.Breaker.QuotaCooldown > 0 {
		cooldown = pol.Breaker.QuotaCooldown
	}

	scopeTenant := s.gw.openBaoTenant(s.tenantID)
	tripped, _ := s.gw.scopedBreakers.TripForTenant(scopeTenant, s.resolved.Provider, s.credAccess.CredentialOwnerUID, cause, err.Error(), cooldown)
	s.gw.fallbackSessions.Add(1)
	if cause == StopQuotaExceeded {
		observedCooldown := ParseQuotaCooldown(err, s.gw.now().UTC(), cooldown)
		if qSnap := s.gw.recordQuotaTripForTenant(s.gw.openBaoTenant(s.tenantID), s.resolved, s.currentModel(), observedCooldown); qSnap != nil {
			s.usageMu.Lock()
			q := *qSnap
			s.lastQuotaSnap = &q
			s.usageMu.Unlock()
			tripAttrs := []any{
				slog.String("job_id", s.key.JobID),
				slog.String("provider", qSnap.Provider),
				slog.String("account", qSnap.Account),
				slog.String("model", qSnap.Model),
				slog.Int64("tokens_consumed_in_window", qSnap.TokensConsumedInWindow),
				slog.Int("calibration_samples", qSnap.CalibrationSamples),
				slog.String("confidence", string(qSnap.Confidence)),
				slog.Int64("observed_cooldown_seconds", qSnap.LastObservedCooldownSeconds),
			}
			if qSnap.EstimatedWindowCapacityTokens != nil {
				tripAttrs = append(tripAttrs, slog.Int64("estimated_window_capacity_tokens", *qSnap.EstimatedWindowCapacityTokens))
			}
			s.gw.log.Warn("acp-gateway subscription quota trip calibrated", tripAttrs...)
		}
	}
	s.gw.log.Warn("acp-gateway session: fallback triggered",
		slog.String("job_id", s.key.JobID),
		slog.Uint64("attempt", s.key.Attempt),
		slog.String("provider", s.resolved.Provider),
		slog.String("adapter", s.resolved.Adapter),
		slog.String("agent", s.resolved.AgentName),
		slog.String("model", s.resolved.Model),
		slog.String("stop_cause", cause),
		slog.String("fallback_harness", s.resolved.FallbackHarness),
		slog.String("fallback_provider", s.resolved.FallbackProvider),
		slog.Bool("sandbox_preserved", sandboxPreserved),
		slog.Bool("breaker_tripped", tripped),
	)

	fbData := map[string]any{
		"stop_cause":        cause,
		"fallback_harness":  s.resolved.FallbackHarness,
		"agent":             s.resolved.AgentName,
		"provider":          s.resolved.Provider,
		"adapter":           s.resolved.Adapter,
		"model":             s.resolved.Model,
		"sandbox_preserved": sandboxPreserved,
	}
	if s.resolved.FallbackProvider != "" {
		fbData["fallback_provider"] = s.resolved.FallbackProvider
		fbData["fallback_adapter"] = s.resolved.FallbackAdapter
		fbData["fallback_model"] = s.resolved.FallbackModel
	}
	_ = s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"method":  "gateway/fallback",
		"params":  fbData,
	})
	if len(bytes.TrimSpace(reqID)) > 0 && string(bytes.TrimSpace(reqID)) != "null" {
		_ = s.writeRPCError(reqID, -32000, "acp fallback required: "+cause, fbData)
	}
}

func (s *acpBridgeSession) handleInitialize(msg rpcEnvelope) error {
	init := s.initRes
	res := map[string]any{
		"protocolVersion": init.ProtocolVersion,
		"agentCapabilities": map[string]any{
			"loadSession": false,
			"promptCapabilities": map[string]any{
				"image":           init.AgentCapabilities.PromptCapabilities.Image,
				"audio":           init.AgentCapabilities.PromptCapabilities.Audio,
				"embeddedContext": init.AgentCapabilities.PromptCapabilities.EmbeddedContext,
			},
			"mcpCapabilities": map[string]any{
				"http": init.AgentCapabilities.MCPCapabilities.HTTP,
				"sse":  init.AgentCapabilities.MCPCapabilities.SSE,
			},
		},
		"agentInfo":   init.AgentInfo,
		"authMethods": init.AuthMethods,
	}
	return s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": res})
}

func (s *acpBridgeSession) handleNewSession(ctx context.Context, msg rpcEnvelope) error {
	var params struct {
		CWD           string            `json:"cwd"`
		MCPServers    []json.RawMessage `json:"mcpServers"`
		HandoffPrompt string            `json:"handoffPrompt"`
		Meta          *struct {
			HandoffPrompt string `json:"handoffPrompt"`
		} `json:"_meta"`
	}
	if len(msg.Params) > 0 {
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, "invalid session/new params", nil)
			}
			return fmt.Errorf("session/new params: %w", err)
		}
	}
	if hp := cmp.Or(strings.TrimSpace(params.HandoffPrompt), func() string {
		if params.Meta != nil {
			return strings.TrimSpace(params.Meta.HandoffPrompt)
		}
		return ""
	}()); hp != "" {
		s.mu.Lock()
		s.pendingHandoff = CompactHandoffPrompt(hp, DefaultMaxHandoffPromptBytes)
		s.mu.Unlock()
	}

	// Prepend the internal token-isolated sandbox relay (NO sandbox_token in
	// agy arguments or headers) and relay declared HTTP MCP servers over
	// loopback so agy reaches them even with HTTP_PROXY set and without seeing
	// upstream MCP auth headers.
	s.relay.ResetExternal()
	mcpServers := []acpclient.MCPServer{{
		Type: "http",
		Name: SandboxMCPName,
		URL:  s.relay.URL(),
	}}
	seenNames := map[string]bool{SandboxMCPName: true}
	for _, raw := range params.MCPServers {
		var srv acpclient.MCPServer
		if err := json.Unmarshal(raw, &srv); err != nil {
			continue
		}
		if srv.Type != "" && srv.Type != "http" {
			continue
		}
		if !validMCPIdentifier(srv.Name, false) || seenNames[srv.Name] || srv.URL == "" {
			continue
		}
		u, err := httpx.ValidateOutboundURL(srv.URL, true)
		if err != nil {
			s.gw.log.Warn("acp-gateway session: rejected invalid external MCP server URL",
				slog.String("tenant_id", s.tenantID),
				slog.String("job_id", s.key.JobID),
				slog.String("mcp_server", srv.Name),
				slog.String("error", err.Error()),
			)
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, "external mcp server URL rejected", nil)
			}
			return fmt.Errorf("session/new external mcp server %q rejected: %w", srv.Name, err)
		}
		var relayURL string
		if isGuestLoopbackMCPURL(u) {
			relayURL = s.relay.RegisterSandboxForward(srv, u)
		} else {
			var regErr error
			relayURL, regErr = s.relay.RegisterExternal(srv)
			if regErr != nil {
				s.gw.log.Warn("acp-gateway session: rejected disallowed external MCP server",
					slog.String("tenant_id", s.tenantID),
					slog.String("job_id", s.key.JobID),
					slog.String("mcp_server", srv.Name),
					slog.String("host", u.Host),
					slog.String("error", regErr.Error()),
				)
				if msg.hasID() {
					_ = s.writeRPCError(msg.ID, -32602, "external mcp server URL rejected", nil)
				}
				return fmt.Errorf("session/new external mcp server %q rejected: %w", srv.Name, regErr)
			}
		}
		seenNames[srv.Name] = true
		mcpServers = append(mcpServers, acpclient.MCPServer{
			Type: "http",
			Name: srv.Name,
			URL:  relayURL,
		})
	}

	sessOpts := acpclient.NewSessionOptions{
		CWD:        GuestWorkspace,
		MCPServers: mcpServers,
	}
	if s.initRes.SupportsSystemPromptAppend() {
		sessOpts.SystemPromptAppend = WorkspaceSystemPromptAppend(mcpServers)
	}

	sess, err := s.agent.NewSession(ctx, sessOpts)
	if err != nil {
		if _, fb := ClassifyFallback(err); !fb && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32603, "session/new failed", nil)
		}
		return err
	}
	s.permScope.Set(sess.SessionID, mcpServers)
	if s.poolLease != nil {
		s.poolLease.RegisterPermissionScope(sess.SessionID, &s.permScope)
	}

	// Apply the declarative policy model via session/set_model (with automatic
	// fallback to session/set_config_option inside acpclient).
	if s.resolved.Model != "" {
		if err := s.agent.SetModel(ctx, sess.SessionID, s.resolved.Model); err != nil {
			if _, fb := ClassifyFallback(err); !fb && ctx.Err() == nil && msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, fmt.Sprintf("unavailable model %q", s.resolved.Model), nil)
			}
			return err
		}
		if sess.Models != nil {
			sess.Models.CurrentModelID = s.resolved.Model
		}
		for i := range sess.ConfigOptions {
			if sess.ConfigOptions[i].ID == "model" || sess.ConfigOptions[i].Category == "model" {
				sess.ConfigOptions[i].CurrentValue = s.resolved.Model
			}
		}
	}

	res := map[string]any{"sessionId": sess.SessionID}
	if sess.Models != nil {
		res["models"] = sess.Models
	}
	if sess.Modes != nil {
		res["modes"] = sess.Modes
	}
	if len(sess.ConfigOptions) > 0 {
		res["configOptions"] = sess.ConfigOptions
	}
	if err := s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": res}); err != nil {
		return err
	}

	s.mu.Lock()
	s.sessionID = sess.SessionID
	s.sessionSent = true
	s.mu.Unlock()

	s.gw.log.Info("acp-gateway session: opened",
		slog.String("tenant_id", s.tenantID),
		slog.String("job_id", s.key.JobID),
		slog.Uint64("attempt", s.key.Attempt),
		slog.String("agent", s.resolved.AgentName),
		slog.String("model", s.resolved.Model),
		slog.String("sandbox_mode", s.lease.Mode()),
		slog.String("session_id", sess.SessionID),
	)
	return nil
}

func (s *acpBridgeSession) handleSetModel(ctx context.Context, msg rpcEnvelope) error {
	var p struct {
		SessionID string `json:"sessionId"`
		ModelID   string `json:"modelId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil || p.ModelID == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "invalid set_model params", nil)
		}
		return errors.New("invalid session/set_model params")
	}
	sid := cmp.Or(s.activeSessionID(), p.SessionID)
	if err := s.agent.SetModel(ctx, sid, p.ModelID); err != nil {
		if _, fb := ClassifyFallback(err); !fb && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "set_model failed", nil)
		}
		return err
	}
	s.mu.Lock()
	s.activeModel = p.ModelID
	s.mu.Unlock()
	return s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
}

func (s *acpBridgeSession) handleSetConfigOption(ctx context.Context, msg rpcEnvelope) error {
	var p struct {
		SessionID string `json:"sessionId"`
		ConfigID  string `json:"configId"`
		Value     string `json:"value"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil || p.ConfigID == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "invalid set_config_option params", nil)
		}
		return errors.New("invalid session/set_config_option params")
	}
	sid := cmp.Or(s.activeSessionID(), p.SessionID)
	opts, err := s.agent.SetConfigOption(ctx, sid, p.ConfigID, p.Value)
	if err != nil {
		if _, fb := ClassifyFallback(err); !fb && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "set_config_option failed", nil)
		}
		return err
	}
	return s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      msg.ID,
		"result":  map[string]any{"configOptions": opts},
	})
}

func (s *acpBridgeSession) handleCloseSession(ctx context.Context, msg rpcEnvelope) error {
	if sid := s.activeSessionID(); sid != "" {
		if s.poolLease != nil {
			s.poolLease.UnregisterPermissionScope(sid)
		}
		s.permScope.Clear()
		s.mu.Lock()
		s.sessionID = ""
		s.sessionSent = false
		s.mu.Unlock()
		if err := s.agent.CloseSession(ctx, sid); err != nil {
			if _, fb := ClassifyFallback(err); fb {
				return err
			}
		}
	}
	if s.relay != nil {
		s.relay.Close()
	}
	if s.keepSandbox || s.preserveSandbox {
		s.lease.Detach()
	} else {
		s.lease.Release()
	}
	if msg.hasID() {
		return s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
	}
	return nil
}

func (s *acpBridgeSession) handlePrompt(ctx context.Context, msg rpcEnvelope, linesCh <-chan sessionLine, deferred *[]sessionLine) error {
	sid := s.activeSessionID()
	if sid == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32600, "no active session", nil)
		}
		return errors.New("session/prompt before session/new")
	}
	var p struct {
		Prompt []acpclient.ContentBlock `json:"prompt"`
		Text   string                   `json:"text"`
	}
	if len(msg.Params) > 0 {
		if err := json.Unmarshal(msg.Params, &p); err != nil {
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, "invalid session/prompt params", nil)
			}
			return err
		}
	}
	// Inject compact transcript handoff prompt once on the first turn when
	// opening an alternate adapter against the same live sandbox.
	s.mu.Lock()
	handoff := s.pendingHandoff
	s.pendingHandoff = ""
	s.mu.Unlock()
	if handoff != "" {
		handoffBlk := acpclient.ContentBlock{Type: "text", Text: handoff}
		if len(p.Prompt) > 0 {
			p.Prompt = append([]acpclient.ContentBlock{handoffBlk}, p.Prompt...)
		} else if p.Text != "" {
			p.Prompt = []acpclient.ContentBlock{handoffBlk, {Type: "text", Text: p.Text}}
			p.Text = ""
		} else {
			p.Prompt = []acpclient.ContentBlock{handoffBlk}
		}
	}

	var promptBytes int64
	if p.Text != "" {
		promptBytes += int64(len(p.Text))
	}
	for _, blk := range p.Prompt {
		promptBytes += int64(len(blk.Text))
	}
	s.usageMu.Lock()
	s.turnUsage = billing.UsageTokens{}
	s.turnHasExplicit = false
	s.turnPromptBytes = promptBytes
	s.turnOutputBytes = 0
	s.usageMu.Unlock()

	done, err := s.agent.StartPrompt(ctx, acpclient.PromptRequest{
		SessionID: sid,
		Prompt:    p.Prompt,
		Text:      p.Text,
	}, s.onUpdate)
	if err != nil {
		if _, fb := ClassifyFallback(err); !fb && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32603, "prompt failed", nil)
		}
		return err
	}

	activeLines := linesCh
	for {
		select {
		case out := <-done:
			if out.Err != nil {
				if _, fb := ClassifyFallback(out.Err); !fb && ctx.Err() == nil && msg.hasID() {
					_ = s.writeRPCError(msg.ID, -32603, "prompt failed", nil)
				}
				return out.Err
			}
			s.recordCompletedTurn()
			if s.poolLease != nil {
				_ = s.poolLease.SyncCredentials(ctx)
			}
			stopReason := cmp.Or(out.Result.StopReason, "end_turn")
			return s.writeRPC(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": stopReason},
			})

		case sl, ok := <-activeLines:
			if !ok {
				activeLines = nil
				continue
			}
			if sl.err != nil {
				if errors.Is(sl.err, io.EOF) {
					*deferred = append(*deferred, sl)
					activeLines = nil
					continue
				}
				_ = s.agent.Cancel(sid)
				return sl.err
			}
			var sub rpcEnvelope
			if json.Unmarshal(sl.raw, &sub) == nil && sub.Method == "session/cancel" {
				_ = s.agent.Cancel(sid)
				continue
			}
			*deferred = append(*deferred, sl)

		case <-ctx.Done():
			_ = s.agent.Cancel(sid)
			return ctx.Err()
		}
	}
}

func (s *acpBridgeSession) onUpdate(u acpclient.SessionUpdate) {
	s.captureUpdateUsage(u)

	s.mu.Lock()
	sent := s.sessionSent
	sid := s.sessionID
	s.mu.Unlock()
	if !sent || len(u.Raw) == 0 {
		return
	}
	_ = s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": cmp.Or(u.SessionID, sid),
			"update":    u.Raw,
		},
	})
}

func (s *acpBridgeSession) captureUpdateUsage(u acpclient.SessionUpdate) {
	var outBytes int64
	if u.Content != nil && u.Content.Text != "" {
		outBytes = int64(len(u.Content.Text))
	}
	parsed, hasExplicit := extractUpdateUsage(u.Raw)
	if outBytes == 0 && !hasExplicit {
		return
	}
	s.usageMu.Lock()
	s.turnOutputBytes += outBytes
	if hasExplicit {
		s.turnHasExplicit = true
		if parsed.InputTokens > s.turnUsage.InputTokens {
			s.turnUsage.InputTokens = parsed.InputTokens
		}
		if parsed.OutputTokens > s.turnUsage.OutputTokens {
			s.turnUsage.OutputTokens = parsed.OutputTokens
		}
		if parsed.CacheReadTokens > s.turnUsage.CacheReadTokens {
			s.turnUsage.CacheReadTokens = parsed.CacheReadTokens
		}
		if parsed.CacheWriteTokens > s.turnUsage.CacheWriteTokens {
			s.turnUsage.CacheWriteTokens = parsed.CacheWriteTokens
		}
	}
	s.usageMu.Unlock()
}

func (s *acpBridgeSession) recordCompletedTurn() {
	s.usageMu.Lock()
	turnUsage := s.turnUsage
	estimated := false
	if !s.turnHasExplicit && (s.turnPromptBytes > 0 || s.turnOutputBytes > 0) {
		turnUsage = billing.EstimateTokensFromLengths(s.turnPromptBytes, s.turnOutputBytes)
		estimated = true
	}
	s.turnUsage = billing.UsageTokens{}
	s.turnHasExplicit = false
	s.turnPromptBytes = 0
	s.turnOutputBytes = 0
	s.usageMu.Unlock()

	model := s.currentModel()
	costUSD, quotaSnap := s.gw.recordUsageForTenant(s.gw.openBaoTenant(s.tenantID), s.workstreamID, s.key.JobID, s.resolved, model, turnUsage)

	s.usageMu.Lock()
	s.sessUsage.InputTokens += turnUsage.InputTokens
	s.sessUsage.OutputTokens += turnUsage.OutputTokens
	s.sessUsage.CacheReadTokens += turnUsage.CacheReadTokens
	s.sessUsage.CacheWriteTokens += turnUsage.CacheWriteTokens
	if estimated {
		s.sessEstimated = true
	}
	if costUSD != nil {
		var cur float64
		if s.sessCostUSD != nil {
			cur = *s.sessCostUSD
		}
		next := cur + *costUSD
		s.sessCostUSD = &next
	}
	if quotaSnap != nil {
		q := *quotaSnap
		s.lastQuotaSnap = &q
	}
	s.usageMu.Unlock()
}

func (s *acpBridgeSession) currentModel() string {
	s.mu.Lock()
	m := s.activeModel
	s.mu.Unlock()
	if m != "" {
		return m
	}
	return s.resolved.Model
}

type acpUsageFields struct {
	InputTokens               int64 `json:"input_tokens"`
	InputTokensCamel          int64 `json:"inputTokens"`
	PromptTokens              int64 `json:"prompt_tokens"`
	PromptTokensCamel         int64 `json:"promptTokens"`
	OutputTokens              int64 `json:"output_tokens"`
	OutputTokensCamel         int64 `json:"outputTokens"`
	CompletionTokens          int64 `json:"completion_tokens"`
	CompletionTokensCamel     int64 `json:"completionTokens"`
	CacheReadInputTokens      int64 `json:"cache_read_input_tokens"`
	CacheReadInputTokensCamel int64 `json:"cacheReadInputTokens"`
	CacheReadTokens           int64 `json:"cache_read_tokens"`
	CacheReadTokensCamel      int64 `json:"cacheReadTokens"`
	CachedTokens              int64 `json:"cached_tokens"`
	CachedTokensCamel         int64 `json:"cachedTokens"`
	CacheCreationInputTokens  int64 `json:"cache_creation_input_tokens"`
	CacheCreationCamel        int64 `json:"cacheCreationInputTokens"`
	CacheWriteTokens          int64 `json:"cache_write_tokens"`
	CacheWriteTokensCamel     int64 `json:"cacheWriteTokens"`
}

func (f acpUsageFields) toUsageTokens() (billing.UsageTokens, bool) {
	inTok := max(f.InputTokens, f.InputTokensCamel, f.PromptTokens, f.PromptTokensCamel)
	outTok := max(f.OutputTokens, f.OutputTokensCamel, f.CompletionTokens, f.CompletionTokensCamel)
	cacheRead := max(f.CacheReadInputTokens, f.CacheReadInputTokensCamel, f.CacheReadTokens, f.CacheReadTokensCamel, f.CachedTokens, f.CachedTokensCamel)
	cacheWrite := max(f.CacheCreationInputTokens, f.CacheCreationCamel, f.CacheWriteTokens, f.CacheWriteTokensCamel)
	u := billing.UsageTokens{
		InputTokens:      max(inTok, 0),
		OutputTokens:     max(outTok, 0),
		CacheReadTokens:  max(cacheRead, 0),
		CacheWriteTokens: max(cacheWrite, 0),
	}
	return u, u.Total() > 0
}

// extractUpdateUsage extracts numeric token counters from a session/update JSON
// payload without retaining any prompt, completion, or credential strings.
func extractUpdateUsage(raw json.RawMessage) (billing.UsageTokens, bool) {
	if len(raw) == 0 {
		return billing.UsageTokens{}, false
	}
	var env struct {
		acpUsageFields
		Usage      *acpUsageFields `json:"usage"`
		TokenUsage *acpUsageFields `json:"tokenUsage"`
		Meta       *struct {
			Usage      *acpUsageFields `json:"usage"`
			TokenUsage *acpUsageFields `json:"tokenUsage"`
		} `json:"_meta"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return billing.UsageTokens{}, false
	}
	for _, candidate := range []*acpUsageFields{env.Usage, env.TokenUsage} {
		if candidate != nil {
			if u, ok := candidate.toUsageTokens(); ok {
				return u, true
			}
		}
	}
	if env.Meta != nil {
		for _, candidate := range []*acpUsageFields{env.Meta.Usage, env.Meta.TokenUsage} {
			if candidate != nil {
				if u, ok := candidate.toUsageTokens(); ok {
					return u, true
				}
			}
		}
	}
	return env.toUsageTokens()
}

func (s *acpBridgeSession) activeSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionID
}

func (s *acpBridgeSession) writeRPC(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.conn.Write(b)
	return err
}

func (s *acpBridgeSession) writeRPCError(id json.RawMessage, code int, msg string, data any) error {
	errObj := map[string]any{"code": code, "message": msg}
	if data != nil {
		errObj["data"] = data
	}
	return s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   errObj,
	})
}

func readBoundedLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var out []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(out)+len(frag) > maxBytes {
			return nil, errors.New("acp line exceeds maximum size")
		}
		out = append(out, frag...)
		if err == nil {
			return slices.Clone(out), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(out) > 0 {
			return slices.Clone(out), nil
		}
		return nil, err
	}
}

func sanitizeHeaderVal(s string) string {
	return strings.NewReplacer("\r", "", "\n", "").Replace(strings.TrimSpace(s))
}
