package engineering

import (
	"archive/tar"
	"bufio"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/sandboxmcp"
)

const (
	acpSessionProtocol = "acp-gateway-stdio/1"
	acpSessionPath     = "/v1/acp/session"

	headerWorkstreamID    = "X-Ortus-Workstream-ID"
	headerPolicy          = "X-Ortus-Policy"
	headerProvider        = "X-Ortus-Provider"
	headerModelRequest    = "X-Ortus-Model"
	headerPrincipal       = "X-Ortus-Principal"
	headerDelegatedBy     = "X-Ortus-Delegated-By"
	headerPrincipalGroups = "X-Ortus-Groups"
	headerSessionMode     = "X-Ortus-Session-Mode"
	headerWorker          = "X-Ortus-Worker"
	headerRole            = "X-Ortus-Role"
	headerHarness         = "X-Ortus-Harness"
	headerStopCause       = "X-ACP-Stop-Cause"

	defaultACPDialTimeout = 20 * time.Second
	defaultACPTurnTimeout = 30 * time.Minute
	acpTunnelPingInterval = 30 * time.Second
	maxACPRPCLineBytes    = 10 << 20
)

// ACPGatewayExecutor implements [SessionExecutor] over centralized control-plane
// acp-gateway: exposing /workspace-confined sandboxmcp via outbound reverse
// tunnel (smolvm) or cluster-internal HTTP registration (gVisor/k8s-sandbox),
// driving ACP JSON-RPC on GET /v1/acp/session, and failing over cleanly on
// quota_exceeded or auth_required.
type ACPGatewayExecutor struct {
	GatewayURL     string
	SandboxURL     string
	TokenFile      string
	ControlToken   secret.Secret // optional test override; production reads TokenFile
	TLS            *tls.Config
	HTTPClient     *http.Client
	IdentityHeader string
	WorkerID       string
	TenantID       string
	Policy         string
	Role           string
	Harness        string
	SandboxMode    string // "tunnel" or "http"
	ListenAddr     string
	AdvertiseHost  string
	TurnTimeout    time.Duration
	DialTimeout    time.Duration

	Git    string
	Commit func(ctx context.Context, spec StorySpec, root, branch string) (string, error)
	Export func(ctx context.Context, spec StorySpec, root, branch string) (string, error)

	// MachineFactory creates an isolated sandbox machine (smolvm or k8s-sandbox)
	// mapped to space.RootDir. Required: when nil, RunSession fails closed rather
	// than falling back to host OS execution.
	MachineFactory func(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (machine.Machine, func(), error)

	// Fallback handles sessions when acp-gateway returns 503 (breaker open) or
	// signals gateway/fallback (-32000). When nil and FallbackCommand is set,
	// RunSession executes FallbackCommand inside the same workspace machine.
	Fallback        SessionExecutor
	FallbackCommand []string
	FallbackEnv     []string
}

// RunSession exposes the prepared workspace via sandboxmcp, executes the story's
// ACP session on acp-gateway (falling back to opencode/Fallback when quota or
// auth fails centrally), reads .ao/status, commits changes, and exports the branch.
func (e *ACPGatewayExecutor) RunSession(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (ExecutionOutput, error) {
	if space.RootDir == "" {
		return ExecutionOutput{}, errors.New("engineering: the workspace is not prepared")
	}
	if spec.Branch != "" && !validBranchName(spec.Branch) {
		return ExecutionOutput{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if err := ctx.Err(); err != nil {
		return ExecutionOutput{}, err
	}
	if strings.TrimSpace(e.GatewayURL) == "" {
		return ExecutionOutput{}, errors.New("engineering: acp_gateway URL is required")
	}
	token, err := e.resolveControlToken()
	if err != nil {
		return ExecutionOutput{}, err
	}

	m, cleanupMachine, err := e.openMachine(ctx, ws, spec, space)
	if err != nil {
		return ExecutionOutput{}, err
	}
	defer cleanupMachine()

	isolatedMachine := e.MachineFactory != nil
	if isolatedMachine {
		if err := syncWorkspaceToMachine(ctx, m, space.RootDir, spec); err != nil {
			return ExecutionOutput{}, fmt.Errorf("engineering: hydrate sandbox workspace: %w", err)
		}
	}

	attempt := max(1, ws.Attempt)
	jobID := firstNonEmpty(ws.WorkstreamID, ws.RunID, spec.StoryID)
	dispatchID := fmt.Sprintf("hatchet-%s-%d", jobID, attempt)
	tenantID := firstNonEmpty(strings.TrimSpace(ws.TenantID), cp.TenantIDFromContext(ctx), strings.TrimSpace(e.TenantID))
	if tenantID != "" {
		ctx = cp.WithTenantID(ctx, tenantID)
	}

	exp, err := e.startSandboxExposure(ctx, m, token, tenantID, dispatchID, jobID, attempt)
	if err != nil {
		return ExecutionOutput{}, err
	}
	defer exp.close()

	turnTimeout := e.TurnTimeout
	if turnTimeout <= 0 {
		turnTimeout = defaultACPTurnTimeout
	}
	turnCtx, cancelTurn := context.WithTimeout(ctx, turnTimeout)
	defer cancelTurn()

	sessID, transcript, fbCause, err := e.runGatewaySession(turnCtx, token, tenantID, dispatchID, jobID, attempt, ws, spec)
	// Purge single-use sandbox_token and tear down sandboxmcp exposure immediately
	// after the ACP gateway turn ends or before running in-workspace fallback.
	exp.close()

	if fbCause != "" {
		return e.runFallback(ctx, m, isolatedMachine, ws, spec, space, jobID, fbCause)
	}
	if err != nil {
		return ExecutionOutput{}, err
	}

	if isolatedMachine {
		if err := syncWorkspaceFromMachine(ctx, m, spec, space.RootDir, e.Git); err != nil {
			return ExecutionOutput{}, fmt.Errorf("engineering: sync sandbox workspace: %w", err)
		}
	}

	out := ExecutionOutput{
		SessionID:  firstNonEmpty(sessID, fmt.Sprintf("%s-%s", jobID, spec.Branch)),
		Branch:     spec.Branch,
		Transcript: transcript,
		Summary:    firstNonEmpty(spec.Title, spec.StoryID),
	}
	return e.finalizeOutput(ctx, spec, space, out)
}

func (e *ACPGatewayExecutor) finalizeOutput(ctx context.Context, spec StorySpec, space deliverable.Workspace, out ExecutionOutput) (ExecutionOutput, error) {
	se := &SandboxExecutor{
		Git:     e.Git,
		Timeout: e.TurnTimeout,
		Commit:  e.Commit,
		Export:  e.Export,
	}
	status, err := se.status(ctx, space.RootDir)
	if err != nil {
		return out, err
	}
	reason := stopReason(status)
	if reason != "" && reason != "stopped" {
		out.StopReason = reason
		return out, nil
	}
	head, err := se.head(ctx, spec, space.RootDir)
	if err != nil {
		return out, err
	}
	out.HeadSHA = head
	if reason != "" {
		return out, fmt.Errorf("%w: the sandbox reported %q", ErrSandboxStopped, status)
	}
	if se.Export != nil {
		ref, err := se.Export(ctx, spec, space.RootDir, spec.Branch)
		if err != nil {
			return out, err
		}
		out.SnapshotRef = ref
	}
	return out, nil
}

func (e *ACPGatewayExecutor) runFallback(ctx context.Context, m machine.Machine, isolatedMachine bool, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace, jobID, cause string) (ExecutionOutput, error) {
	if e.Fallback != nil {
		out, err := e.Fallback.RunSession(ctx, ws, spec, space)
		if err == nil && out.StopReason == "" && out.HeadSHA == "" {
			out.StopReason = cause
		}
		return out, err
	}
	if len(e.FallbackCommand) > 0 {
		sessID, transcript, err := e.runCommandFallback(ctx, m, ws, spec)
		if err != nil {
			return ExecutionOutput{}, fmt.Errorf("engineering: acp fallback after %s: %w", cause, err)
		}
		if isolatedMachine {
			if err := syncWorkspaceFromMachine(ctx, m, spec, space.RootDir, e.Git); err != nil {
				return ExecutionOutput{}, fmt.Errorf("engineering: sync sandbox workspace after fallback: %w", err)
			}
		}
		out := ExecutionOutput{
			SessionID:  firstNonEmpty(sessID, fmt.Sprintf("fallback-%s", jobID)),
			Branch:     spec.Branch,
			Transcript: transcript,
			Summary:    firstNonEmpty(spec.Title, spec.StoryID) + " (fallback: " + cause + ")",
		}
		return e.finalizeOutput(ctx, spec, space, out)
	}
	return ExecutionOutput{
		SessionID:  fmt.Sprintf("%s-%s", jobID, spec.Branch),
		Branch:     spec.Branch,
		Summary:    firstNonEmpty(spec.Title, spec.StoryID),
		StopReason: cause,
	}, nil
}

func (e *ACPGatewayExecutor) resolveControlToken() (string, error) {
	if tok := strings.TrimSpace(e.ControlToken.Expose()); tok != "" {
		return tok, nil
	}
	if strings.TrimSpace(e.TokenFile) == "" {
		return "", errors.New("engineering: acp_gateway token_file is required")
	}
	b, err := os.ReadFile(e.TokenFile) // #nosec G304 -- operator-configured secret path
	if err != nil {
		return "", fmt.Errorf("engineering: read acp_gateway token_file: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	clear(b)
	if tok == "" {
		return "", fmt.Errorf("engineering: acp_gateway token_file %s is empty", e.TokenFile)
	}
	return tok, nil
}

func (e *ACPGatewayExecutor) openMachine(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (machine.Machine, func(), error) {
	if e.MachineFactory == nil {
		return nil, nil, errors.New("engineering: acp_gateway requires an isolated sandbox MachineFactory (host OS execution fallback is forbidden)")
	}
	return e.MachineFactory(ctx, ws, spec, space)
}

type gatewayExposure struct {
	srv          *sandboxmcp.Server
	httpSrv      *http.Server
	mux          *flows.TunnelMux
	stopKeepCh   chan struct{}
	bgWG         sync.WaitGroup
	deregisterFn func()
	closeOnce    sync.Once
}

func (g *gatewayExposure) close() {
	if g == nil {
		return
	}
	g.closeOnce.Do(func() {
		if g.srv != nil {
			g.srv.PurgeToken()
		}
		if g.stopKeepCh != nil {
			close(g.stopKeepCh)
		}
		if g.httpSrv != nil {
			_ = g.httpSrv.Close()
		}
		if g.mux != nil {
			_ = g.mux.Close()
		}
		if g.srv != nil {
			_ = g.srv.Close()
		}
		g.bgWG.Wait()
		if g.deregisterFn != nil {
			g.deregisterFn()
		}
	})
}

func (e *ACPGatewayExecutor) sandboxBaseURL() string {
	return firstNonEmpty(strings.TrimSpace(e.SandboxURL), strings.TrimSpace(e.GatewayURL))
}

func (e *ACPGatewayExecutor) effectiveSandboxMode() string {
	switch e.SandboxMode {
	case protocol.SandboxTunnelModeHTTP, protocol.SandboxTunnelModeTunnel:
		return e.SandboxMode
	default:
		if strings.TrimSpace(e.AdvertiseHost) != "" || strings.TrimSpace(e.ListenAddr) != "" {
			return protocol.SandboxTunnelModeHTTP
		}
		return protocol.SandboxTunnelModeTunnel
	}
}

func (e *ACPGatewayExecutor) startSandboxExposure(ctx context.Context, m machine.Machine, authToken, tenantID, dispatchID, jobID string, attempt int) (*gatewayExposure, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("engineering: sandbox token: %w", err)
	}
	tokBytes := make([]byte, hex.EncodedLen(len(raw)))
	hex.Encode(tokBytes, raw[:])
	clear(raw[:])
	defer clear(tokBytes)

	srv, err := sandboxmcp.New(sandboxmcp.Options{
		Machine: m,
		Token:   secret.New(string(tokBytes)),
	})
	if err != nil {
		return nil, err
	}

	switch e.effectiveSandboxMode() {
	case protocol.SandboxTunnelModeTunnel:
		return e.startTunnelExposure(ctx, srv, tokBytes, authToken, tenantID, dispatchID, jobID, attempt)
	case protocol.SandboxTunnelModeHTTP:
		return e.startHTTPExposure(ctx, srv, tokBytes, authToken, tenantID, dispatchID, jobID, attempt)
	default:
		_ = srv.Close()
		return nil, fmt.Errorf("engineering: unknown sandbox mode %q", e.SandboxMode)
	}
}

func (e *ACPGatewayExecutor) startTunnelExposure(ctx context.Context, srv *sandboxmcp.Server, tokBytes []byte, authToken, tenantID, dispatchID, jobID string, attempt int) (*gatewayExposure, error) {
	base, err := url.Parse(e.sandboxBaseURL())
	if err != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("engineering: sandbox tunnel URL: %w", err)
	}
	target := flows.SandboxTunnelURL(base, dispatchID, jobID, attempt)
	h := http.Header{}
	h.Set("Authorization", "Bearer "+authToken)
	h.Set(protocol.ProtocolHeader, strconv.Itoa(protocol.Version))
	h.Set(protocol.DispatchIDHeader, dispatchID)
	h.Set(protocol.OrtusDispatchIDHeader, dispatchID)
	h.Set(protocol.OrtusJobIDHeader, jobID)
	h.Set(protocol.OrtusAttemptHeader, strconv.Itoa(attempt))
	h.Set(protocol.OrtusSandboxTokenHeader, string(tokBytes))
	if tenantID != "" {
		h.Set(cp.HeaderTenantID, tenantID)
	}
	if e.WorkerID != "" {
		idHdr := cmp.Or(strings.TrimSpace(e.IdentityHeader), protocol.DefaultIdentityHeader)
		h.Set(idHdr, e.WorkerID)
	}

	dialCtx, cancel := context.WithTimeout(ctx, e.dialTimeout())
	mux, err := flows.DialSandboxTunnel(dialCtx, target, h, e.TLS)
	cancel()
	if err != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("engineering: dial sandbox tunnel: %w", err)
	}

	exp := &gatewayExposure{
		srv:        srv,
		mux:        mux,
		stopKeepCh: make(chan struct{}),
	}
	exp.httpSrv = &http.Server{
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	ln := mux.Listener()
	exp.bgWG.Go(func() { _ = exp.httpSrv.Serve(ln) })
	exp.bgWG.Go(func() {
		ticker := time.NewTicker(acpTunnelPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := mux.Ping(); err != nil {
					return
				}
			case <-mux.Done():
				srv.PurgeToken()
				return
			case <-exp.stopKeepCh:
				return
			}
		}
	})
	return exp, nil
}

func (e *ACPGatewayExecutor) startHTTPExposure(ctx context.Context, srv *sandboxmcp.Server, tokBytes []byte, authToken, tenantID, dispatchID, jobID string, attempt int) (*gatewayExposure, error) {
	listenAddr, advHost := resolveClusterListen(e.ListenAddr, e.AdvertiseHost)
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", listenAddr)
	if err != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("engineering: sandboxmcp listen %s: %w", listenAddr, err)
	}
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		_ = srv.Close()
		return nil, err
	}
	endpointURL := "http://" + net.JoinHostPort(advHost, port) + "/mcp"

	exp := &gatewayExposure{srv: srv}
	exp.httpSrv = &http.Server{
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	exp.bgWG.Go(func() { _ = exp.httpSrv.Serve(ln) })

	base, err := url.Parse(e.sandboxBaseURL())
	if err != nil {
		exp.close()
		return nil, fmt.Errorf("engineering: sandbox register URL: %w", err)
	}
	regURL := flows.SandboxRegisterURL(base)

	deregister := func() {
		u, uerr := url.Parse(regURL)
		if uerr != nil {
			return
		}
		q := u.Query()
		q.Set("dispatch_id", dispatchID)
		q.Set("job_id", jobID)
		q.Set("attempt", strconv.Itoa(attempt))
		if tenantID != "" {
			q.Set("tenant_id", tenantID)
		}
		u.RawQuery = q.Encode()
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		req, rerr := http.NewRequestWithContext(dctx, http.MethodDelete, u.String(), nil)
		if rerr != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+authToken)
		if tenantID != "" {
			req.Header.Set(cp.HeaderTenantID, tenantID)
		}
		if resp, derr := e.httpClient().Do(req); derr == nil { // #nosec G704 -- operator-configured gateway URL
			_ = resp.Body.Close()
		}
	}

	regBody := map[string]any{
		"dispatch_id":   dispatchID,
		"job_id":        jobID,
		"attempt":       attempt,
		"endpoint_url":  endpointURL,
		"sandbox_token": string(tokBytes),
	}
	if tenantID != "" {
		regBody["tenant_id"] = tenantID
	}
	payload, err := json.Marshal(regBody)
	if err != nil {
		exp.close()
		return nil, err
	}
	defer clear(payload)

	rctx, cancel := context.WithTimeout(ctx, e.dialTimeout())
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, regURL, bytes.NewReader(payload))
	if err != nil {
		exp.close()
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+authToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.OrtusDispatchIDHeader, dispatchID)
	req.Header.Set(protocol.OrtusJobIDHeader, jobID)
	req.Header.Set(protocol.OrtusAttemptHeader, strconv.Itoa(attempt))
	if tenantID != "" {
		req.Header.Set(cp.HeaderTenantID, tenantID)
	}

	exp.deregisterFn = deregister
	resp, err := e.httpClient().Do(req) // #nosec G704 -- operator-configured gateway URL
	if err != nil {
		exp.close()
		return nil, fmt.Errorf("engineering: register sandboxmcp: %w", err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			exp.deregisterFn = nil
		}
		exp.close()
		return nil, fmt.Errorf("engineering: register sandboxmcp HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return exp, nil
}

func resolveClusterListen(listenAddr, advHost string) (string, string) {
	listenAddr = strings.TrimSpace(listenAddr)
	advHost = strings.TrimSpace(advHost)
	podIP := strings.TrimSpace(os.Getenv("POD_IP"))
	if listenAddr != "" {
		if advHost == "" {
			if h, _, err := net.SplitHostPort(listenAddr); err == nil && h != "" && h != "0.0.0.0" && h != "::" {
				advHost = h
			} else if podIP != "" {
				advHost = podIP
			} else {
				advHost = "127.0.0.1"
			}
		}
		return listenAddr, advHost
	}
	if advHost != "" {
		if addr, err := netip.ParseAddr(advHost); err == nil && addr.IsLoopback() {
			return net.JoinHostPort(advHost, "0"), advHost
		}
		if strings.EqualFold(advHost, "localhost") {
			return "127.0.0.1:0", advHost
		}
		if podIP != "" {
			return net.JoinHostPort(podIP, "0"), advHost
		}
		return "0.0.0.0:0", advHost
	}
	if podIP != "" {
		return net.JoinHostPort(podIP, "0"), podIP
	}
	return "127.0.0.1:0", "127.0.0.1"
}

func (e *ACPGatewayExecutor) httpClient() *http.Client {
	if e.HTTPClient != nil {
		return e.HTTPClient
	}
	if e.TLS != nil {
		return &http.Client{Transport: &http.Transport{TLSClientConfig: e.TLS.Clone()}}
	}
	return defaultACPHTTPClient
}

var defaultACPHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	},
}

func (e *ACPGatewayExecutor) dialTimeout() time.Duration {
	if e.DialTimeout > 0 {
		return e.DialTimeout
	}
	return defaultACPDialTimeout
}

func (e *ACPGatewayExecutor) runGatewaySession(ctx context.Context, authToken, tenantID, dispatchID, jobID string, attempt int, ws deliverable.WorkstreamContext, spec StorySpec) (sessionID, transcript, fallbackCause string, err error) {
	u, err := url.Parse(strings.TrimRight(e.GatewayURL, "/") + acpSessionPath)
	if err != nil {
		return "", "", "", fmt.Errorf("engineering: acp session URL: %w", err)
	}
	q := u.Query()
	q.Set("dispatch_id", dispatchID)
	q.Set("job_id", jobID)
	q.Set("attempt", strconv.Itoa(attempt))
	q.Set("workstream_id", firstNonEmpty(ws.WorkstreamID, ws.RunID, spec.StoryID))
	u.RawQuery = q.Encode()

	h := http.Header{}
	h.Set("Authorization", "Bearer "+authToken)
	h.Set(protocol.OrtusDispatchIDHeader, dispatchID)
	h.Set(protocol.OrtusJobIDHeader, jobID)
	h.Set(protocol.OrtusAttemptHeader, strconv.Itoa(attempt))
	h.Set(headerWorkstreamID, firstNonEmpty(ws.WorkstreamID, ws.RunID, spec.StoryID))
	if tenantID != "" {
		h.Set(cp.HeaderTenantID, tenantID)
	}
	if pol := firstNonEmpty(spec.ACPPolicy, ws.Labels["acp_policy"], ws.Labels["policy"], e.Policy); pol != "" {
		h.Set(headerPolicy, pol)
	}
	if prov := firstNonEmpty(spec.Provider, ws.Labels["provider"]); prov != "" {
		h.Set(headerProvider, prov)
	}
	if mod := firstNonEmpty(spec.Model, ws.Labels["model"]); mod != "" {
		h.Set(headerModelRequest, mod)
	}
	if principal := firstNonEmpty(spec.Principal, ws.Labels["principal"]); principal != "" {
		h.Set(headerPrincipal, principal)
	}
	if delegatedBy := firstNonEmpty(spec.DelegatedBy, ws.Labels["delegated_by"]); delegatedBy != "" {
		h.Set(headerDelegatedBy, delegatedBy)
	}
	if len(spec.PrincipalGroups) > 0 {
		h.Set(headerPrincipalGroups, strings.Join(spec.PrincipalGroups, ","))
	} else if groups := strings.TrimSpace(ws.Labels["principal_groups"]); groups != "" {
		h.Set(headerPrincipalGroups, groups)
	}
	if spec.Principal != "" || spec.DelegatedBy != "" || spec.Provider != "" {
		h.Set(headerSessionMode, "autonomous")
	}
	if worker := firstNonEmpty(ws.WorkerID, e.WorkerID); worker != "" {
		h.Set(headerWorker, worker)
	}
	if role := firstNonEmpty(ws.Labels["acp_role"], ws.Labels["role"], e.Role); role != "" {
		h.Set(headerRole, role)
	}
	if e.Harness != "" {
		h.Set(headerHarness, e.Harness)
	}

	dialCtx, cancel := context.WithTimeout(ctx, e.dialTimeout())
	conn, br, refusedStatus, refusedHeaders, refusedBody, err := dialACPSession(dialCtx, u.String(), h, e.TLS)
	cancel()
	if err != nil {
		if refusedStatus == http.StatusServiceUnavailable {
			cause := extractBreakerStopCause(refusedHeaders, refusedBody)
			return "", "", cause, nil
		}
		return "", "", "", err
	}
	defer func() { _ = conn.Close() }()

	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	return runACPConversation(ctx, conn, br, ws, spec)
}

func runACPConversation(ctx context.Context, rw io.Writer, br *bufio.Reader, ws deliverable.WorkstreamContext, spec StorySpec) (sessionID, transcript, fallbackCause string, err error) {
	send := func(msg any) error {
		b, merr := json.Marshal(msg)
		if merr != nil {
			return merr
		}
		b = append(b, '\n')
		_, werr := rw.Write(b)
		return werr
	}

	var transcriptBuf strings.Builder
	awaitID := func(wantID int) (json.RawMessage, string, error) {
		for {
			line, rerr := readBoundedACPLine(br)
			if rerr != nil {
				return nil, "", rerr
			}
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 {
				continue
			}
			var env struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Code    int             `json:"code"`
					Message string          `json:"message"`
					Data    json.RawMessage `json:"data"`
				} `json:"error"`
			}
			if jerr := json.Unmarshal(trimmed, &env); jerr != nil {
				continue
			}
			switch env.Method {
			case "gateway/fallback":
				return nil, extractFallbackCause(env.Params, ""), nil
			case "session/update":
				if chunk := extractUpdateText(env.Params); chunk != "" {
					transcriptBuf.WriteString(chunk)
				}
				continue
			}
			if len(env.ID) == 0 || string(bytes.TrimSpace(env.ID)) == "null" {
				continue
			}
			var gotID int
			if json.Unmarshal(env.ID, &gotID) != nil || gotID != wantID {
				continue
			}
			if env.Error != nil {
				if env.Error.Code == -32000 && strings.Contains(strings.ToLower(env.Error.Message), "fallback") {
					return nil, extractFallbackCause(env.Error.Data, env.Error.Message), nil
				}
				return nil, "", fmt.Errorf("acp rpc error %d: %s", env.Error.Code, env.Error.Message)
			}
			return env.Result, "", nil
		}
	}

	if err := send(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": 1,
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "worker-daemon-hatchet", "version": "1"},
		},
	}); err != nil {
		return "", "", "", err
	}
	if _, cause, err := awaitID(1); cause != "" || err != nil {
		return "", "", cause, err
	}

	if err := send(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd":        machine.GuestWorkspace,
			"mcpServers": []any{},
		},
	}); err != nil {
		return "", "", "", err
	}
	newRes, cause, err := awaitID(2)
	if cause != "" || err != nil {
		return "", "", cause, err
	}
	var sess struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(newRes, &sess); err != nil || sess.SessionID == "" {
		return "", "", "", fmt.Errorf("engineering: acp session/new missing sessionId: %s", string(newRes))
	}

	if err := send(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sess.SessionID,
			"prompt": []map[string]any{{
				"type": "text",
				"text": buildEngineeringPrompt(ws, spec),
			}},
		},
	}); err != nil {
		return sess.SessionID, "", "", err
	}
	if _, cause, err := awaitID(3); cause != "" || err != nil {
		if ctx.Err() != nil {
			_ = send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/cancel",
				"params":  map[string]any{"sessionId": sess.SessionID},
			})
		}
		return sess.SessionID, transcriptBuf.String(), cause, err
	}
	_ = send(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "session/close",
		"params":  map[string]any{"sessionId": sess.SessionID},
	})
	return sess.SessionID, transcriptBuf.String(), "", nil
}

func (e *ACPGatewayExecutor) runCommandFallback(ctx context.Context, m machine.Machine, ws deliverable.WorkstreamContext, spec StorySpec) (string, string, error) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	type execOutcome struct {
		code int
		err  error
	}
	doneCh := make(chan execOutcome, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		code, err := m.Exec(ctx, machine.Exec{
			Argv:    append([]string(nil), e.FallbackCommand...),
			Env:     append([]string(nil), e.FallbackEnv...),
			Workdir: machine.GuestWorkspace,
			Stdin:   inR,
			Stdout:  outW,
			Stderr:  io.Discard,
		})
		doneCh <- execOutcome{code: code, err: err}
	}()

	sessID, transcript, _, convErr := runACPConversation(ctx, inW, bufio.NewReader(outR), ws, spec)
	_ = inW.Close()
	if convErr != nil {
		_ = outR.Close()
		<-doneCh
		return sessID, transcript, convErr
	}
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		_, _ = io.Copy(io.Discard, outR)
	}()
	res := <-doneCh
	_ = outR.Close()
	<-drainDone
	if res.err != nil {
		return sessID, transcript, res.err
	}
	if res.code != 0 {
		return sessID, transcript, fmt.Errorf("fallback exited with status %d", res.code)
	}
	return sessID, transcript, nil
}

func buildEngineeringPrompt(ws deliverable.WorkstreamContext, spec StorySpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Implement story %s: %s\n", spec.StoryID, firstNonEmpty(spec.Title, spec.StoryID))
	if spec.Repository != "" {
		fmt.Fprintf(&b, "Repository: %s (branch %s, base %s)\n", spec.Repository, spec.Branch, cmp.Or(spec.BaseBranch, "main"))
	}
	if ws.WorkstreamID != "" {
		fmt.Fprintf(&b, "Workstream: %s\n", ws.WorkstreamID)
	}
	if prompt := strings.TrimSpace(spec.Prompt); prompt != "" && prompt != strings.TrimSpace(spec.AcceptanceCriteria) {
		fmt.Fprintf(&b, "\nTask Instructions:\n%s\n", prompt)
	}
	if strings.TrimSpace(spec.AcceptanceCriteria) != "" {
		fmt.Fprintf(&b, "\nAcceptance Criteria:\n%s\n", strings.TrimSpace(spec.AcceptanceCriteria))
	}
	b.WriteString("\nWhen complete, update files inside /workspace, commit or leave changes ready, and write 'done' to .ao/status.\n")
	return b.String()
}

func dialACPSession(ctx context.Context, rawURL string, header http.Header, tlsConfig *tls.Config) (net.Conn, *bufio.Reader, int, http.Header, []byte, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("engineering: acp session URL: %w", err)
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
		return nil, nil, 0, nil, nil, errors.New("engineering: acp session scheme must be http or https")
	}

	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("engineering: dial acp session: %w", err)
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
			return nil, nil, 0, nil, nil, fmt.Errorf("engineering: tls acp session: %w", err)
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
	req.Header.Set("Upgrade", acpSessionProtocol)
	if err := req.Write(nc); err != nil {
		_ = nc.Close()
		return nil, nil, 0, nil, nil, fmt.Errorf("engineering: write acp session upgrade: %w", err)
	}
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = nc.Close()
		return nil, nil, 0, nil, nil, fmt.Errorf("engineering: read acp session upgrade: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, nil, resp.StatusCode, resp.Header.Clone(), body, fmt.Errorf("engineering: acp session refused HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), acpSessionProtocol) {
		_ = nc.Close()
		return nil, nil, 0, nil, nil, fmt.Errorf("engineering: acp session switched to %q, want %s", resp.Header.Get("Upgrade"), acpSessionProtocol)
	}
	if !stop() {
		_ = nc.Close()
		return nil, nil, 0, nil, nil, cmp.Or(ctx.Err(), context.Canceled)
	}
	return nc, br, 0, resp.Header.Clone(), nil, nil
}

func extractBreakerStopCause(h http.Header, body []byte) string {
	if c := strings.TrimSpace(h.Get(headerStopCause)); c != "" {
		return c
	}
	return extractFallbackCause(body, protocol.StopQuotaExceeded)
}

func extractFallbackCause(raw []byte, msg string) string {
	var body struct {
		StopCause string `json:"stop_cause"`
	}
	if json.Unmarshal(raw, &body) == nil && strings.TrimSpace(body.StopCause) != "" {
		return strings.TrimSpace(body.StopCause)
	}
	lower := strings.ToLower(msg)
	if strings.Contains(lower, protocol.StopAuthRequired) || strings.Contains(lower, "auth") {
		return protocol.StopAuthRequired
	}
	if strings.Contains(lower, "quota") || strings.Contains(lower, "429") {
		return protocol.StopQuotaExceeded
	}
	return protocol.StopQuotaExceeded
}

func extractUpdateText(raw json.RawMessage) string {
	var params struct {
		Update struct {
			Content struct {
				Text string `json:"text"`
			} `json:"content"`
			Text string `json:"text"`
		} `json:"update"`
	}
	if json.Unmarshal(raw, &params) != nil {
		return ""
	}
	return firstNonEmpty(params.Update.Content.Text, params.Update.Text)
}

func readBoundedACPLine(br *bufio.Reader) ([]byte, error) {
	var out []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(out)+len(frag) > maxACPRPCLineBytes {
			return nil, errors.New("engineering: acp line exceeds maximum size")
		}
		out = append(out, frag...)
		if err == nil {
			return out, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(out) > 0 {
			return out, nil
		}
		return nil, err
	}
}

// syncWorkspaceToMachine hydrates machine.GuestWorkspace (/workspace) inside an
// isolated sandbox machine (k8s-sandbox / smolvm) from the prepared host
// workspace directory rootDir using a streaming tar.gz archive over m.Exec.
func syncWorkspaceToMachine(ctx context.Context, m machine.Machine, rootDir string, spec StorySpec) error {
	if dotGit, err := os.Lstat(filepath.Join(rootDir, ".git")); err == nil && dotGit.IsDir() && dotGit.Mode()&os.ModeSymlink == 0 {
		if err := appendGitExclude(rootDir, "/.ao"); err != nil {
			return fmt.Errorf("exclude .ao: %w", err)
		}
	}

	pr, pw := io.Pipe()
	writeErrCh := make(chan error, 1)
	go func() {
		err := writeWorkspaceTarGz(pw, rootDir)
		_ = pw.CloseWithError(err)
		writeErrCh <- err
	}()

	var stderr bytes.Buffer
	code, execErr := m.Exec(ctx, machine.Exec{
		Argv:   []string{"sh", "-c", `set -e; mkdir -p -- "$1" && tar -xzf - -C "$1"`, "sh", machine.GuestWorkspace},
		Stdin:  pr,
		Stdout: io.Discard,
		Stderr: &stderr,
	})
	_ = pr.Close()
	writeErr := <-writeErrCh
	if execErr != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			return fmt.Errorf("exec tar extract: %w: %s", execErr, detail)
		}
		return fmt.Errorf("exec tar extract: %w", execErr)
	}
	if code != 0 {
		return fmt.Errorf("tar extract exited %d: %s", code, strings.TrimSpace(stderr.String()))
	}
	if writeErr != nil {
		return fmt.Errorf("archive workspace: %w", writeErr)
	}

	resolvedRepos, err := protocol.ResolveRepositories(spec.Repositories)
	if err != nil {
		return fmt.Errorf("resolve repositories: %w", err)
	}
	for _, repo := range resolvedRepos {
		if repo.IsPrimary || repo.Access != protocol.RepoAccessRead {
			continue
		}
		var chmodErr bytes.Buffer
		c, cerr := m.Exec(ctx, machine.Exec{
			Argv:   []string{"sh", "-c", `if [ -e "$1" ]; then chmod -R a-w -- "$1"; fi`, "sh", repo.GuestPath},
			Stdout: io.Discard,
			Stderr: &chmodErr,
		})
		if cerr != nil {
			return fmt.Errorf("enforce read-only sibling %s: %w", repo.Repo, cerr)
		}
		if c != 0 {
			return fmt.Errorf("enforce read-only sibling %s exited %d: %s", repo.Repo, c, strings.TrimSpace(chmodErr.String()))
		}
	}
	return nil
}

func writeWorkspaceTarGz(w io.Writer, rootDir string) error {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	gw := gzip.NewWriter(w)
	tw := tar.NewWriter(gw)
	err = fs.WalkDir(root.FS(), ".", func(rel string, _ fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if rel == "." {
			return nil
		}
		info, err := root.Lstat(rel)
		if err != nil {
			return err
		}
		var linkTarget string
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = root.Readlink(rel)
			if err != nil {
				return err
			}
		} else if !info.IsDir() && !info.Mode().IsRegular() {
			return nil
		}
		hdr, err := tar.FileInfoHeader(info, linkTarget)
		if err != nil {
			return err
		}
		hdr.Name = filepath.ToSlash(rel)
		if info.IsDir() {
			// Ensure owner write bit during tar extraction so read-only
			// sibling directories still allow child entries to be created.
			hdr.Mode = int64(info.Mode().Perm() | 0o700)
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		f, err := root.Open(rel)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tw, f)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		_ = tw.Close()
		_ = gw.Close()
		return err
	}
	if err := tw.Close(); err != nil {
		_ = gw.Close()
		return err
	}
	return gw.Close()
}

// syncWorkspaceFromMachine copies .ao/status and any new commits or dirty
// changes produced inside an isolated sandbox's /workspace back into host
// rootDir via a Git bundle (never extracting untrusted tar archives on the host).
func syncWorkspaceFromMachine(ctx context.Context, m machine.Machine, spec StorySpec, rootDir, gitBin string) error {
	if err := syncAOStatusFromMachine(ctx, m, rootDir); err != nil {
		return err
	}
	dotGit, err := os.Lstat(filepath.Join(rootDir, ".git"))
	if err != nil || !dotGit.IsDir() || dotGit.Mode()&os.ModeSymlink != 0 {
		return nil
	}

	gw := &GitWorkspaces{Root: filepath.Dir(rootDir), Git: gitBin}
	hostHead, err := gw.Head(ctx, rootDir)
	if err != nil {
		return fmt.Errorf("read host HEAD: %w", err)
	}
	branch := spec.Branch
	if branch == "" {
		if b, berr := gw.Branch(ctx, rootDir); berr == nil {
			branch = b
		}
	}
	if branch != "" && !validBranchName(branch) {
		return fmt.Errorf("invalid branch %q", branch)
	}

	commitMsg := firstNonEmpty(spec.Title, spec.StoryID, branch, "worker-daemon commit")
	const guestCommitScript = `set -e
ws="$1"
msg="$2"
[ -d "$ws/.git" ] || exit 0
mkdir -p "$ws/.git/info"
grep -qxF '/.ao' "$ws/.git/info/exclude" 2>/dev/null || printf '/.ao\n' >> "$ws/.git/info/exclude"
git -c safe.directory='*' -C "$ws" add -A
if ! git -c safe.directory='*' -C "$ws" diff --cached --quiet; then
  git -c safe.directory='*' -C "$ws" -c user.name=worker-daemon -c user.email=worker-daemon@localhost commit --quiet --no-verify -m "$msg"
fi
git -c safe.directory='*' -C "$ws" rev-parse HEAD`
	var headOut, headErr bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", guestCommitScript, "sh", machine.GuestWorkspace, commitMsg},
		Workdir: machine.GuestWorkspace,
		Stdout:  &headOut,
		Stderr:  &headErr,
	})
	if err != nil {
		if detail := strings.TrimSpace(headErr.String()); detail != "" {
			return fmt.Errorf("guest commit: %w: %s", err, detail)
		}
		return fmt.Errorf("guest commit: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("guest commit exited %d: %s", code, strings.TrimSpace(headErr.String()))
	}
	guestHead := strings.TrimSpace(headOut.String())
	if guestHead == "" || guestHead == hostHead {
		return nil
	}
	if !validCommitRef(guestHead) {
		return fmt.Errorf("invalid guest HEAD SHA %q", guestHead)
	}

	tmpBundle, err := os.CreateTemp(filepath.Dir(rootDir), ".ao-sync-*.bundle")
	if err != nil {
		return fmt.Errorf("create sync bundle temp file: %w", err)
	}
	bundlePath := tmpBundle.Name()
	defer func() { _ = os.Remove(bundlePath) }()

	const guestBundleScript = `set -e
tmp="$(mktemp "${TMPDIR:-/tmp}/ao-sync.XXXXXX.bundle")"
trap 'rm -f -- "$tmp"' EXIT
git -c safe.directory='*' -C "$1" bundle create --quiet "$tmp" HEAD
cat -- "$tmp"`
	var bundleErr bytes.Buffer
	code, err = m.Exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", guestBundleScript, "sh", machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdout:  tmpBundle,
		Stderr:  &bundleErr,
	})
	closeErr := tmpBundle.Close()
	if err != nil {
		if detail := strings.TrimSpace(bundleErr.String()); detail != "" {
			return fmt.Errorf("export guest bundle: %w: %s", err, detail)
		}
		return fmt.Errorf("export guest bundle: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("export guest bundle exited %d: %s", code, strings.TrimSpace(bundleErr.String()))
	}
	if closeErr != nil {
		return fmt.Errorf("close sync bundle: %w", closeErr)
	}

	refspec := "+HEAD:refs/heads/" + branch
	if branch == "" {
		refspec = "+HEAD:FETCH_HEAD"
	}
	if _, err := gw.gitIn(ctx, rootDir, "fetch", "--quiet", "--update-head-ok", bundlePath, refspec); err != nil {
		return fmt.Errorf("fetch guest bundle: %w", err)
	}
	if branch != "" {
		if _, err := gw.gitIn(ctx, rootDir, "checkout", "--quiet", "--force", branch); err != nil {
			return fmt.Errorf("checkout %s: %w", branch, err)
		}
		if _, err := gw.gitIn(ctx, rootDir, "reset", "--quiet", "--hard", "refs/heads/"+branch); err != nil {
			return fmt.Errorf("reset %s: %w", branch, err)
		}
	} else {
		if _, err := gw.gitIn(ctx, rootDir, "checkout", "--quiet", "--force", "--detach", "FETCH_HEAD"); err != nil {
			return fmt.Errorf("checkout FETCH_HEAD: %w", err)
		}
	}
	gotHead, err := gw.Head(ctx, rootDir)
	if err != nil {
		return fmt.Errorf("verify synced HEAD: %w", err)
	}
	if gotHead != guestHead {
		return fmt.Errorf("synced host HEAD %s does not match guest HEAD %s", gotHead, guestHead)
	}
	return nil
}

func syncAOStatusFromMachine(ctx context.Context, m machine.Machine, rootDir string) error {
	const readStatusScript = `p="$1/.ao/status"
if [ -L "$p" ] || [ ! -f "$p" ]; then
  exit 3
fi
head -c 4096 -- "$p"`
	var out, errBuf bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", readStatusScript, "sh", machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdout:  &out,
		Stderr:  &errBuf,
	})
	if err != nil {
		return fmt.Errorf("read guest .ao/status: %w", err)
	}
	if code == 3 {
		return nil
	}
	if code != 0 {
		return fmt.Errorf("read guest .ao/status exited %d: %s", code, strings.TrimSpace(errBuf.String()))
	}
	aoDir := filepath.Join(rootDir, ".ao")
	if info, lerr := os.Lstat(aoDir); lerr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return errors.New("host .ao is not a real directory")
		}
	} else if errors.Is(lerr, os.ErrNotExist) {
		if err := os.MkdirAll(aoDir, 0o700); err != nil {
			return fmt.Errorf("mkdir host .ao: %w", err)
		}
	} else {
		return fmt.Errorf("stat host .ao: %w", lerr)
	}
	statusPath := filepath.Join(aoDir, "status")
	if info, lerr := os.Lstat(statusPath); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
		return errors.New("host .ao/status is a symlink")
	}
	return os.WriteFile(statusPath, out.Bytes(), 0o600)
}
