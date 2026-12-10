package daemon

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/sandboxmcp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

const (
	sandboxTunnelKeepaliveInterval = 30 * time.Second
	sandboxDeregisterTimeout       = 5 * time.Second
)

// hasACPGatewaySandboxFlag inspects run.Args (prior to "--") for Sortie's
// --acp-gateway-sandbox and optional --acp-gateway-url flags.
func hasACPGatewaySandboxFlag(args []string) (active bool, gatewayURL string, err error) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		switch {
		case arg == "--acp-gateway-sandbox":
			active = true
		case strings.HasPrefix(arg, "--acp-gateway-sandbox="):
			val := strings.TrimSpace(strings.TrimPrefix(arg, "--acp-gateway-sandbox="))
			switch val {
			case "true", "1":
				active = true
			case "false", "0":
				active = false
			default:
				return false, "", fmt.Errorf("run.args: invalid --acp-gateway-sandbox value %q", val)
			}
		case arg == "--acp-gateway-url":
			if i+1 >= len(args) || strings.TrimSpace(args[i+1]) == "" {
				return false, "", errors.New("run.args: --acp-gateway-url requires a non-empty URL")
			}
			i++
			gatewayURL = strings.TrimSpace(args[i])
		case strings.HasPrefix(arg, "--acp-gateway-url="):
			gatewayURL = strings.TrimSpace(strings.TrimPrefix(arg, "--acp-gateway-url="))
			if gatewayURL == "" {
				return false, "", errors.New("run.args: --acp-gateway-url requires a non-empty URL")
			}
		case arg == "--provider", arg == "--base-url", arg == "--model", arg == "--api-key-env":
			if i+1 < len(args) {
				i++
			}
		}
	}
	if gatewayURL != "" {
		u, uerr := url.Parse(gatewayURL)
		if uerr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return false, "", fmt.Errorf("run.args: --acp-gateway-url %q must be an absolute http or https URL without userinfo, query, or fragment", gatewayURL)
		}
		gatewayURL = strings.TrimRight(gatewayURL, "/")
	}
	return active, gatewayURL, nil
}

// validateSandboxTunnelOffer checks control-plane ACP gateway parameters on an
// incoming offer before starting a machine so misconfigured offers fail fast.
func validateSandboxTunnelOffer(o *protocol.Offer) error {
	run := o.Run
	flagActive, flagURL, flagErr := hasACPGatewaySandboxFlag(run.Args)
	if flagErr != nil {
		return flagErr
	}
	st := run.SandboxTunnel
	explicit := st != nil || run.Harness == protocol.HarnessACPGateway || run.Harness == protocol.HarnessSandboxTunnel || (flagActive && run.Harness != protocol.HarnessOpencode)
	if !explicit {
		return nil
	}

	mode := protocol.SandboxTunnelModeTunnel
	var preferredFlow, registerURL, endpointURL string
	if st != nil {
		if st.Mode != "" {
			mode = st.Mode
		}
		preferredFlow = strings.TrimSpace(st.Flow)
		registerURL = strings.TrimSpace(st.RegisterURL)
		endpointURL = strings.TrimSpace(st.EndpointURL)
		if st.TTLSeconds < 0 {
			return errors.New("run.sandbox_tunnel.ttl_seconds must be non-negative")
		}
	}

	hasSandboxFlow := func() bool {
		if preferredFlow != "" {
			_, ok := o.Flows[preferredFlow]
			return ok
		}
		for _, name := range []string{protocol.FlowSandbox, protocol.FlowSandboxTunnel, protocol.FlowACP} {
			if _, ok := o.Flows[name]; ok {
				return true
			}
		}
		return false
	}
	hasEgressFlow := func() bool {
		if preferredFlow != "" {
			return false
		}
		_, ok := o.Flows[protocol.FlowEgress]
		return ok
	}

	switch mode {
	case protocol.SandboxTunnelModeTunnel:
		if hasSandboxFlow() {
			break
		}
		if flagActive && (flagURL != "" || hasEgressFlow()) {
			break
		}
		return errors.New("sandbox tunnel mode requires a sandbox, sandbox-tunnel, or acp flow in the offer")
	case protocol.SandboxTunnelModeHTTP:
		if registerURL != "" {
			u, err := url.Parse(registerURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
				return fmt.Errorf("run.sandbox_tunnel.register_url %q must be an absolute http or https URL without userinfo", registerURL)
			}
		} else if !hasSandboxFlow() && (!flagActive || (flagURL == "" && !hasEgressFlow())) {
			return errors.New("sandbox http registration mode requires register_url or a sandbox flow in the offer")
		}
		if endpointURL != "" {
			u, err := url.Parse(endpointURL)
			if err != nil || u.Scheme != "http" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Contains(u.Path, "..") {
				return fmt.Errorf("run.sandbox_tunnel.endpoint_url %q must be an http:// URL without userinfo, query, fragment, or path traversal", endpointURL)
			}
		}
	default:
		return fmt.Errorf("run.sandbox_tunnel.mode %q must be %q or %q", mode, protocol.SandboxTunnelModeTunnel, protocol.SandboxTunnelModeHTTP)
	}
	return nil
}

// wantsSandboxTunnel reports whether this job should run in pure-compute
// control-plane ACP gateway mode (requiring zero agy_acp config, zero model
// selection, zero agy binary, and zero OAuth credentials on the worker).
func (j *job) wantsSandboxTunnel() bool {
	run := j.offer.Run
	switch run.Harness {
	case protocol.HarnessACPGateway, protocol.HarnessSandboxTunnel:
		return true
	case protocol.HarnessOpencode:
		return false
	}
	if run.SandboxTunnel != nil {
		return true
	}
	if active, _, err := hasACPGatewaySandboxFlag(run.Args); err == nil && active {
		return true
	}
	if !j.wantsAgyACP() && j.flows != nil {
		if _, _, ok := j.flows.SandboxFlow(""); ok {
			return true
		}
	}
	return false
}

type resolvedSandboxTunnel struct {
	mode                string
	dispatchID          string
	flow                string
	tunnelURL           string
	registerURL         string
	endpointURL         string
	listenAddr          string
	advertiseHost       string
	allowEgressFallback bool
	forwardMCP          bool
	ttlSeconds          int64
}

func (j *job) resolveSandboxTunnel() resolvedSandboxTunnel {
	run := j.offer.Run
	flagActive, flagURL, _ := hasACPGatewaySandboxFlag(run.Args)
	res := resolvedSandboxTunnel{
		mode: protocol.SandboxTunnelModeTunnel,
	}
	if st := run.SandboxTunnel; st != nil {
		if st.Mode != "" {
			res.mode = st.Mode
		}
		res.dispatchID = strings.TrimSpace(st.DispatchID)
		res.flow = strings.TrimSpace(st.Flow)
		res.registerURL = strings.TrimSpace(st.RegisterURL)
		res.endpointURL = strings.TrimSpace(st.EndpointURL)
		res.listenAddr = strings.TrimSpace(st.ListenAddr)
		res.advertiseHost = strings.TrimSpace(st.AdvertiseHost)
		res.forwardMCP = st.ForwardMCP
		res.ttlSeconds = st.TTLSeconds
	} else {
		if j.flows != nil {
			if _, ok := j.flows.Flows[protocol.FlowMCP]; ok {
				res.forwardMCP = true
			}
		}
		k8sCfg := j.d.cfg.K8sSandboxSettings()
		if j.d.isK8sSandbox() && (k8sCfg.SandboxRegisterURL != "" || strings.HasPrefix(flagURL, "http://")) {
			res.mode = protocol.SandboxTunnelModeHTTP
			res.registerURL = cmp.Or(flagURL, k8sCfg.SandboxRegisterURL)
			res.advertiseHost = cmp.Or(res.advertiseHost, k8sCfg.ForwarderHost)
		} else if flagURL != "" {
			res.tunnelURL = flagURL
		}
	}
	if res.flow == "" && flagActive {
		res.allowEgressFallback = true
	}
	if st := run.SandboxTunnel; st != nil && res.mode == protocol.SandboxTunnelModeHTTP && res.registerURL == "" && j.d.isK8sSandbox() {
		if _, _, ok := j.flows.SandboxFlow(res.flow); !ok {
			k8sCfg := j.d.cfg.K8sSandboxSettings()
			res.registerURL = cmp.Or(flagURL, k8sCfg.SandboxRegisterURL)
			res.advertiseHost = cmp.Or(res.advertiseHost, k8sCfg.ForwarderHost)
			res.allowEgressFallback = true
		}
	}
	if res.dispatchID == "" {
		res.dispatchID = strings.TrimSpace(run.DispatchID)
	}
	if res.dispatchID == "" && run.Env != nil {
		res.dispatchID = strings.TrimSpace(run.Env["SORTIE_DISPATCH_ID"])
	}
	if res.dispatchID == "" {
		res.dispatchID = fmt.Sprintf("%s-%d", j.id(), j.attempt())
	}
	return res
}

// newSandboxTokenBytes generates a fresh 256-bit single-use bearer token as a
// mutable hex byte slice so callers can zero it immediately after registration.
func newSandboxTokenBytes() ([]byte, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("sandbox token: %w", err)
	}
	out := make([]byte, hex.EncodedLen(len(raw)))
	hex.Encode(out, raw[:])
	clear(raw[:])
	return out, nil
}

// newSandboxTunnelHandler routes /mcp to the /workspace-confined sandboxmcp
// server and optionally forwards /sortie-mcp/* (or /flows/mcp/*) to the job's
// Sortie mcp flow after authenticating the same single-use sandbox_token.
func newSandboxTunnelHandler(srv *sandboxmcp.Server, jobFlows *flows.Job, forwardMCP bool) http.Handler {
	var mcpForward http.Handler
	if forwardMCP && jobFlows != nil {
		if _, ok := jobFlows.Flows[protocol.FlowMCP]; ok {
			mcpForward = &flows.MCP{Job: jobFlows}
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/mcp" {
			srv.ServeHTTP(w, r)
			return
		}
		if mcpForward != nil {
			if stripped, ok := stripSortieMCPPrefix(r.URL.Path); ok {
				if len(r.Header.Values("Origin")) > 0 {
					http.Error(w, "forbidden origin", http.StatusForbidden)
					return
				}
				if strings.Contains(r.URL.RequestURI(), "..") || strings.Contains(stripped, "..") {
					http.NotFound(w, r)
					return
				}
				if !srv.Authorized(r) {
					w.Header().Set("WWW-Authenticate", `Bearer realm="sandboxmcp"`)
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				r2 := r.Clone(r.Context())
				r2.URL.Path = stripped
				r2.URL.RawPath = ""
				mcpForward.ServeHTTP(w, r2)
				return
			}
		}
		http.NotFound(w, r)
	})
}

func stripSortieMCPPrefix(path string) (string, bool) {
	for _, prefix := range []string{"/sortie-mcp", "/flows/mcp"} {
		if path == prefix {
			return "/", true
		}
		if strings.HasPrefix(path, prefix+"/") {
			return strings.TrimPrefix(path, prefix), true
		}
	}
	return "", false
}

// sandboxExposure holds one active sandboxmcp reverse tunnel or cluster-internal
// HTTP registration and guarantees immediate, idempotent teardown and token purge.
type sandboxExposure struct {
	j            *job
	cfg          resolvedSandboxTunnel
	srv          *sandboxmcp.Server
	httpSrv      *http.Server
	mux          *flows.TunnelMux
	endpointURL  string
	closeOnce    sync.Once
	stopKeepCh   chan struct{}
	bgWG         sync.WaitGroup
	deregisterFn func()
}

func (e *sandboxExposure) Close() {
	if e == nil {
		return
	}
	e.closeOnce.Do(func() {
		if e.srv != nil {
			e.srv.PurgeToken()
		}
		if e.stopKeepCh != nil {
			close(e.stopKeepCh)
		}
		if e.httpSrv != nil {
			_ = e.httpSrv.Close()
		}
		if e.mux != nil {
			_ = e.mux.Close()
		}
		if e.srv != nil {
			_ = e.srv.Close()
		}
		e.bgWG.Wait()
		if e.deregisterFn != nil {
			e.deregisterFn()
		}
	})
}

func (j *job) startSandboxExposure(ctx context.Context, m machine.Machine, cfg resolvedSandboxTunnel, reconnecting bool) (*sandboxExposure, error) {
	tokBytes, err := newSandboxTokenBytes()
	if err != nil {
		return nil, err
	}
	defer clear(tokBytes)

	if rec, ok := any(j.d.backend).(interface{ RecordSandboxToken(string, string) }); ok {
		rec.RecordSandboxToken(m.Name(), string(tokBytes))
	}

	srv, err := sandboxmcp.New(sandboxmcp.Options{
		Machine: m,
		Token:   string(tokBytes),
		Logf: func(format string, args ...any) {
			j.log.Warn("sandbox tool server: a tool call was refused",
				slog.String("detail", fmt.Sprintf(format, args...)),
				slog.String("mode", cfg.mode),
			)
		},
	})
	if err != nil {
		return nil, err
	}

	handler := newSandboxTunnelHandler(srv, j.flows, cfg.forwardMCP)
	switch cfg.mode {
	case protocol.SandboxTunnelModeTunnel:
		return j.startReverseTunnelExposure(ctx, cfg, srv, handler, tokBytes)
	case protocol.SandboxTunnelModeHTTP:
		return j.startClusterHTTPExposure(ctx, cfg, srv, handler, tokBytes, reconnecting)
	default:
		_ = srv.Close()
		return nil, fmt.Errorf("unknown sandbox tunnel mode %q", cfg.mode)
	}
}

func (j *job) startReverseTunnelExposure(ctx context.Context, cfg resolvedSandboxTunnel, srv *sandboxmcp.Server, handler http.Handler, tokBytes []byte) (*sandboxExposure, error) {
	var mux *flows.TunnelMux
	err := j.retryWhileLeased(ctx, "sandbox tunnel", func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, context.Cause(ctx)
		}
		dialCtx, cancel := context.WithTimeout(ctx, max(j.d.heartbeatInterval()+5*time.Second, 15*time.Second))
		defer cancel()
		m, derr := j.flows.DialSandboxTunnel(dialCtx, flows.SandboxTunnelDialOptions{
			Flow:                cfg.flow,
			TunnelURL:           cfg.tunnelURL,
			AllowEgressFallback: cfg.allowEgressFallback,
			DispatchID:          cfg.dispatchID,
			SandboxToken:        string(tokBytes),
			IdentityHeader:      j.d.cfg.ControlPlane.IdentityHeader,
			WorkerID:            j.d.cfg.WorkerID,
		})
		if derr != nil {
			if ctx.Err() != nil {
				return false, fmt.Errorf("%w (%w)", context.Cause(ctx), derr)
			}
			if ref, ok := errors.AsType[*flows.TunnelRefusedError](derr); ok {
				return retryableSandboxTunnelStatus(ref.Status), derr
			}
			return true, derr
		}
		mux = m
		return false, nil
	})
	if err != nil {
		_ = srv.Close()
		return nil, err
	}

	exp := &sandboxExposure{
		j:          j,
		cfg:        cfg,
		srv:        srv,
		mux:        mux,
		stopKeepCh: make(chan struct{}),
	}
	exp.httpSrv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	ln := mux.Listener()
	exp.bgWG.Go(func() {
		_ = exp.httpSrv.Serve(ln)
	})
	exp.bgWG.Go(func() {
		ticker := time.NewTicker(sandboxTunnelKeepaliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := mux.Ping(); err != nil {
					return
				}
			case <-mux.Done():
				// Gateway closed the reverse tunnel (session finished or fallback
				// triggered): purge single-use sandbox_token immediately while
				// keeping stdio alive for S/F snapshots, C, or fallback input.
				srv.PurgeToken()
				return
			case <-exp.stopKeepCh:
				return
			}
		}
	})

	j.log.Info("sandbox reverse tunnel connected",
		slog.String("dispatch_id", cfg.dispatchID),
		slog.Bool("forward_mcp", cfg.forwardMCP),
		slog.Int("inbound_ports", 0),
	)
	return exp, nil
}

func (j *job) startClusterHTTPExposure(ctx context.Context, cfg resolvedSandboxTunnel, srv *sandboxmcp.Server, handler http.Handler, tokBytes []byte, reconnecting bool) (*sandboxExposure, error) {
	listenAddr, advHost := resolveClusterHTTPListen(cfg.listenAddr, cfg.advertiseHost)
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", listenAddr)
	if err != nil {
		_ = srv.Close()
		return nil, fmt.Errorf("cluster sandboxmcp listen %s: %w", listenAddr, err)
	}

	endpointURL, err := buildClusterEndpointURL(cfg.endpointURL, advHost, ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		_ = srv.Close()
		return nil, err
	}

	exp := &sandboxExposure{
		j:           j,
		cfg:         cfg,
		srv:         srv,
		endpointURL: endpointURL,
	}
	exp.httpSrv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	exp.bgWG.Go(func() {
		_ = exp.httpSrv.Serve(ln)
	})

	conflictRecovered := false
	maybeRegistered := false
	deregister := func() {
		dctx, cancel := context.WithTimeout(context.Background(), sandboxDeregisterTimeout)
		defer cancel()
		if derr := j.flows.DeregisterSandboxHTTP(dctx, flows.SandboxHTTPDeregisterOptions{
			Flow:                cfg.flow,
			RegisterURL:         cfg.registerURL,
			AllowEgressFallback: cfg.allowEgressFallback,
			DispatchID:          cfg.dispatchID,
			IdentityHeader:      j.d.cfg.ControlPlane.IdentityHeader,
			WorkerID:            j.d.cfg.WorkerID,
		}); derr != nil {
			j.log.Warn("sandbox deregister failed during teardown",
				slog.String("dispatch_id", cfg.dispatchID),
				slog.String("error", derr.Error()),
			)
		}
	}
	regErr := j.retryWhileLeased(ctx, "sandbox register", func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, context.Cause(ctx)
		}
		rctx, cancel := context.WithTimeout(ctx, max(j.d.heartbeatInterval()+5*time.Second, 15*time.Second))
		defer cancel()
		err := j.flows.RegisterSandboxHTTP(rctx, flows.SandboxHTTPRegisterOptions{
			Flow:                cfg.flow,
			RegisterURL:         cfg.registerURL,
			AllowEgressFallback: cfg.allowEgressFallback,
			DispatchID:          cfg.dispatchID,
			EndpointURL:         endpointURL,
			SandboxToken:        string(tokBytes),
			TTLSeconds:          cfg.ttlSeconds,
			IdentityHeader:      j.d.cfg.ControlPlane.IdentityHeader,
			WorkerID:            j.d.cfg.WorkerID,
		})
		if err == nil {
			maybeRegistered = true
			return false, nil
		}
		if se, ok := errors.AsType[*flows.StatusError](err); ok {
			if se.Status == http.StatusConflict && reconnecting && !conflictRecovered {
				// On restart adoption after an unclean crash, clear any stale
				// cluster-internal registration for the same key and retry once.
				conflictRecovered = true
				dctx, dcancel := context.WithTimeout(ctx, sandboxDeregisterTimeout)
				_ = j.flows.DeregisterSandboxHTTP(dctx, flows.SandboxHTTPDeregisterOptions{
					Flow:                cfg.flow,
					RegisterURL:         cfg.registerURL,
					AllowEgressFallback: cfg.allowEgressFallback,
					DispatchID:          cfg.dispatchID,
					IdentityHeader:      j.d.cfg.ControlPlane.IdentityHeader,
					WorkerID:            j.d.cfg.WorkerID,
				})
				dcancel()
				return true, err
			}
			if se.Status >= 500 {
				maybeRegistered = true
			} else if se.Status >= 400 && se.Status < 500 {
				maybeRegistered = false
			}
			return retryableSandboxRegisterStatus(se.Status), err
		}
		// Transport, timeout, or context cancellation while POST /v1/sandbox/register
		// was in flight: the gateway may have already stored the registration
		// before the client read the response, so teardown must issue a
		// best-effort DELETE /v1/sandbox/register.
		maybeRegistered = true
		if ctx.Err() != nil {
			return false, fmt.Errorf("%w (%w)", context.Cause(ctx), err)
		}
		return true, err
	})
	if regErr != nil {
		if maybeRegistered {
			exp.deregisterFn = deregister
		}
		exp.Close()
		return nil, regErr
	}

	exp.deregisterFn = deregister

	j.log.Info("cluster-internal sandboxmcp registered",
		slog.String("dispatch_id", cfg.dispatchID),
		slog.String("endpoint_url", endpointURL),
	)
	return exp, nil
}

func retryableSandboxTunnelStatus(status int) bool {
	switch status {
	case http.StatusConflict, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func retryableSandboxRegisterStatus(status int) bool {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func resolveClusterHTTPListen(listenAddr, advertiseHost string) (string, string) {
	listenAddr = strings.TrimSpace(listenAddr)
	advertiseHost = strings.TrimSpace(advertiseHost)
	podIP := strings.TrimSpace(os.Getenv("POD_IP"))

	if listenAddr != "" {
		if advertiseHost == "" {
			if h, _, err := net.SplitHostPort(listenAddr); err == nil && h != "" && h != "0.0.0.0" && h != "::" {
				advertiseHost = h
			} else if podIP != "" {
				advertiseHost = podIP
			} else {
				advertiseHost = "127.0.0.1"
			}
		}
		return listenAddr, advertiseHost
	}
	if advertiseHost != "" {
		if addr, err := netip.ParseAddr(advertiseHost); err == nil && addr.IsLoopback() {
			return net.JoinHostPort(advertiseHost, "0"), advertiseHost
		}
		if strings.EqualFold(advertiseHost, "localhost") {
			return "127.0.0.1:0", advertiseHost
		}
		if podIP != "" {
			return net.JoinHostPort(podIP, "0"), advertiseHost
		}
		return "0.0.0.0:0", advertiseHost
	}
	if podIP != "" {
		return net.JoinHostPort(podIP, "0"), podIP
	}
	return "127.0.0.1:0", "127.0.0.1"
}

func buildClusterEndpointURL(explicitURL, advertiseHost, boundAddr string) (string, error) {
	boundHost, boundPort, err := net.SplitHostPort(boundAddr)
	if err != nil {
		return "", fmt.Errorf("invalid bound listener address %q: %w", boundAddr, err)
	}
	if explicit := strings.TrimSpace(explicitURL); explicit != "" {
		u, err := url.Parse(explicit)
		if err != nil {
			return "", fmt.Errorf("invalid endpoint_url %q: %w", explicit, err)
		}
		if u.Port() == "" || u.Port() == "0" {
			u.Host = net.JoinHostPort(u.Hostname(), boundPort)
		}
		if u.Path == "" {
			u.Path = "/mcp"
		}
		return u.String(), nil
	}
	host := cmp.Or(strings.TrimSpace(advertiseHost), boundHost)
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, boundPort) + "/mcp", nil
}

// runSandboxTunnelAgent serves per-job sandboxmcp over an outbound Pomerium
// mTLS reverse tunnel (or cluster-internal gVisor HTTP registration) while
// maintaining the worker's sortie-stdio/2 stream for S/F snapshots, C
// completion, immediate teardown on cancel/409/410, restart re-establishment,
// and transparent in-sandbox fallback when ACP input arrives on stdio.
func (j *job) runSandboxTunnelAgent(ctx context.Context, m machine.Machine, conn *stdio.Conn, reconnecting bool) (int, bool, error) {
	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)
	defer func() { _ = conn.Close() }()

	cfg := j.resolveSandboxTunnel()
	exp, err := j.startSandboxExposure(runCtx, m, cfg, reconnecting)
	if err != nil {
		if ctx.Err() == nil && !j.lost() {
			j.writeTunnelExit(conn, 1)
		}
		return 1, false, fmt.Errorf("sandbox tunnel: %w", err)
	}
	defer exp.Close()

	// Tear down the reverse tunnel / HTTP registration, purge sandbox_token,
	// and unblock conn.ReadFrame immediately on cancellation, 409 lease loss,
	// 410 job withdrawal, or daemon shutdown.
	stopWatcher := context.AfterFunc(runCtx, func() {
		exp.Close()
		_ = conn.Close()
	})
	defer stopWatcher()

	var filesWG sync.WaitGroup
	defer filesWG.Wait()

	for {
		typ, payload, err := conn.ReadFrame()
		switch {
		case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed):
			exp.Close()
			filesWG.Wait()
			if ctx.Err() != nil {
				return 1, false, fmt.Errorf("sandbox tunnel: %w", context.Cause(ctx))
			}
			// Stdio stream broke before C: keep the machine, redial stdio,
			// and re-establish a fresh sandbox tunnel.
			return -1, true, nil
		case err != nil:
			exp.Close()
			filesWG.Wait()
			if ctx.Err() != nil {
				return 1, false, fmt.Errorf("sandbox tunnel: %w", context.Cause(ctx))
			}
			return -1, true, nil
		case typ == stdio.SortieFilesRequest:
			if conn.Files() {
				filesWG.Go(func() {
					_ = conn.WriteFrame(stdio.SortieFiles, j.sortieFiles(runCtx, m))
				})
			}
		case typ == stdio.StdinClosed:
			filesWG.Wait()
			exp.Close()
			if ctx.Err() == nil {
				j.writeTunnelExit(conn, 0)
			}
			j.log.Info("sandbox tunnel completed cleanly",
				slog.String("mode", cfg.mode),
				slog.String("dispatch_id", cfg.dispatchID),
			)
			return 0, false, nil
		case typ == stdio.Stdin:
			if len(payload) == 0 {
				continue
			}
			// ACP fallback input arrived on stdio: immediately tear down the
			// tunnel/registration and purge sandbox_token BEFORE starting the
			// in-sandbox fallback agent (opencode via WORKER_LLM_URL) in the
			// same /workspace.
			exp.Close()
			filesWG.Wait()
			return j.runSandboxTunnelFallback(ctx, m, conn, payload)
		default:
			exp.Close()
			filesWG.Wait()
			uerr := fmt.Errorf("unexpected stdio frame type %q from the control plane", typ)
			if ctx.Err() == nil {
				j.writeTunnelExit(conn, 1)
			}
			return 1, false, uerr
		}
	}
}

// runSandboxTunnelFallback launches the in-sandbox fallback agent (such as
// opencode via WORKER_LLM_URL) in the same seeded /workspace after the tunnel
// and single-use sandbox_token have already been purged.
func (j *job) runSandboxTunnelFallback(ctx context.Context, m machine.Machine, conn *stdio.Conn, initial []byte) (int, bool, error) {
	run := j.offer.Run
	if run.Command == "" {
		if ctx.Err() == nil {
			j.writeTunnelExit(conn, 1)
		}
		return 1, false, errors.New("sandbox tunnel fallback: the run names no command")
	}
	j.fallbackHarness = protocol.HarnessOpencode
	j.log.Warn("sandbox tunnel: launching in-sandbox fallback agent",
		slog.String("fallback_harness", protocol.HarnessOpencode),
		slog.String("command", run.Command),
	)

	agentCtx, stopAgent := context.WithCancel(ctx)
	defer stopAgent()

	var broken atomic.Bool
	stdin, stdinW := io.Pipe()
	var filesWG sync.WaitGroup
	pumpDone := make(chan struct{})
	go func() {
		defer func() {
			filesWG.Wait()
			close(pumpDone)
		}()
		if _, werr := stdinW.Write(initial); werr != nil {
			_ = stdinW.Close()
			return
		}
		closed, perr := pumpStdinTracked(conn, stdinW, &filesWG, func() []byte { return j.sortieFiles(agentCtx, m) })
		if !closed {
			broken.Store(true)
			stopAgent()
		}
		if perr != nil {
			_ = stdinW.CloseWithError(perr)
			if ctx.Err() == nil {
				j.log.Warn("stdio input ended", slog.String("error", perr.Error()))
			}
			return
		}
		_ = stdinW.Close()
	}()

	var stderr bytes.Buffer
	code, err := m.Exec(agentCtx, machine.Exec{
		Argv:    append([]string{run.Command}, run.Args...),
		Env:     j.agentEnv(m),
		Workdir: machine.GuestWorkspace,
		Stdin:   stdin,
		Stdout:  stdio.Writer{C: conn, Type: stdio.Stdout},
		Stderr:  io.MultiWriter(&limited{w: &stderr, n: 64 << 10}, lenient{stdio.Writer{C: conn, Type: stdio.Stderr}}),
	})
	_ = stdin.Close()
	stopAgent()
	if broken.Load() {
		<-pumpDone
		return -1, true, nil
	}
	if err == nil {
		j.log.Info("fallback agent exited",
			slog.Int("status", code),
			slog.Int64("egress_requests", j.egress.Requests()),
			slog.Int64("llm_requests", j.llm.Requests()),
		)
	}
	if code != 0 && stderr.Len() > 0 {
		j.log.Info("fallback agent standard error", slog.String("tail", tailString(stderr.String(), 2048)))
	}
	if ctx.Err() == nil {
		j.writeTunnelExit(conn, code)
	}
	_ = conn.Close()
	<-pumpDone
	return code, false, err
}

func pumpStdinTracked(c *stdio.Conn, w *io.PipeWriter, filesWG *sync.WaitGroup, files func() []byte) (bool, error) {
	for {
		typ, payload, err := c.ReadFrame()
		switch {
		case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed):
			return false, nil
		case err != nil:
			return false, err
		case typ == stdio.StdinClosed:
			return true, nil
		case typ == stdio.SortieFilesRequest && c.Files():
			filesWG.Go(func() { _ = c.WriteFrame(stdio.SortieFiles, files()) })
			continue
		case typ != stdio.Stdin:
			return true, fmt.Errorf("unexpected stdio frame type %q from the control plane", typ)
		}
		if _, err := w.Write(payload); err != nil {
			return true, nil
		}
	}
}

func (j *job) writeTunnelExit(c *stdio.Conn, code int) {
	if err := c.WriteFrame(stdio.Exit, stdio.ExitPayload(code)); err != nil {
		j.log.Warn("the exit did not reach the stdio flow", slog.String("error", err.Error()))
	}
}
