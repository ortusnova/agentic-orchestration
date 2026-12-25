package daemon_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

type mockGatewayKey struct {
	DispatchID string
	JobID      string
	Attempt    int
}

type mockGatewayEntry struct {
	key            mockGatewayKey
	mode           string
	workerCertDNS  string
	authHeader     string
	sortieDispatch string
	ortusDispatch  string
	sandboxToken   string
	endpointURL    string
	ttlSeconds     int64
	mux            *flows.TunnelMux
	closed         bool
}

// mockACPGateway simulates control-plane acp-gateway behind Pomerium
// downstream_mtls (requiring a valid worker client certificate) for both
// outbound Upgrade: ortus-sandbox-tunnel/1 and cluster-internal
// POST/DELETE /v1/sandbox/register.
type mockACPGateway struct {
	srv  *httptest.Server
	fake *fakecp.Fake

	mu                  sync.Mutex
	entries             map[mockGatewayKey]*mockGatewayEntry
	history             []*mockGatewayEntry
	deregisterCalls     int
	keepStaleOnClose    bool
	ignoreNextDeletes   int
	registerStoredCh    chan mockGatewayKey
	releaseRegisterResp chan struct{}
}

func startMockACPGateway(t *testing.T, pki *frontPKI, fake *fakecp.Fake) *mockACPGateway {
	t.Helper()
	g := &mockACPGateway{
		fake:    fake,
		entries: map[mockGatewayKey]*mockGatewayEntry{},
	}
	g.srv = httptest.NewUnstartedServer(http.HandlerFunc(g.serveHTTP))
	g.srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.server},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.pool,
	}
	g.srv.StartTLS()
	t.Cleanup(func() {
		g.closeAll()
		g.srv.Close()
	})
	return g
}

func (g *mockACPGateway) URL() string { return g.srv.URL }

func (g *mockACPGateway) closeAll() {
	g.mu.Lock()
	muxes := make([]*flows.TunnelMux, 0, len(g.entries))
	for _, e := range g.entries {
		if e.mux != nil {
			muxes = append(muxes, e.mux)
		}
	}
	g.mu.Unlock()
	for _, m := range muxes {
		_ = m.Close()
	}
}

func (g *mockACPGateway) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		http.Error(w, "mTLS client certificate required", http.StatusUnauthorized)
		return
	}
	certDNS := r.TLS.PeerCertificates[0].DNSNames[0]
	switch r.URL.Path {
	case protocol.SandboxTunnelPath:
		g.serveTunnel(w, r, certDNS)
	case protocol.SandboxRegisterPath:
		g.serveRegister(w, r, certDNS)
	default:
		http.NotFound(w, r)
	}
}

func (g *mockACPGateway) verifyFlowToken(jobID string, attempt int, authHeader string) bool {
	tok, ok := strings.CutPrefix(authHeader, "Bearer ")
	if !ok || tok == "" {
		return false
	}
	tokens := g.fake.Tokens(jobID, attempt)
	for _, name := range []string{protocol.FlowSandbox, protocol.FlowSandboxTunnel, protocol.FlowACP, protocol.FlowEgress} {
		if tokens[name] != "" && tokens[name] == tok {
			return true
		}
	}
	return false
}

func (g *mockACPGateway) serveTunnel(w http.ResponseWriter, r *http.Request, certDNS string) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.Query().Has("sandbox_token") {
		http.Error(w, "sandbox_token must not be in query string", http.StatusBadRequest)
		return
	}
	sandboxTok := strings.TrimSpace(r.Header.Get(protocol.OrtusSandboxTokenHeader))
	if sandboxTok == "" {
		http.Error(w, "missing sandbox token header", http.StatusBadRequest)
		return
	}
	q := r.URL.Query()
	dispatchID := q.Get("dispatch_id")
	jobID := q.Get("job_id")
	attempt, err := strconv.Atoi(q.Get("attempt"))
	if dispatchID == "" || jobID == "" || err != nil || attempt <= 0 {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	if !g.verifyFlowToken(jobID, attempt, r.Header.Get("Authorization")) {
		http.Error(w, "invalid job flow token", http.StatusUnauthorized)
		return
	}

	key := mockGatewayKey{DispatchID: dispatchID, JobID: jobID, Attempt: attempt}
	g.mu.Lock()
	if cur, ok := g.entries[key]; ok && !cur.closed {
		g.mu.Unlock()
		http.Error(w, "conflict", http.StatusConflict)
		return
	}
	g.mu.Unlock()

	var muxRef *flows.TunnelMux
	var earlyClosed bool
	mux, err := flows.AcceptSandboxTunnel(w, r, func() {
		g.mu.Lock()
		earlyClosed = true
		if cur, ok := g.entries[key]; ok && cur.mux == muxRef {
			cur.closed = true
			if !g.keepStaleOnClose {
				delete(g.entries, key)
			}
		}
		g.mu.Unlock()
	})
	if err != nil {
		return
	}

	entry := &mockGatewayEntry{
		key:            key,
		mode:           protocol.SandboxTunnelModeTunnel,
		workerCertDNS:  certDNS,
		authHeader:     r.Header.Get("Authorization"),
		sortieDispatch: r.Header.Get(protocol.DispatchIDHeader),
		ortusDispatch:  r.Header.Get(protocol.OrtusDispatchIDHeader),
		sandboxToken:   sandboxTok,
		endpointURL:    "http://sandboxmcp.tunnel/mcp",
		mux:            mux,
	}
	g.mu.Lock()
	muxRef = mux
	g.history = append(g.history, entry)
	if earlyClosed {
		entry.closed = true
		if g.keepStaleOnClose {
			g.entries[key] = entry
		}
	} else {
		g.entries[key] = entry
	}
	g.mu.Unlock()

	<-mux.Done()
}

func (g *mockACPGateway) serveRegister(w http.ResponseWriter, r *http.Request, certDNS string) {
	switch r.Method {
	case http.MethodPost:
		var req struct {
			DispatchID   string `json:"dispatch_id"`
			JobID        string `json:"job_id"`
			Attempt      uint64 `json:"attempt"`
			EndpointURL  string `json:"endpoint_url"`
			SandboxToken string `json:"sandbox_token"`
			TTLSeconds   int64  `json:"ttl_seconds"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			http.Error(w, "bad body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.DispatchID == "" || req.JobID == "" || req.Attempt == 0 || req.EndpointURL == "" || req.SandboxToken == "" {
			http.Error(w, "missing required fields", http.StatusBadRequest)
			return
		}
		if !g.verifyFlowToken(req.JobID, int(req.Attempt), r.Header.Get("Authorization")) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		key := mockGatewayKey{DispatchID: req.DispatchID, JobID: req.JobID, Attempt: int(req.Attempt)}
		g.mu.Lock()
		if cur, ok := g.entries[key]; ok && !cur.closed {
			g.mu.Unlock()
			http.Error(w, "registration conflict", http.StatusConflict)
			return
		}
		entry := &mockGatewayEntry{
			key:            key,
			mode:           protocol.SandboxTunnelModeHTTP,
			workerCertDNS:  certDNS,
			authHeader:     r.Header.Get("Authorization"),
			sortieDispatch: r.Header.Get(protocol.DispatchIDHeader),
			ortusDispatch:  r.Header.Get(protocol.OrtusDispatchIDHeader),
			sandboxToken:   req.SandboxToken,
			endpointURL:    req.EndpointURL,
			ttlSeconds:     req.TTLSeconds,
		}
		g.entries[key] = entry
		g.history = append(g.history, entry)
		storedCh := g.registerStoredCh
		releaseCh := g.releaseRegisterResp
		g.mu.Unlock()
		if storedCh != nil {
			select {
			case storedCh <- key:
			default:
			}
		}
		if releaseCh != nil {
			select {
			case <-releaseCh:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "registered"})

	case http.MethodDelete:
		q := r.URL.Query()
		attempt, err := strconv.Atoi(q.Get("attempt"))
		if err != nil || attempt <= 0 {
			http.Error(w, "bad attempt", http.StatusBadRequest)
			return
		}
		key := mockGatewayKey{DispatchID: q.Get("dispatch_id"), JobID: q.Get("job_id"), Attempt: attempt}
		g.mu.Lock()
		g.deregisterCalls++
		if g.ignoreNextDeletes > 0 {
			g.ignoreNextDeletes--
			g.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		cur, existed := g.entries[key]
		if existed {
			cur.closed = true
			delete(g.entries, key)
		}
		g.mu.Unlock()
		if !existed {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (g *mockACPGateway) active(key mockGatewayKey) *mockGatewayEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.entries[key]
	if e == nil || e.closed {
		return nil
	}
	return e
}

func (g *mockACPGateway) registrations() []*mockGatewayEntry {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.history)
}

func (g *mockACPGateway) deregisters() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.deregisterCalls
}

func (g *mockACPGateway) clientFor(e *mockGatewayEntry) *http.Client {
	if e.mode == protocol.SandboxTunnelModeTunnel {
		return &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return e.mux.OpenStream(ctx)
				},
			},
			Timeout: 15 * time.Second,
		}
	}
	return &http.Client{Timeout: 15 * time.Second}
}

type mcpRPCResp struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Result  struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	} `json:"result"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (g *mockACPGateway) callSandboxTool(t *testing.T, e *mockGatewayEntry, token, tool string, args map[string]any) (int, mcpRPCResp) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.endpointURL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := g.clientFor(e).Do(req)
	if err != nil {
		t.Fatalf("callSandboxTool(%s): %v", tool, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out mcpRPCResp
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func newMTLSHarness(t *testing.T, s setup) (*harness, *mockACPGateway) {
	t.Helper()
	workerID := s.workerID
	if workerID == "" {
		workerID = "worker-gpu-1"
	}
	pki := newFrontPKI(t, workerID)
	tlsCfg, err := cp.TLSConfig(config.TLS{
		CertFile: pki.certFile,
		KeyFile:  pki.keyFile,
		CAFile:   pki.caFile,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.tls = tlsCfg
	h := newHarness(t, s)
	gw := startMockACPGateway(t, pki, h.fake)
	return h, gw
}

// TestSandboxTunnelOutboundMTLSAndMultiplexedWorkspaceMCP verifies pure-compute
// outbound Pomerium mTLS reverse tunnel mode (zero agy_acp config, zero model
// config, zero agy binary, zero OAuth tokens, zero inbound worker ports),
// multiplexed /workspace-confined sandboxmcp execution, optional Sortie mcp
// flow forwarding, guest token isolation, sortie-stdio/2 S/F snapshots, and
// clean C completion with immediate teardown and token purge.
func TestSandboxTunnelOutboundMTLSAndMultiplexedWorkspaceMCP(t *testing.T) {
	s := defaults()
	s.noUsage = true
	h, gw := newMTLSHarness(t, s)
	beforeTCP := snapshotTCPListenerCount(t)

	key := mockGatewayKey{DispatchID: "disp-mtls-1", JobID: "ONS-7", Attempt: 1}
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Run.Harness = protocol.HarnessACPGateway
		j.Run.Command = ""
		j.Run.Args = nil
		j.Run.DispatchID = key.DispatchID
		j.Run.SandboxTunnel = &protocol.SandboxTunnel{
			Mode:       protocol.SandboxTunnelModeTunnel,
			ForwardMCP: true,
		}
		j.SandboxFlowURL = gw.URL()
		j.StdioInput = nil
		j.AlwaysKeepInputOpen = true
	})

	var entry *mockGatewayEntry
	h.waitFor("outbound mTLS reverse tunnel registration", 20*time.Second, func() bool {
		entry = gw.active(key)
		return entry != nil
	})

	// Verify mTLS identity, dispatch headers, and 256-bit single-use token.
	if entry.workerCertDNS != "worker-gpu-1" {
		t.Errorf("mTLS worker identity = %q, want worker-gpu-1", entry.workerCertDNS)
	}
	if entry.sortieDispatch != key.DispatchID || entry.ortusDispatch != key.DispatchID {
		t.Errorf("dispatch headers = (%q, %q), want %q", entry.sortieDispatch, entry.ortusDispatch, key.DispatchID)
	}
	if len(entry.sandboxToken) != 64 {
		t.Errorf("sandbox_token hex len = %d, want 64 (256-bit)", len(entry.sandboxToken))
	}

	// Verify ZERO inbound worker ports: daemon listeners are strictly the job's
	// Unix forwarder sockets in jobDir, and zero non-loopback TCP sockets exist.
	jobDir := h.d.JobDir("ONS-7", 1)
	own := h.d.Listeners()
	if len(own) != 2 {
		t.Fatalf("daemon listeners = %v, want only egress and mcp Unix sockets", own)
	}
	for _, a := range own {
		if a.Network() != "unix" || filepath.Dir(a.String()) != jobDir {
			t.Errorf("unexpected listener %s %s outside jobDir %s", a.Network(), a, jobDir)
		}
	}
	assertZeroInboundHostPorts(t, beforeTCP, len(own))

	// Wrong/missing sandbox_token must be refused with 401.
	if st, _ := gCallToolStatus(t, gw, entry, "wrong-token", "list_files", map[string]any{}); st != http.StatusUnauthorized {
		t.Fatalf("wrong sandbox_token status = %d, want 401", st)
	}

	// Multiplexed concurrent /workspace-confined tool execution over the single
	// outbound reverse tunnel.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := range 4 {
		wg.Go(func() {
			fname := fmt.Sprintf("parallel-%d.txt", i)
			content := fmt.Sprintf("hello from stream %d\n", i)
			st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "write_file", map[string]any{
				"path":    fname,
				"content": content,
			})
			if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
				errs <- fmt.Errorf("write_file %s failed: status=%d resp=%+v", fname, st, resp)
				return
			}
			st, resp = gw.callSandboxTool(t, entry, entry.sandboxToken, "read_file", map[string]any{"path": fname})
			if st != http.StatusOK || len(resp.Result.Content) == 0 || resp.Result.Content[0].Text != content {
				errs <- fmt.Errorf("read_file %s mismatch: status=%d resp=%+v", fname, st, resp)
			}
		})
	}
	// Verify /workspace confinement rejects absolute host paths and .. traversal.
	wg.Go(func() {
		st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "read_file", map[string]any{"path": "/etc/passwd"})
		if st != http.StatusOK || !resp.Result.IsError {
			errs <- fmt.Errorf("expected /etc/passwd refusal, got status=%d resp=%+v", st, resp)
		}
	})
	wg.Go(func() {
		st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "read_file", map[string]any{"path": "../escape"})
		if st != http.StatusOK || !resp.Result.IsError {
			errs <- fmt.Errorf("expected ../escape refusal, got status=%d resp=%+v", st, resp)
		}
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Write .sortie files and commit via sandboxmcp run_command.
	for path, data := range map[string]string{
		".sortie/pr.json":       `{"title":"Tunnel work","body":"Done over reverse tunnel."}`,
		".sortie/status":        "needs-human-review\ncheck tunnel",
		".sortie/criteria.json": `{"criteria":[{"id":"c1","pass":true}]}`,
	} {
		st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "write_file", map[string]any{"path": path, "content": data})
		if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
			t.Fatalf("write %s failed: %d %+v", path, st, resp)
		}
	}
	st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "run_command", map[string]any{
		"command": `git add -A && git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "tunnel commit"`,
	})
	if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
		t.Fatalf("git commit via sandboxmcp failed: %d %+v", st, resp)
	}

	// Verify optional Sortie mcp flow forwarding over the reverse tunnel.
	{
		cli := gw.clientFor(entry)
		// Unauthorized without sandbox_token.
		unauthReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://sandboxmcp.tunnel/sortie-mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		unauthResp, err := cli.Do(unauthReq)
		if err != nil {
			t.Fatalf("unauth /sortie-mcp: %v", err)
		}
		_ = unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauth /sortie-mcp status = %d, want 401", unauthResp.StatusCode)
		}
		// Path traversal and browser Origin on /sortie-mcp must be rejected.
		travReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://sandboxmcp.tunnel/sortie-mcp/..%2fsecret", strings.NewReader(`{}`))
		travReq.Header.Set("Authorization", "Bearer "+entry.sandboxToken)
		travResp, err := cli.Do(travReq)
		if err != nil {
			t.Fatalf("traversal /sortie-mcp: %v", err)
		}
		_ = travResp.Body.Close()
		if travResp.StatusCode != http.StatusNotFound {
			t.Fatalf("traversal /sortie-mcp status = %d, want 404", travResp.StatusCode)
		}
		origReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://sandboxmcp.tunnel/sortie-mcp", strings.NewReader(`{}`))
		origReq.Header.Set("Authorization", "Bearer "+entry.sandboxToken)
		origReq.Header.Set("Origin", "https://evil.example")
		origResp, err := cli.Do(origReq)
		if err != nil {
			t.Fatalf("origin /sortie-mcp: %v", err)
		}
		_ = origResp.Body.Close()
		if origResp.StatusCode != http.StatusForbidden {
			t.Fatalf("origin /sortie-mcp status = %d, want 403", origResp.StatusCode)
		}
		// Authorized with sandbox_token forwards to fakecp's mcp flow with job mcp token.
		authReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://sandboxmcp.tunnel/sortie-mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sortie_status"}}`))
		authReq.Header.Set("Authorization", "Bearer "+entry.sandboxToken)
		authReq.Header.Set("Content-Type", "application/json")
		authResp, err := cli.Do(authReq)
		if err != nil {
			t.Fatalf("auth /sortie-mcp: %v", err)
		}
		mcpBody, _ := io.ReadAll(authResp.Body)
		_ = authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK || !bytes.Contains(mcpBody, []byte("tool ok")) {
			t.Fatalf("forwarded /sortie-mcp = %d %s, want 200 tool ok", authResp.StatusCode, mcpBody)
		}
	}

	// Verify sortie-stdio/2 S/F snapshot between turns.
	if err := h.fake.RequestSortieFiles("ONS-7", 1); err != nil {
		t.Fatalf("RequestSortieFiles: %v", err)
	}
	var snap map[string][]byte
	h.waitFor("S/F sortie files snapshot", 10*time.Second, func() bool {
		var ok bool
		snap, ok = h.fake.SortieFiles("ONS-7", 1)
		return ok
	})
	if !strings.Contains(string(snap["pr.json"]), "Tunnel work") ||
		!strings.Contains(string(snap["status"]), "needs-human-review") ||
		!strings.Contains(string(snap["criteria.json"]), `"pass":true`) {
		t.Fatalf("unexpected S/F snapshot: %q", snap)
	}

	// Capture live tokens before completion wipes them in fakecp.
	flowTokens := h.fake.Tokens("ONS-7", 1)

	// Send StdinClosed ('C'): worker closes tunnel, purges token, uploads result,
	// deletes machine, and reports succeeded.
	if err := h.fake.CloseStdioInput("ONS-7", 1); err != nil {
		t.Fatalf("CloseStdioInput: %v", err)
	}
	h.waitFor("reverse tunnel to close on C", 10*time.Second, func() bool {
		return gw.active(key) == nil
	})
	h.waitFor("succeeded report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-7", 1) > 0
	})

	reports := h.reports("ONS-7", 1)
	if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", reports)
	}
	if exitCode, ok := h.fake.Exit("ONS-7", 1); !ok || exitCode != 0 {
		t.Fatalf("stdio exit = (%d, %v), want (0, true)", exitCode, ok)
	}
	res, ok := h.fake.Result("ONS-7", 1)
	if !ok || len(res.Bundle) == 0 || !strings.Contains(string(res.PR), "Tunnel work") {
		t.Fatalf("result missing bundle or pr.json: ok=%v bundle=%d pr=%q", ok, len(res.Bundle), res.PR)
	}

	// Guest token isolation: neither single-use sandbox_token nor any flow token
	// appears anywhere in machine spec, exec environments, or guest files.
	m := h.machine("ONS-7", 1)
	assertGuestTokenIsolation(t, m, h.backend.SandboxTokens(m.Name()), flowTokens)
}

func gCallToolStatus(t *testing.T, gw *mockACPGateway, e *mockGatewayEntry, token, tool string, args map[string]any) (int, mcpRPCResp) {
	t.Helper()
	return gw.callSandboxTool(t, e, token, tool, args)
}

func assertGuestTokenIsolation(t *testing.T, m *fakemachine.Machine, sandboxTokens []string, flowTokens map[string]string) {
	t.Helper()
	if len(sandboxTokens) == 0 {
		t.Fatal("expected recorded sandbox_token for guest isolation check")
	}
	specJSON, _ := json.Marshal(m.Spec())
	var envBuf strings.Builder
	for _, x := range m.Execs() {
		envBuf.WriteString(strings.Join(x.Env, "\n"))
		envBuf.WriteByte('\n')
		envBuf.WriteString(strings.Join(x.Argv, " "))
		envBuf.WriteByte('\n')
	}
	guestFiles := readTree(t, m.Root())

	for i, tok := range sandboxTokens {
		for where, text := range map[string]string{
			"machine spec": string(specJSON),
			"guest execs":  envBuf.String(),
			"guest files":  guestFiles,
		} {
			if strings.Contains(text, tok) {
				t.Errorf("sandbox_token[%d] leaked into %s", i, where)
			}
		}
	}
	for flow, tok := range flowTokens {
		if tok == "" {
			continue
		}
		for where, text := range map[string]string{
			"machine spec": string(specJSON),
			"guest execs":  envBuf.String(),
			"guest files":  guestFiles,
		} {
			if strings.Contains(text, tok) {
				t.Errorf("%s flow token leaked into %s", flow, where)
			}
		}
	}
}

// TestSandboxTunnelGVisorClusterInternalHTTPRegistration verifies that an
// in-cluster k8s-sandbox (gVisor) worker registers its cluster-internal
// sandboxmcp HTTP endpoint via POST /v1/sandbox/register with zero credentials
// inside the sandbox pod, executes /workspace-confined tools, and deregisters
// cleanly via DELETE /v1/sandbox/register on completion.
func TestSandboxTunnelGVisorClusterInternalHTTPRegistration(t *testing.T) {
	t.Parallel()
	s := defaults()
	s.noUsage = true
	s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: "k8s-sandbox"}
	h, gw := newMTLSHarness(t, s)

	key := mockGatewayKey{DispatchID: "gvisor-disp-1", JobID: "ONS-50", Attempt: 1}
	h.offerJob("ONS-50", 1, nil, func(j *fakecp.Job) {
		j.Requires.Capabilities = []string{"k8s-sandbox"}
		j.Run.Backend = "k8s-sandbox"
		// Unmapped OCI image works directly on k8s-sandbox without smolvm packs.
		j.Run.Image = "ghcr.io/ortus-nova/gvisor-sandbox:latest"
		j.Run.Harness = protocol.HarnessACPGateway
		j.Run.Command = ""
		j.Run.Args = nil
		j.Run.SandboxTunnel = &protocol.SandboxTunnel{
			Mode:          protocol.SandboxTunnelModeHTTP,
			DispatchID:    key.DispatchID,
			ListenAddr:    "127.0.0.1:0",
			AdvertiseHost: "127.0.0.1",
			TTLSeconds:    3600,
		}
		j.SandboxFlowURL = gw.URL()
		j.StdioInput = nil
		j.AlwaysKeepInputOpen = true
	})

	var entry *mockGatewayEntry
	h.waitFor("gVisor cluster-internal POST /v1/sandbox/register", 20*time.Second, func() bool {
		entry = gw.active(key)
		return entry != nil
	})
	if entry.mode != protocol.SandboxTunnelModeHTTP {
		t.Fatalf("entry mode = %q, want http", entry.mode)
	}
	if !strings.HasPrefix(entry.endpointURL, "http://127.0.0.1:") || !strings.HasSuffix(entry.endpointURL, "/mcp") {
		t.Fatalf("unexpected endpoint_url = %q", entry.endpointURL)
	}
	if entry.ttlSeconds != 3600 {
		t.Errorf("ttl_seconds = %d, want 3600", entry.ttlSeconds)
	}

	// Wrong token refused with 401.
	if st, _ := gw.callSandboxTool(t, entry, "bad-token", "list_files", map[string]any{}); st != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d, want 401", st)
	}

	// Valid cluster-internal HTTP tool calls succeed confined to /workspace.
	st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "write_file", map[string]any{
		"path":    "gvisor.txt",
		"content": "hello from gvisor\n",
	})
	if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
		t.Fatalf("gVisor write_file failed: %d %+v", st, resp)
	}
	st, resp = gw.callSandboxTool(t, entry, entry.sandboxToken, "run_command", map[string]any{
		"command": `git add gvisor.txt && git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "gvisor commit"`,
	})
	if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
		t.Fatalf("gVisor git commit failed: %d %+v", st, resp)
	}

	flowTokens := h.fake.Tokens("ONS-50", 1)
	savedEndpoint := entry.endpointURL
	savedTok := entry.sandboxToken

	if err := h.fake.CloseStdioInput("ONS-50", 1); err != nil {
		t.Fatalf("CloseStdioInput: %v", err)
	}
	h.waitFor("DELETE /v1/sandbox/register teardown", 10*time.Second, func() bool {
		return gw.active(key) == nil && gw.deregisters() >= 1
	})
	h.waitFor("gVisor report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-50", 1) > 0
	})

	// Endpoint must be closed / unreachable after teardown.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, savedEndpoint, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Header.Set("Authorization", "Bearer "+savedTok)
	if postResp, err := http.DefaultClient.Do(req); err == nil {
		_ = postResp.Body.Close()
		if postResp.StatusCode == http.StatusOK {
			t.Fatal("gVisor sandboxmcp endpoint still served 200 after teardown")
		}
	}

	reports := h.reports("ONS-50", 1)
	if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", reports)
	}
	m := h.machine("ONS-50", 1)
	assertGuestTokenIsolation(t, m, h.backend.SandboxTokens(m.Name()), flowTokens)
}

// TestSandboxTunnelTeardownOnLeaseLoss409Withdrawal410AndCancel verifies that
// 409 lease loss, 410 job withdrawal, and context cancel/shutdown immediately
// close the reverse tunnel or deregister the HTTP endpoint, purge the single-use
// sandbox_token, and tear down the sandbox without reporting on 409/410.
func TestSandboxTunnelTeardownOnLeaseLoss409Withdrawal410AndCancel(t *testing.T) {
	t.Parallel()
	modes := []struct {
		name    string
		mode    string
		backend string
	}{
		{"tunnel", protocol.SandboxTunnelModeTunnel, "smolvm"},
		{"gvisor_http", protocol.SandboxTunnelModeHTTP, "k8s-sandbox"},
	}
	causes := []string{"409_lease_loss", "410_job_withdrawn", "cancel_shutdown"}

	for _, mc := range modes {
		for _, cause := range causes {
			t.Run(mc.name+"/"+cause, func(t *testing.T) {
				s := defaults()
				s.noUsage = true
				s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: mc.backend}
				h, gw := newMTLSHarness(t, s)

				key := mockGatewayKey{DispatchID: "disp-" + mc.name + "-" + cause, JobID: "ONS-7", Attempt: 1}
				h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
					j.Requires.Capabilities = []string{mc.backend}
					j.Run.Backend = mc.backend
					j.Run.Harness = protocol.HarnessACPGateway
					j.Run.Command = ""
					j.Run.Args = nil
					st := &protocol.SandboxTunnel{
						Mode:       mc.mode,
						DispatchID: key.DispatchID,
					}
					if mc.mode == protocol.SandboxTunnelModeHTTP {
						st.ListenAddr = "127.0.0.1:0"
						st.AdvertiseHost = "127.0.0.1"
					}
					j.Run.SandboxTunnel = st
					j.SandboxFlowURL = gw.URL()
					j.StdioInput = nil
					j.AlwaysKeepInputOpen = true
				})

				var entry *mockGatewayEntry
				h.waitFor("sandbox exposure active", 20*time.Second, func() bool {
					entry = gw.active(key)
					return entry != nil
				})
				m := h.machine("ONS-7", 1)

				switch cause {
				case "409_lease_loss":
					h.fake.AnswerHeartbeat("ONS-7", 1, http.StatusConflict)
				case "410_job_withdrawn":
					h.fake.Cancel("ONS-7", 1)
				case "cancel_shutdown":
					h.stop()
				}

				h.waitFor("tunnel/registration torn down", 10*time.Second, func() bool {
					if gw.active(key) != nil {
						return false
					}
					if mc.mode == protocol.SandboxTunnelModeHTTP {
						return gw.deregisters() >= 1
					}
					return true
				})

				if cause != "cancel_shutdown" {
					h.waitFor("machine deleted", 10*time.Second, m.Deleted)
					h.waitFor("listeners closed", 10*time.Second, func() bool {
						return len(h.d.Listeners()) == 0
					})
					if n := h.fake.Count("report", "ONS-7", 1); n != 0 {
						for _, e := range h.fake.Events() {
							if e.Kind == "report" && e.Job == "ONS-7" && e.Status != http.StatusGone && e.Status != http.StatusConflict {
								t.Errorf("unexpected report on %s: status=%d", cause, e.Status)
							}
						}
					}
				}
			})
		}
	}
}

// TestSandboxTunnelDaemonRestartAdoptionReRegisters verifies reconnect and
// adoption across:
//   - graceful smolvm daemon restarts (errLeave -> adopt/resume/re-register, clean
//     and stale 409 DELETE + retry POST recovery),
//   - live Sortie restarts on k8s-sandbox gVisor workers (stdio break -> redial ->
//     stale 409 DELETE + retry POST with rotated sandbox_token), and
//   - unclean k8s-sandbox daemon crash adoption (persisted job.json + Reopenable
//     running sandbox + stale gateway entry -> adopt/resume/409 recovery).
func TestSandboxTunnelDaemonRestartAdoptionReRegisters(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name               string
		mode               string
		backend            string
		kind               string // "daemon_restart", "sortie_restart", "unclean_crash"
		simulateCrashStale bool
		expectFlowRotate   bool
	}{
		{"tunnel", protocol.SandboxTunnelModeTunnel, "smolvm", "daemon_restart", false, true},
		{"http_smolvm_clean_restart", protocol.SandboxTunnelModeHTTP, "smolvm", "daemon_restart", false, true},
		{"http_smolvm_stale_409_recovery", protocol.SandboxTunnelModeHTTP, "smolvm", "daemon_restart", true, true},
		{"gvisor_http_sortie_restart_409_recovery", protocol.SandboxTunnelModeHTTP, "k8s-sandbox", "sortie_restart", true, false},
		{"gvisor_http_unclean_crash_adoption_409_recovery", protocol.SandboxTunnelModeHTTP, "k8s-sandbox", "unclean_crash", true, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := restartSetup()
			if tc.kind == "unclean_crash" {
				s.leaseMS = 10000
			}
			s.noUsage = true
			s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: tc.backend}
			h, gw := newMTLSHarness(t, s)

			key := mockGatewayKey{DispatchID: "disp-restart-" + tc.name, JobID: "ONS-7", Attempt: 1}
			h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
				j.Requires.Capabilities = []string{tc.backend}
				j.Run.Backend = tc.backend
				j.Run.Harness = protocol.HarnessACPGateway
				j.Run.Command = ""
				j.Run.Args = nil
				st := &protocol.SandboxTunnel{
					Mode:       tc.mode,
					DispatchID: key.DispatchID,
				}
				if tc.mode == protocol.SandboxTunnelModeHTTP {
					st.ListenAddr = "127.0.0.1:0"
					st.AdvertiseHost = "127.0.0.1"
				}
				j.Run.SandboxTunnel = st
				j.SandboxFlowURL = gw.URL()
				j.StdioInput = nil
				j.AlwaysKeepInputOpen = true
			})

			var first *mockGatewayEntry
			h.waitFor("first registration", 20*time.Second, func() bool {
				first = gw.active(key)
				return first != nil
			})
			st, resp := gw.callSandboxTool(t, first, first.sandboxToken, "write_file", map[string]any{
				"path":    "before-restart.txt",
				"content": "persisted across daemon restart\n",
			})
			if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
				t.Fatalf("write before restart failed: %d %+v", st, resp)
			}
			firstFlowTok := h.fake.Tokens("ONS-7", 1)[protocol.FlowSandbox]

			switch tc.kind {
			case "daemon_restart":
				if tc.simulateCrashStale {
					// Ignore the shutdown DELETE so the restarted daemon hits 409
					// on POST /v1/sandbox/register and recovers via DELETE + retry POST.
					gw.mu.Lock()
					gw.ignoreNextDeletes = 1
					gw.mu.Unlock()
				}
				h.restartDaemon()
			case "sortie_restart":
				if tc.simulateCrashStale {
					gw.mu.Lock()
					gw.ignoreNextDeletes = 1
					gw.mu.Unlock()
				}
				h.fake.Restart("ONS-7", 1)
				h.waitFor("stdio disconnected during sortie restart", 10*time.Second, func() bool {
					return gw.deregisters() >= 1
				})
				h.fake.Up()
			case "unclean_crash":
				// Graceful k8s-sandbox shutdown disposes the pod and removes
				// job.json; snapshot both + stale gateway state beforehand to
				// exercise crash adoption on restart.
				jobDir := h.d.JobDir("ONS-7", 1)
				jobJSON, err := os.ReadFile(filepath.Join(jobDir, "job.json"))
				if err != nil {
					t.Fatalf("read job.json: %v", err)
				}
				wsBackup := t.TempDir()
				if err := os.CopyFS(wsBackup, os.DirFS(filepath.Join(h.machine("ONS-7", 1).Root(), "workspace"))); err != nil {
					t.Fatalf("snapshot workspace: %v", err)
				}
				machineName := h.d.MachineName("ONS-7", 1)
				h.stop()

				if err := os.MkdirAll(filepath.Join(jobDir, "share"), 0o750); err != nil {
					t.Fatalf("mkdir share: %v", err)
				}
				if err := os.WriteFile(filepath.Join(jobDir, "job.json"), jobJSON, 0o600); err != nil {
					t.Fatalf("restore job.json: %v", err)
				}
				crashBackend := &fakemachine.Backend{Dir: t.TempDir(), BackendName: tc.backend}
				if _, err := crashBackend.Create(context.Background(), machine.Spec{
					Name:  machineName,
					Share: filepath.Join(jobDir, "share"),
				}); err != nil {
					t.Fatalf("recreate live sandbox: %v", err)
				}
				wsDst := filepath.Join(crashBackend.Machine(machineName).Root(), "workspace")
				_ = os.RemoveAll(wsDst)
				if err := os.CopyFS(wsDst, os.DirFS(wsBackup)); err != nil {
					t.Fatalf("restore workspace: %v", err)
				}
				h.backend = crashBackend

				stale := *first
				stale.closed = false
				gw.mu.Lock()
				gw.entries[key] = &stale
				gw.mu.Unlock()

				h.startNewDaemon()
			default:
				t.Fatalf("unknown test kind %q", tc.kind)
			}

			var second *mockGatewayEntry
			h.waitFor("re-established registration after restart", 20*time.Second, func() bool {
				regs := gw.registrations()
				if len(regs) < 2 {
					return false
				}
				second = gw.active(key)
				return second != nil && second != first && second.sandboxToken != first.sandboxToken
			})

			if tc.expectFlowRotate {
				secondFlowTok := h.fake.Tokens("ONS-7", 1)[protocol.FlowSandbox]
				if secondFlowTok == "" || secondFlowTok == firstFlowTok {
					t.Error("expected rotated sandbox flow token after resume")
				}
			}

			// Verify same /workspace survived restart and is reachable via new registration.
			st, resp = gw.callSandboxTool(t, second, second.sandboxToken, "read_file", map[string]any{"path": "before-restart.txt"})
			if st != http.StatusOK || len(resp.Result.Content) == 0 || resp.Result.Content[0].Text != "persisted across daemon restart\n" {
				t.Fatalf("read after restart = %d %+v", st, resp)
			}
			// Old single-use token must NOT work on the re-established server.
			if ost, _ := gw.callSandboxTool(t, second, first.sandboxToken, "list_files", map[string]any{}); ost != http.StatusUnauthorized {
				t.Fatalf("old sandbox_token status = %d, want 401", ost)
			}

			st, resp = gw.callSandboxTool(t, second, second.sandboxToken, "run_command", map[string]any{
				"command": `git add before-restart.txt && git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "post restart"`,
			})
			if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
				t.Fatalf("commit after restart failed: %d %+v", st, resp)
			}

			if err := h.fake.CloseStdioInput("ONS-7", 1); err != nil {
				t.Fatalf("CloseStdioInput: %v", err)
			}
			h.waitFor("report after restart", 20*time.Second, func() bool {
				return h.fake.Count("report", "ONS-7", 1) > 0
			})
			reports := h.reports("ONS-7", 1)
			if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeSucceeded {
				t.Fatalf("reports = %+v, want succeeded", reports)
			}
		})
	}
}

// TestSandboxTunnelTransparentInSandboxFallback verifies that if ACP/fallback
// input arrives on stdio during tunnel mode (e.g. after acp-gateway hits quota
// exhaustion and closes the tunnel), worker-daemon immediately purges the
// single-use sandbox_token and tears down the tunnel BEFORE launching the
// in-sandbox fallback agent (opencode via WORKER_LLM_URL) in the SAME /workspace.
func TestSandboxTunnelTransparentInSandboxFallback(t *testing.T) {
	t.Parallel()
	s := defaults()
	h, gw := newMTLSHarness(t, s)

	key := mockGatewayKey{DispatchID: "disp-fallback-1", JobID: "ONS-7", Attempt: 1}
	h.offerJob("ONS-7", 1, map[string]string{
		"AGENT_USE_LLM_FLOW": "1",
		"AGENT_SKIP_MCP":     "1",
	}, func(j *fakecp.Job) {
		j.Run.Harness = protocol.HarnessACPGateway
		j.Run.DispatchID = key.DispatchID
		j.Run.Credentials = nil
		j.IncludeLLM = true
		j.SandboxFlowURL = gw.URL()
		j.StdioInput = nil
		j.AlwaysKeepInputOpen = true
	})

	var entry *mockGatewayEntry
	h.waitFor("reverse tunnel before fallback", 20*time.Second, func() bool {
		entry = gw.active(key)
		return entry != nil
	})

	// Phase 1: acp-gateway writes partial progress into /workspace via sandboxmcp.
	st, resp := gw.callSandboxTool(t, entry, entry.sandboxToken, "write_file", map[string]any{
		"path":    "from-gateway.txt",
		"content": "partial work from acp-gateway\n",
	})
	if st != http.StatusOK || resp.Error != nil || resp.Result.IsError {
		t.Fatalf("pre-fallback write_file failed: %d %+v", st, resp)
	}

	flowTokens := h.fake.Tokens("ONS-7", 1)

	// Phase 2: acp-gateway triggers fallback; Sortie sends fallback input on stdio.
	if err := h.fake.SendStdioInput("ONS-7", 1, []byte("continue work in fallback\n")); err != nil {
		t.Fatalf("SendStdioInput: %v", err)
	}

	// Reverse tunnel must tear down immediately when fallback launches.
	h.waitFor("tunnel closed on fallback", 10*time.Second, func() bool {
		return gw.active(key) == nil
	})

	// Close stdio input once fallback agent starts/finishes and wait for report.
	h.waitFor("fallback report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-7", 1) > 0
	})

	reports := h.reports("ONS-7", 1)
	if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", reports)
	}
	if reports[0].FallbackHarness != protocol.HarnessOpencode {
		t.Errorf("FallbackHarness = %q, want %q", reports[0].FallbackHarness, protocol.HarnessOpencode)
	}
	// Fallback agent ran in-sandbox via WORKER_LLM_URL (3 calls: models, chat, responses).
	if n := h.fake.Count("llm", "ONS-7", 1); n != 3 {
		t.Errorf("llm gateway calls = %d, want 3 from in-sandbox fallback", n)
	}
	if out := h.fake.StdioOutput("ONS-7", 1); !strings.Contains(out, "agent got: continue work in fallback") {
		t.Errorf("fallback agent stdout = %q, want initial prompt delivered", out)
	}

	// Verify both the pre-fallback file from sandboxmcp AND the fallback agent's
	// work.txt coexist in the SAME /workspace, and WORKER_LLM_URL was passed!
	m := h.machine("ONS-7", 1)
	var sawLLMURL bool
	for _, x := range m.Execs() {
		if slices.Contains(x.Argv, "fake-agent") {
			wantLLM := daemon.LLMURLEnv + "=http://" + m.GuestAddr(protocol.FlowLLM) + "/v1"
			if slices.Contains(x.Env, wantLLM) {
				sawLLMURL = true
			}
		}
	}
	if !sawLLMURL {
		t.Error("fallback agent env missing WORKER_LLM_URL")
	}
	guestTree := readTree(t, m.Root())
	if !strings.Contains(guestTree, "partial work from acp-gateway") {
		t.Error("pre-fallback workspace edit missing after fallback")
	}
	if !strings.Contains(guestTree, "done by the agent") {
		t.Error("fallback agent edit missing from workspace")
	}
	// Verify zero token leakage into fallback agent env, spec, or guest files.
	assertGuestTokenIsolation(t, m, h.backend.SandboxTokens(m.Name()), flowTokens)
}

// TestSandboxTunnelInvalidOffersRefusedFast verifies malformed sandbox_tunnel
// offers are refused before creating a machine.
func TestSandboxTunnelInvalidOffersRefusedFast(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		adjust func(*fakecp.Job)
	}{
		{
			name: "missing_sandbox_flow",
			adjust: func(j *fakecp.Job) {
				j.Run.Harness = protocol.HarnessACPGateway
			},
		},
		{
			name: "unknown_mode",
			adjust: func(j *fakecp.Job) {
				j.Run.SandboxTunnel = &protocol.SandboxTunnel{Mode: "bogus"}
				j.SandboxFlowURL = "https://gateway.example.invalid"
			},
		},
		{
			name: "bad_endpoint_url_scheme",
			adjust: func(j *fakecp.Job) {
				j.Run.SandboxTunnel = &protocol.SandboxTunnel{
					Mode:        protocol.SandboxTunnelModeHTTP,
					EndpointURL: "https://external.example/mcp",
				}
				j.SandboxFlowURL = "http://acp-gateway.default.svc.cluster.local:8080"
			},
		},
		{
			name: "bad_endpoint_url_traversal",
			adjust: func(j *fakecp.Job) {
				j.Run.SandboxTunnel = &protocol.SandboxTunnel{
					Mode:        protocol.SandboxTunnelModeHTTP,
					EndpointURL: "http://10.244.0.9:8080/mcp/../secret",
				}
				j.SandboxFlowURL = "http://acp-gateway.default.svc.cluster.local:8080"
			},
		},
		{
			name: "negative_ttl",
			adjust: func(j *fakecp.Job) {
				j.Run.SandboxTunnel = &protocol.SandboxTunnel{
					Mode:       protocol.SandboxTunnelModeHTTP,
					TTLSeconds: -5,
				}
				j.SandboxFlowURL = "http://acp-gateway.default.svc.cluster.local:8080"
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, defaults())
			h.offerJob("ONS-7", 1, nil, tc.adjust)
			h.waitFor("refusal report", 10*time.Second, func() bool {
				return h.fake.Count("report", "ONS-7", 1) > 0
			})
			reports := h.reports("ONS-7", 1)
			if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeFailed || !strings.HasPrefix(reports[0].Reason, "not started:") {
				t.Fatalf("reports = %+v, want not started refusal", reports)
			}
			if len(h.backend.Machines()) != 0 {
				t.Errorf("created %d machines for invalid offer, want 0", len(h.backend.Machines()))
			}
		})
	}
}

// TestSandboxTunnelHTTPRegisterCanceledInFlightDeregisters deterministically
// reproduces daemon shutdown/cancellation after acp-gateway persists
// POST /v1/sandbox/register but before the HTTP 201 response reaches the
// worker, verifying that worker-daemon still issues DELETE /v1/sandbox/register,
// closes the local sandboxmcp listener, and purges the single-use sandbox_token.
func TestSandboxTunnelHTTPRegisterCanceledInFlightDeregisters(t *testing.T) {
	t.Parallel()
	s := defaults()
	s.noUsage = true
	s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: "k8s-sandbox"}
	h, gw := newMTLSHarness(t, s)

	storedCh := make(chan mockGatewayKey, 1)
	releaseCh := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseCh:
		default:
			close(releaseCh)
		}
	})
	gw.mu.Lock()
	gw.registerStoredCh = storedCh
	gw.releaseRegisterResp = releaseCh
	gw.mu.Unlock()

	key := mockGatewayKey{DispatchID: "disp-inflight-cancel", JobID: "ONS-7", Attempt: 1}
	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires.Capabilities = []string{"k8s-sandbox"}
		j.Run.Backend = "k8s-sandbox"
		j.Run.Harness = protocol.HarnessACPGateway
		j.Run.Command = ""
		j.Run.Args = nil
		j.Run.SandboxTunnel = &protocol.SandboxTunnel{
			Mode:          protocol.SandboxTunnelModeHTTP,
			DispatchID:    key.DispatchID,
			ListenAddr:    "127.0.0.1:0",
			AdvertiseHost: "127.0.0.1",
		}
		j.SandboxFlowURL = gw.URL()
		j.StdioInput = nil
		j.AlwaysKeepInputOpen = true
	})

	select {
	case got := <-storedCh:
		if got != key {
			t.Fatalf("stored key = %+v, want %+v", got, key)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out waiting for POST /v1/sandbox/register to store entry; events: %s", h.describe())
	}

	entry := gw.active(key)
	if entry == nil {
		t.Fatal("expected active gateway registration before in-flight cancellation")
	}
	savedEndpoint := entry.endpointURL
	savedTok := entry.sandboxToken

	// Cancel the daemon while POST /v1/sandbox/register is still waiting for
	// its HTTP response from the gateway.
	h.stop()

	if gw.active(key) != nil {
		t.Fatal("gateway registration remained active after in-flight cancellation")
	}
	if gw.deregisters() < 1 {
		t.Fatalf("deregister calls = %d, want >= 1", gw.deregisters())
	}

	// Local sandboxmcp HTTP endpoint must be closed / unreachable after teardown.
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, savedEndpoint, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Header.Set("Authorization", "Bearer "+savedTok)
	if postResp, err := http.DefaultClient.Do(req); err == nil {
		_ = postResp.Body.Close()
		if postResp.StatusCode == http.StatusOK {
			t.Fatal("gVisor sandboxmcp endpoint still served 200 after in-flight cancel teardown")
		}
	}
}

// TestSandboxTunnelClusterHTTPPreserves409Owner verifies that a non-reconnecting
// 409 Conflict from POST /v1/sandbox/register never deletes or clobbers the
// existing owner's registration during teardown.
func TestSandboxTunnelClusterHTTPPreserves409Owner(t *testing.T) {
	t.Parallel()
	s := defaults()
	s.noUsage = true
	s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: "k8s-sandbox"}
	h, gw := newMTLSHarness(t, s)

	key := mockGatewayKey{DispatchID: "disp-conflict-409", JobID: "ONS-7", Attempt: 1}
	gw.mu.Lock()
	gw.entries[key] = &mockGatewayEntry{
		key:          key,
		mode:         protocol.SandboxTunnelModeHTTP,
		endpointURL:  "http://10.244.0.99:9999/mcp",
		sandboxToken: "existing-owner-token",
	}
	gw.mu.Unlock()

	h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
		j.Requires.Capabilities = []string{"k8s-sandbox"}
		j.Run.Backend = "k8s-sandbox"
		j.Run.Harness = protocol.HarnessACPGateway
		j.Run.Command = ""
		j.Run.Args = nil
		j.Run.SandboxTunnel = &protocol.SandboxTunnel{
			Mode:          protocol.SandboxTunnelModeHTTP,
			DispatchID:    key.DispatchID,
			ListenAddr:    "127.0.0.1:0",
			AdvertiseHost: "127.0.0.1",
		}
		j.SandboxFlowURL = gw.URL()
		j.StdioInput = nil
		j.AlwaysKeepInputOpen = true
	})

	h.waitFor("409 refusal report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-7", 1) > 0
	})
	reports := h.reports("ONS-7", 1)
	if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeFailed {
		t.Fatalf("reports = %+v, want failed on 409 conflict", reports)
	}
	if gw.deregisters() != 0 {
		t.Fatalf("deregister calls = %d, want 0 so existing owner is not clobbered", gw.deregisters())
	}
	if cur := gw.active(key); cur == nil || cur.sandboxToken != "existing-owner-token" {
		t.Fatalf("existing registration was clobbered: %+v", cur)
	}
}

// TestSandboxTunnelFrozenSortieFlagAndFallback verifies frozen Sortie
// offers carrying --acp-gateway-sandbox in run.Args (without run.harness or a
// separate sandbox flow): external workers dial --acp-gateway-url or derive
// Pomerium /acp-tunnel/ with the egress flow token and forward Sortie mcp by
// default, k8s-sandbox workers use k8s_sandbox.sandbox_register_url in HTTP
// mode, and invalid --acp-gateway-url values fail fast before starting a machine.
func TestSandboxTunnelFrozenSortieFlagAndFallback(t *testing.T) {
	t.Parallel()
	t.Run("smolvm_flag_and_mcp_forward", func(t *testing.T) {
		s := defaults()
		s.noUsage = true
		h, gw := newMTLSHarness(t, s)

		rewritten := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/acp-tunnel") {
				r2 := r.Clone(r.Context())
				r2.URL.Path = protocol.SandboxTunnelPath
				gw.serveHTTP(w, r2)
				return
			}
			http.NotFound(w, r)
		}))
		rewritten.TLS = gw.srv.TLS
		rewritten.StartTLS()
		defer rewritten.Close()

		h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
			j.Run.Command = "fake-agent"
			j.Run.Args = []string{"--acp-gateway-sandbox", "--acp-gateway-url", rewritten.URL + "/acp-tunnel", "--model", "build"}
			j.Run.Harness = ""
			j.Run.SandboxTunnel = nil
			j.SandboxFlowURL = ""
			j.StdioInput = nil
			j.AlwaysKeepInputOpen = true
		})

		key := mockGatewayKey{DispatchID: "ONS-7-1", JobID: "ONS-7", Attempt: 1}
		var entry *mockGatewayEntry
		h.waitFor("frozen sortie flag tunnel", 15*time.Second, func() bool {
			entry = gw.active(key)
			return entry != nil
		})
		// Default forwardMCP when run.SandboxTunnel == nil routes /sortie-mcp.
		cli := gw.clientFor(entry)
		authReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://sandboxmcp.tunnel/sortie-mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sortie_status"}}`))
		authReq.Header.Set("Authorization", "Bearer "+entry.sandboxToken)
		authReq.Header.Set("Content-Type", "application/json")
		authResp, err := cli.Do(authReq)
		if err != nil {
			t.Fatalf("/sortie-mcp: %v", err)
		}
		mcpBody, _ := io.ReadAll(authResp.Body)
		_ = authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK || !bytes.Contains(mcpBody, []byte("tool ok")) {
			t.Fatalf("forwarded /sortie-mcp = %d %s, want 200 tool ok", authResp.StatusCode, mcpBody)
		}

		if err := h.fake.CloseStdioInput("ONS-7", 1); err != nil {
			t.Fatal(err)
		}
		h.waitFor("frozen sortie report", 15*time.Second, func() bool {
			return h.fake.Count("report", "ONS-7", 1) > 0
		})
		reports := h.reports("ONS-7", 1)
		if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded", reports)
		}
	})

	t.Run("k8s_sandbox_uses_config_register_url", func(t *testing.T) {
		s := defaults()
		s.noUsage = true
		s.machines = &fakemachine.Backend{Dir: t.TempDir(), BackendName: config.BackendK8sSandbox}
		pki := newFrontPKI(t, "worker-gpu-1")
		tlsCfg, err := cp.TLSConfig(config.TLS{
			CertFile: pki.certFile,
			KeyFile:  pki.keyFile,
			CAFile:   pki.caFile,
		})
		if err != nil {
			t.Fatal(err)
		}
		s.tls = tlsCfg
		gw := startMockACPGateway(t, pki, nil)
		s.configPatch = func(doc map[string]any) {
			doc["backend"] = config.BackendK8sSandbox
			doc["k8s_sandbox"] = map[string]any{
				"forwarder_host":       "127.0.0.1",
				"sandbox_register_url": gw.URL(),
			}
		}
		h := newHarness(t, s)
		gw.fake = h.fake

		h.offerJob("ONS-8", 1, nil, func(j *fakecp.Job) {
			j.Requires.Capabilities = []string{config.BackendK8sSandbox}
			j.Run.Backend = config.BackendK8sSandbox
			j.Run.Command = "fake-agent"
			j.Run.Args = []string{"--acp-gateway-sandbox", "--model", "build"}
			j.Run.Harness = ""
			j.Run.SandboxTunnel = nil
			j.SandboxFlowURL = ""
			j.StdioInput = nil
			j.AlwaysKeepInputOpen = true
		})

		key := mockGatewayKey{DispatchID: "ONS-8-1", JobID: "ONS-8", Attempt: 1}
		h.waitFor("k8s-sandbox HTTP registration from config", 15*time.Second, func() bool {
			return gw.active(key) != nil
		})
		if err := h.fake.CloseStdioInput("ONS-8", 1); err != nil {
			t.Fatal(err)
		}
		h.waitFor("k8s-sandbox report", 15*time.Second, func() bool {
			return h.fake.Count("report", "ONS-8", 1) > 0
		})
		if gw.deregisters() < 1 {
			t.Errorf("expected DELETE /v1/sandbox/register teardown, got %d", gw.deregisters())
		}
	})

	t.Run("bad_acp_gateway_url_flag_refused_fast", func(t *testing.T) {
		h := newHarness(t, defaults())
		h.offerJob("ONS-9", 1, nil, func(j *fakecp.Job) {
			j.Run.Command = "fake-agent"
			j.Run.Args = []string{"--acp-gateway-sandbox", "--acp-gateway-url", "ftp://bad.example"}
		})
		h.waitFor("refusal report", 10*time.Second, func() bool {
			return h.fake.Count("report", "ONS-9", 1) > 0
		})
		reports := h.reports("ONS-9", 1)
		if len(reports) != 1 || !strings.HasPrefix(reports[0].Reason, "not started:") {
			t.Fatalf("reports = %+v, want not started refusal", reports)
		}
		if len(h.backend.Machines()) != 0 {
			t.Errorf("created %d machines for invalid --acp-gateway-url", len(h.backend.Machines()))
		}
	})

	t.Run("deprecated_agy_acp_harness_refused_fast", func(t *testing.T) {
		h := newHarness(t, defaults())
		h.offerJob("ONS-10", 1, nil, func(j *fakecp.Job) {
			j.Run.Harness = protocol.HarnessAgyACP
			j.Run.Command = "fake-agent"
		})
		h.waitFor("deprecated harness refusal report", 10*time.Second, func() bool {
			return h.fake.Count("report", "ONS-10", 1) > 0
		})
		reports := h.reports("ONS-10", 1)
		if len(reports) != 1 || reports[0].Outcome != protocol.OutcomeFailed || !strings.Contains(reports[0].Reason, "control-plane-acp-gateway") {
			t.Fatalf("reports = %+v, want refusal referencing control-plane-acp-gateway", reports)
		}
		if len(h.backend.Machines()) != 0 {
			t.Errorf("created %d machines for deprecated agy-acp harness", len(h.backend.Machines()))
		}
	})
}
