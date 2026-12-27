package acpgateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestPiHTTPDriver_PerTenantConcurrencySemaphore(t *testing.T) {
	t.Parallel()

	drv := NewPiHTTPDriver()
	agent := AgentConfig{
		Name:                  "pi-shared",
		Driver:                DriverNamePiHTTP,
		MaxConcurrentSessions: 1,
	}
	egressURL := "http://egress.internal/v1/llm"

	// Tenant A acquires its sole slot.
	sessA1, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "tenant-a"},
	})
	if err != nil {
		t.Fatalf("tenant-a first Start failed: %v", err)
	}
	defer func() { _ = sessA1.Close() }()

	// Tenant A saturating maxConc=1 MUST hit ErrQuotaExceeded on its 2nd handle.
	if _, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "tenant-a"},
	}); !errors.Is(err, acpclient.ErrQuotaExceeded) {
		t.Fatalf("tenant-a second Start err = %v, want ErrQuotaExceeded", err)
	}

	// Tenant B MUST NOT be affected by Tenant A saturating maxConc.
	sessB1, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "tenant-b"},
	})
	if err != nil {
		t.Fatalf("tenant-b first Start was blocked by tenant-a: %v", err)
	}
	defer func() { _ = sessB1.Close() }()

	// Tenant B saturates its own semaphore independently.
	if _, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "tenant-b"},
	}); !errors.Is(err, acpclient.ErrQuotaExceeded) {
		t.Fatalf("tenant-b second Start err = %v, want ErrQuotaExceeded", err)
	}

	// Whitespace-only Principal.TenantID falls back to TenantIDFromContext(ctx).
	ctxC := ContextWithTenantID(context.Background(), "tenant-c")
	sessC1, err := drv.Start(ctxC, DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "   "},
	})
	if err != nil {
		t.Fatalf("tenant-c Start via context fallback failed: %v", err)
	}
	defer func() { _ = sessC1.Close() }()
	if _, err := drv.Start(ctxC, DriverStartOptions{
		Agent:     agent,
		EgressURL: egressURL,
		Principal: PrincipalContext{TenantID: "   "},
	}); !errors.Is(err, acpclient.ErrQuotaExceeded) {
		t.Fatalf("tenant-c second Start err = %v, want ErrQuotaExceeded", err)
	}
}

func TestPiHTTPSession_StartPromptPanicRecoveryAndConfigOption(t *testing.T) {
	t.Parallel()

	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"role": "assistant", "content": "hello"}, "finish_reason": "stop"},
			},
		})
	}))
	t.Cleanup(egressSrv.Close)

	drv := NewPiHTTPDriver()
	sess, err := drv.Start(context.Background(), DriverStartOptions{
		Agent:            AgentConfig{Name: "pi-panic", Driver: DriverNamePiHTTP, Models: []string{"m1", "m2"}},
		EgressURL:        egressSrv.URL,
		EgressHTTPClient: egressSrv.Client(),
		Model:            "m1",
		Principal:        PrincipalContext{TenantID: "tenant-a"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = sess.Close() }()

	info, err := sess.NewSession(context.Background(), acpclient.NewSessionOptions{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	opts, err := sess.SetConfigOption(context.Background(), info.SessionID, "model", "m2")
	if err != nil || len(opts) != 1 || opts[0].CurrentValue != "m2" {
		t.Fatalf("SetConfigOption = (%+v, %v), want model=m2", opts, err)
	}

	done, err := sess.StartPrompt(context.Background(), acpclient.PromptRequest{
		SessionID: info.SessionID,
		Prompt:    []acpclient.ContentBlock{{Type: "text", Text: "trigger panic"}},
	}, func(acpclient.SessionUpdate) {
		panic("boom from callback")
	})
	if err != nil {
		t.Fatalf("StartPrompt: %v", err)
	}

	select {
	case out := <-done:
		if !errors.Is(out.Err, acpclient.ErrProcess) {
			t.Fatalf("recovered outcome err = %v, want ErrProcess", out.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StartPrompt channel deadlocked after panic")
	}

	// Verify a subsequent prompt succeeds (cancelTurn was reset cleanly).
	res, err := sess.Prompt(context.Background(), acpclient.PromptRequest{
		SessionID: info.SessionID,
		Prompt:    []acpclient.ContentBlock{{Type: "text", Text: "recover cleanly"}},
	}, nil)
	if err != nil || res.StopReason == "" {
		t.Fatalf("subsequent Prompt after panic = (%+v, %v), want success", res, err)
	}
}

func TestGatewayServeStatus_TenantFilteredCounters(t *testing.T) {
	t.Parallel()

	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"tools": []any{}}})
	}))
	t.Cleanup(sandboxSrv.Close)

	pol := &Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"pi-default": {
				Provider:    "openai",
				Adapter:     AdapterTypePiHTTP,
				Driver:      DriverNamePiHTTP,
				BillingMode: BillingModeAPI,
				Models:      []string{"gpt-4o"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "pi-default", Model: "gpt-4o"},
		},
	}

	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, DefaultDrivers()),
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New("ctrl-status-secret"),
		EgressURL:               "http://127.0.0.1:1/v1/llm",
		AllowLoopbackSandboxURL: true,
		RequireStatusAuth:       true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	t.Cleanup(gw.Close)

	// Register 1 sandbox for tenant-a (claimed by a real hijacked session below)
	// and 2 sandboxes for tenant-b (1 claimed directly, 1 unclaimed).
	keyA1 := SandboxKey{TenantID: "tenant-a", DispatchID: "d-a1", JobID: "j-a1", Attempt: 1}
	keyB1 := SandboxKey{TenantID: "tenant-b", DispatchID: "d-b1", JobID: "j-b1", Attempt: 1}
	keyB2 := SandboxKey{TenantID: "tenant-b", DispatchID: "d-b2", JobID: "j-b2", Attempt: 1}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyA1, sandboxSrv.URL, "tok-a1", "tenant-a", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-a: %v", err)
	}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyB1, sandboxSrv.URL, "tok-b1", "tenant-b", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-b 1: %v", err)
	}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyB2, sandboxSrv.URL, "tok-b2", "tenant-b", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-b 2: %v", err)
	}
	leaseB, err := gw.sandboxes.ClaimContext(context.Background(), keyB1)
	if err != nil {
		t.Fatalf("Claim tenant-b: %v", err)
	}
	defer leaseB.Release()

	// Seed global proxy and global session counters so any cross-tenant leakage fails loudly.
	gw.proxy.allowed.Add(17)
	gw.proxy.blocked.Add(3)
	gw.totalSessions.Add(99)
	gw.activeSessions.Add(42)
	gw.fallbackSessions.Add(11)

	// Trip tenant-b's scoped breaker so a PathACPSession request hits writeBreakerOpen (503).
	gw.scopedBreakers.TripForTenant("tenant-b", "openai", "", "quota_exceeded", "429", time.Minute)

	poolDrv := &poolCounterDriver{}
	agentCfg := AgentConfig{Name: "sub-agent", Driver: DriverNameAgy, Provider: "agy", MaxSessions: 4}
	poolLeaseA, err := gw.acpSubPool.AcquireForTenant(context.Background(), "tenant-a", "", agentCfg, poolDrv, "")
	if err != nil {
		t.Fatalf("pool Acquire tenant-a: %v", err)
	}
	defer poolLeaseA.Release(context.Background(), false)

	poolLeaseB1, err := gw.acpSubPool.AcquireForTenant(context.Background(), "tenant-b", "", agentCfg, poolDrv, "")
	if err != nil {
		t.Fatalf("pool Acquire tenant-b 1: %v", err)
	}
	defer poolLeaseB1.Release(context.Background(), false)
	poolLeaseB2, err := gw.acpSubPool.AcquireForTenant(context.Background(), "tenant-b", "", AgentConfig{Name: "sub-agent-2", Driver: DriverNameAgy, Provider: "agy", MaxSessions: 4}, poolDrv, "")
	if err != nil {
		t.Fatalf("pool Acquire tenant-b 2: %v", err)
	}
	defer poolLeaseB2.Release(context.Background(), false)

	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)

	fetchStatus := func(tenant string) StatusResponse {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+PathACPStatus+"?tenant_id="+tenant, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer ctrl-status-secret")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET status(%s) = %d, want 200", tenant, resp.StatusCode)
		}
		var st StatusResponse
		if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
			t.Fatal(err)
		}
		return st
	}

	// 1. Trigger a real breaker-open fast-fail (503) for tenant-b:
	//    MUST increment Fallbacks=1 and keep Active=0, Total=0 (NOT miscounted as a session!).
	breakerReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
		srv.URL+PathACPSession+"?dispatch_id=d-b2&job_id=j-b2&attempt=1", nil)
	if err != nil {
		t.Fatal(err)
	}
	breakerReq.Header.Set("Authorization", "Bearer ctrl-status-secret")
	breakerReq.Header.Set("Upgrade", SessionProtocol)
	breakerReq.Header.Set("Connection", "Upgrade")
	breakerReq.Header.Set("X-Tenant-ID", "tenant-b")
	breakerResp, err := srv.Client().Do(breakerReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = breakerResp.Body.Close()
	if breakerResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("tenant-b breaker-open status = %d, want 503", breakerResp.StatusCode)
	}

	// 2. Open a real hijacked PathACPSession connection for tenant-a.
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	connA, err := net.DialTimeout("tcp", u.Host, 2*time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	rawReq := strings.Join([]string{
		"GET " + PathACPSession + "?dispatch_id=d-a1&job_id=j-a1&attempt=1 HTTP/1.1",
		"Host: " + u.Host,
		"Authorization: Bearer ctrl-status-secret",
		"Connection: Upgrade",
		"Upgrade: " + SessionProtocol,
		"X-Tenant-ID: tenant-a",
		"", "",
	}, "\r\n")
	if _, err := connA.Write([]byte(rawReq)); err != nil {
		_ = connA.Close()
		t.Fatalf("write upgrade req: %v", err)
	}
	brA := bufio.NewReader(connA)
	statusLine, err := brA.ReadString('\n')
	if err != nil || !strings.Contains(statusLine, "101 Switching Protocols") {
		_ = connA.Close()
		t.Fatalf("tenant-a upgrade response = (%q, %v), want 101", statusLine, err)
	}
	for {
		line, rerr := brA.ReadString('\n')
		if rerr != nil {
			_ = connA.Close()
			t.Fatalf("read upgrade headers: %v", rerr)
		}
		if line == "\r\n" {
			break
		}
	}

	// While tenant-a's session is live: tenant-a sees Active=1, Total=1, Fallbacks=0;
	// tenant-b sees Active=0, Total=0, Fallbacks=1 (never tenant-a's active session or global counters!).
	stA := fetchStatus("tenant-a")
	if stA.Sandbox.Registered != 1 || stA.Sandbox.Claimed != 1 {
		t.Fatalf("tenant-a sandbox stats = %+v, want Registered=1 Claimed=1", stA.Sandbox)
	}
	if stA.Proxy.AllowedConnects != 0 || stA.Proxy.BlockedConnects != 0 {
		t.Fatalf("tenant-a proxy stats leaked global counts: %+v", stA.Proxy)
	}
	if stA.Session.Active != 1 || stA.Session.Total != 1 || stA.Session.Fallbacks != 0 {
		t.Fatalf("tenant-a live session stats = %+v, want Active=1 Total=1 Fallbacks=0", stA.Session)
	}
	if stA.Pool.ActiveProcesses != 1 || stA.Pool.TotalSpawned != 1 {
		t.Fatalf("tenant-a pool stats = %+v, want ActiveProcesses=1 TotalSpawned=1", stA.Pool)
	}

	stB := fetchStatus("tenant-b")
	if stB.Sandbox.Registered != 2 || stB.Sandbox.Claimed != 1 {
		t.Fatalf("tenant-b sandbox stats = %+v, want Registered=2 Claimed=1", stB.Sandbox)
	}
	if stB.Session.Active != 0 || stB.Session.Total != 0 || stB.Session.Fallbacks != 1 {
		t.Fatalf("tenant-b session stats = %+v, want Active=0 Total=0 Fallbacks=1", stB.Session)
	}
	if stB.Pool.ActiveProcesses != 2 || stB.Pool.TotalSpawned != 2 {
		t.Fatalf("tenant-b pool stats = %+v, want ActiveProcesses=2 TotalSpawned=2", stB.Pool)
	}

	// Close tenant-a's session and verify Active drops cleanly to 0 while Total stays 1 (zero double-count).
	_ = connA.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		stAAfter := fetchStatus("tenant-a")
		if stAAfter.Session.Active == 0 {
			if stAAfter.Session.Total != 1 {
				t.Fatalf("tenant-a post-close session stats = %+v, want Active=0 Total=1", stAAfter.Session)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for tenant-a active session to drain; last=%+v", stAAfter.Session)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestACPSubPool_KeyLocksEvictedAndBoundedShutdown(t *testing.T) {
	t.Parallel()

	baseCtx, cancel := context.WithCancel(context.Background())
	pool := NewACPSubPool(baseCtx, t.TempDir(), func() *OpenBaoCredentialStore { return nil }, nil, nil)

	drv := &poolCounterDriver{}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tenant := "tenant-" + string(rune('a'+(idx%5)))
			cfg := AgentConfig{Name: "agent-" + string(rune('0'+(idx%4))), Driver: DriverNameAgy, Provider: "agy", MaxSessions: 4}
			lease, err := pool.AcquireForTenant(context.Background(), tenant, "", cfg, drv, "")
			if err != nil {
				t.Errorf("AcquireForTenant(%s): %v", tenant, err)
				return
			}
			lease.Release(context.Background(), false)
		}(i)
	}
	wg.Wait()

	pool.mu.Lock()
	remainingLocks := len(pool.keyLocks)
	pool.mu.Unlock()
	if remainingLocks != 0 {
		t.Fatalf("keyLocks leaked %d entries after all Acquire calls completed", remainingLocks)
	}

	// Cancel baseCtx and ensure Close() returns immediately.
	cancel()
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pool.Close() blocked after baseCtx cancellation")
	}
}

func TestOTLPExporter_ShutdownCancelsHangingCollector(t *testing.T) {
	t.Parallel()

	var started atomic.Int32
	blockCh := make(chan struct{})
	hangingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started.Add(1)
		select {
		case <-r.Context().Done():
		case <-blockCh:
		}
	}))
	defer func() {
		close(blockCh)
		hangingSrv.Close()
	}()

	exp := newOTLPExporter(t.Context(), hangingSrv.URL, "test", nil)
	exp.requestTimeout = 30 * time.Second
	exp.drainTimeout = 120 * time.Millisecond

	for range 20 {
		exp.emit(OTLPEvent{TenantID: "tenant-a", JobID: "job-hang"})
	}

	start := time.Now()
	exp.close()
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("otlpExporter.close() took %v on hanging collector, want fast bounded drain", elapsed)
	}
	if started.Load() == 0 {
		t.Fatal("expected at least one OTLP request attempt before drain cancel")
	}
}
