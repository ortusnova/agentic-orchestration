package acpgateway

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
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

	exp := newOTLPExporter(t.Context(), hangingSrv.URL, "test")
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

func TestOTLPExporter_ParentCancelDrainsWithinTimeoutAndCancelsHang(t *testing.T) {
	t.Parallel()

	t.Run("flushes_post_cancel_events_within_drain_timeout", func(t *testing.T) {
		t.Parallel()

		var metricsHits, tracesHits atomic.Int32
		collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/v1/metrics"):
				metricsHits.Add(1)
			case strings.HasSuffix(r.URL.Path, "/v1/traces"):
				tracesHits.Add(1)
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer collector.Close()

		parentCtx, cancel := context.WithCancel(t.Context())
		exp := newOTLPExporter(parentCtx, collector.URL, "test")
		exp.drainTimeout = 1 * time.Second

		// Simulate SIGTERM cancelling parent context BEFORE final session events are emitted and flushed.
		cancel()
		exp.emit(OTLPEvent{TenantID: "tenant-sigterm", JobID: "job-final-1"})
		exp.close()

		if metricsHits.Load() == 0 || tracesHits.Load() == 0 {
			t.Fatalf("expected post-cancel OTLP flush to succeed within drainTimeout, got metrics=%d traces=%d",
				metricsHits.Load(), tracesHits.Load())
		}
	})

	t.Run("cancels_hanging_collector_after_parent_cancel_drain_timeout", func(t *testing.T) {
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

		parentCtx, cancel := context.WithCancel(t.Context())
		exp := newOTLPExporter(parentCtx, hangingSrv.URL, "test")
		exp.requestTimeout = 30 * time.Second
		exp.drainTimeout = 150 * time.Millisecond

		cancel()
		exp.emit(OTLPEvent{TenantID: "tenant-hang", JobID: "job-hang-post-cancel"})

		start := time.Now()
		exp.close()
		elapsed := time.Since(start)

		if elapsed > 2*time.Second {
			t.Fatalf("acpgateway otlpExporter.close() took %v after parent cancel on hanging collector, want bounded drain", elapsed)
		}
		if started.Load() == 0 {
			t.Fatal("expected at least one OTLP request attempt before parent drain timeout")
		}
	})
}

type closeTrackingPoolDriver struct {
	mu               sync.Mutex
	closeSessionErrs []error
	closedSIDs       []string
	closeCalled      atomic.Int32
}

func (d *closeTrackingPoolDriver) Name() string                      { return DriverNameAgy }
func (d *closeTrackingPoolDriver) ValidateAgent(_ AgentConfig) error { return nil }

func (d *closeTrackingPoolDriver) Start(_ context.Context, _ DriverStartOptions) (ACPAgentSession, error) {
	return &closeTrackingPoolAgent{
		fakePoolSession: &fakePoolSession{
			driver:   &fakePoolDriver{name: DriverNameAgy},
			pid:      4242,
			sessions: make(map[string]acpclient.NewSessionOptions),
		},
		drv: d,
	}, nil
}

type closeTrackingPoolAgent struct {
	*fakePoolSession
	drv *closeTrackingPoolDriver
}

func (a *closeTrackingPoolAgent) CloseSession(ctx context.Context, sid string) error {
	a.drv.closeCalled.Add(1)
	a.drv.mu.Lock()
	a.drv.closedSIDs = append(a.drv.closedSIDs, sid)
	a.drv.closeSessionErrs = append(a.drv.closeSessionErrs, ctx.Err())
	a.drv.mu.Unlock()
	return ctx.Err()
}

func TestACPSessionTeardownOnParentCancel_CloseSessionAndWriteBackSucceed(t *testing.T) {
	t.Parallel()

	bao := newFakeOpenBaoServer(t, "s.bao-teardown-tok")
	bao.PutForTenant("tenant-teardown", "alice", "agy", map[string]any{
		"files": map[string]any{"oauth_creds.json": `{"access_token":"tok-v1"}`},
	})

	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer sandboxSrv.Close()

	drv := &closeTrackingPoolDriver{}
	reg := DefaultDrivers()
	reg.Register(drv)

	agentCfg := AgentConfig{
		Name:        "agy",
		Provider:    "agy",
		Driver:      DriverNameAgy,
		Adapter:     AdapterTypeACPSub,
		Scope:       ScopePersonal,
		Multiplexed: true,
		IdleTimeout: 5 * time.Minute,
		MaxUptime:   30 * time.Minute,
		MaxSessions: 4,
	}
	pol := &Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents:        map[string]AgentConfig{"agy": agentCfg},
		Policies:      map[string]PolicyTarget{"default": {Agent: "agy"}},
	}

	gw, err := NewContext(t.Context(), Config{
		PolicyStore:             NewPolicyStore(pol, reg),
		Drivers:                 reg,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New("ctrl-tok"),
		AllowLoopbackSandboxURL: true,
		OpenBao: OpenBaoConfig{
			Addr:             bao.srv.URL,
			Token:            secret.New("s.bao-teardown-tok"),
			AllowHTTP:        true,
			HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewContext: %v", err)
	}
	defer gw.Close()

	key := SandboxKey{
		TenantID:   "tenant-teardown",
		DispatchID: "disp-teardown",
		JobID:      "job-teardown",
		Attempt:    1,
	}
	if err := gw.sandboxes.RegisterHTTPForTenant(key, sandboxSrv.URL, "sb-tok", "tenant-teardown", time.Minute); err != nil {
		t.Fatalf("sandboxes.RegisterHTTPForTenant: %v", err)
	}
	sbLease, err := gw.sandboxes.ClaimContext(t.Context(), key)
	if err != nil {
		t.Fatalf("sandboxes.ClaimContext: %v", err)
	}

	serverConn, clientConn := net.Pipe()
	defer func() { _ = clientConn.Close() }()

	parentCtx, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	sess := &acpBridgeSession{
		gw:       gw,
		key:      key,
		tenantID: "tenant-teardown",
		conn:     serverConn,
		reader:   bufio.NewReader(serverConn),
		lease:    sbLease,
		driver:   drv,
		principal: PrincipalContext{
			TenantID:  "tenant-teardown",
			Principal: "user:alice",
		},
		credAccess: CredentialAccess{
			CredentialOwnerUID: "alice",
		},
		resolved: ResolvedPolicy{
			AgentName: "agy",
			Provider:  "agy",
			Adapter:   AdapterTypeACPSub,
			Agent:     agentCfg,
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		sess.run(parentCtx)
	}()

	// Drive real initialize + session/new RPCs so the pooled process is acquired,
	// credentials are hydrated, and an active sessionID is registered.
	clientReader := bufio.NewReader(clientConn)
	sendRPC := func(line string) map[string]any {
		t.Helper()
		if _, werr := clientConn.Write([]byte(line + "\n")); werr != nil {
			t.Fatalf("write RPC %s: %v", line, werr)
		}
		respLine, rerr := clientReader.ReadString('\n')
		if rerr != nil {
			t.Fatalf("read RPC response: %v", rerr)
		}
		var doc map[string]any
		if uerr := json.Unmarshal([]byte(respLine), &doc); uerr != nil {
			t.Fatalf("unmarshal RPC response %q: %v", respLine, uerr)
		}
		return doc
	}
	_ = sendRPC(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	newSessResp := sendRPC(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/work"}}`)
	resObj, _ := newSessResp["result"].(map[string]any)
	activeSID, _ := resObj["sessionId"].(string)
	if activeSID == "" {
		t.Fatalf("session/new did not return sessionId: %+v", newSessResp)
	}

	// Simulate an in-session OAuth token refresh on disk before parentCtx cancels.
	credFile := filepath.Join(sess.poolLease.proc.cred.Dir, "oauth_creds.json")
	if err := os.WriteFile(credFile, []byte(`{"access_token":"tok-v2-refreshed"}`), 0o600); err != nil {
		t.Fatalf("write refreshed cred: %v", err)
	}

	// Cancel parentCtx while the session is active, then close the peer pipe so
	// sess.run exits into its teardown defer with parentCtx already canceled.
	cancelParent()
	_ = clientConn.Close()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("sess.run did not exit after parentCtx cancellation")
	}

	if drv.closeCalled.Load() != 1 {
		t.Fatalf("CloseSession call count = %d, want 1", drv.closeCalled.Load())
	}
	drv.mu.Lock()
	gotCloseErr := drv.closeSessionErrs[0]
	gotSID := drv.closedSIDs[0]
	drv.mu.Unlock()
	if gotCloseErr != nil {
		t.Fatalf("CloseSession saw canceled context: %v (want nil)", gotCloseErr)
	}
	if gotSID != activeSID {
		t.Fatalf("CloseSession sid = %q, want %q", gotSID, activeSID)
	}

	entry, ok := bao.GetForTenant("tenant-teardown", "alice", "agy")
	if !ok {
		t.Fatal("expected OpenBao entry for tenant-teardown/alice/agy")
	}
	if entry.version < 2 {
		t.Fatalf("OpenBao credential version = %d, want >= 2 (SyncWriteBack must succeed after parentCtx cancel)", entry.version)
	}
	files, _ := entry.data["files"].(map[string]any)
	rawCred, _ := files["oauth_creds.json"].(string)
	decodedCred, decErr := base64.StdEncoding.DecodeString(strings.TrimPrefix(rawCred, "base64:"))
	if decErr != nil {
		decodedCred = []byte(rawCred)
	}
	if !strings.Contains(string(decodedCred), "tok-v2-refreshed") {
		t.Fatalf("OpenBao persisted oauth_creds.json = %q (decoded %q), want refreshed token", rawCred, string(decodedCred))
	}
}

func TestGatewayShutdownWriteBackOnCloseAndRunCancel(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"gateway_close", "gateway_run_cancel"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			bao := newFakeOpenBaoServer(t, "s.bao-gw-shut-tok")
			bao.PutForTenant("tenant-shut", "bob", "agy", map[string]any{
				"files": map[string]any{"oauth_creds.json": `{"access_token":"bob-v1"}`},
			})

			drv := &closeTrackingPoolDriver{}
			reg := DefaultDrivers()
			reg.Register(drv)

			pol := &Policy{
				Version:       1,
				DefaultPolicy: "default",
				Agents: map[string]AgentConfig{
					"agy": {
						Name:        "agy",
						Provider:    "agy",
						Driver:      DriverNameAgy,
						Adapter:     AdapterTypeACPSub,
						Scope:       ScopePersonal,
						Multiplexed: true,
						IdleTimeout: 5 * time.Minute,
						MaxUptime:   30 * time.Minute,
						MaxSessions: 4,
					},
				},
				Policies: map[string]PolicyTarget{
					"default": {Agent: "agy"},
				},
			}

			runCtx, cancelRun := context.WithCancel(t.Context())
			defer cancelRun()
			gw, err := NewContext(runCtx, Config{
				PolicyStore:     NewPolicyStore(pol, reg),
				Drivers:         reg,
				ControlPlaneURL: "http://127.0.0.1:1",
				ControlToken:    secret.New("ctrl-tok"),
				OpenBao: OpenBaoConfig{
					Addr:             bao.srv.URL,
					Token:            secret.New("s.bao-gw-shut-tok"),
					AllowHTTP:        true,
					HydrationBaseDir: filepath.Join(t.TempDir(), "creds"),
				},
			}, nil)
			if err != nil {
				t.Fatalf("NewContext: %v", err)
			}

			// Acquire and release a pooled process so it remains warm in the pool,
			// then mutate its credential file to simulate a background token refresh.
			lease, err := gw.ACPSubPool().AcquireForTenant(runCtx, "tenant-shut", "bob", pol.Agents["agy"], drv, gw.ProxyURL())
			if err != nil {
				gw.Close()
				t.Fatalf("AcquireForTenant: %v", err)
			}
			credFile := filepath.Join(lease.proc.cred.Dir, "oauth_creds.json")
			lease.Release(runCtx, false)

			if err := os.WriteFile(credFile, []byte(`{"access_token":"bob-v2-on-shutdown"}`), 0o600); err != nil {
				gw.Close()
				t.Fatalf("write refreshed cred: %v", err)
			}

			switch mode {
			case "gateway_close":
				gw.Close()
				cancelRun()
			case "gateway_run_cancel":
				runDone := make(chan struct{})
				go func() {
					defer close(runDone)
					gw.Run(runCtx)
				}()
				cancelRun()
				select {
				case <-runDone:
				case <-time.After(3 * time.Second):
					t.Fatal("Gateway.Run did not exit after runCtx cancellation")
				}
			}

			entry, ok := bao.GetForTenant("tenant-shut", "bob", "agy")
			if !ok {
				t.Fatal("expected OpenBao entry for tenant-shut/bob/agy")
			}
			if entry.version < 2 {
				t.Fatalf("%s: OpenBao credential version = %d, want >= 2 (SyncWriteBack must succeed on shutdown)", mode, entry.version)
			}
			files, _ := entry.data["files"].(map[string]any)
			rawCred, _ := files["oauth_creds.json"].(string)
			decodedCred, decErr := base64.StdEncoding.DecodeString(strings.TrimPrefix(rawCred, "base64:"))
			if decErr != nil {
				decodedCred = []byte(rawCred)
			}
			if !strings.Contains(string(decodedCred), "bob-v2-on-shutdown") {
				t.Fatalf("%s: OpenBao persisted oauth_creds.json = %q (decoded %q), want refreshed token", mode, rawCred, string(decodedCred))
			}
		})
	}
}
