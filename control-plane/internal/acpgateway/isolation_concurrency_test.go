package acpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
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
		ControlToken:            "ctrl-status-secret",
		AllowLoopbackSandboxURL: true,
		MultiTenant:             true,
		RequireStatusAuth:       true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	t.Cleanup(gw.Close)

	// Register 1 sandbox for tenant-a (claimed) and 2 sandboxes for tenant-b (1 claimed, 1 unclaimed).
	keyA1 := SandboxKey{TenantID: "tenant-a", DispatchID: "d-a1", JobID: "j-a1", Attempt: 1}
	keyB1 := SandboxKey{TenantID: "tenant-b", DispatchID: "d-b1", JobID: "j-b1", Attempt: 1}
	keyB2 := SandboxKey{TenantID: "tenant-b", DispatchID: "d-b2", JobID: "j-b2", Attempt: 1}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyA1, "http://127.0.0.1:9991", "tok-a1", "tenant-a", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-a: %v", err)
	}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyB1, "http://127.0.0.1:9992", "tok-b1", "tenant-b", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-b 1: %v", err)
	}
	if err := gw.sandboxes.RegisterHTTPForTenant(keyB2, "http://127.0.0.1:9993", "tok-b2", "tenant-b", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP tenant-b 2: %v", err)
	}
	leaseA, err := gw.sandboxes.ClaimContext(context.Background(), keyA1)
	if err != nil {
		t.Fatalf("Claim tenant-a: %v", err)
	}
	defer leaseA.Release()
	leaseB, err := gw.sandboxes.ClaimContext(context.Background(), keyB1)
	if err != nil {
		t.Fatalf("Claim tenant-b: %v", err)
	}
	defer leaseB.Release()

	// Seed global proxy and session counters + tenant-specific events + pooled processes.
	gw.proxy.allowed.Add(17)
	gw.proxy.blocked.Add(3)
	gw.totalSessions.Add(99)
	gw.activeSessions.Add(42)
	gw.fallbackSessions.Add(11)

	gw.otlp.emit(OTLPEvent{TenantID: "tenant-a", StopCause: "completed", FallbackCount: 1})
	gw.otlp.emit(OTLPEvent{TenantID: "tenant-b", StopCause: "completed", FallbackCount: 4})
	gw.otlp.emit(OTLPEvent{TenantID: "tenant-b", StopCause: "completed", FallbackCount: 2})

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

	stA := fetchStatus("tenant-a")
	if stA.Sandbox.Registered != 1 || stA.Sandbox.Claimed != 1 {
		t.Fatalf("tenant-a sandbox stats = %+v, want Registered=1 Claimed=1", stA.Sandbox)
	}
	if stA.Proxy.AllowedConnects != 0 || stA.Proxy.BlockedConnects != 0 {
		t.Fatalf("tenant-a proxy stats leaked global counts: %+v", stA.Proxy)
	}
	if stA.Session.Active != 1 || stA.Session.Total != 2 || stA.Session.Fallbacks != 1 {
		t.Fatalf("tenant-a session stats = %+v, want Active=1 Total=2 Fallbacks=1", stA.Session)
	}
	if stA.Pool.ActiveProcesses != 1 || stA.Pool.TotalSpawned != 1 {
		t.Fatalf("tenant-a pool stats = %+v, want ActiveProcesses=1 TotalSpawned=1", stA.Pool)
	}

	stB := fetchStatus("tenant-b")
	if stB.Sandbox.Registered != 2 || stB.Sandbox.Claimed != 1 {
		t.Fatalf("tenant-b sandbox stats = %+v, want Registered=2 Claimed=1", stB.Sandbox)
	}
	if stB.Session.Active != 1 || stB.Session.Total != 3 || stB.Session.Fallbacks != 6 {
		t.Fatalf("tenant-b session stats = %+v, want Active=1 Total=3 Fallbacks=6", stB.Session)
	}
	if stB.Pool.ActiveProcesses != 2 || stB.Pool.TotalSpawned != 2 {
		t.Fatalf("tenant-b pool stats = %+v, want ActiveProcesses=2 TotalSpawned=2", stB.Pool)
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

	exp := newOTLPExporter(hangingSrv.URL, "test", nil)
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
