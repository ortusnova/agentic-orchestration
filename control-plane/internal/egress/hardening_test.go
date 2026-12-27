package egress

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatewayRefusal_TenantRouteLookupErrorFailsClosed(t *testing.T) {
	t.Parallel()

	var staticHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		staticHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"static-model","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`))
	}))
	t.Cleanup(upstream.Close)

	gwCfg, err := ParseLLMGatewayConfig([]byte(`{
		"backends": {
			"static-be": {"protocol": "openai-chat", "base_url": "` + upstream.URL + `", "auth": "direct", "allow_http": true}
		},
		"aliases": {
			"shared": [{"backend": "static-be", "model": "static-model"}]
		}
	}`))
	if err != nil {
		t.Fatalf("ParseLLMGatewayConfig: %v", err)
	}

	_, srv := newTestGateMultiTenant(t, Config{
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			if tok == "tok-err" {
				return &Grant{TenantID: "tenant-err", Job: "job-1", Attempt: 1, Flow: GatewayFlow}, nil
			}
			return nil, nil
		},
		ProviderRouteLookupFunc: func(_ context.Context, tenantID, alias string) ([]TenantProviderRoute, error) {
			return nil, errors.New("catalog database unavailable")
		},
	})

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+GatewayChatPath,
		strings.NewReader(`{"model":"shared","messages":[{"role":"user","content":"hello"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(DefaultIdentityHeader, "worker-1")
	req.Header.Set("Authorization", "Bearer tok-err")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 fail-closed on tenant route lookup error", resp.StatusCode)
	}
	if staticHits.Load() != 0 {
		t.Fatalf("upstream static backend was dialed %d times despite lookup error", staticHits.Load())
	}
}

func TestServeGatewayModels_TenantAwareAndFailClosed(t *testing.T) {
	t.Parallel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(upstream.Close)

	gwCfg, err := ParseLLMGatewayConfig([]byte(`{
		"backends": {
			"be-a": {"protocol": "openai-chat", "base_url": "` + upstream.URL + `", "auth": "direct", "allow_http": true},
			"be-b": {"protocol": "openai-chat", "base_url": "` + upstream.URL + `", "auth": "direct", "allow_http": true}
		},
		"aliases": {
			"shared": [{"backend": "be-a", "model": "m-shared"}]
		}
	}`))
	if err != nil {
		t.Fatalf("ParseLLMGatewayConfig: %v", err)
	}

	routesByTenant := map[string][]TenantProviderRoute{
		"tenant-a": {
			{Alias: "alpha-only", Provider: "be-a", Model: "m-a", Enabled: true},
			{Alias: "disabled-route", Provider: "be-a", Model: "m-off", Enabled: false},
		},
		"tenant-b": {
			{Alias: "beta-only", Provider: "be-b", Model: "m-b", Enabled: true},
		},
	}

	_, srv := newTestGateMultiTenant(t, Config{
		LLMGateway:  gwCfg,
		LLMMetering: &LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*Grant, error) {
			switch tok {
			case "tok-a":
				return &Grant{TenantID: "tenant-a", Job: "job-a", Attempt: 1, Flow: GatewayFlow}, nil
			case "tok-b":
				return &Grant{TenantID: "tenant-b", Job: "job-b", Attempt: 1, Flow: GatewayFlow}, nil
			case "tok-fail":
				return &Grant{TenantID: "tenant-fail", Job: "job-f", Attempt: 1, Flow: GatewayFlow}, nil
			default:
				return nil, nil
			}
		},
		ProviderRouteLookupFunc: func(_ context.Context, tenantID, _ string) ([]TenantProviderRoute, error) {
			if tenantID == "tenant-fail" {
				return nil, errors.New("db error")
			}
			return routesByTenant[tenantID], nil
		},
	})

	fetchModels := func(tok string) (int, []string) {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+GatewayModelsPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return resp.StatusCode, nil
		}
		var list gatewayModelList
		if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
			t.Fatal(err)
		}
		ids := make([]string, 0, len(list.Data))
		for _, m := range list.Data {
			ids = append(ids, m.ID)
		}
		return resp.StatusCode, ids
	}

	stA, modelsA := fetchModels("tok-a")
	if stA != http.StatusOK || !slices.Equal(modelsA, []string{"alpha-only", "shared"}) {
		t.Fatalf("tenant-a models = (%d, %v), want (200, [alpha-only shared])", stA, modelsA)
	}
	stB, modelsB := fetchModels("tok-b")
	if stB != http.StatusOK || !slices.Equal(modelsB, []string{"beta-only", "shared"}) {
		t.Fatalf("tenant-b models = (%d, %v), want (200, [beta-only shared])", stB, modelsB)
	}
	stFail, _ := fetchModels("tok-fail")
	if stFail != http.StatusServiceUnavailable {
		t.Fatalf("tenant-fail models status = %d, want 503 fail-closed", stFail)
	}
}

func TestGate_HydrateLocksEvictedAfterRelease(t *testing.T) {
	t.Parallel()

	g := &Gate{hydrateLocks: map[string]*hydrateLockEntry{}}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := "tenant-" + string(rune('a'+(idx%6))) + "/job"
			unlock := g.lockHydrateKey(key)
			time.Sleep(time.Millisecond)
			unlock()
		}(i)
	}
	wg.Wait()

	g.hydrateMu.Lock()
	remaining := len(g.hydrateLocks)
	g.hydrateMu.Unlock()
	if remaining != 0 {
		t.Fatalf("hydrateLocks leaked %d entries after all unlocks", remaining)
	}
}

type panickingReader struct{}

func (panickingReader) Read([]byte) (int, error) {
	panic("reader boom")
}

func TestPipe_PanicRecovery(t *testing.T) {
	t.Parallel()

	c1, c2 := net.Pipe()
	u1, u2 := net.Pipe()
	defer func() {
		_ = c2.Close()
		_ = u2.Close()
	}()

	done := make(chan struct{})
	go func() {
		pipe(c1, panickingReader{}, u1, u1)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pipe did not exit after panicking reader")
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
		exp.emit(otlpEvent{TenantID: "tenant-a", JobID: "job-hang"})
	}

	start := time.Now()
	exp.close()
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("egress otlpExporter.close() took %v on hanging collector, want bounded drain", elapsed)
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
		exp := newOTLPExporter(parentCtx, collector.URL, "test", nil)
		exp.drainTimeout = 1 * time.Second

		// Simulate SIGTERM cancelling parent context BEFORE final billing events are emitted and flushed.
		cancel()
		exp.emit(otlpEvent{TenantID: "tenant-sigterm", JobID: "job-final-1"})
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
		exp := newOTLPExporter(parentCtx, hangingSrv.URL, "test", nil)
		exp.requestTimeout = 30 * time.Second
		exp.drainTimeout = 150 * time.Millisecond

		cancel()
		exp.emit(otlpEvent{TenantID: "tenant-hang", JobID: "job-hang-post-cancel"})

		start := time.Now()
		exp.close()
		elapsed := time.Since(start)

		if elapsed > 2*time.Second {
			t.Fatalf("egress otlpExporter.close() took %v after parent cancel on hanging collector, want bounded drain", elapsed)
		}
		if started.Load() == 0 {
			t.Fatal("expected at least one OTLP request attempt before parent drain timeout")
		}
	})
}
