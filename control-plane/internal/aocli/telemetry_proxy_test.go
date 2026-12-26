package aocli

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTelemetryProxy_RefusesNonLoopbackByDefault(t *testing.T) {
	_, err := NewTelemetryProxy(TelemetryProxyConfig{
		ListenAddr:      "0.0.0.0:4318",
		UpstreamBaseURL: "https://ao.example.com",
	})
	if err == nil || !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("expected non-loopback rejection, got err=%v", err)
	}
	p, err := NewTelemetryProxy(TelemetryProxyConfig{
		ListenAddr:       "0.0.0.0:4318",
		AllowNonLoopback: true,
		UpstreamBaseURL:  "https://ao.example.com",
	})
	if err != nil || p == nil {
		t.Fatalf("expected override to succeed, got err=%v", err)
	}
}

func TestTelemetryProxy_ForwardsTracesMetricsLogsGzipAndRefreshesAuth(t *testing.T) {
	var (
		mu       sync.Mutex
		received []struct {
			path string
			auth string
			body string
		}
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		received = append(received, struct {
			path string
			auth string
			body string
		}{
			path: r.URL.Path,
			auth: r.Header.Get("Authorization"),
			body: string(raw),
		})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"status":"accepted","relayed":true}`)
	}))
	defer upstream.Close()

	var authSeq int
	proxy, err := NewTelemetryProxy(TelemetryProxyConfig{
		ListenAddr:      "127.0.0.1:4318",
		UpstreamBaseURL: upstream.URL,
		ExecutionMode:   "direct",
		HostName:        "dev-laptop",
		Sync:            true,
		ResolveAuth: func(_ context.Context) (resolvedClientAuth, error) {
			authSeq++
			return resolvedClientAuth{
				Token:   "tok-" + string(rune('0'+authSeq)),
				Headers: map[string]string{"X-Tenant-ID": "acme"},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewTelemetryProxy: %v", err)
	}

	h := proxy.Handler()

	// 1. Trace without ao.execution_mode gets default "direct" and "dev-laptop".
	traceBody := `{"resourceSpans":[{"resource":{"attributes":[{"key":"agent.harness","value":{"stringValue":"claude-code"}}]},"scopeSpans":[]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader(traceBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/traces = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Metrics with explicit ao.execution_mode=delegated preserves it (does not overwrite with direct).
	metricsBody := `{"resourceMetrics":[{"resource":{"attributes":[{"key":"ao.execution_mode","value":{"stringValue":"delegated"}}]},"scopeMetrics":[]}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/metrics", strings.NewReader(metricsBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/metrics = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Gzipped logs forward to /api/v1/telemetry/otlp/v1/logs.
	logsBody := `{"resourceLogs":[{"resource":{"attributes":[]},"scopeLogs":[]}]}`
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(logsBody))
	_ = zw.Close()
	req = httptest.NewRequest(http.MethodPost, "/v1/logs", &gz)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/logs (gzip) = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	// 4. Protobuf rejected 415 with actionable hint.
	req = httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader("proto"))
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("POST /v1/traces protobuf = %d, want 415", rec.Code)
	}

	// 5. /healthz reports forwarded=3.
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", rec.Code)
	}
	var health map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatalf("decode healthz: %v", err)
	}
	if fwd, _ := health["forwarded"].(float64); fwd != 3 {
		t.Fatalf("healthz forwarded = %v, want 3", health["forwarded"])
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Fatalf("upstream received %d requests, want 3", len(received))
	}
	if received[0].path != "/api/v1/telemetry/otlp/v1/traces" || received[0].auth != "Bearer tok-1" {
		t.Fatalf("req[0] = %+v", received[0])
	}
	if !strings.Contains(received[0].body, `"direct"`) || !strings.Contains(received[0].body, `"dev-laptop"`) {
		t.Fatalf("req[0] missing defaults: %s", received[0].body)
	}
	if received[1].path != "/api/v1/telemetry/otlp/v1/metrics" || received[1].auth != "Bearer tok-2" {
		t.Fatalf("req[1] = %+v", received[1])
	}
	if !strings.Contains(received[1].body, `"delegated"`) || strings.Contains(received[1].body, `"direct"`) {
		t.Fatalf("req[1] clobbered explicit ao.execution_mode: %s", received[1].body)
	}
	if received[2].path != "/api/v1/telemetry/otlp/v1/logs" || received[2].auth != "Bearer tok-3" {
		t.Fatalf("req[2] = %+v", received[2])
	}
}

func TestTelemetryProxy_AsyncQueueDrainsOnShutdown(t *testing.T) {
	doneCh := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"status":"accepted","relayed":true}`)
		select {
		case doneCh <- r.URL.Path:
		default:
		}
	}))
	defer upstream.Close()

	proxy, err := NewTelemetryProxy(TelemetryProxyConfig{
		ListenAddr:      "127.0.0.1:4318",
		UpstreamBaseURL: upstream.URL,
		RetryInterval:   10 * time.Millisecond,
		ResolveAuth: func(_ context.Context) (resolvedClientAuth, error) {
			return resolvedClientAuth{Token: "async-tok"}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewTelemetryProxy: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	workerDone := proxy.StartWorker(ctx)

	req := httptest.NewRequest(http.MethodPost, "/v1/traces", strings.NewReader(`{"resourceSpans":[]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	proxy.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("async POST /v1/traces = %d, want 202", rec.Code)
	}

	select {
	case p := <-doneCh:
		if p != "/api/v1/telemetry/otlp/v1/traces" {
			t.Fatalf("forwarded path = %q", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async telemetry forward")
	}

	cancel()
	select {
	case <-workerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit after cancel")
	}
}

func TestDoctorCommand_AllChecksPass(t *testing.T) {
	localProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"status":"ok","forwarded":4,"queued":0,"dropped":0}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer localProxy.Close()

	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/auth/mode":
			_, _ = io.WriteString(w, `{"mode":"oidc","oidc_enabled":true}`)
		case "/api/me":
			_, _ = io.WriteString(w, `{"signed_in":true,"username":"alice","tenant_id":"acme","roles":["operator","approver"]}`)
		case "/api/v1/onboarding/status":
			_, _ = io.WriteString(w, `{"ready":true,"projects_count":1,"repositories_count":4,"workclasses_count":2}`)
		case "/api/v1/telemetry/otlp/v1/traces":
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"status":"accepted","relayed":true,"tenant_id":"acme"}`)
		case "/mcp/remote":
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"dispatch_task"},{"name":"list_providers"}]}}`)
		case "/api/v1/sessions":
			_, _ = io.WriteString(w, `{"sessions":[]}`)
		case "/api/v1/models":
			_, _ = io.WriteString(w, `{"models":[{"id":"build"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer cp.Close()

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{
		"--url", cp.URL,
		"--token", "test-tok",
		"--json",
		"doctor",
		"--proxy-url", localProxy.URL,
		"--require-proxy",
	}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
		Now:    func() time.Time { return time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC) },
	})
	if code != ExitOK {
		t.Fatalf("ao doctor exit=%d, want 0; stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor JSON: %v", err)
	}
	if ok, _ := doc["ok"].(bool); !ok {
		t.Fatalf("doctor ok=false: %s", stdout.String())
	}
	checks := toMapSlice(doc["checks"])
	if len(checks) != 7 {
		t.Fatalf("doctor check count = %d, want 7; checks=%v", len(checks), checks)
	}
	for _, c := range checks {
		if c["status"] != "pass" {
			t.Errorf("check %v status = %v, want pass", c["name"], c["status"])
		}
	}
}
