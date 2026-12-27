package sessionclient

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type request struct {
	method, path, auth string
	body               map[string]any
}

type fakeControlPlane struct {
	mu       sync.Mutex
	requests []request
	failures atomic.Int64 // answer 503 this many more times
	status   atomic.Int32 // optional explicit status override
	hang     chan struct{}
}

func (f *fakeControlPlane) handler(w http.ResponseWriter, r *http.Request) {
	if f.hang != nil {
		select {
		case <-f.hang:
		case <-r.Context().Done():
			return
		}
	}
	data, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(data, &body)
	f.mu.Lock()
	f.requests = append(f.requests, request{
		method: r.Method,
		path:   r.URL.Path,
		auth:   r.Header.Get("Authorization"),
		body:   body,
	})
	f.mu.Unlock()
	if f.failures.Load() > 0 {
		f.failures.Add(-1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if code := f.status.Load(); code > 0 {
		w.WriteHeader(int(code))
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (f *fakeControlPlane) recorded() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]request(nil), f.requests...)
}

func (f *fakeControlPlane) waitFor(t *testing.T, n int) []request {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := f.recorded(); len(got) >= n {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("control plane got %d requests, want %d: %+v", len(f.recorded()), n, f.recorded())
	return nil
}

func newTestClient(t *testing.T, f *fakeControlPlane) (*Client, context.CancelFunc) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	c := New(Config{
		BaseURL:        srv.URL,
		SessionID:      "sess-1",
		WorkstreamID:   "ws-1",
		Token:          secret.New("session-token-x"),
		Logger:         slog.New(slog.DiscardHandler),
		MinBackoff:     10 * time.Millisecond,
		MaxBackoff:     40 * time.Millisecond,
		RequestTimeout: 2 * time.Second,
	})
	ctx, cancel := context.WithCancel(context.Background())
	go c.Run(ctx)
	t.Cleanup(cancel)
	return c, cancel
}

func TestClient_EscalationsEmitAttentionItemsAndNoHoldRelease(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{}
	c, cancel := newTestClient(t, f)
	c.Escalate(Escalation{
		Message: "Allow Write progress.txt?",
		Kind:    "permission",
		URL:     "https://viewer.example/sess-1",
	})

	got := f.waitFor(t, 1)
	if got[0].method != http.MethodPost || got[0].path != "/api/v1/sessions/sess-1/escalate" {
		t.Fatalf("escalation target = %s %s, want POST /api/v1/sessions/sess-1/escalate", got[0].method, got[0].path)
	}
	if got[0].auth != "Bearer session-token-x" {
		t.Errorf("auth = %q, want Bearer session-token-x", got[0].auth)
	}
	body := got[0].body
	if body["kind"] != "permission" || body["message"] != "Allow Write progress.txt?" ||
		body["session_id"] != "sess-1" || body["workstream_id"] != "ws-1" ||
		body["category"] != "runtime" || body["source"] != Source ||
		body["severity"] != "high" || body["decision_mode"] != "runtime_hitl" ||
		body["url"] != "https://viewer.example/sess-1" {
		t.Errorf("unexpected attention_items payload: %+v", body)
	}

	// Close stops Run cleanly without sending any legacy hold/release calls.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
	defer closeCancel()
	c.Close(closeCtx, cancel)
	for _, r := range f.recorded() {
		if strings.HasSuffix(r.path, "/hold") || strings.HasSuffix(r.path, "/release") {
			t.Errorf("unexpected legacy hold/release request: %s", r.path)
		}
	}
}

func TestClient_RetriesEscalationsUntilControlPlaneAnswers(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{}
	f.failures.Store(3)
	c, _ := newTestClient(t, f)
	c.Escalate(Escalation{Message: "Need input", Kind: "question"})

	got := f.waitFor(t, 4)
	for i, r := range got[:4] {
		if r.path != "/api/v1/sessions/sess-1/escalate" {
			t.Errorf("request %d = %s, want escalation retried", i, r.path)
		}
	}
	time.Sleep(80 * time.Millisecond)
	if n := len(f.recorded()); n != 4 {
		t.Errorf("control plane got %d requests, want no more once escalation succeeded", n)
	}
}

func TestClient_DoesNotRetry4xxEscalation(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{}
	f.status.Store(http.StatusBadRequest)
	c, _ := newTestClient(t, f)
	c.Escalate(Escalation{Message: "Bad payload", Kind: "question"})

	f.waitFor(t, 1)
	time.Sleep(80 * time.Millisecond)
	if n := len(f.recorded()); n != 1 {
		t.Errorf("control plane got %d requests on 400, want 1", n)
	}
}

func TestClient_CallsNeverBlockWhileControlPlaneHangs(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{hang: make(chan struct{})}
	defer close(f.hang)
	c, _ := newTestClient(t, f)

	start := time.Now()
	for range 100 {
		c.Escalate(Escalation{Message: "q", Kind: "question"})
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("100 Escalate calls took %v while control plane hung, want immediate return", elapsed)
	}
}

func TestClient_CloseIsBoundedWhenControlPlaneHangs(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{hang: make(chan struct{})}
	defer close(f.hang)
	c, cancel := newTestClient(t, f)
	c.Escalate(Escalation{Message: "q", Kind: "question"})
	time.Sleep(30 * time.Millisecond)

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer closeCancel()
	start := time.Now()
	c.Close(closeCtx, cancel)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Close took %v against a hanging control plane, want bounded by ctx", elapsed)
	}
}

func TestClient_ReportBrokerRetriesThenStops(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{}
	f.failures.Store(2)
	c, _ := newTestClient(t, f)

	done := make(chan struct{})
	go func() {
		c.ReportBroker(context.Background(), "http://127.0.0.1:41001", secret.New("viewer-token"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ReportBroker did not finish after failures cleared")
	}
	got := f.waitFor(t, 3)
	last := got[len(got)-1]
	if last.path != "/api/v1/sessions/sess-1/broker" || last.auth != "Bearer session-token-x" ||
		last.body["http_url"] != "http://127.0.0.1:41001" || last.body["viewer_token"] != "viewer-token" ||
		last.body["session_id"] != "sess-1" || last.body["workstream_id"] != "ws-1" {
		t.Errorf("last request = %+v", last)
	}
	if len(got) != 3 {
		t.Errorf("requests = %d, want 2 failures and 1 success", len(got))
	}
}

func TestClient_ReportBrokerStopsWithItsContext(t *testing.T) {
	t.Parallel()

	f := &fakeControlPlane{}
	f.failures.Store(1 << 30)
	c, _ := newTestClient(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.ReportBroker(ctx, "http://127.0.0.1:41001", secret.New("viewer-token"))
		close(done)
	}()
	f.waitFor(t, 2)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ReportBroker kept retrying after its context ended")
	}
}
