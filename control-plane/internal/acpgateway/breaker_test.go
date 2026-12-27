package acpgateway

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestCircuitBreakerTripCooldownAndReset(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cb := NewCircuitBreaker(func() time.Time { return now })

	if open, _ := cb.Check(false); open {
		t.Fatal("new breaker should be closed")
	}

	tripped, st := cb.Trip(StopQuotaExceeded, "429 RESOURCE_EXHAUSTED Bearer ya29.secret-oauth", 5*time.Minute)
	if !tripped || st.State != BreakerStateOpen || st.StopCause != StopQuotaExceeded || st.TripCount != 1 {
		t.Fatalf("unexpected trip status: tripped=%v st=%+v", tripped, st)
	}
	if strings.Contains(st.LastDetail, "ya29.secret-oauth") {
		t.Fatalf("breaker LastDetail leaked secret: %q", st.LastDetail)
	}

	// Second concurrent trip while open does not increment tripCount again.
	tripped2, st2 := cb.Trip(StopQuotaExceeded, "429 again", 5*time.Minute)
	if tripped2 || st2.TripCount != 1 {
		t.Fatalf("second trip while open should not re-trip: tripped2=%v st2=%+v", tripped2, st2)
	}

	// Fast-fail increments blocked count.
	open, st3 := cb.Check(true)
	if !open || st3.BlockedCount != 1 || st3.RetryAfterSeconds != 300 {
		t.Fatalf("Check(true) = open:%v st:%+v", open, st3)
	}

	// Reset closes immediately.
	resetSt := cb.Reset()
	if resetSt.State != BreakerStateClosed || resetSt.StopCause != "" {
		t.Fatalf("Reset() = %+v", resetSt)
	}

	// Trip again and verify automatic cooldown expiry.
	cb.Trip(StopAuthRequired, "401 unauthorized", 2*time.Minute)
	now = now.Add(2*time.Minute + time.Second)
	if open, st := cb.Check(false); open || st.State != BreakerStateClosed {
		t.Fatalf("expected breaker to auto-close after cooldown, got open=%v st=%+v", open, st)
	}
}

func TestOTLPExporterAttributesAndRedaction(t *testing.T) {
	var mu sync.Mutex
	var metricsBody, tracesBody string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		switch r.URL.Path {
		case "/v1/metrics":
			metricsBody = string(b)
		case "/v1/traces":
			tracesBody = string(b)
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exp := newOTLPExporter(t.Context(), collector.URL, "prod", nil)
	now := time.Now().UTC()
	exp.emit(OTLPEvent{
		Start:         now.Add(-250 * time.Millisecond),
		End:           now,
		WorkstreamID:  "ws-42",
		JobID:         "ONS-101",
		Attempt:       2,
		Agent:         "agy",
		Model:         "gemini-2.5-pro",
		StopCause:     StopQuotaExceeded,
		FallbackCount: 1,
		Errored:       true,
	})
	exp.close()

	mu.Lock()
	defer mu.Unlock()
	for name, body := range map[string]string{"metrics": metricsBody, "traces": tracesBody} {
		if body == "" {
			t.Fatalf("%s payload was not sent", name)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(body), &parsed); err != nil {
			t.Fatalf("%s invalid JSON: %v", name, err)
		}
		for _, attr := range []string{
			`"workstream.id"`, `"ws-42"`,
			`"job.id"`, `"ONS-101"`,
			`"attempt"`,
			`"deploy.env"`, `"prod"`,
			`"acp.agent"`, `"agy"`,
			`"acp.model"`, `"gemini-2.5-pro"`,
			`"acp.stop_cause"`, `"quota_exceeded"`,
			`"acp.fallback_count"`,
		} {
			if !strings.Contains(body, attr) {
				t.Errorf("%s payload missing %s:\n%s", name, attr, body)
			}
		}
	}
}
