package ops

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

func TestOTLPTracePayloadAndHTTPExporter(t *testing.T) {
	var (
		mu       sync.Mutex
		received []map[string]any
		gotAuth  string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != cp.OTLPTracesPath {
			t.Errorf("unexpected path %q, want %q", r.URL.Path, cp.OTLPTracesPath)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var doc map[string]any
		if err := json.NewDecoder(r.Body).Decode(&doc); err != nil {
			t.Errorf("decode OTLP payload: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		received = append(received, doc)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp := &OTLPHTTPExporter{Endpoint: srv.URL, BearerToken: secret.New("ops-otlp-tok"), Client: srv.Client(), Timeout: 2 * time.Second}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	exp.RecordSpan(context.Background(), OTLPSpan{
		Name:                "ops.triage.execute_session",
		WorkstreamID:        "ws-ops-42",
		IncidentFingerprint: "inc-deadbeef01020304",
		DeployEnv:           "prod",
		Workflow:            WorkflowTriage,
		DryRun:              true,
		StartTime:           now,
		EndTime:             now.Add(250 * time.Millisecond),
		Status:              "ok",
		Attributes:          []Attribute{StrAttr(AttrOpsAction, string(ActionCodeFix))},
	})

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 OTLP trace POST, got %d", len(received))
	}
	if gotAuth != "Bearer ops-otlp-tok" {
		t.Fatalf("Authorization = %q, want Bearer ops-otlp-tok", gotAuth)
	}
	raw, _ := json.Marshal(received[0])
	body := string(raw)
	for _, want := range []string{
		`"key":"workstream.id"`,
		`"stringValue":"ws-ops-42"`,
		`"key":"incident.fingerprint"`,
		`"stringValue":"inc-deadbeef01020304"`,
		`"key":"ops.dry_run"`,
		`"boolValue":true`,
	} {
		if !containsString(body, want) {
			t.Fatalf("OTLP payload missing %s: %s", want, body)
		}
	}
}

func TestStepTelemetryObserverTagsDeliverableRun(t *testing.T) {
	rec := &MemoryTelemetryRecorder{}
	obs := &StepTelemetryObserver{Recorder: rec}

	input, _ := json.Marshal(OpsSpec{
		Workflow:            WorkflowTriage,
		EventKind:           EventAlertFired,
		IncidentFingerprint: "inc-obs-1",
		DryRun:              true,
		Alert:               &AlertInput{AlertName: "HighErrorRate", Service: "cp-egress", Namespace: "factory"},
	})
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-obs-9",
		RunID:        "run-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Attempt:      1,
		Input:        input,
	}
	parentTrace := "0af7651916cd43dd8448eb211c80319c"
	parentSpan := "b7ad6b7169203331"
	ctx := cp.WithTraceContext(context.Background(), cp.TraceContext{TraceID: parentTrace, SpanID: parentSpan})
	obs.OnStepStart(ctx, ws, deliverable.StepExecuteSession)
	obs.OnStepEnd(ctx, ws, deliverable.StepExecuteSession, nil)

	spans := rec.Spans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	if spans[0].TraceID != parentTrace || spans[0].ParentSpanID != parentSpan {
		t.Fatalf("expected inherited trace (%q/%q), got (%q/%q)", parentTrace, parentSpan, spans[0].TraceID, spans[0].ParentSpanID)
	}
	attrs := spans[0].AttributeMap()
	if attrs[AttrWorkstreamID] != "ws-obs-9" || attrs[AttrIncidentFingerprint] != "inc-obs-1" {
		t.Fatalf("unexpected OTLP correlation attributes: %+v", attrs)
	}
	if attrs[AttrDeliverableStep] != deliverable.StepExecuteSession {
		t.Fatalf("expected step attribute %q, got %+v", deliverable.StepExecuteSession, attrs)
	}
}

func containsString(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
