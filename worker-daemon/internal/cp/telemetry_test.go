package cp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestOTLPExporterForwardsViaControlPlaneWithBearerAuthTraceparentAndAttributes(t *testing.T) {
	t.Parallel()

	var (
		mu              sync.Mutex
		gotPath         string
		gotAuth         string
		gotTenant       string
		gotWorker       string
		gotTraceparent  string
		gotPayloadBytes []byte
		hits            int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		hits++
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotTenant = r.Header.Get(HeaderTenantID)
		gotWorker = r.Header.Get("X-Worker-ID")
		gotTraceparent = r.Header.Get(HeaderTraceparent)
		gotPayloadBytes = body
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	// 1. Missing auth token fails closed (never posts unauthenticated telemetry).
	unauth := &OTLPExporter{
		ControlPlaneURL: srv.URL,
		HTTP:            srv.Client(),
	}
	unauth.RecordSpan(context.Background(), OTLPSpan{Name: "should.not.send"})
	mu.Lock()
	if hits != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 unauthenticated OTLP posts, got %d", hits)
	}
	mu.Unlock()

	// 2. Authenticated export forwards to /api/v1/telemetry/otlp/v1/traces with W3C traceparent and canonical attributes.
	parentTrace := "0123456789abcdef0123456789abcdef"
	parentSpan := "0123456789abcdef"
	ctx := WithTraceContext(context.Background(), TraceContext{
		TraceID: parentTrace,
		SpanID:  parentSpan,
		Flags:   "01",
	})

	exp := &OTLPExporter{
		ControlPlaneURL: srv.URL,
		HTTP:            srv.Client(),
		BearerToken:     secret.New("cp-telemetry-secret"),
		IdentityHeader:  "X-Worker-ID",
		WorkerID:        "worker-otel-1",
		DeployEnv:       "prod",
	}
	start := time.Date(2026, 12, 24, 20, 0, 0, 0, time.UTC)
	exp.RecordSpan(ctx, OTLPSpan{
		Name:         "hatchet.step.engineering:execute_session",
		ServiceName:  "worker-daemon",
		ScopeName:    "worker-daemon/hatchet",
		TenantID:     "tenant-otel",
		WorkstreamID: "ws-101",
		JobID:        "job-202",
		Attempt:      2,
		Model:        "build",
		StartTime:    start,
		EndTime:      start.Add(3 * time.Second),
		Status:       "ok",
		Attributes: []OTLPAttribute{
			StrAttr(AttrGenAISystem, "acp-gateway"),
			IntAttr(AttrGenAIUsageInputTokens, 1200),
			IntAttr(AttrGenAIUsageOutputTokens, 450),
		},
	})

	mu.Lock()
	defer mu.Unlock()
	if hits != 1 {
		t.Fatalf("expected 1 authenticated OTLP post, got %d", hits)
	}
	if gotPath != OTLPTracesPath {
		t.Fatalf("path = %q, want %q", gotPath, OTLPTracesPath)
	}
	if gotAuth != "Bearer cp-telemetry-secret" {
		t.Fatalf("Authorization = %q, want Bearer cp-telemetry-secret", gotAuth)
	}
	if gotTenant != "tenant-otel" {
		t.Fatalf("X-Tenant-ID = %q, want tenant-otel", gotTenant)
	}
	if gotWorker != "worker-otel-1" {
		t.Fatalf("X-Worker-ID = %q, want worker-otel-1", gotWorker)
	}
	tc, ok := ParseTraceparent(gotTraceparent)
	if !ok || tc.TraceID != parentTrace {
		t.Fatalf("traceparent = %q (parsed=%+v ok=%v), want trace %q", gotTraceparent, tc, ok, parentTrace)
	}

	var decoded map[string]any
	if err := json.Unmarshal(gotPayloadBytes, &decoded); err != nil {
		t.Fatalf("unmarshal OTLP payload: %v", err)
	}
	rawStr := string(gotPayloadBytes)
	for _, want := range []string{
		`"workstream.id"`, `"ws-101"`,
		`"job.id"`, `"job-202"`,
		`"attempt"`, `"2"`,
		`"tenant.id"`, `"tenant-otel"`,
		`"deploy.env"`, `"prod"`,
		`"gen_ai.request.model"`, `"build"`,
		`"gen_ai.system"`, `"acp-gateway"`,
		`"parentSpanId":"` + parentSpan + `"`,
	} {
		if !strings.Contains(rawStr, want) {
			t.Errorf("OTLP JSON payload missing %s: %s", want, rawStr)
		}
	}
}

func TestOTLPExporterFlushesOnCancelledContextAndScrubsSecrets(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		hits    int
		payload string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		hits++
		payload = string(body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	const resolvedTok = "super-secret-worker-bearer-tok"
	exp := &OTLPExporter{
		ControlPlaneURL: srv.URL,
		BearerToken:     secret.New(resolvedTok),
		HTTP:            srv.Client(),
	}

	// Cancel caller context BEFORE RecordSpan — terminal error spans MUST still flush!
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	exp.RecordSpan(ctx, OTLPSpan{
		Name:         "step.cancelled",
		WorkstreamID: "ws-cancel",
		Status:       "error",
		ErrorMessage: "upstream rejected " + resolvedTok + " and Authorization: Bearer inline-leaked-tok, retrying",
	})

	mu.Lock()
	defer mu.Unlock()
	if hits != 1 {
		t.Fatalf("expected terminal span flushed despite cancelled ctx, got %d hits", hits)
	}
	if strings.Contains(payload, resolvedTok) {
		t.Fatalf("resolved bearer token leaked into OTLP payload: %s", payload)
	}
	if strings.Contains(payload, "inline-leaked-tok") {
		t.Fatalf("inline Bearer secret leaked into OTLP payload: %s", payload)
	}
	if !strings.Contains(payload, secret.Redacted) {
		t.Fatalf("expected %s marker in scrubbed payload: %s", secret.Redacted, payload)
	}
}
