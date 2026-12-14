package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func TestSecretRedactorScrubsPatternsAndLiterals(t *testing.T) {
	r := NewSecretRedactor("my-custom-operator-secret-999")
	r.Add("short-secret-1234")

	samples := []struct {
		name      string
		input     string
		forbidden string
		wantPart  string
	}{
		{
			name:      "bearer header",
			input:     "Authorization: Bearer abcdef1234567890_secret",
			forbidden: "abcdef1234567890_secret",
			wantPart:  "Bearer [REDACTED]",
		},
		{
			name:      "basic header",
			input:     "Authorization: Basic dXNlcjpwYXNzd29yZA==",
			forbidden: "dXNlcjpwYXNzd29yZA==",
			wantPart:  "Basic [REDACTED]",
		},
		{
			name:      "github classic pat",
			input:     "token=ghp_1234567890abcdefghij1234567890",
			forbidden: "ghp_1234567890abcdefghij1234567890",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "github fine-grained pat",
			input:     "using github_pat_11AAABBBCCC_1234567890abcdefghij",
			forbidden: "github_pat_11AAABBBCCC_1234567890abcdefghij",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "anthropic api key",
			input:     "key sk-ant-api03-abcdefghijklmnop123456",
			forbidden: "sk-ant-api03-abcdefghijklmnop123456",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "openai project key",
			input:     "key sk-proj-abcdefghijklmnop123456",
			forbidden: "sk-proj-abcdefghijklmnop123456",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "google api key",
			input:     "gemini AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz1234",
			forbidden: "AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz1234",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "aws access key",
			input:     "aws AKIAIOSFODNN7EXAMPLE",
			forbidden: "AKIAIOSFODNN7EXAMPLE",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "jwt",
			input:     "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzIn0.signature1234567890",
			forbidden: "signature1234567890",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "pem private key",
			input:     "before -----BEGIN OPENSSH PRIVATE KEY-----\nsecret-material\n-----END OPENSSH PRIVATE KEY----- after",
			forbidden: "secret-material",
			wantPart:  "[REDACTED_PRIVATE_KEY]",
		},
		{
			name:      "kv password",
			input:     `{"password": "super-secret-password", "ok": true}`,
			forbidden: "super-secret-password",
			wantPart:  "[REDACTED]",
		},
		{
			name:      "configured literal",
			input:     "leaked my-custom-operator-secret-999 and short-secret-1234",
			forbidden: "my-custom-operator-secret-999",
			wantPart:  "[REDACTED]",
		},
	}

	for _, tc := range samples {
		t.Run(tc.name, func(t *testing.T) {
			got := r.Scrub(tc.input)
			if strings.Contains(got, tc.forbidden) {
				t.Fatalf("redacted text still contains forbidden secret %q: %s", tc.forbidden, got)
			}
			if !strings.Contains(got, tc.wantPart) {
				t.Fatalf("redacted text %q missing expected marker %q", got, tc.wantPart)
			}
		})
	}
}

func TestSecretRedactorScrubValueDoesNotMutateInput(t *testing.T) {
	var nilRedactor *SecretRedactor
	orig := map[string]any{
		"msg":  "Bearer supersecrettoken12345",
		"list": []any{"ghs_1234567890abcdefghij1234567890", 42},
		"nested": map[string]string{
			"k": "AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz1234",
		},
	}

	scrubbed := nilRedactor.ScrubValue(orig).(map[string]any)
	if orig["msg"] != "Bearer supersecrettoken12345" {
		t.Fatalf("ScrubValue mutated original map")
	}
	if strings.Contains(scrubbed["msg"].(string), "supersecrettoken12345") {
		t.Fatalf("msg not scrubbed: %v", scrubbed["msg"])
	}
	list := scrubbed["list"].([]any)
	if list[0] != "[REDACTED]" || list[1] != 42 {
		t.Fatalf("unexpected scrubbed list: %#v", list)
	}
	nested := scrubbed["nested"].(map[string]string)
	if nested["k"] != "[REDACTED]" {
		t.Fatalf("nested map value not scrubbed: %#v", nested)
	}
}

func TestTraceContextResolutionAndOTLPExport(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tc := ResolveTraceContext(incoming, "corr-123", "req-456")
	if tc.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace_id = %q, want incoming trace_id", tc.TraceID)
	}
	if tc.ParentSpanID != "00f067aa0ba902b7" {
		t.Fatalf("parent_span_id = %q, want incoming span_id", tc.ParentSpanID)
	}
	if tc.SpanID == tc.ParentSpanID || len(tc.SpanID) != 16 {
		t.Fatalf("expected fresh 16-hex child span_id, got %q", tc.SpanID)
	}
	if tc.CorrelationID != "corr-123" || tc.RequestID != "req-456" {
		t.Fatalf("unexpected correlation/request ids: %+v", tc)
	}

	// Invalid traceparent mints fresh root.
	bad := ResolveTraceContext("ff-00000000000000000000000000000000-0000000000000000-00", "", "")
	if len(bad.TraceID) != 32 || len(bad.SpanID) != 16 || bad.ParentSpanID != "" {
		t.Fatalf("unexpected fresh trace context: %+v", bad)
	}

	// OTLP exporter emits scrubbed JSON payload.
	var received map[string]any
	var gotTraceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent = r.Header.Get("traceparent")
		_ = json.NewDecoder(r.Body).Decode(&received)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp := NewOTLPHTTPExporter(OTLPHTTPExporterConfig{
		Endpoint: srv.URL,
		Redactor: NewSecretRedactor("top-secret-token"),
	})
	now := time.Now().UTC()
	exp.EmitSpan(context.Background(), SpanRecord{
		Name:      "remote_mcp.dispatch_task",
		Trace:     tc,
		StartTime: now,
		EndTime:   now.Add(10 * time.Millisecond),
		Attributes: map[string]any{
			"workstream.id": "rtask-1",
			"detail":        "contains top-secret-token",
		},
		StatusOK: true,
	})

	if gotTraceparent != tc.Traceparent() {
		t.Fatalf("traceparent header = %q, want %q", gotTraceparent, tc.Traceparent())
	}
	raw, _ := json.Marshal(received)
	if strings.Contains(string(raw), "top-secret-token") {
		t.Fatalf("OTLP payload leaked secret: %s", string(raw))
	}
	if !strings.Contains(string(raw), "remote_mcp.dispatch_task") {
		t.Fatalf("OTLP payload missing span name: %s", string(raw))
	}
}

func TestReadLimitedBodyAndWriteDomainError(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/test", strings.NewReader("0123456789"))
	rec := httptest.NewRecorder()
	if _, err := readLimitedBody(rec, req, 4); !errors.Is(err, errBodyTooLarge) {
		t.Fatalf("expected errBodyTooLarge, got %v", err)
	}

	reqOK := httptest.NewRequest(http.MethodPost, "/test", strings.NewReader(`{"ok":true}`))
	recOK := httptest.NewRecorder()
	raw, err := readLimitedBody(recOK, reqOK, 0)
	if err != nil || string(raw) != `{"ok":true}` {
		t.Fatalf("unexpected body read: raw=%q err=%v", string(raw), err)
	}

	recErr := httptest.NewRecorder()
	writeRedactedDomainError(recErr, domain.NewError(domain.ErrCodeNotFound, "missing Bearer supersecrettoken12345"), nil)
	if recErr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recErr.Code)
	}
	if strings.Contains(recErr.Body.String(), "supersecrettoken12345") {
		t.Fatalf("writeRedactedDomainError leaked secret: %s", recErr.Body.String())
	}
}
