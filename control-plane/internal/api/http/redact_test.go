package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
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
			wantPart:  "[REDACTED]",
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

func TestSecretRedactorZeroValueConcurrentSafe(t *testing.T) {
	r := &SecretRedactor{}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			r.Add(fmt.Sprintf("concurrent-http-secret-%02d", id))
		}(i)
		go func(id int) {
			defer wg.Done()
			got := r.Scrub(fmt.Sprintf("Authorization: token feedface%02d999999", id))
			if strings.Contains(got, fmt.Sprintf("feedface%02d999999", id)) {
				t.Errorf("concurrent zero-value Scrub leaked token: %q", got)
			}
		}(i)
	}
	wg.Wait()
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
	writeDomainErrorWithRedactor(recErr, domain.NewError(domain.ErrCodeNotFound, "missing Bearer supersecrettoken12345"), nil)
	if recErr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recErr.Code)
	}
	if strings.Contains(recErr.Body.String(), "supersecrettoken12345") {
		t.Fatalf("writeDomainErrorWithRedactor leaked secret: %s", recErr.Body.String())
	}
}

func TestWriteDomainError_ZeroRawSQLLeakOn500AndConsistentStatusMapping(t *testing.T) {
	rawPGErr := errors.New(`ERROR: duplicate key value violates unique constraint "stories_tenant_id_key" (SQLSTATE 23505)`)
	rawSQLiteErr := errors.New(`SQLITE_CONSTRAINT: UNIQUE constraint failed: approval_audit.id`)

	t.Run("writeDomainError hides raw Postgres and SQLite errors on 500", func(t *testing.T) {
		for _, err := range []error{rawPGErr, rawSQLiteErr} {
			rec := httptest.NewRecorder()
			writeDomainError(rec, err)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status = %d, want 500", rec.Code)
			}
			body := rec.Body.String()
			for _, forbidden := range []string{"SQLSTATE", "SQLITE_CONSTRAINT", "stories_tenant_id_key", "approval_audit", "unique constraint"} {
				if strings.Contains(body, forbidden) {
					t.Fatalf("HTTP 500 response leaked raw DB detail %q: %s", forbidden, body)
				}
			}
			if !strings.Contains(body, "internal server error") {
				t.Fatalf("expected generic 'internal server error', got: %s", body)
			}
		}
	})

	t.Run("writeSessionErr and mapPolicyOrStoreErr hide raw DB errors on 500", func(t *testing.T) {
		for _, err := range []error{rawPGErr, rawSQLiteErr} {
			rec := httptest.NewRecorder()
			writeSessionErr(rec, err)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("session status = %d, want 500", rec.Code)
			}
			body := rec.Body.String()
			for _, forbidden := range []string{"SQLSTATE", "SQLITE_CONSTRAINT", "stories_tenant_id_key", "approval_audit"} {
				if strings.Contains(body, forbidden) {
					t.Fatalf("session HTTP 500 response leaked raw DB detail %q: %s", forbidden, body)
				}
			}
			if !strings.Contains(body, "internal server error") {
				t.Fatalf("expected generic 'internal server error', got: %s", body)
			}
		}
	})

	t.Run("mcpHandler rpcErrorFromErr hides raw DB errors on 500", func(t *testing.T) {
		h := &mcpHandler{redactor: NewSecretRedactor()}
		status, rpcErr := h.rpcErrorFromErr(rawPGErr)
		if status != http.StatusInternalServerError {
			t.Fatalf("mcp status = %d, want 500", status)
		}
		raw, _ := json.Marshal(rpcErr)
		if strings.Contains(string(raw), "SQLSTATE") || strings.Contains(string(raw), "stories_tenant_id_key") {
			t.Fatalf("MCP 500 response leaked raw DB detail: %s", string(raw))
		}
		if !strings.Contains(string(raw), "internal server error") {
			t.Fatalf("expected generic 'internal server error', got: %s", string(raw))
		}
	})

	t.Run("domain error code mapping is consistent", func(t *testing.T) {
		cases := []struct {
			code   domain.ErrorCode
			status int
		}{
			{domain.ErrCodeValidation, http.StatusBadRequest},
			{domain.ErrCodeUnauthorized, http.StatusUnauthorized},
			{domain.ErrCodeForbidden, http.StatusForbidden},
			{domain.ErrCodeNotFound, http.StatusNotFound},
			{domain.ErrCodeConflict, http.StatusConflict},
			{domain.ErrCodeInvalidTransition, http.StatusConflict},
			{domain.ErrCodeImmutableAudit, http.StatusConflict},
			{domain.ErrCodeFailedPrecondition, http.StatusPreconditionFailed},
			{domain.ErrCodeStoreClosed, http.StatusServiceUnavailable},
		}
		for _, tc := range cases {
			rec := httptest.NewRecorder()
			writeDomainError(rec, domain.NewError(tc.code, "client-safe message"))
			if rec.Code != tc.status {
				t.Errorf("writeDomainError(%s) status = %d, want %d", tc.code, rec.Code, tc.status)
			}
			se := mapPolicyOrStoreErr(domain.NewError(tc.code, "client-safe message"))
			sessErr, ok := errors.AsType[*InteractiveSessionError](se)
			if !ok || sessErr.Status != tc.status {
				t.Errorf("mapPolicyOrStoreErr(%s) status = %v, want %d", tc.code, se, tc.status)
			}
		}
	})
}

func TestRequestBodyLimiters_Return413AcrossRoutes(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	hash, err := HashScryptPassword("pw")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "body-limit-secret",
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: hash,
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "admin-token",
				TenantID: testTenantID,
				Subject:  "alice",
				Username: "alice",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	NewAuthRouter(auth).RegisterAuthRoutes(mux)
	storiesH, err := NewStoriesHandler(StoriesConfig{Auth: auth, Store: st})
	if err != nil {
		t.Fatalf("NewStoriesHandler: %v", err)
	}
	storiesH.RegisterRoutes(mux)
	RegisterCatalogRoutes(mux, auth, CatalogRouteDeps{
		Store: st,
	})
	sessMgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store: st,
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager: sessMgr,
	})

	oversized := func(limit int64) string {
		return `{"data":"` + strings.Repeat("a", int(limit)+64) + `"}`
	}

	cases := []struct {
		name  string
		path  string
		limit int64
		auth  bool
	}{
		{name: "login", path: "/api/login", limit: maxLoginBodyBytes, auth: false},
		{name: "stories", path: "/api/v1/stories", limit: maxStoryBodyBytes, auth: true},
		{name: "catalog", path: "/api/v1/catalog/projects", limit: maxCatalogBodyBytes, auth: true},
		{name: "sessions", path: "/api/v1/sessions", limit: maxSessionBodyBytes, auth: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://ao.example.com"+tc.path, strings.NewReader(oversized(tc.limit)))
			req.Header.Set("Content-Type", "application/json")
			if tc.auth {
				req.Header.Set("Authorization", "Bearer admin-token")
			} else {
				req.Header.Set("Origin", "http://ao.example.com")
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("%s oversized payload status = %d, want 413; body=%s", tc.name, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "payload_too_large") {
				t.Fatalf("%s expected payload_too_large error code, got body=%s", tc.name, rec.Body.String())
			}
		})
	}
}

func TestCentral5xxSanitizationGuards(t *testing.T) {
	const rawSecretSQL = `dial tcp 10.96.0.15:5432: SQLSTATE 23505 secret_internal_table_name`

	t.Run("writeSessionErr and mapPolicyOrStoreErr sanitize 5xx InteractiveSessionError", func(t *testing.T) {
		for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable} {
			rec := httptest.NewRecorder()
			writeSessionErr(rec, newSessionError(status, "upstream_fail", rawSecretSQL))
			if rec.Code != status {
				t.Fatalf("status = %d, want %d", rec.Code, status)
			}
			body := rec.Body.String()
			if strings.Contains(body, "10.96.0.15") || strings.Contains(body, "SQLSTATE") || strings.Contains(body, "secret_internal_table_name") {
				t.Fatalf("writeSessionErr leaked raw 5xx error (%d): %s", status, body)
			}
		}
	})

	t.Run("writeTaskError sanitizes 5xx RemoteTaskError", func(t *testing.T) {
		h := &remoteTaskHandler{svc: &RemoteTaskService{redactor: NewSecretRedactor()}}
		for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable} {
			rec := httptest.NewRecorder()
			h.writeTaskError(rec, &RemoteTaskError{Status: status, Code: "policy_unavailable", Message: rawSecretSQL})
			if rec.Code != status {
				t.Fatalf("status = %d, want %d", rec.Code, status)
			}
			body := rec.Body.String()
			if strings.Contains(body, "10.96.0.15") || strings.Contains(body, "SQLSTATE") || strings.Contains(body, "secret_internal_table_name") {
				t.Fatalf("writeTaskError leaked raw 5xx error (%d): %s", status, body)
			}
		}
	})

	t.Run("mcpHandler rpcErrorFromErr sanitizes 5xx RemoteTaskError", func(t *testing.T) {
		h := &mcpHandler{redactor: NewSecretRedactor()}
		for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable} {
			gotStatus, rpcErr := h.rpcErrorFromErr(&RemoteTaskError{Status: status, Code: "dispatch_failed", Message: rawSecretSQL})
			if gotStatus != status {
				t.Fatalf("status = %d, want %d", gotStatus, status)
			}
			raw, _ := json.Marshal(rpcErr)
			if strings.Contains(string(raw), "10.96.0.15") || strings.Contains(string(raw), "SQLSTATE") || strings.Contains(string(raw), "secret_internal_table_name") {
				t.Fatalf("rpcErrorFromErr leaked raw 5xx error (%d): %s", status, string(raw))
			}
		}
	})

	t.Run("mapOrchestratorErr and gatewayHTTPError sanitize 5xx upstream details", func(t *testing.T) {
		orchErr := mapOrchestratorErr(errors.New(rawSecretSQL))
		se, ok := errors.AsType[*InteractiveSessionError](orchErr)
		if !ok || se.Status != http.StatusBadGateway {
			t.Fatalf("mapOrchestratorErr = %v, want 502 InteractiveSessionError", orchErr)
		}
		if strings.Contains(se.Message, "10.96.0.15") || strings.Contains(se.Message, "SQLSTATE") {
			t.Fatalf("mapOrchestratorErr leaked raw error: %s", se.Message)
		}

		gwErr := gatewayHTTPError(http.StatusInternalServerError, []byte(rawSecretSQL))
		gse, ok := errors.AsType[*InteractiveSessionError](gwErr)
		if !ok || gse.Status != http.StatusBadGateway {
			t.Fatalf("gatewayHTTPError(500) = %v, want 502 InteractiveSessionError", gwErr)
		}
		if strings.Contains(gse.Message, "10.96.0.15") || strings.Contains(gse.Message, "SQLSTATE") {
			t.Fatalf("gatewayHTTPError(500) leaked raw upstream body: %s", gse.Message)
		}
	})
}
