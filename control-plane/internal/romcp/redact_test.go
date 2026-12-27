package romcp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestRedactor_HeadersPatternsAndNestedSecrets(t *testing.T) {
	r := NewRedactor("my-upstream-secret-token")

	// 1. Sensitive HTTP headers redacted, safe headers preserved (with secret scrubbing).
	h := http.Header{
		"Authorization":       {"Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NSJ9.signature123456"},
		"Proxy-Authorization": {"Basic dXNlcjpwYXNz"},
		"Cookie":              {"session=abc123"},
		"X-Api-Key":           {"sk-ant-secretkey123456"},
		"Private-Token":       {"glpat-123456"},
		"Content-Type":        {"application/json"},
		"X-Trace-Note":        {"leaked=my-upstream-secret-token"},
	}
	got := r.Headers(h)
	for _, sensitive := range []string{"Authorization", "Proxy-Authorization", "Cookie", "X-Api-Key", "Private-Token"} {
		if len(got[sensitive]) != 1 || got[sensitive][0] != redactedValue {
			t.Errorf("header %s = %v, want [%s]", sensitive, got[sensitive], redactedValue)
		}
	}
	if got["Content-Type"][0] != "application/json" {
		t.Errorf("Content-Type corrupted: %v", got["Content-Type"])
	}
	if strings.Contains(got["X-Trace-Note"][0], "my-upstream-secret-token") {
		t.Errorf("upstream literal secret leaked in safe header: %v", got["X-Trace-Note"])
	}

	// 2. PEM private key, URL userinfo, GitHub PAT, AWS key, JWT, and nested k8s annotation JSON.
	pemText := "before -----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQE...\n-----END RSA PRIVATE KEY----- after"
	if out := r.String(pemText); strings.Contains(out, "MIIEow") || !strings.Contains(out, redactedValue) {
		t.Errorf("PEM not redacted: %q", out)
	}
	if out := r.String("https://admin:superpass@zot.internal/v2/"); strings.Contains(out, "superpass") {
		t.Errorf("URL userinfo not redacted: %q", out)
	}
	if out := r.String("pat=github_pat_11ABCDEF1234567890"); strings.Contains(out, "11ABCDEF") {
		t.Errorf("GitHub PAT not redacted: %q", out)
	}
	// Forgejo token auth scheme, GitLab/HF/Groq/Slack tokens, short JWT, and private_key/authorization/dsn KV patterns.
	extra := "Authorization: token deadbeef12345678 glpat-abcdefghijklmnop12 hf_AbCdEfGhIjKlMnOpQr gsk_AbCdEfGhIjKlMnOpQr xoxb-12345678-abcd eyJ12345678.abcdefgh.12345678 private_key=raw-pk-val authorization=raw-auth-val dsn=custom-dsn-val"
	extraScrubbed := r.String(extra)
	for _, leaked := range []string{
		"deadbeef12345678",
		"glpat-abcdefghijklmnop12",
		"hf_AbCdEfGhIjKlMnOpQr",
		"gsk_AbCdEfGhIjKlMnOpQr",
		"xoxb-12345678-abcd",
		"eyJ12345678.abcdefgh.12345678",
		"raw-pk-val",
		"raw-auth-val",
		"custom-dsn-val",
	} {
		if strings.Contains(extraScrubbed, leaked) {
			t.Errorf("pattern secret %q leaked in %q", leaked, extraScrubbed)
		}
	}
	// Quoted and JSON-embedded secrets in free-form log strings, plus idempotency.
	quoted := `slog msg="db connect" password="quoted-secret-value" api_key: 'single-quoted-key' body={"client_secret":"embedded-json-secret"}`
	scrubbed := r.String(quoted)
	for _, secret := range []string{"quoted-secret-value", "single-quoted-key", "embedded-json-secret"} {
		if strings.Contains(scrubbed, secret) {
			t.Errorf("quoted/JSON secret %q not redacted in %q", secret, scrubbed)
		}
	}
	if twice := r.String(scrubbed); twice != scrubbed {
		t.Errorf("Redactor.String is not idempotent:\nfirst:  %q\nsecond: %q", scrubbed, twice)
	}

	nested := r.Value(map[string]any{
		"total_tokens":  9001,
		"cost_usd":      1.23,
		"client_secret": "do-not-leak",
		"annotations": map[string]any{
			"kubectl.kubernetes.io/last-applied-configuration": `{"apiVersion":"v1","data":{"password":"embedded-secret-value"}}`,
		},
	}).(map[string]any)
	if nested["total_tokens"] != 9001 {
		t.Errorf("total_tokens should be preserved, got %v", nested["total_tokens"])
	}
	if nested["client_secret"] != redactedValue {
		t.Errorf("client_secret not redacted: %v", nested["client_secret"])
	}
	ann := nested["annotations"].(map[string]any)["kubectl.kubernetes.io/last-applied-configuration"].(string)
	if strings.Contains(ann, "embedded-secret-value") {
		t.Errorf("nested annotation secret not redacted: %s", ann)
	}
}

func TestFactoryState_MutatingVerbsRefusedWithoutDialing(t *testing.T) {
	var hits atomic.Int32
	fakeUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer fakeUpstream.Close()

	auth := newTestAuth()
	srv, err := NewFactoryStateServer(FactoryStateConfig{
		ForgeURL:         fakeUpstream.URL,
		ForgeKind:        "forgejo",
		ForgeDefaultRepo: "ortus/factory",
		Authenticator:    auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}

	// HTTP-level mutating verbs refused fail-closed with 403.
	for _, verb := range []string{http.MethodDelete, http.MethodPut, http.MethodPatch} {
		rec, _ := doMCPRequest(t, srv, verb, "/mcp/ro/factory-state", "p1", "valid-mcp-token", nil)
		if rec.Code != http.StatusForbidden {
			t.Errorf("factory-state HTTP %s status = %d, want 403", verb, rec.Code)
		}
	}

	// Tool-level mutating method arg refused fail-closed with 403.
	rec, _ := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_prs", "arguments": map[string]any{"method": "POST"}},
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("factory-state list_prs method=POST status = %d, want 403", rec.Code)
	}

	// Transport guard refuses POST/PUT/PATCH/DELETE.
	tr := &factoryReadOnlyTransport{base: http.DefaultTransport}
	for _, verb := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		req, _ := http.NewRequestWithContext(context.Background(), verb, fakeUpstream.URL+"/api/v1/repos/a/b/pulls", nil)
		resp, err := tr.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Errorf("factory transport allowed %s, want ErrForbidden", verb)
		}
	}

	if hits.Load() != 0 {
		t.Fatalf("upstream hit %d times on refused calls, want 0", hits.Load())
	}
}

func TestReadOnlyMCP_CrossOriginRedirectAndNotificationForbidden(t *testing.T) {
	var targetHits atomic.Int32
	otherHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer otherHost.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, otherHost.URL+"/api/default/alerts", http.StatusFound)
	}))
	defer redirector.Close()

	auth := newTestAuth()
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             redirector.URL,
		EnforceTenantFilter: true,
		Token:               secret.New("oo-redirect-secret"),
		Authenticator:       auth.authenticator(),
		HTTPClient:          redirector.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer: %v", err)
	}

	// Cross-origin redirect must be rejected with 403 and must never dial otherHost.
	rec, _ := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_alerts", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("cross-origin redirect status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	if targetHits.Load() != 0 {
		t.Fatalf("cross-origin redirect target hit %d times, want 0", targetHits.Load())
	}

	// Default transport (no HTTPClient override) blocks loopback SSRF targets.
	ssrfSrv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             otherHost.URL,
		EnforceTenantFilter: true,
		Authenticator:       auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer SSRF: %v", err)
	}
	_, ssrfRPC := doMCPRequest(t, ssrfSrv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_alerts", "arguments": map[string]any{}},
	})
	if _, _, isErr := decodeToolResult(t, ssrfRPC); !isErr {
		t.Fatal("expected default OpenObserveServer transport to block loopback SSRF")
	}
	if targetHits.Load() != 0 {
		t.Fatalf("SSRF loopback target hit %d times, want 0", targetHits.Load())
	}

	// Notification-style tools/call (no "id") for a forbidden action must still fail closed with 403.
	rec, _ = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"method":  "tools/call",
		"params":  map[string]any{"name": "search_logs", "arguments": map[string]any{"sql": "DELETE FROM default"}},
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("notification forbidden status = %d, want 403", rec.Code)
	}
}
