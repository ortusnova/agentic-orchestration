package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestProxyAuthFailClosedWithoutSecretAndEmptyGroups(t *testing.T) {
	// 1. Validate() fails closed when TrustOperatorProxy or TrustUserProxy lacks secret.
	if err := (AuthConfig{TrustOperatorProxy: true}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject TrustOperatorProxy without OperatorProxySecret")
	}
	if err := (AuthConfig{TrustUserProxy: true}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject TrustUserProxy without OperatorProxySecret")
	}
	if err := (AuthConfig{OperatorTokens: []secret.Secret{secret.New("unbound-bare-token")}}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject unbound operator token without tenant binding")
	}
	if err := (AuthConfig{OperatorTokens: []secret.Secret{secret.New("bad/../tenant:tok")}}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject operator token with invalid tenant_id")
	}
	if err := (AuthConfig{OperatorTokenTenants: map[secret.Secret]string{secret.New("tok"): "../bad"}}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject OperatorTokenTenants with invalid tenant_id")
	}
	if err := (AuthConfig{TrustOperatorProxy: true, OperatorProxySecret: secret.New("shared-secret"), OperatorTokens: []secret.Secret{secret.New("acme:op-tok")}}).Validate(); err != nil {
		t.Fatalf("unexpected Validate() error: %v", err)
	}

	// 2. Runtime Authenticate() ALSO fails closed when constructed without Validate().
	unverifiedOp := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"operators"},
	})
	req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	req.Header.Set(DefaultOperatorUserHeader, "alice")
	req.Header.Set(DefaultOperatorGroupsHeader, "operators")
	req.Header.Set(LegacyOperatorUserHeader, "alice")
	req.Header.Set(LegacyOperatorGroupsHeader, "operators")
	if _, err := unverifiedOp.Authenticate(context.Background(), req); err == nil {
		t.Fatal("Authenticate() must fail closed when OperatorProxySecret is empty")
	}

	// 3. Wrong or missing proxy secret returns 401.
	opWithSecret := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		OperatorProxyGroups: []string{"operators"},
		OperatorProxySecret: secret.New("top-secret-proxy-key"),
	})
	reqWrong := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqWrong.Header.Set(DefaultProxySecretHeader, "wrong-secret")
	reqWrong.Header.Set(DefaultOperatorUserHeader, "alice")
	reqWrong.Header.Set(DefaultOperatorGroupsHeader, "operators")
	if _, err := opWithSecret.Authenticate(context.Background(), reqWrong); err == nil {
		t.Fatal("expected wrong proxy secret rejected")
	}

	// 4. Empty OperatorProxyGroups NEVER promotes arbitrary users to operator_proxy.
	emptyGroupsOpOnly := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		TrustUserProxy:      false,
		OperatorProxyGroups: nil,
		OperatorProxySecret: secret.New("top-secret-proxy-key"),
	})
	reqUser := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqUser.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqUser.Header.Set(DefaultOperatorUserHeader, "bob")
	reqUser.Header.Set(DefaultOperatorGroupsHeader, "everyone,operators")
	reqUser.Header.Set(DefaultTenantHeader, "tenant-a")
	if _, err := emptyGroupsOpOnly.Authenticate(context.Background(), reqUser); err == nil {
		t.Fatal("expected empty OperatorProxyGroups to refuse operator_proxy promotion")
	}

	// With TrustUserProxy=true and empty OperatorProxyGroups, caller stays user_proxy (non-operator).
	emptyGroupsWithUser := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"", "   "},
		OperatorProxySecret: secret.New("top-secret-proxy-key"),
	})
	caller, err := emptyGroupsWithUser.Authenticate(context.Background(), reqUser)
	if err != nil {
		t.Fatalf("expected user_proxy fallback, got err=%v", err)
	}
	if caller.AuthKind != "user_proxy" || caller.IsOperator {
		t.Fatalf("expected non-operator user_proxy, got %+v", caller)
	}
	if caller.ACL.AllowsRow("tenant-a", ScopeOperatorPrivate, "default", "", "", nil) {
		t.Fatal("user_proxy must not have operator-private access")
	}

	// 5. Valid OperatorProxyGroups + valid secret grants operator_proxy (both neutral and legacy headers).
	reqValidNeutral := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqValidNeutral.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqValidNeutral.Header.Set(DefaultOperatorUserHeader, "alice")
	reqValidNeutral.Header.Set(DefaultOperatorGroupsHeader, "eng|operators")
	reqValidNeutral.Header.Set(DefaultTenantHeader, "tenant-a")
	reqValidNeutral.Header.Set(WorkstreamsHeader, "ws-42")
	callerOp, err := opWithSecret.Authenticate(context.Background(), reqValidNeutral)
	if err != nil || !callerOp.IsOperator || callerOp.AuthKind != "operator_proxy" || callerOp.Subject != "alice" {
		t.Fatalf("expected operator_proxy via neutral headers, got %+v err=%v", callerOp, err)
	}

	reqValidLegacy := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqValidLegacy.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqValidLegacy.Header.Set(LegacyOperatorUserHeader, "carol")
	reqValidLegacy.Header.Set(LegacyOperatorGroupsHeader, "operators")
	reqValidLegacy.Header.Set(DefaultTenantHeader, "tenant-a")
	callerLegacy, err := opWithSecret.Authenticate(context.Background(), reqValidLegacy)
	if err != nil || !callerLegacy.IsOperator || callerLegacy.Subject != "carol" {
		t.Fatalf("expected operator_proxy via legacy fallback headers, got %+v err=%v", callerLegacy, err)
	}

	// 6. Proxy header-confusion defense: X-Forwarded-User + empty X-Forwarded-Groups +
	// spoofed X-authentik-groups: operators MUST NOT escalate to operator_proxy.
	bothProxyModes := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"operators"},
		OperatorProxySecret: secret.New("top-secret-proxy-key"),
	})
	reqSpoofLegacyGroups := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqSpoofLegacyGroups.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqSpoofLegacyGroups.Header.Set(DefaultOperatorUserHeader, "bob")
	reqSpoofLegacyGroups.Header.Set(DefaultOperatorGroupsHeader, "")
	reqSpoofLegacyGroups.Header.Set(LegacyOperatorGroupsHeader, "operators")
	reqSpoofLegacyGroups.Header.Set(DefaultTenantHeader, "tenant-a")
	spoofedCaller, err := bothProxyModes.Authenticate(context.Background(), reqSpoofLegacyGroups)
	if err != nil {
		t.Fatalf("expected user_proxy fallback for bob, got err=%v", err)
	}
	if spoofedCaller.AuthKind != "user_proxy" || spoofedCaller.IsOperator || len(spoofedCaller.ACL.Groups) != 0 {
		t.Fatalf("header-confusion escalation! expected non-operator user_proxy with no groups, got %+v", spoofedCaller)
	}
	if _, err := opWithSecret.Authenticate(context.Background(), reqSpoofLegacyGroups); err == nil {
		t.Fatal("expected 403 when TrustUserProxy=false and only spoofed legacy groups header is present")
	}

	// Reverse direction: X-authentik-username + empty X-authentik-groups + spoofed X-Forwarded-Groups
	// MUST NOT escalate to operator_proxy either.
	reqSpoofNeutralGroups := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqSpoofNeutralGroups.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqSpoofNeutralGroups.Header.Set(LegacyOperatorUserHeader, "bob")
	reqSpoofNeutralGroups.Header.Set(LegacyOperatorGroupsHeader, "")
	reqSpoofNeutralGroups.Header.Set(DefaultOperatorGroupsHeader, "operators")
	reqSpoofNeutralGroups.Header.Set(DefaultTenantHeader, "tenant-a")
	spoofedReverse, err := bothProxyModes.Authenticate(context.Background(), reqSpoofNeutralGroups)
	if err != nil {
		t.Fatalf("expected user_proxy fallback for legacy bob, got err=%v", err)
	}
	if spoofedReverse.AuthKind != "user_proxy" || spoofedReverse.IsOperator || len(spoofedReverse.ACL.Groups) != 0 {
		t.Fatalf("reverse header-confusion escalation! expected user_proxy with no groups, got %+v", spoofedReverse)
	}
}

func TestMultiTenantAuthAndCrossTenantMCPIsolation(t *testing.T) {
	ctx := context.Background()
	store, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	_, _ = store.Migrate(ctx)

	// Seed identical public + operator-private docs in tenant-a and tenant-b.
	for _, tid := range []string{"tenant-a", "tenant-b"} {
		if err := store.UpsertSource(ctx, ContextSource{
			TenantID: tid, ID: "pub", Name: "Public " + tid, SourceType: "git", ACLScope: ScopePublic, Namespace: "default",
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.UpsertSource(ctx, ContextSource{
			TenantID: tid, ID: "priv", Name: "Private " + tid, SourceType: "git", ACLScope: ScopeOperatorPrivate, Namespace: "default",
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.UpsertDocumentWithChunks(ctx, ContextDocument{
			TenantID: tid, ID: "pub:guide.md", SourceID: "pub", ExternalID: "guide.md", Title: "Public Guide " + tid, ACLScope: ScopePublic, Namespace: "default",
		}, []ContextChunk{{
			ID: "pub:guide.md::chunk-0", ChunkIndex: 0, Content: "Shared phrase alpha deployment guide exclusive to " + tid, Embedding: []float64{1, 0, 0},
		}}); err != nil {
			t.Fatal(err)
		}
		if err := store.UpsertDocumentWithChunks(ctx, ContextDocument{
			TenantID: tid, ID: "priv:secret.md", SourceID: "priv", ExternalID: "secret.md", Title: "Private Runbook " + tid, ACLScope: ScopeOperatorPrivate, Namespace: "default",
		}, []ContextChunk{{
			ID: "priv:secret.md::chunk-0", ChunkIndex: 0, Content: "Shared phrase alpha private runbook exclusive to " + tid, Embedding: []float64{0.9, 0.1, 0},
		}}); err != nil {
			t.Fatal(err)
		}
	}

	introspectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tokens/introspect" || r.Header.Get("Authorization") != "Bearer cp-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body["token"] {
		case "tok-tenant-a":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tenant_id":     "tenant-a",
				"flow":          "mcp",
				"workstream_id": "ws-a",
				"job":           "job-a",
				"allowed_mcp":   []string{"org-context"},
			})
		case "tok-tenant-b":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tenant_id":     "tenant-b",
				"flow":          "mcp",
				"workstream_id": "ws-b",
				"job":           "job-b",
				"allowed_mcp":   []string{"org-context"},
			})
		case "tok-no-tenant":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"flow":        "mcp",
				"allowed_mcp": []string{"org-context"},
			})
		case "tok-bad-flow":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tenant_id": "tenant-a",
				"flow":      "forbidden-flow",
			})
		case "tok-bad-mcp":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tenant_id":   "tenant-a",
				"flow":        "mcp",
				"allowed_mcp": []string{"other-mcp"},
			})
		case "tok-bad-json":
			_, _ = w.Write([]byte("{not-json"))
		case "tok-500":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer introspectSrv.Close()

	auth := NewAuthenticator(AuthConfig{
		ControlPlaneURL:      introspectSrv.URL,
		ControlPlaneToken:    secret.New("cp-secret"),
		OperatorTokens:       []secret.Secret{secret.New("tenant-a:op-tok-a")},
		OperatorTokenTenants: map[secret.Secret]string{secret.New("op-tok-b"): "tenant-b"},
		TrustOperatorProxy:   true,
		TrustUserProxy:       true,
		OperatorProxyGroups:  []string{"operators"},
		OperatorProxySecret:  secret.New("proxy-secret"),
		HTTPClient:           introspectSrv.Client(),
	})
	srv := NewMCPServer(ServerConfig{
		Store:         store,
		Embedder:      &fakeEmbedder{dim: 3},
		Authenticator: auth,
	})
	h := srv.Handler()

	postRPC := func(headers map[string]string, payload map[string]any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", bytes.NewReader(b))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Always-multi-tenant fail-closed when tenant_id is missing on worker token or proxy auth,
	// and unbound operator tokens constructed without Validate() also fail closed.
	for name, hdrs := range map[string]map[string]string{
		"worker_missing_tenant": {DefaultIdentityHeader: "w1", "Authorization": "Bearer tok-no-tenant"},
		"proxy_missing_tenant":  {DefaultProxySecretHeader: "proxy-secret", DefaultOperatorUserHeader: "alice", DefaultOperatorGroupsHeader: "operators"},
	} {
		rec := postRPC(hdrs, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s: status = %d, want 401 (%s)", name, rec.Code, rec.Body.String())
		}
	}
	unboundAuth := NewAuthenticator(AuthConfig{OperatorTokens: []secret.Secret{secret.New("bare-unbound-op-tok")}})
	unboundReq := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	unboundReq.Header.Set("Authorization", "Bearer bare-unbound-op-tok")
	unboundReq.Header.Set(DefaultTenantHeader, "tenant-a")
	if _, err := unboundAuth.Authenticate(context.Background(), unboundReq); err == nil {
		t.Fatal("unbound operator token must fail closed in Authenticate()")
	}

	// 2. Worker token cannot override tenant via X-Tenant-ID header.
	mismatchRec := postRPC(map[string]string{
		DefaultIdentityHeader: "w1",
		"Authorization":       "Bearer tok-tenant-a",
		DefaultTenantHeader:   "tenant-b",
	}, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
	if mismatchRec.Code != http.StatusForbidden {
		t.Fatalf("mismatched X-Tenant-ID status = %d, want 403", mismatchRec.Code)
	}

	// 3. Introspection error branches: unknown token (401), disallowed flow (403), disallowed mcp (403), bad JSON (503), HTTP 500 (503).
	for _, tc := range []struct {
		tok  string
		want int
	}{
		{"unknown-tok", http.StatusUnauthorized},
		{"tok-bad-flow", http.StatusForbidden},
		{"tok-bad-mcp", http.StatusForbidden},
		{"tok-bad-json", http.StatusServiceUnavailable},
		{"tok-500", http.StatusServiceUnavailable},
	} {
		rec := postRPC(map[string]string{
			DefaultIdentityHeader: "w1",
			"Authorization":       "Bearer " + tc.tok,
		}, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if rec.Code != tc.want {
			t.Fatalf("token %s: status = %d, want %d (%s)", tc.tok, rec.Code, tc.want, rec.Body.String())
		}
	}

	// 4. Tenant A worker sees ONLY tenant-a public doc; Tenant B worker sees ONLY tenant-b public doc.
	for _, tc := range []struct {
		tok    string
		want   string
		forbid string
	}{
		{"tok-tenant-a", "tenant-a", "tenant-b"},
		{"tok-tenant-b", "tenant-b", "tenant-a"},
	} {
		hdrs := map[string]string{
			DefaultIdentityHeader: "w1",
			"Authorization":       "Bearer " + tc.tok,
		}
		searchRec := postRPC(hdrs, map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "Shared phrase alpha"}},
		})
		if searchRec.Code != http.StatusOK {
			t.Fatalf("search(%s) = %d %s", tc.want, searchRec.Code, searchRec.Body.String())
		}
		body := searchRec.Body.String()
		if !strings.Contains(body, tc.want) || strings.Contains(body, tc.forbid) || strings.Contains(body, "private runbook") {
			t.Fatalf("search(%s) cross-tenant or scope leak: %s", tc.want, body)
		}

		// Caller-supplied tenant_id tool argument is rejected with 403.
		spoofRec := postRPC(hdrs, map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "alpha", "tenant_id": tc.forbid}},
		})
		if spoofRec.Code != http.StatusForbidden {
			t.Fatalf("tenant_id spoof returned %d, want 403", spoofRec.Code)
		}
	}

	// 5. Tenant A's pinned operator token sees tenant-a public + operator-private,
	// NEVER tenant-b, and CANNOT read tenant-b by spoofing X-Tenant-ID!
	opAHdrs := map[string]string{
		"Authorization":     "Bearer op-tok-a",
		DefaultTenantHeader: "tenant-a",
	}
	opSearch := postRPC(opAHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "Shared phrase alpha"}},
	})
	body := opSearch.Body.String()
	if opSearch.Code != http.StatusOK || !strings.Contains(body, "Private Runbook tenant-a") || !strings.Contains(body, "Public Guide tenant-a") || strings.Contains(body, "tenant-b") {
		t.Fatalf("operator tenant-a isolation failed: %d %s", opSearch.Code, body)
	}
	// Regression: Tenant A's operator token spoofing X-Tenant-ID: tenant-b MUST fail closed 403!
	opASpoofB := postRPC(map[string]string{
		"Authorization":     "Bearer op-tok-a",
		DefaultTenantHeader: "tenant-b",
	}, map[string]any{
		"jsonrpc": "2.0", "id": 41, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "Shared phrase alpha"}},
	})
	if opASpoofB.Code != http.StatusForbidden {
		t.Fatalf("tenant-a operator token spoofing X-Tenant-ID=tenant-b returned %d %s, want 403", opASpoofB.Code, opASpoofB.Body.String())
	}
	// Tenant B's OperatorTokenTenants-pinned token sees ONLY tenant-b (even without X-Tenant-ID) and cannot spoof tenant-a.
	opBSearch := postRPC(map[string]string{
		"Authorization": "Bearer op-tok-b",
	}, map[string]any{
		"jsonrpc": "2.0", "id": 42, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "Shared phrase alpha"}},
	})
	if opBSearch.Code != http.StatusOK || !strings.Contains(opBSearch.Body.String(), "Private Runbook tenant-b") || strings.Contains(opBSearch.Body.String(), "tenant-a") {
		t.Fatalf("operator tenant-b isolation failed: %d %s", opBSearch.Code, opBSearch.Body.String())
	}
	opBSpoofA := postRPC(map[string]string{
		"Authorization":     "Bearer op-tok-b",
		DefaultTenantHeader: "tenant-a",
	}, map[string]any{"jsonrpc": "2.0", "id": 43, "method": "ping"})
	if opBSpoofA.Code != http.StatusForbidden {
		t.Fatalf("tenant-b operator token spoofing X-Tenant-ID=tenant-a returned %d %s, want 403", opBSpoofA.Code, opBSpoofA.Body.String())
	}

	// Tenant B verified proxy user sees ONLY tenant-b public doc, NEVER tenant-a.
	proxyBHdrs := map[string]string{
		DefaultProxySecretHeader:    "proxy-secret",
		DefaultOperatorUserHeader:   "dave",
		DefaultOperatorGroupsHeader: "users",
		DefaultTenantHeader:         "tenant-b",
	}
	listB := postRPC(proxyBHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "list_context_sources", "arguments": map[string]any{}},
	})
	if listB.Code != http.StatusOK || !strings.Contains(listB.Body.String(), "Public tenant-b") || strings.Contains(listB.Body.String(), "tenant-a") || strings.Contains(listB.Body.String(), "Private") {
		t.Fatalf("proxy user tenant-b list_sources failed: %d %s", listB.Code, listB.Body.String())
	}
}

func TestW3CTraceparentPropagationAndOTLPExport(t *testing.T) {
	// Unit tests for W3C traceparent parsing.
	if _, ok := ParseTraceparent("invalid"); ok {
		t.Fatal("expected invalid traceparent rejected")
	}
	if _, ok := ParseTraceparent("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"); ok {
		t.Fatal("expected version ff rejected")
	}
	if _, ok := ParseTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01"); ok {
		t.Fatal("expected all-zero trace_id rejected")
	}
	if _, ok := ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"); ok {
		t.Fatal("expected all-zero span_id rejected")
	}
	inboundTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	inboundSpanID := "00f067aa0ba902b7"
	inboundTP := "00-" + inboundTraceID + "-" + inboundSpanID + "-01"
	tc, ok := ParseTraceparent(inboundTP)
	if !ok || tc.String() != inboundTP {
		t.Fatalf("ParseTraceparent(%q) = %+v, %v", inboundTP, tc, ok)
	}

	var (
		mu             sync.Mutex
		introspectTP   string
		embedTP        string
		otlpAuthHeader string
		otlpPayloads   []string
	)

	// Mock OTLP collector receiving spans forwarded with Bearer token.
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var raw bytes.Buffer
		_, _ = raw.ReadFrom(r.Body)
		mu.Lock()
		otlpAuthHeader = r.Header.Get("Authorization")
		otlpPayloads = append(otlpPayloads, raw.String())
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	// Mock ao-control token introspection verifying traceparent propagation.
	introspectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		introspectTP = r.Header.Get(TraceparentHeader)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant_id":     "acme-corp",
			"flow":          "mcp",
			"workstream_id": "ws-telemetry",
			"job":           "job-99",
			"allowed_mcp":   []string{"org-context"},
		})
	}))
	defer introspectSrv.Close()

	// Mock ao-control egress embeddings verifying child traceparent propagation.
	embedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		embedTP = r.Header.Get(TraceparentHeader)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float64{1, 0, 0}}},
		})
	}))
	defer embedSrv.Close()

	ctx := context.Background()
	store, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	_, _ = store.Migrate(ctx)
	_ = store.UpsertSource(ctx, ContextSource{TenantID: "acme-corp", ID: "docs", Name: "Acme Docs", SourceType: "git", ACLScope: ScopePublic, Namespace: "default"})
	_ = store.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: "acme-corp", ID: "docs:readme.md", SourceID: "docs", ExternalID: "readme.md", Title: "Acme", ACLScope: ScopePublic, Namespace: "default",
	}, []ContextChunk{{
		ID: "docs:readme.md::chunk-0", ChunkIndex: 0, Content: "telemetry correlated guide", Embedding: []float64{1, 0, 0},
	}})

	tracer := NewTracer(TelemetryConfig{
		Endpoint:    otlpSrv.URL,
		BearerToken: secret.New("otlp-forward-token"),
		DeployEnv:   "staging",
		HTTPClient:  otlpSrv.Client(),
	})
	embedClient, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL:  embedSrv.URL,
		ModelAlias: "bge-m3",
		Dimensions: 3,
		HTTPClient: embedSrv.Client(),
		Tracer:     tracer,
	})
	if err != nil {
		t.Fatal(err)
	}
	auth := NewAuthenticator(AuthConfig{
		ControlPlaneURL:   introspectSrv.URL,
		ControlPlaneToken: secret.New("cp-tok"),
		HTTPClient:        introspectSrv.Client(),
	})
	srv := NewMCPServer(ServerConfig{
		Store:         store,
		Embedder:      embedClient,
		Authenticator: auth,
		Tracer:        tracer,
	})

	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"telemetry correlated"}}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", strings.NewReader(body))
	req.Header.Set(DefaultIdentityHeader, "worker-9")
	req.Header.Set("Authorization", "Bearer worker-tok")
	req.Header.Set(TraceparentHeader, inboundTP)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("search_org_context failed: %d %s", rec.Code, rec.Body.String())
	}

	// Flush all queued spans deterministically.
	tracer.Close()

	mu.Lock()
	defer mu.Unlock()

	if introspectTP != inboundTP {
		t.Fatalf("introspect traceparent = %q, want %q", introspectTP, inboundTP)
	}
	parsedEmbedTP, ok := ParseTraceparent(embedTP)
	if !ok || parsedEmbedTP.TraceID != inboundTraceID || parsedEmbedTP.SpanID == inboundSpanID {
		t.Fatalf("embeddings traceparent %q did not propagate same traceID with new child spanID", embedTP)
	}
	if otlpAuthHeader != "Bearer otlp-forward-token" {
		t.Fatalf("OTLP Authorization header = %q, want Bearer otlp-forward-token", otlpAuthHeader)
	}
	joined := strings.Join(otlpPayloads, "\n")
	for _, want := range []string{
		`"service.name"`,
		`"org-context"`,
		`"deploy.env"`,
		`"staging"`,
		`"tenant.id"`,
		`"acme-corp"`,
		`"workstream.id"`,
		`"ws-telemetry"`,
		`"job.id"`,
		`"job-99"`,
		`"search_context"`,
		`"embeddings.request"`,
		inboundTraceID,
		inboundSpanID,
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("OTLP trace payload missing %s:\n%s", want, joined)
		}
	}
}

type failingSearchStore struct {
	ContextStore
	err error
}

func (f *failingSearchStore) FTSSearch(context.Context, string, CallerACL, []string, int) ([]ScoredChunk, error) {
	return nil, f.err
}

type correlationCapturingEmbedder struct {
	mu      sync.Mutex
	tenants []string
}

func (c *correlationCapturingEmbedder) ModelAlias() string { return "bge-m3" }
func (c *correlationCapturingEmbedder) ExpectedDim() int   { return 3 }
func (c *correlationCapturingEmbedder) Embed(ctx context.Context, texts []string) ([][]float64, error) {
	corr := CorrelationFromContext(ctx)
	c.mu.Lock()
	c.tenants = append(c.tenants, corr.TenantID)
	c.mu.Unlock()
	out := make([][]float64, len(texts))
	for i := range texts {
		out[i] = []float64{1, 0, 0}
	}
	return out, nil
}

func TestTelemetrySecurityScrubbingBoundedShutdownAndIndexerCorrelation(t *testing.T) {
	// 1. TelemetryConfig.Validate and NewTracer reject embedded userinfo and invalid schemes.
	for _, bad := range []string{
		"https://user:secret-pass@otlp.example:4318",
		"ftp://otlp.example:4318",
		"not-a-url",
	} {
		cfg := TelemetryConfig{Endpoint: bad}
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected TelemetryConfig.Validate(%q) to fail", bad)
		}
		if tr := NewTracer(cfg); tr != nil {
			tr.Close()
			t.Fatalf("expected NewTracer(%q) to return nil", bad)
		}
	}

	// 2. MCP dispatchTool scrubs secrets from error messages before recording OTLP span status.
	var (
		mu       sync.Mutex
		payloads []string
	)
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		mu.Lock()
		payloads = append(payloads, buf.String())
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	baseStore, _ := NewSQLiteStore(context.Background(), ":memory:", 3)
	defer func() { _ = baseStore.Close() }()
	_, _ = baseStore.Migrate(context.Background())

	secretLiteral := "ultra-secret-db-token-999"
	red := NewSecretRedactor(secretLiteral)
	tr := NewTracer(TelemetryConfig{
		Endpoint:   otlpSrv.URL,
		DeployEnv:  "test",
		Redactor:   red,
		HTTPClient: otlpSrv.Client(),
	})
	auth := NewAuthenticator(AuthConfig{OperatorTokens: []secret.Secret{secret.New("tenant-a:op-tok")}})
	srv := NewMCPServer(ServerConfig{
		Store: &failingSearchStore{
			ContextStore: baseStore,
			err:          errors.New("db failed with secret=" + secretLiteral + " dsn=postgres://u:pw1234@db:5432/ctx"),
		},
		Authenticator: auth,
		Redactor:      red,
		Tracer:        tr,
	})
	req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search_org_context","arguments":{"query":"hello"}}}`))
	req.Header.Set("Authorization", "Bearer op-tok")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	tr.Close()

	mu.Lock()
	joined := strings.Join(payloads, "\n")
	mu.Unlock()
	if strings.Contains(joined, secretLiteral) || strings.Contains(joined, "pw1234") {
		t.Fatalf("OTLP span status leaked secret: %s", joined)
	}
	if !strings.Contains(joined, RedactedPlaceholder) {
		t.Fatalf("expected [REDACTED] in OTLP error span: %s", joined)
	}

	// 3. Tracer.Close() bounds total drain time against a hung collector (not 256 * 5s).
	unblock := make(chan struct{})
	hungSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	defer hungSrv.Close()
	defer close(unblock)

	var logBuf bytes.Buffer
	hungLogger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	hungTracer := NewTracer(TelemetryConfig{
		Endpoint:     hungSrv.URL,
		BearerToken:  secret.New("hung-secret-bearer-token"),
		CloseTimeout: 120 * time.Millisecond,
		Logger:       hungLogger,
		HTTPClient:   &http.Client{Timeout: 10 * time.Second},
	})
	for range 8 {
		_, sp := hungTracer.StartSpan(context.Background(), "search_context", SpanKindServer, nil)
		sp.End()
	}
	start := time.Now()
	hungTracer.Close()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Tracer.Close() took %v on hung collector, want bounded shutdown (~120ms)", elapsed)
	}
	if strings.Contains(logBuf.String(), "hung-secret-bearer-token") {
		t.Fatalf("tracer warning logs leaked bearer token: %s", logBuf.String())
	}

	// 4. GitContextIndexer and WebDAVSpaceIndexer propagate tenant correlation to Embedder.
	tmp := t.TempDir()
	origin := filepath.Join(tmp, "origin")
	if err := os.MkdirAll(origin, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-b", "main"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = origin
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(origin, "README.md"), []byte("# Correlated\nhello\n"), 0o644)
	for _, args := range [][]string{{"add", "."}, {"commit", "-m", "init"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = origin
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=T", "GIT_AUTHOR_EMAIL=t@e.com", "GIT_COMMITTER_NAME=T", "GIT_COMMITTER_EMAIL=t@e.com")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}

	capEmb := &correlationCapturingEmbedder{}
	gitIdx := NewGitContextIndexer(baseStore, capEmb, filepath.Join(tmp, "work"), nil, nil, nil)
	if _, err := gitIdx.IndexSource(context.Background(), GitSourceConfig{
		TenantID: "tenant-git", ID: "repo", RepoURL: origin, Branch: "main", ACLScope: ScopePublic,
	}); err != nil {
		t.Fatalf("Git IndexSource: %v", err)
	}

	davSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "PROPFIND":
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = w.Write([]byte(`<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">
				<d:response><d:href>/dav/sp/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat></d:response>
				<d:response><d:href>/dav/sp/note.md</d:href><d:propstat><d:prop><d:getetag>"v1"</d:getetag><d:getcontentlength>18</d:getcontentlength></d:prop></d:propstat></d:response>
			</d:multistatus>`))
		case http.MethodGet:
			_, _ = w.Write([]byte("# Note\nhello dav\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer davSrv.Close()
	davIdx := NewWebDAVSpaceIndexer(baseStore, capEmb, nil, nil, davSrv.Client(), nil)
	if _, err := davIdx.IndexSpace(context.Background(), WebDAVSpaceConfig{
		TenantID: "tenant-dav", SpaceID: "sp", WebDAVURL: davSrv.URL + "/dav/sp", OwnerPrincipal: "alice",
	}); err != nil {
		t.Fatalf("WebDAV IndexSpace: %v", err)
	}

	capEmb.mu.Lock()
	gotTenants := append([]string(nil), capEmb.tenants...)
	capEmb.mu.Unlock()
	if len(gotTenants) != 2 || gotTenants[0] != "tenant-git" || gotTenants[1] != "tenant-dav" {
		t.Fatalf("expected embedder correlation tenants [tenant-git tenant-dav], got %v", gotTenants)
	}
}

func TestDuplicateTenantHeadersRejectedAcrossAllAuthPaths(t *testing.T) {
	introspectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant_id": "tenant-a", "flow": "mcp", "job": "JOB-1", "allowed_mcp": []string{"org-context"},
		})
	}))
	defer introspectSrv.Close()

	auth := NewAuthenticator(AuthConfig{
		ControlPlaneURL:     introspectSrv.URL,
		ControlPlaneToken:   secret.New("ctrl-tok"),
		OperatorTokens:      []secret.Secret{secret.New("tenant-a:op-tok-a")},
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"operators"},
		OperatorProxySecret: secret.New("proxy-secret"),
		HTTPClient:          introspectSrv.Client(),
	})

	cases := []struct {
		name    string
		setup   func(*http.Request)
		tenants []string
	}{
		{
			name: "worker_empty_then_spoofed",
			setup: func(r *http.Request) {
				r.Header.Set(DefaultIdentityHeader, "w1")
				r.Header.Set("Authorization", "Bearer worker-tok-a")
			},
			tenants: []string{"", "tenant-b"},
		},
		{
			name: "worker_valid_then_spoofed",
			setup: func(r *http.Request) {
				r.Header.Set(DefaultIdentityHeader, "w1")
				r.Header.Set("Authorization", "Bearer worker-tok-a")
			},
			tenants: []string{"tenant-a", "tenant-b"},
		},
		{
			name: "operator_empty_then_spoofed",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer op-tok-a")
			},
			tenants: []string{"", "tenant-b"},
		},
		{
			name: "operator_valid_then_spoofed",
			setup: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer op-tok-a")
			},
			tenants: []string{"tenant-a", "tenant-b"},
		},
		{
			name: "operator_proxy_duplicate",
			setup: func(r *http.Request) {
				r.Header.Set(DefaultProxySecretHeader, "proxy-secret")
				r.Header.Set(DefaultOperatorUserHeader, "alice")
				r.Header.Set(DefaultOperatorGroupsHeader, "operators")
			},
			tenants: []string{"tenant-a", "tenant-b"},
		},
		{
			name: "user_proxy_empty_then_valid",
			setup: func(r *http.Request) {
				r.Header.Set(DefaultProxySecretHeader, "proxy-secret")
				r.Header.Set(DefaultOperatorUserHeader, "dave")
				r.Header.Set(DefaultOperatorGroupsHeader, "users")
			},
			tenants: []string{"", "tenant-a"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
			tc.setup(req)
			for _, tid := range tc.tenants {
				req.Header.Add(DefaultTenantHeader, tid)
			}
			_, err := auth.Authenticate(context.Background(), req)
			var authErr *AuthError
			if !errors.As(err, &authErr) || authErr.HTTPStatus != http.StatusForbidden {
				t.Fatalf("Authenticate(%s) err = %v, want 403 AuthError", tc.name, err)
			}
		})
	}
}

func TestOperatorTokenDuplicateBindingsAndSecretSafeValidation(t *testing.T) {
	// 1. Conflicting/duplicate token digest within OperatorTokens must fail closed.
	dupSliceCfg := AuthConfig{
		OperatorTokens: []secret.Secret{secret.New("tenant-a:shared-secret-tok"), secret.New("tenant-b:shared-secret-tok")},
	}
	if err := dupSliceCfg.Validate(); err == nil {
		t.Fatal("expected duplicate token in OperatorTokens to fail Validate()")
	}
	dupSliceAuth := NewAuthenticator(dupSliceCfg)
	req := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	req.Header.Set("Authorization", "Bearer shared-secret-tok")
	if _, err := dupSliceAuth.Authenticate(context.Background(), req); err == nil {
		t.Fatal("expected duplicate OperatorTokens config to fail closed in Authenticate()")
	}

	// 2. Conflicting/duplicate token digest across OperatorTokens and OperatorTokenTenants must fail closed.
	dupCrossCfg := AuthConfig{
		OperatorTokens:       []secret.Secret{secret.New("tenant-a:cross-secret-tok")},
		OperatorTokenTenants: map[secret.Secret]string{secret.New("cross-secret-tok"): "tenant-b"},
	}
	if err := dupCrossCfg.Validate(); err == nil {
		t.Fatal("expected duplicate token across OperatorTokens and OperatorTokenTenants to fail Validate()")
	}
	dupCrossAuth := NewAuthenticator(dupCrossCfg)
	req2 := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	req2.Header.Set("Authorization", "Bearer cross-secret-tok")
	if _, err := dupCrossAuth.Authenticate(context.Background(), req2); err == nil {
		t.Fatal("expected cross-source duplicate operator token config to fail closed in Authenticate()")
	}

	// 3. Invalid tenant prefix on a bare colon-containing secret must NEVER echo the prefix in errors.
	const sensitivePrefix = "sk/secret-prefix-do-not-echo"
	badPrefixCfg := AuthConfig{
		OperatorTokens: []secret.Secret{secret.New(sensitivePrefix + ":super-secret-suffix")},
	}
	err := badPrefixCfg.Validate()
	if err == nil {
		t.Fatal("expected invalid tenant prefix to fail Validate()")
	}
	if strings.Contains(err.Error(), sensitivePrefix) || strings.Contains(err.Error(), "super-secret-suffix") {
		t.Fatalf("Validate() error leaked raw token material: %q", err.Error())
	}

	// 4. Valid colon-containing tokens work cleanly via both <tenant>:<token:with:colon> and OperatorTokenTenants.
	colonCfg := AuthConfig{
		OperatorTokens: []secret.Secret{secret.New("tenant-a:tok:with:colon:a")},
		OperatorTokenTenants: map[secret.Secret]string{
			secret.New("tok:with:colon:b"): "tenant-b",
		},
	}
	if err := colonCfg.Validate(); err != nil {
		t.Fatalf("valid colon-containing tokens failed Validate(): %v", err)
	}
	colonAuth := NewAuthenticator(colonCfg)
	for _, tc := range []struct {
		tok        string
		wantTenant string
	}{
		{"tok:with:colon:a", "tenant-a"},
		{"tok:with:colon:b", "tenant-b"},
	} {
		r := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
		r.Header.Set("Authorization", "Bearer "+tc.tok)
		caller, aerr := colonAuth.Authenticate(context.Background(), r)
		if aerr != nil || caller.TenantID != tc.wantTenant {
			t.Fatalf("Authenticate(%q) = (%+v, %v), want TenantID=%s", tc.tok, caller, aerr, tc.wantTenant)
		}
	}
}
