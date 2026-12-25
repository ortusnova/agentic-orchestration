package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestProxyAuthFailClosedWithoutSecretAndEmptyGroups(t *testing.T) {
	// 1. Validate() fails closed when TrustOperatorProxy or TrustUserProxy lacks secret.
	if err := (AuthConfig{TrustOperatorProxy: true}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject TrustOperatorProxy without OperatorProxySecret")
	}
	if err := (AuthConfig{TrustUserProxy: true}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject TrustUserProxy without OperatorProxySecret")
	}
	if err := (AuthConfig{DefaultTenantID: "bad/../tenant"}).Validate(); err == nil {
		t.Fatal("expected Validate() to reject invalid DefaultTenantID")
	}
	if err := (AuthConfig{TrustOperatorProxy: true, OperatorProxySecret: "shared-secret", DefaultTenantID: "acme"}).Validate(); err != nil {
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
		OperatorProxySecret: "top-secret-proxy-key",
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
		OperatorProxySecret: "top-secret-proxy-key",
	})
	reqUser := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqUser.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqUser.Header.Set(DefaultOperatorUserHeader, "bob")
	reqUser.Header.Set(DefaultOperatorGroupsHeader, "everyone,operators")
	if _, err := emptyGroupsOpOnly.Authenticate(context.Background(), reqUser); err == nil {
		t.Fatal("expected empty OperatorProxyGroups to refuse operator_proxy promotion")
	}

	// With TrustUserProxy=true and empty OperatorProxyGroups, caller stays user_proxy (non-operator).
	emptyGroupsWithUser := NewAuthenticator(AuthConfig{
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"", "   "},
		OperatorProxySecret: "top-secret-proxy-key",
	})
	caller, err := emptyGroupsWithUser.Authenticate(context.Background(), reqUser)
	if err != nil {
		t.Fatalf("expected user_proxy fallback, got err=%v", err)
	}
	if caller.AuthKind != "user_proxy" || caller.IsOperator {
		t.Fatalf("expected non-operator user_proxy, got %+v", caller)
	}
	if caller.ACL.AllowsRow(DefaultTenantID, ScopeOperatorPrivate, "default", "", "", nil) {
		t.Fatal("user_proxy must not have operator-private access")
	}

	// 5. Valid OperatorProxyGroups + valid secret grants operator_proxy (both neutral and legacy headers).
	reqValidNeutral := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqValidNeutral.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqValidNeutral.Header.Set(DefaultOperatorUserHeader, "alice")
	reqValidNeutral.Header.Set(DefaultOperatorGroupsHeader, "eng|operators")
	reqValidNeutral.Header.Set(WorkstreamsHeader, "ws-42")
	callerOp, err := opWithSecret.Authenticate(context.Background(), reqValidNeutral)
	if err != nil || !callerOp.IsOperator || callerOp.AuthKind != "operator_proxy" || callerOp.Subject != "alice" {
		t.Fatalf("expected operator_proxy via neutral headers, got %+v err=%v", callerOp, err)
	}

	reqValidLegacy := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqValidLegacy.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqValidLegacy.Header.Set(LegacyOperatorUserHeader, "carol")
	reqValidLegacy.Header.Set(LegacyOperatorGroupsHeader, "operators")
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
		OperatorProxySecret: "top-secret-proxy-key",
	})
	reqSpoofLegacyGroups := httptest.NewRequest(http.MethodPost, "/mcp/org-context", http.NoBody)
	reqSpoofLegacyGroups.Header.Set(DefaultProxySecretHeader, "top-secret-proxy-key")
	reqSpoofLegacyGroups.Header.Set(DefaultOperatorUserHeader, "bob")
	reqSpoofLegacyGroups.Header.Set(DefaultOperatorGroupsHeader, "")
	reqSpoofLegacyGroups.Header.Set(LegacyOperatorGroupsHeader, "operators")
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
	store, err := NewSQLiteStore(":memory:", 3)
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
		ControlPlaneURL:     introspectSrv.URL,
		ControlPlaneToken:   "cp-secret",
		OperatorTokens:      []string{"op-tok"},
		TrustOperatorProxy:  true,
		TrustUserProxy:      true,
		OperatorProxyGroups: []string{"operators"},
		OperatorProxySecret: "proxy-secret",
		MultiTenant:         true,
		HTTPClient:          introspectSrv.Client(),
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

	// 1. Multi-tenant fail-closed when tenant_id is missing on worker token, operator token, or proxy auth.
	for name, hdrs := range map[string]map[string]string{
		"worker_missing_tenant":   {DefaultIdentityHeader: "w1", "Authorization": "Bearer tok-no-tenant"},
		"operator_missing_tenant": {"Authorization": "Bearer op-tok"},
		"proxy_missing_tenant":    {DefaultProxySecretHeader: "proxy-secret", DefaultOperatorUserHeader: "alice", DefaultOperatorGroupsHeader: "operators"},
	} {
		rec := postRPC(hdrs, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s: status = %d, want 401 (%s)", name, rec.Code, rec.Body.String())
		}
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

	// 5. Tenant A operator sees tenant-a public + operator-private, NEVER tenant-b public or operator-private!
	opAHdrs := map[string]string{
		"Authorization":     "Bearer op-tok",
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
	store, err := NewSQLiteStore(":memory:", 3)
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
		BearerToken: "otlp-forward-token",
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
		ControlPlaneToken: "cp-tok",
		MultiTenant:       true,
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
