package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestMCPServerAuthToolsAndSecurityBoundaries(t *testing.T) {
	ctx := context.Background()
	store, err := NewSQLiteStore(ctx, ":memory:", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	_, _ = store.Migrate(ctx)

	const testTenant = "tenant-demo"
	_ = store.UpsertSource(ctx, ContextSource{TenantID: testTenant, ID: "demo", Name: "Demo", SourceType: "git", ACLScope: "public", Namespace: "default"})
	_ = store.UpsertDocumentWithChunks(ctx, ContextDocument{
		TenantID: testTenant, ID: "demo:README.md", SourceID: "demo", ExternalID: "README.md", Title: "Demo README", ACLScope: "public", Namespace: "default",
	}, []ContextChunk{{
		ID: "demo:README.md::chunk-0", ChunkIndex: 0, Content: "Sample application README for org-context testing", Embedding: []float64{1, 0, 0},
	}})

	introspectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tokens/introspect" || r.Header.Get("Authorization") != "Bearer ctrl-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["token"] != "worker-tok" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tenant_id":     testTenant,
			"flow":          "mcp",
			"workstream_id": "ws-1",
			"allowed_mcp":   []string{"org-context"},
		})
	}))
	defer introspectSrv.Close()

	auth := NewAuthenticator(AuthConfig{
		ControlPlaneURL:   introspectSrv.URL,
		ControlPlaneToken: secret.New("ctrl-secret"),
		OperatorTokens:    []secret.Secret{secret.New(testTenant + ":op-secret-token")},
		HTTPClient:        introspectSrv.Client(),
	})
	srv := NewMCPServer(ServerConfig{
		Store:         store,
		Embedder:      &fakeEmbedder{dim: 3},
		Authenticator: auth,
	})
	h := srv.Handler()

	// 1. /healthz and /readyz are unauthenticated and return 200.
	for _, p := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, http.NoBody))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200 (%s)", p, rec.Code, rec.Body.String())
		}
	}

	// 2. Unauthenticated MCP POST fails closed with 401.
	unauthRec := httptest.NewRecorder()
	h.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodPost, "/mcp/org-context", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated MCP = %d, want 401", unauthRec.Code)
	}

	// 3. Authenticated mutating HTTP verb (DELETE) returns 403.
	delReq := httptest.NewRequest(http.MethodDelete, "/mcp/org-context", http.NoBody)
	delReq.Header.Set("Authorization", "Bearer op-secret-token")
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusForbidden {
		t.Fatalf("DELETE /mcp/org-context = %d, want 403", delRec.Code)
	}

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

	opHdrs := map[string]string{"Authorization": "Bearer op-secret-token"}

	// 4. initialize + tools/list + list_context_sources + search_org_context + get_context_doc.
	initRec := postRPC(opHdrs, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}})
	if initRec.Code != http.StatusOK || !strings.Contains(initRec.Body.String(), MCPProtocolVersion) {
		t.Fatalf("initialize failed: %d %s", initRec.Code, initRec.Body.String())
	}

	listRec := postRPC(opHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "list_context_sources", "arguments": map[string]any{}},
	})
	if listRec.Code != http.StatusOK || !strings.Contains(listRec.Body.String(), "demo") {
		t.Fatalf("list_context_sources failed: %d %s", listRec.Code, listRec.Body.String())
	}

	searchRec := postRPC(opHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "sample application README", "limit": 5}},
	})
	if searchRec.Code != http.StatusOK || !strings.Contains(searchRec.Body.String(), "demo:README.md") {
		t.Fatalf("search_org_context failed: %d %s", searchRec.Code, searchRec.Body.String())
	}

	docRec := postRPC(opHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "get_context_doc", "arguments": map[string]any{"doc_id": "demo:README.md"}},
	})
	if docRec.Code != http.StatusOK || !strings.Contains(docRec.Body.String(), "Demo README") {
		t.Fatalf("get_context_doc failed: %d %s", docRec.Code, docRec.Body.String())
	}

	// 5. Worker token cannot spoof principal or escalate to operator-private.
	workerHdrs := map[string]string{
		"Authorization":       "Bearer worker-tok",
		DefaultIdentityHeader: "worker-1",
	}
	spoofRec := postRPC(workerHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "test", "principal": "user:admin"}},
	})
	if spoofRec.Code != http.StatusForbidden {
		t.Fatalf("spoofing principal returned %d, want 403", spoofRec.Code)
	}
	escalateRec := postRPC(workerHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/call",
		"params": map[string]any{"name": "search_org_context", "arguments": map[string]any{"query": "test", "acl_scope": "operator-private"}},
	})
	if escalateRec.Code != http.StatusForbidden {
		t.Fatalf("worker operator-private escalation returned %d, want 403", escalateRec.Code)
	}
}
