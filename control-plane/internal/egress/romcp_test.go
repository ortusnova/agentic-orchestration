package egress

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
)

func newTestGateSecrets(t *testing.T) (controlFile, nonoPassFile string) {
	t.Helper()
	dir := t.TempDir()
	controlFile = filepath.Join(dir, "control-token")
	nonoPassFile = filepath.Join(dir, "nono-pass")
	if err := os.WriteFile(controlFile, []byte(controlToken), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nonoPassFile, []byte("nono-pass-test"), 0o600); err != nil {
		t.Fatal(err)
	}
	return controlFile, nonoPassFile
}

// When ReadOnlyMCP is nil (default), cp-egress keeps existing routes
// completely unchanged: POST /mcp/ro/* is refused as non-CONNECT (405).
func TestGate_ReadOnlyMCPDisabledLeavesExistingRoutesUnchanged(t *testing.T) {
	sortie := newFakeSortie(t)
	controlFile, nonoPassFile := newTestGateSecrets(t)

	gate, err := New(Config{
		Sortie:           sortie.URL,
		ControlTokenFile: controlFile,
		Nono:             "127.0.0.1:1",
		NonoPassFile:     nonoPassFile,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer gate.Close()

	tok := sortie.mint("ONS-10", "mcp")
	req := httptest.NewRequest(http.MethodPost, "/mcp/ro/openobserve-ro", bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
	req.Header.Set(DefaultIdentityHeader, "p1")
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("disabled /mcp/ro/openobserve-ro status = %d, want 405 (existing egress behavior unchanged)", rec.Code)
	}
}

// When ReadOnlyMCP is opted in on Gate, Pomerium worker identity + Sortie
// job-token introspection gate access to openobserve-ro, cluster-ro, and
// factory-state, failing closed (401/403) without dialing upstreams.
func TestGate_ReadOnlyMCPEnabledAuthAndRouting(t *testing.T) {
	sortie := newFakeSortie(t)
	controlFile, nonoPassFile := newTestGateSecrets(t)

	var k8sHits atomic.Int32
	fakeK8s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k8sHits.Add(1)
		if r.URL.Path == "/api/v1/pods" {
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeK8s.Close()

	fakeOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/default/alerts" {
			_ = json.NewEncoder(w).Encode(map[string]any{"list": []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeOO.Close()

	gate, err := New(Config{
		Sortie:           sortie.URL,
		ControlTokenFile: controlFile,
		Nono:             "127.0.0.1:1",
		NonoPassFile:     nonoPassFile,
		ReadOnlyMCP: &romcp.Config{
			OpenObserve: romcp.OpenObserveConfig{BaseURL: fakeOO.URL},
			Cluster:     romcp.ClusterConfig{APIServerURL: fakeK8s.URL},
		},
	}, nil)
	if err != nil {
		t.Fatalf("New with ReadOnlyMCP: %v", err)
	}
	defer gate.Close()

	mcpTok := sortie.mint("ONS-99", "mcp")
	stdioTok := sortie.mint("ONS-99", "stdio")

	post := func(path, worker, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		if worker != "" {
			req.Header.Set(DefaultIdentityHeader, worker)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		gate.ServeHTTP(rec, req)
		return rec
	}

	// 1. Missing worker identity -> 401
	if rec := post("/mcp/ro/cluster-ro", "", mcpTok, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); rec.Code != http.StatusUnauthorized {
		t.Errorf("missing identity status = %d, want 401", rec.Code)
	}
	// 2. Invalid token -> 401
	if rec := post("/mcp/ro/cluster-ro", "p1", "not-a-real-token", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); rec.Code != http.StatusUnauthorized {
		t.Errorf("invalid token status = %d, want 401", rec.Code)
	}
	// 3. Wrong flow token -> 403
	if rec := post("/mcp/ro/cluster-ro", "p1", stdioTok, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`); rec.Code != http.StatusForbidden {
		t.Errorf("wrong flow status = %d, want 403", rec.Code)
	}
	// 4. Secret read attempt with valid token -> 403 without hitting fakeK8s
	if rec := post("/mcp/ro/cluster-ro", "p1", mcpTok, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_workload_health","arguments":{"kind":"Secrets"}}}`); rec.Code != http.StatusForbidden {
		t.Errorf("Secret read status = %d, want 403", rec.Code)
	}
	if k8sHits.Load() != 0 {
		t.Fatalf("fakeK8s hit %d times on refused requests, want 0", k8sHits.Load())
	}

	// 5. Valid authenticated calls reach all three read-only MCP servers.
	if rec := post("/mcp/ro/cluster-ro", "p1", mcpTok, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_pods","arguments":{}}}`); rec.Code != http.StatusOK {
		t.Errorf("cluster-ro list_pods status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("/mcp/ro/openobserve-ro", "p1", mcpTok, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"list_alerts","arguments":{}}}`); rec.Code != http.StatusOK {
		t.Errorf("openobserve-ro list_alerts status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("/mcp/ro/factory-state", "p1", mcpTok, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"get_egress_spend","arguments":{}}}`); rec.Code != http.StatusOK {
		t.Errorf("factory-state get_egress_spend status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// 6. Ended token immediately rejected (401)
	sortie.end(mcpTok)
	if rec := post("/mcp/ro/openobserve-ro", "p1", mcpTok, `{"jsonrpc":"2.0","id":6,"method":"tools/list"}`); rec.Code != http.StatusUnauthorized {
		t.Errorf("ended token status = %d, want 401", rec.Code)
	}

	// 7. Trusted cluster-internal service bearer token (control token) succeeds
	// without X-Sortie-Worker-Identity on all read-only MCP endpoints, including
	// release-steward's list_pending_builds tool.
	if rec := post("/mcp/ro/factory-state", "", gate.controlToken, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_pending_builds","arguments":{"deploy_env":"prod","target_environment":"metal-prod"}}}`); rec.Code != http.StatusOK {
		t.Errorf("internal control token factory-state status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("/mcp/ro/openobserve-ro", "", gate.controlToken, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"list_alerts","arguments":{}}}`); rec.Code != http.StatusOK {
		t.Errorf("internal control token openobserve-ro status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := post("/mcp/ro/cluster-ro", "", gate.controlToken, `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"list_pods","arguments":{}}}`); rec.Code != http.StatusOK {
		t.Errorf("internal control token cluster-ro status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}
