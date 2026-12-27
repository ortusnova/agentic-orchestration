package romcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type testAuth struct {
	grants map[string]*TokenGrant
	err    error
}

func newTestAuth() *testAuth {
	return &testAuth{
		grants: map[string]*TokenGrant{
			"valid-mcp-token": {
				TenantID:     "tenant-test",
				Job:          "ONS-42",
				Attempt:      1,
				Flow:         "mcp",
				WorkstreamID: "ws-alpha",
			},
			"valid-egress-token": {
				TenantID:     "tenant-test",
				Job:          "ONS-42",
				Attempt:      1,
				Flow:         "egress",
				WorkstreamID: "ws-alpha",
			},
			"wrong-flow-token": {
				TenantID: "tenant-test",
				Job:      "ONS-42",
				Attempt:  1,
				Flow:     "stdio",
			},
			"scoped-oo-only": {
				TenantID:   "tenant-test",
				Job:        "ONS-42",
				Attempt:    1,
				Flow:       "mcp",
				AllowedMCP: []string{ServerNameOpenObserve},
			},
		},
	}
}

func (a *testAuth) authenticator() Authenticator {
	return &IntrospectAuthenticator{
		IdentityHeader: DefaultIdentityHeader,
		Introspect: func(_ context.Context, token string) (*TokenGrant, error) {
			if a.err != nil {
				return nil, a.err
			}
			return a.grants[token], nil
		},
	}
}

func doMCPRequest(t *testing.T, h http.Handler, method, path, worker, token string, payload any) (*httptest.ResponseRecorder, rpcResponse) {
	t.Helper()
	var body io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
		body = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, body)
	if worker != "" {
		req.Header.Set(DefaultIdentityHeader, worker)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var rpc rpcResponse
	if rec.Body.Len() > 0 {
		_ = json.Unmarshal(rec.Body.Bytes(), &rpc)
	}
	return rec, rpc
}

func decodeToolResult(t *testing.T, rpc rpcResponse) (map[string]any, string, bool) {
	t.Helper()
	if rpc.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %+v", rpc.Error)
	}
	raw, err := json.Marshal(rpc.Result)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	var tr mcpToolResult
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal toolResult: %v", err)
	}
	if len(tr.Content) == 0 {
		t.Fatalf("toolResult has empty content: %s", raw)
	}
	text := tr.Content[0].Text
	var parsed map[string]any
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		t.Fatalf("tool result text is not valid JSON: %v\ntext: %s", err, text)
	}
	return parsed, text, tr.IsError
}

func TestOpenObserveRO_MCPFlowAndTools(t *testing.T) {
	const ooToken = "oo-super-secret-upstream-token-999"
	var lastAuth string
	var hitCount atomic.Int32

	fakeOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitCount.Add(1)
		lastAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/prod/prometheus/api/v1/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data": map[string]any{
					"resultType": "vector",
					"result": []any{
						map[string]any{"metric": map[string]any{"job": "ao-control"}, "value": []any{1700000000, "42"}},
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/prod/prometheus/api/v1/query_range":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "success",
				"data":   map[string]any{"resultType": "matrix", "result": []any{}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/prod/_search" && r.URL.Query().Get("type") == "logs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"took":  12,
				"total": 2,
				"hits": []any{
					map[string]any{
						"level":         "error",
						"message":       "upstream failed with Bearer live-secret-abc123 and token " + ooToken,
						"authorization": "Bearer should-never-leak",
						"api_key":       "sk-ant-1234567890abcdef",
					},
					map[string]any{
						"level":   "info",
						"message": "worker ready",
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/prod/_search" && r.URL.Query().Get("type") == "traces":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"took":  5,
				"total": 1,
				"hits": []any{
					map[string]any{"trace_id": "tr-1", "service_name": "ao-control", "duration": 250000},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v2/prod/alerts":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"list": []any{
					map[string]any{
						"name":    "high-error-rate",
						"enabled": true,
						"secret":  "webhook-secret-value",
					},
				},
			})
		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer fakeOO.Close()

	auth := newTestAuth()
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             fakeOO.URL,
		Org:                 "prod",
		LogsStream:          "factory_logs",
		TracesStream:        "factory_traces",
		TenantOrgs:          map[string][]string{"tenant-test": {"prod"}},
		EnforceTenantFilter: true,
		Token:               secret.New(ooToken),
		Authenticator:       auth.authenticator(),
		HTTPClient:          fakeOO.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer: %v", err)
	}

	// 1. initialize
	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("initialize failed: status=%d err=%+v", rec.Code, rpc.Error)
	}
	resMap := rpc.Result.(map[string]any)
	if resMap["protocolVersion"] != ProtocolVersion {
		t.Errorf("protocolVersion = %v, want %s", resMap["protocolVersion"], ProtocolVersion)
	}
	info := resMap["serverInfo"].(map[string]any)
	if info["name"] != ServerNameOpenObserve {
		t.Errorf("serverInfo.name = %v, want %s", info["name"], ServerNameOpenObserve)
	}

	// 2. tools/list
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("tools/list failed: status=%d err=%+v", rec.Code, rpc.Error)
	}
	toolsRaw := rpc.Result.(map[string]any)["tools"].([]any)
	gotNames := map[string]bool{}
	for _, item := range toolsRaw {
		tm := item.(map[string]any)
		gotNames[tm["name"].(string)] = true
		ann := tm["annotations"].(map[string]any)
		if ann["readOnlyHint"] != true || ann["destructiveHint"] != false {
			t.Errorf("tool %s annotations = %v, want readOnlyHint=true destructiveHint=false", tm["name"], ann)
		}
	}
	for _, want := range []string{"query_promql", "search_logs", "search_traces", "list_alerts"} {
		if !gotNames[want] {
			t.Errorf("missing tool %q in tools/list", want)
		}
	}

	// 3. query_promql (instant + range)
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "query_promql", "arguments": map[string]any{"query": "up"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("query_promql status = %d", rec.Code)
	}
	parsed, rawText, isErr := decodeToolResult(t, rpc)
	if isErr || parsed["query_type"] != "instant" {
		t.Fatalf("query_promql unexpected: isErr=%v body=%s", isErr, rawText)
	}
	if lastAuth != "Bearer "+ooToken {
		t.Errorf("upstream auth = %q, want server-side Bearer token", lastAuth)
	}

	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "query_promql",
			"arguments": map[string]any{
				"query": "rate(http_requests_total[5m])",
				"start": "1700000000",
				"end":   "1700003600",
				"step":  "30s",
			},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("query_promql range status = %d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || parsed["query_type"] != "range" {
		t.Fatalf("query_promql range unexpected: %+v", parsed)
	}

	// 4. search_logs — verifies sensitive field & upstream token redaction
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "search_logs", "arguments": map[string]any{"limit": 10}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("search_logs status = %d", rec.Code)
	}
	_, rawText, isErr = decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("search_logs returned error: %s", rawText)
	}
	for _, forbidden := range []string{ooToken, "live-secret-abc123", "should-never-leak", "sk-ant-1234567890abcdef"} {
		if strings.Contains(rawText, forbidden) {
			t.Errorf("search_logs leaked sensitive value %q in %s", forbidden, rawText)
		}
	}
	if !strings.Contains(rawText, redactedValue) {
		t.Errorf("expected redacted marker in search_logs output: %s", rawText)
	}

	// 5. search_traces
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "search_traces",
			"arguments": map[string]any{"service": "ao-control", "min_duration_ms": 100},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("search_traces status = %d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || parsed["type"] != "traces" {
		t.Fatalf("search_traces unexpected: %+v", parsed)
	}

	// 6. list_alerts — verifies alert secret field redacted
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_alerts", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("list_alerts status = %d", rec.Code)
	}
	_, rawText, isErr = decodeToolResult(t, rpc)
	if isErr || strings.Contains(rawText, "webhook-secret-value") {
		t.Fatalf("list_alerts leaked secret or failed: %s", rawText)
	}
	if hitCount.Load() != 5 {
		t.Errorf("upstream hits = %d, want 5", hitCount.Load())
	}
}

func TestOpenObserveRO_AuthMutatingAdminAndSQLRefusals(t *testing.T) {
	var upstreamHits atomic.Int32
	fakeOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer fakeOO.Close()

	auth := newTestAuth()
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:       fakeOO.URL,
		Org:           "default",
		Token:         secret.New("oo-secret-xyz"),
		Authenticator: auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer: %v", err)
	}

	// Auth failures (401 / 403 / 503) must fail closed without dialing upstream.
	for _, tc := range []struct {
		name   string
		worker string
		token  string
		want   int
	}{
		{"missing identity header", "", "valid-mcp-token", http.StatusUnauthorized},
		{"missing bearer token", "p1", "", http.StatusUnauthorized},
		{"invalid bearer token", "p1", "bogus-token", http.StatusUnauthorized},
		{"forbidden flow", "p1", "wrong-flow-token", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, _ := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", tc.worker, tc.token, map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/list",
			})
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d; body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}

	// Mutating HTTP verbs on MCP endpoint -> 403
	for _, verb := range []string{http.MethodDelete, http.MethodPut, http.MethodPatch} {
		rec, rpc := doMCPRequest(t, srv, verb, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", nil)
		if rec.Code != http.StatusForbidden || rpc.Error == nil {
			t.Errorf("verb %s: status=%d rpcErr=%+v, want 403", verb, rec.Code, rpc.Error)
		}
	}

	// Mutating / admin / delete tool argument attempts -> 403 fail-closed
	badCalls := []struct {
		name string
		tool string
		args map[string]any
	}{
		{"mutating method arg on promql", "query_promql", map[string]any{"query": "up", "method": "DELETE"}},
		{"post method arg on alerts", "list_alerts", map[string]any{"http_method": "POST"}},
		{"delete method arg on search_logs", "search_logs", map[string]any{"method": "DELETE"}},
		{"admin endpoint override", "list_alerts", map[string]any{"endpoint": "/api/default/users"}},
		{"bulk ingest endpoint override", "search_logs", map[string]any{"path": "/api/default/_bulk"}},
		{"admin org traversal", "list_alerts", map[string]any{"org": "admin"}},
		{"path traversal org", "query_promql", map[string]any{"query": "up", "org": "../admin"}},
		{"delete SQL", "search_logs", map[string]any{"sql": "DELETE FROM default WHERE level='info'"}},
		{"drop SQL", "search_logs", map[string]any{"sql": "DROP TABLE default"}},
		{"multi-statement SQL", "search_logs", map[string]any{"sql": "SELECT * FROM default; DELETE FROM default"}},
		{"insert SQL in traces", "search_traces", map[string]any{"sql": "INSERT INTO traces VALUES (1)"}},
	}
	for _, tc := range badCalls {
		t.Run(tc.name, func(t *testing.T) {
			rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "tools/call",
				"params":  map[string]any{"name": tc.tool, "arguments": tc.args},
			})
			if rec.Code != http.StatusForbidden || rpc.Error == nil {
				t.Errorf("%s: status=%d rpcErr=%+v, want 403 forbidden", tc.name, rec.Code, rpc.Error)
			}
		})
	}

	// Direct transport guard check against mutating/delete/admin endpoints.
	tr := &openObserveGuardTransport{base: http.DefaultTransport}
	for _, reqSpec := range []struct{ method, path string }{
		{http.MethodDelete, "/api/default/alerts/a1"},
		{http.MethodPut, "/api/default/alerts/a1"},
		{http.MethodPost, "/api/default/_json"},
		{http.MethodPost, "/api/default/_bulk"},
		{http.MethodGet, "/api/default/users"},
		{http.MethodGet, "/api/default/tokens"},
		{http.MethodGet, "/api/default/../admin/settings"},
	} {
		req, _ := http.NewRequestWithContext(context.Background(), reqSpec.method, fakeOO.URL+reqSpec.path, nil)
		resp, err := tr.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Errorf("transport allowed %s %s, want ErrForbidden", reqSpec.method, reqSpec.path)
		}
	}

	if upstreamHits.Load() != 0 {
		t.Fatalf("upstream received %d requests on refused calls, want 0", upstreamHits.Load())
	}
}

func TestOpenObserveRO_TruncationTimeoutAndUnconfigured(t *testing.T) {
	// 1. Oversized response truncation
	bigOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits := make([]any, 0, 100)
		for i := range 100 {
			hits = append(hits, map[string]any{
				"idx":     i,
				"message": strings.Repeat("log-payload-data-", 20),
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"total": 100, "hits": hits})
	}))
	defer bigOO.Close()

	auth := newTestAuth()
	const maxBytes = 600
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             bigOO.URL,
		EnforceTenantFilter: true,
		MaxResponseBytes:    maxBytes,
		Authenticator:       auth.authenticator(),
		HTTPClient:          bigOO.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer: %v", err)
	}
	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "search_logs", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	parsed, text, isErr := decodeToolResult(t, rpc)
	if isErr {
		t.Fatalf("unexpected tool error: %s", text)
	}
	if len(text) > maxBytes {
		t.Errorf("response size = %d, exceeds maxBytes %d", len(text), maxBytes)
	}
	if parsed["truncated"] != true {
		t.Errorf("expected truncated=true, got %+v", parsed)
	}

	// 2. Bounded timeout enforcement
	slowOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer slowOO.Close()

	slowSrv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             slowOO.URL,
		EnforceTenantFilter: true,
		RequestTimeout:      80 * time.Millisecond,
		Authenticator:       auth.authenticator(),
		HTTPClient:          slowOO.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer slow: %v", err)
	}
	rec, rpc = doMCPRequest(t, slowSrv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_alerts", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("slow status = %d", rec.Code)
	}
	_, _, isErr = decodeToolResult(t, rpc)
	if !isErr {
		t.Error("expected timeout tool error")
	}

	// 3. Graceful degradation when unconfigured
	unconfSrv, err := NewOpenObserveServer(OpenObserveConfig{
		EnforceTenantFilter: true,
		Authenticator:       auth.authenticator(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer unconfigured: %v", err)
	}
	rec, rpc = doMCPRequest(t, unconfSrv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "query_promql", "arguments": map[string]any{"query": "up"}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("unconfigured status = %d", rec.Code)
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || parsed["configured"] != false || parsed["available"] != false {
		t.Errorf("unconfigured result = %+v, want configured=false available=false", parsed)
	}
	// Still enforces security refusal when unconfigured!
	rec, _ = doMCPRequest(t, unconfSrv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "search_logs", "arguments": map[string]any{"sql": "DELETE FROM default"}},
	})
	if rec.Code != http.StatusForbidden {
		t.Errorf("unconfigured mutating SQL status = %d, want 403", rec.Code)
	}

	// 4. BaseURL with path prefix works for allowlisted read-only routes while still forbidding admin routes.
	prefixedOO := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/openobserve/api/v2/default/alerts" {
			_ = json.NewEncoder(w).Encode(map[string]any{"list": []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer prefixedOO.Close()

	prefixedSrv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             prefixedOO.URL + "/openobserve",
		EnforceTenantFilter: true,
		Authenticator:       auth.authenticator(),
		HTTPClient:          prefixedOO.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer prefixed: %v", err)
	}
	rec, rpc = doMCPRequest(t, prefixedSrv, http.MethodPost, "/mcp/ro/openobserve-ro", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_alerts", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("prefixed list_alerts status = %d body=%s", rec.Code, rec.Body.String())
	}
	parsed, _, isErr = decodeToolResult(t, rpc)
	if isErr || parsed["available"] != true {
		t.Errorf("prefixed list_alerts unexpected: isErr=%v parsed=%+v", isErr, parsed)
	}
}
