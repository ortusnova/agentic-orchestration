package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type recordingSpanEmitter struct {
	mu    sync.Mutex
	spans []SpanRecord
}

func (e *recordingSpanEmitter) EmitSpan(_ context.Context, span SpanRecord) {
	e.mu.Lock()
	e.spans = append(e.spans, span)
	e.mu.Unlock()
}

func callMCP(t *testing.T, mux *http.ServeMux, path, token string, payload any, extraHeaders map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal rpc payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestMCPRemoteAllFiveToolsTracingAndRedaction(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	cat := newDefaultWorkClassCatalog(t)
	disp := &stubDispatcher{liveStatus: map[string]TaskLiveStatus{}}
	spans := &recordingSpanEmitter{}
	redactor := NewSecretRedactor("literal-mcp-secret-9876")

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:       st,
		Catalog:     cat,
		Dispatcher:  disp,
		SpanEmitter: spans,
		Redactor:    redactor,
	})

	mux := http.NewServeMux()
	RegisterMCPRoutes(mux, auth, MCPRouteDeps{
		RemoteTasks: svc,
		SpanEmitter: spans,
		Redactor:    redactor,
	})

	// 1. Unauthenticated returns 401 JSON-RPC error with WWW-Authenticate.
	recUnauth := callMCP(t, mux, "/mcp/remote", "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, nil)
	if recUnauth.Code != http.StatusUnauthorized || recUnauth.Header().Get("WWW-Authenticate") == "" {
		t.Fatalf("unauth /mcp/remote status=%d headers=%v", recUnauth.Code, recUnauth.Header())
	}

	// 2. GET /mcp/remote returns 405 Method Not Allowed with Allow: POST.
	reqGet := httptest.NewRequest(http.MethodGet, "/mcp/remote", http.NoBody)
	reqGet.Header.Set("Authorization", "Bearer op-token")
	recGet := httptest.NewRecorder()
	mux.ServeHTTP(recGet, reqGet)
	if recGet.Code != http.StatusMethodNotAllowed || recGet.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("GET /mcp/remote status=%d allow=%q", recGet.Code, recGet.Header().Get("Allow"))
	}

	// 3. initialize & tools/list expose all 5 canonical remote subagent tools.
	recInit := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}, nil)
	if recInit.Code != http.StatusOK || !strings.Contains(recInit.Body.String(), mcpProtocolVersion) {
		t.Fatalf("initialize failed: code=%d body=%s", recInit.Code, recInit.Body.String())
	}

	recListTools := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, nil)
	if recListTools.Code != http.StatusOK {
		t.Fatalf("tools/list status=%d", recListTools.Code)
	}
	var toolsResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	_ = json.Unmarshal(recListTools.Body.Bytes(), &toolsResp)
	gotNames := map[string]bool{}
	for _, td := range toolsResp.Result.Tools {
		gotNames[td.Name] = true
	}
	for _, want := range []string{"dispatch_task", "task_status", "task_events", "cancel_task", "list_tasks"} {
		if !gotNames[want] {
			t.Fatalf("tools/list missing %q; got %v", want, gotNames)
		}
	}

	// 4. Tool 1: dispatch_task with traceparent & X-Request-ID propagation.
	const incomingTP = "00-11111111111111112222222222222222-3333333333333333-01"
	recDisp := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     "Analyze cache using sk-ant-api03-secretsecret12345678",
				"prompt":    "Do not leak literal-mcp-secret-9876",
				"project":   "ao",
			},
		},
	}, map[string]string{
		"traceparent":  incomingTP,
		"X-Request-ID": "req-mcp-77",
	})
	if recDisp.Code != http.StatusOK {
		t.Fatalf("dispatch_task failed: code=%d body=%s", recDisp.Code, recDisp.Body.String())
	}
	if recDisp.Header().Get("X-Request-ID") != "req-mcp-77" || !strings.Contains(recDisp.Header().Get("traceparent"), "11111111111111112222222222222222") {
		t.Fatalf("trace/request headers not propagated: %v", recDisp.Header())
	}
	if strings.Contains(recDisp.Body.String(), "sk-ant-api03-secretsecret12345678") || strings.Contains(recDisp.Body.String(), "literal-mcp-secret-9876") {
		t.Fatalf("dispatch_task response leaked secret: %s", recDisp.Body.String())
	}

	var dispRPC struct {
		Result struct {
			StructuredContent map[string]any `json:"structuredContent"`
		} `json:"result"`
	}
	_ = json.Unmarshal(recDisp.Body.Bytes(), &dispRPC)
	taskID := dispRPC.Result.StructuredContent["task_id"].(string)

	// 5. Tool 2: task_status.
	recStatus := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "task_status",
			"arguments": map[string]any{"task_id": taskID},
		},
	}, nil)
	if recStatus.Code != http.StatusOK || !strings.Contains(recStatus.Body.String(), taskID) {
		t.Fatalf("task_status failed: code=%d body=%s", recStatus.Code, recStatus.Body.String())
	}

	// 6. Tool 3: task_events.
	recEvents := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "task_events",
			"arguments": map[string]any{"task_id": taskID, "limit": 10},
		},
	}, nil)
	if recEvents.Code != http.StatusOK || !strings.Contains(recEvents.Body.String(), "dispatched") {
		t.Fatalf("task_events failed: code=%d body=%s", recEvents.Code, recEvents.Body.String())
	}

	// 7. Tool 5: list_tasks.
	recList := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "list_tasks",
			"arguments": map[string]any{"project": "ao"},
		},
	}, nil)
	if recList.Code != http.StatusOK || !strings.Contains(recList.Body.String(), taskID) {
		t.Fatalf("list_tasks failed: code=%d body=%s", recList.Code, recList.Body.String())
	}

	// 8. Tool 4: cancel_task.
	recCancel := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "cancel_task",
			"arguments": map[string]any{"task_id": taskID, "reason": "done testing"},
		},
	}, nil)
	if recCancel.Code != http.StatusOK || !strings.Contains(recCancel.Body.String(), `"cancelled"`) {
		t.Fatalf("cancel_task failed: code=%d body=%s", recCancel.Code, recCancel.Body.String())
	}

	// Verify OTLP spans were recorded.
	spans.mu.Lock()
	spanCount := len(spans.spans)
	spans.mu.Unlock()
	if spanCount < 5 {
		t.Fatalf("expected OTLP spans for MCP tool calls, got %d", spanCount)
	}
}

func TestMCPWorkstreamUnifiedAndErrorSecretRedaction(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	cat := newDefaultWorkClassCatalog(t)
	disp := &stubDispatcher{
		dispatchErr: errors.New("upstream hatchet failed with Bearer supersecrethatchettoken999 and ghp_1234567890abcdefghij1234567890"),
	}

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:      st,
		Catalog:    cat,
		Dispatcher: disp,
	})

	mux := http.NewServeMux()
	RegisterMCPRoutes(mux, auth, MCPRouteDeps{RemoteTasks: svc})

	// /mcp/workstream lists spawn_workstream + shared status/events/cancel/list tools.
	recTools := callMCP(t, mux, "/mcp/workstream", "plan-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	}, nil)
	if recTools.Code != http.StatusOK || !strings.Contains(recTools.Body.String(), `"spawn_workstream"`) {
		t.Fatalf("/mcp/workstream tools/list failed: code=%d body=%s", recTools.Code, recTools.Body.String())
	}

	// Error messages returned by dispatcher are redacted before reaching caller.
	recErr := callMCP(t, mux, "/mcp/workstream", "plan-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "spawn_workstream",
			"arguments": map[string]any{
				"workclass":   "research-spike",
				"title":       "Spawn child",
				"description": "Investigate issue",
			},
		},
	}, nil)
	if recErr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on dispatcher error, got %d: %s", recErr.Code, recErr.Body.String())
	}
	if strings.Contains(recErr.Body.String(), "supersecrethatchettoken999") || strings.Contains(recErr.Body.String(), "ghp_1234567890abcdefghij1234567890") {
		t.Fatalf("MCP error response leaked secrets: %s", recErr.Body.String())
	}

	// Now succeed via /mcp/workstream and verify task is visible via shared list_tasks on /mcp/remote.
	disp.dispatchErr = nil
	recSpawn := callMCP(t, mux, "/mcp/workstream", "plan-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "spawn_workstream",
			"arguments": map[string]any{
				"workclass":   "research-spike",
				"title":       "Unified workstream spawn",
				"description": "Shared api_store + workclass",
			},
		},
	}, nil)
	if recSpawn.Code != http.StatusOK {
		t.Fatalf("spawn_workstream failed: code=%d body=%s", recSpawn.Code, recSpawn.Body.String())
	}
	var spawnRPC struct {
		Result struct {
			StructuredContent map[string]any `json:"structuredContent"`
		} `json:"result"`
	}
	_ = json.Unmarshal(recSpawn.Body.Bytes(), &spawnRPC)
	wsID := spawnRPC.Result.StructuredContent["workstream_id"].(string)

	recRemoteStatus := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "task_status",
			"arguments": map[string]any{"task_id": wsID},
		},
	}, nil)
	if recRemoteStatus.Code != http.StatusOK || !strings.Contains(recRemoteStatus.Body.String(), wsID) {
		t.Fatalf("workstream spawned on /mcp/workstream not visible on /mcp/remote: code=%d body=%s", recRemoteStatus.Code, recRemoteStatus.Body.String())
	}
}
