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

type stubSubagentCatalog struct {
	mu      sync.Mutex
	reqs    []GatewayProvidersRequest
	catalog GatewayCatalogResponse
	err     error
}

func (c *stubSubagentCatalog) ListProviders(_ context.Context, req GatewayProvidersRequest) (GatewayCatalogResponse, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, req)
	cat := c.catalog
	err := c.err
	c.mu.Unlock()
	return cat, err
}

func (c *stubSubagentCatalog) ConnectProvider(_ context.Context, _ GatewayConnectProviderRequest) (map[string]any, error) {
	return nil, errors.New("not implemented")
}

func (c *stubSubagentCatalog) RevokeProvider(_ context.Context, _ GatewayRevokeProviderRequest) (map[string]any, error) {
	return nil, errors.New("not implemented")
}

func TestMCPRemoteSubagentProviderDiscoveryAndDelegation(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	wcCat := newDefaultWorkClassCatalog(t)
	disp := &stubDispatcher{liveStatus: map[string]TaskLiveStatus{}}
	provCat := &stubSubagentCatalog{
		catalog: GatewayCatalogResponse{
			Providers: map[string][]string{
				"antigravity": {"gemini-4-neon-high", "claude-opus-5-5-high"},
				"anthropic":   {"claude-opus-5-5"},
				"local":       {"qwen3-coder"},
			},
			Entries: []GatewayProviderEntry{
				{
					ID:              "antigravity",
					Adapter:         "acp-sub",
					Driver:          "agy",
					Scope:           "personal",
					BillingMode:     "subscription",
					Models:          []string{"gemini-4-neon-high", "claude-opus-5-5-high"},
					Available:       true,
					CredentialOwner: "user:op-token",
					Delegated:       true,
				},
				{
					ID:          "anthropic",
					Adapter:     "pi-http",
					Driver:      "pi-http",
					Scope:       "org",
					BillingMode: "api",
					Models:      []string{"claude-opus-5-5"},
					Available:   true,
				},
				{
					ID:          "local",
					Adapter:     "pi-http",
					Driver:      "pi-http",
					Scope:       "org",
					BillingMode: "local",
					Models:      []string{"qwen3-coder"},
					Available:   true,
				},
			},
		},
	}

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:           st,
		Catalog:         wcCat,
		Dispatcher:      disp,
		ProviderCatalog: provCat,
	})

	mux := http.NewServeMux()
	RegisterMCPRoutes(mux, auth, MCPRouteDeps{RemoteTasks: svc})

	// 1. tools/list advertises list_providers and provider/model args on dispatch_task.
	recTools := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	}, nil)
	if recTools.Code != http.StatusOK {
		t.Fatalf("tools/list status=%d body=%s", recTools.Code, recTools.Body.String())
	}
	if !strings.Contains(recTools.Body.String(), `"list_providers"`) {
		t.Fatalf("tools/list missing list_providers: %s", recTools.Body.String())
	}
	for _, field := range []string{`"provider"`, `"model"`, `"acp_policy"`} {
		if !strings.Contains(recTools.Body.String(), field) {
			t.Fatalf("dispatch_task schema missing %s: %s", field, recTools.Body.String())
		}
	}

	// 2. list_providers returns all authorized providers/models under autonomous delegation mode.
	recList := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "list_providers",
			"arguments": map[string]any{},
		},
	}, nil)
	if recList.Code != http.StatusOK {
		t.Fatalf("list_providers status=%d body=%s", recList.Code, recList.Body.String())
	}
	var listRPC struct {
		Result struct {
			StructuredContent struct {
				SessionMode string              `json:"session_mode"`
				DelegatedBy string              `json:"delegated_by"`
				Providers   map[string][]string `json:"providers"`
			} `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal(recList.Body.Bytes(), &listRPC); err != nil {
		t.Fatalf("decode list_providers: %v", err)
	}
	if listRPC.Result.StructuredContent.SessionMode != "autonomous" {
		t.Fatalf("session_mode = %q, want autonomous", listRPC.Result.StructuredContent.SessionMode)
	}
	if !strings.HasPrefix(listRPC.Result.StructuredContent.DelegatedBy, "user:") {
		t.Fatalf("expected user:* delegated_by, got %q", listRPC.Result.StructuredContent.DelegatedBy)
	}
	if len(listRPC.Result.StructuredContent.Providers) != 3 {
		t.Fatalf("providers = %+v, want 3 providers", listRPC.Result.StructuredContent.Providers)
	}

	// 3. dispatch_task works for any authorized provider/model (acp-sub antigravity AND pi-http anthropic),
	//    ignores spoofed metadata delegation keys, and populates Hatchet input cleanly.
	for idx, tc := range []struct {
		provider string
		model    string
		policy   string
	}{
		{provider: "antigravity", model: "gemini-4-neon-high", policy: "review"},
		{provider: "anthropic", model: "claude-opus-5-5", policy: "build"},
		{provider: "local", model: "qwen3-coder"},
	} {
		rec := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
			"jsonrpc": "2.0",
			"id":      10 + idx,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "dispatch_task",
				"arguments": map[string]any{
					"workclass":  "research-spike",
					"title":      "Subagent on " + tc.provider,
					"prompt":     "Inspect the repository and report findings.",
					"provider":   tc.provider,
					"model":      tc.model,
					"acp_policy": tc.policy,
					"metadata": map[string]any{
						"subagent.delegated_by": "user:spoofed-victim",
						"subagent.provider":     "spoofed-provider",
					},
				},
			},
		}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("dispatch_task(%s/%s) status=%d body=%s", tc.provider, tc.model, rec.Code, rec.Body.String())
		}
		gotReq := disp.dispatched[len(disp.dispatched)-1]
		if gotReq.Provider != tc.provider || gotReq.Model != tc.model || gotReq.ACPPolicy != tc.policy {
			t.Fatalf("dispatched request mismatch: got (%q, %q, %q), want (%q, %q, %q)",
				gotReq.Provider, gotReq.Model, gotReq.ACPPolicy, tc.provider, tc.model, tc.policy)
		}
		if gotReq.DelegatedBy == "user:spoofed-victim" || !strings.HasPrefix(gotReq.DelegatedBy, "user:") {
			t.Fatalf("delegated_by must be server-derived caller, got %q", gotReq.DelegatedBy)
		}
		if gotReq.Metadata["subagent.delegated_by"] != gotReq.DelegatedBy || gotReq.Metadata["subagent.provider"] != tc.provider {
			t.Fatalf("authoritative subagent metadata overwritten: %+v", gotReq.Metadata)
		}

		// Verify Hatchet payload builder propagates provider, model, acp_policy, principal, delegated_by.
		hIn := buildCanonicalTaskHatchetInput(gotReq)
		nested, _ := hIn["input"].(map[string]any)
		if hIn["provider"] != tc.provider || nested["provider"] != tc.provider {
			t.Fatalf("hatchet input missing provider %q: top=%v nested=%v", tc.provider, hIn["provider"], nested["provider"])
		}
		if hIn["model"] != tc.model || nested["model"] != tc.model {
			t.Fatalf("hatchet input missing model %q: top=%v nested=%v", tc.model, hIn["model"], nested["model"])
		}
		if nested["delegated_by"] != gotReq.DelegatedBy || nested["principal"] != gotReq.Principal {
			t.Fatalf("hatchet nested input missing delegation identity: %+v", nested)
		}
	}

	// 4. Unauthorized / unconfigured provider fails closed 403 provider_not_authorized.
	recDenied := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      30,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     "Denied provider",
				"provider":  "openai",
			},
		},
	}, nil)
	if recDenied.Code != http.StatusForbidden || !strings.Contains(recDenied.Body.String(), "provider_not_authorized") {
		t.Fatalf("expected 403 provider_not_authorized, got %d: %s", recDenied.Code, recDenied.Body.String())
	}

	// 5. Disallowed model on authorized provider fails closed 400 invalid_model.
	recBadModel := callMCP(t, mux, "/mcp/remote", "op-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      31,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     "Invalid model",
				"provider":  "antigravity",
				"model":     "nonexistent-model-99",
			},
		},
	}, nil)
	if recBadModel.Code != http.StatusBadRequest || !strings.Contains(recBadModel.Body.String(), "invalid_model") {
		t.Fatalf("expected 400 invalid_model, got %d: %s", recBadModel.Code, recBadModel.Body.String())
	}
}

func TestMCPWorkstreamDefaultWorkerIdentityHeader(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	cat := newDefaultWorkClassCatalog(t)
	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:   st,
		Catalog: cat,
	})

	workerCalled := 0
	mux := http.NewServeMux()
	RegisterMCPRoutes(mux, auth, MCPRouteDeps{
		RemoteTasks: svc,
		WorkstreamWorkerHandler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			workerCalled++
			w.WriteHeader(http.StatusAccepted)
		}),
	})

	// Canonical X-AO-Worker-Identity header dispatches to WorkstreamWorkerHandler by default.
	recAO := callMCP(t, mux, "/mcp/workstream", "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}, map[string]string{
		"X-AO-Worker-Identity": "worker-1",
	})
	if recAO.Code != http.StatusAccepted || workerCalled != 1 {
		t.Fatalf("X-AO-Worker-Identity routing = (%d, calls=%d), want (202, 1)", recAO.Code, workerCalled)
	}

	// Retired legacy X-Sortie-Worker-Identity header is no longer the default router key.
	recLegacy := callMCP(t, mux, "/mcp/workstream", "", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "initialize"}, map[string]string{
		"X-Sortie-Worker-Identity": "worker-1",
	})
	if recLegacy.Code != http.StatusUnauthorized || workerCalled != 1 {
		t.Fatalf("legacy header routing = (%d, calls=%d), want (401, 1)", recLegacy.Code, workerCalled)
	}
}
