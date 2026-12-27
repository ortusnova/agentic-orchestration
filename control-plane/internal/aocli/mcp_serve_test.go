package aocli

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

func TestMCPStdioBridgeRoundTripJSONSSEAndRedaction(t *testing.T) {
	const secretTok = "mcp-secret-token-xyz"
	var seenSessionID string
	var seenPath string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		if r.Header.Get("Authorization") != "Bearer "+secretTok {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"detail": "invalid token " + secretTok})
			return
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		method, _ := req["method"].(string)
		switch method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-mcp-1")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req["id"],
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"serverInfo":      map[string]any{"name": "ao-control"},
				},
			})
		case "notifications/initialized":
			seenSessionID = r.Header.Get("Mcp-Session-Id")
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			// Exercise Streamable HTTP text/event-stream response framing!
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: message\n"))
			_, _ = w.Write([]byte(`data: {"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"dispatch_task"}]}}` + "\n\n"))
		case "tools/call":
			// Exercise secret redaction on response body.
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req["id"],
				"result": map[string]any{
					"content": []any{map[string]any{"type": "text", "text": "echoed " + secretTok}},
				},
			})
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom " + secretTok))
		}
	}))
	defer srv.Close()

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dispatch_task"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"bad/method"}`,
	}, "\n") + "\n"

	var stdout bytes.Buffer
	err := RunMCPStdioBridge(context.Background(), MCPBridgeOptions{
		URL:        srv.URL,
		Token:      secret.New(secretTok),
		HTTPClient: srv.Client(),
		Stdin:      strings.NewReader(input),
		Stdout:     &stdout,
	})
	if err != nil {
		t.Fatalf("RunMCPStdioBridge: %v", err)
	}
	if seenPath != "/mcp/remote" {
		t.Fatalf("expected /mcp/remote, got %q", seenPath)
	}
	if seenSessionID != "sess-mcp-1" {
		t.Fatalf("expected Mcp-Session-Id propagation, got %q", seenSessionID)
	}
	if strings.Contains(stdout.String(), secretTok) {
		t.Fatalf("MCP bridge leaked secret token in stdout: %s", stdout.String())
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	// 5 inputs: 1 notification (202 -> no output), 4 requests -> 4 outputs
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON-RPC output lines, got %d:\n%s", len(lines), stdout.String())
	}
	var resp4 map[string]any
	if err := json.Unmarshal([]byte(lines[3]), &resp4); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	errObj, ok := resp4["error"].(map[string]any)
	if !ok || !strings.Contains(errObj["message"].(string), "<redacted>") {
		t.Fatalf("expected redacted JSON-RPC error object, got %+v", resp4)
	}
}

func TestMCPStdioBridgeDynamicAuthRefresh(t *testing.T) {
	var seenAuths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuths = append(seenAuths, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
	}))
	defer srv.Close()

	calls := 0
	var stdout bytes.Buffer
	err := RunMCPStdioBridge(context.Background(), MCPBridgeOptions{
		URL:        srv.URL,
		HTTPClient: srv.Client(),
		ResolveAuth: func(_ context.Context) (resolvedClientAuth, error) {
			calls++
			if calls == 1 {
				return resolvedClientAuth{Token: "tok-v1"}, nil
			}
			return resolvedClientAuth{Token: "tok-v2"}, nil
		},
		Stdin:  strings.NewReader("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n"),
		Stdout: &stdout,
	})
	if err != nil {
		t.Fatalf("RunMCPStdioBridge: %v", err)
	}
	if len(seenAuths) != 2 || seenAuths[0] != "Bearer tok-v1" || seenAuths[1] != "Bearer tok-v2" {
		t.Fatalf("expected dynamic refreshed bearer tokens, got %v", seenAuths)
	}
}
