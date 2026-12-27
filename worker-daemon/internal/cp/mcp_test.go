package cp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestMCPClientCallToolJSONAndSSEAndRedaction(t *testing.T) {
	t.Parallel()
	const tok = "mcp-super-secret-token-987654"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+tok {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("bad token Bearer " + tok))
			return
		}
		if r.Header.Get(protocol.DefaultIdentityHeader) != "worker-1" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("missing identity"))
			return
		}
		var req struct {
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch req.Params.Name {
		case "structured":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"ok":true,"n":7}}}`))
		case "sse":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"ok\\\":true,\\\"n\\\":9}\"}]}}\n\n"))
		case "tool_error":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":3,"result":{"isError":true,"content":[{"type":"text","text":"upstream Bearer secret-leak-xyz"}]}}`))
		case "empty":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":4}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("failed with Bearer " + tok))
		}
	}))
	t.Cleanup(srv.Close)

	client := &MCPClient{
		Endpoint:    srv.URL,
		BearerToken: secret.New(tok),
		WorkerID:    "worker-1",
		HTTP:        srv.Client(),
	}

	var out struct {
		OK bool `json:"ok"`
		N  int  `json:"n"`
	}
	if err := client.CallTool(context.Background(), "structured", map[string]any{"x": 1}, &out); err != nil {
		t.Fatalf("structured: %v", err)
	}
	if !out.OK || out.N != 7 {
		t.Fatalf("structured out = %+v", out)
	}

	out = struct {
		OK bool `json:"ok"`
		N  int  `json:"n"`
	}{}
	if err := client.CallTool(context.Background(), "sse", nil, &out); err != nil {
		t.Fatalf("sse: %v", err)
	}
	if !out.OK || out.N != 9 {
		t.Fatalf("sse out = %+v", out)
	}

	err := client.CallTool(context.Background(), "tool_error", nil, &out)
	if err == nil || strings.Contains(err.Error(), "secret-leak-xyz") || !strings.Contains(err.Error(), secret.Redacted) {
		t.Fatalf("tool_error err = %v, want redacted error", err)
	}

	err = client.CallTool(context.Background(), "boom", nil, &out)
	if err == nil || strings.Contains(err.Error(), tok) || !strings.Contains(err.Error(), secret.Redacted) {
		t.Fatalf("boom err = %v, want redacted error", err)
	}

	err = client.CallTool(context.Background(), "empty", nil, &out)
	if !errors.Is(err, ErrMCPEmptyResponse) {
		t.Fatalf("empty err = %v, want ErrMCPEmptyResponse", err)
	}
}

func TestMCPClientPrefersJSONContentBlockOverLeadingProse(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"summary: found 3 items"},{"type":"text","text":"{\"ok\":true,\"n\":3}"}]}}`))
	}))
	t.Cleanup(srv.Close)

	client := &MCPClient{Endpoint: srv.URL, HTTP: srv.Client()}
	var out struct {
		OK bool `json:"ok"`
		N  int  `json:"n"`
	}
	if err := client.CallTool(context.Background(), "mixed_blocks", nil, &out); err != nil {
		t.Fatalf("mixed_blocks: %v", err)
	}
	if !out.OK || out.N != 3 {
		t.Fatalf("mixed_blocks out = %+v, want {OK:true N:3}", out)
	}
}

func TestMCPClientDefaultHTTPClientRejectsRedirects(t *testing.T) {
	t.Parallel()

	var redirectTargetHit atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHit.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(target.Close)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	// Explicitly exercise defaultMCPHTTPClient (HTTP == nil).
	client := &MCPClient{
		Endpoint:    srv.URL,
		BearerToken: secret.New("redirect-secret-token"),
	}
	_, err := client.CallToolRaw(context.Background(), "probe", nil)
	if err == nil || !strings.Contains(err.Error(), "redirects are forbidden") {
		t.Fatalf("expected redirect refusal error, got %v", err)
	}
	if strings.Contains(err.Error(), "redirect-secret-token") {
		t.Fatalf("error leaked bearer token: %v", err)
	}
	if redirectTargetHit.Load() {
		t.Fatal("defaultMCPHTTPClient followed HTTP redirect")
	}
}

func TestMCPClientPropagatesTenantIDHeader(t *testing.T) {
	var gotTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTenant = r.Header.Get(HeaderTenantID)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"structuredContent":{"ok":true}}}`))
	}))
	t.Cleanup(srv.Close)

	client := &MCPClient{
		Endpoint:    srv.URL,
		BearerToken: secret.New("internal-tok"),
		HTTP:        srv.Client(),
	}
	ctx := WithTenantID(context.Background(), "tenant-alpha")
	if _, err := client.CallToolRaw(ctx, "list_prs", map[string]any{}); err != nil {
		t.Fatalf("CallToolRaw: %v", err)
	}
	if gotTenant != "tenant-alpha" {
		t.Fatalf("X-Tenant-ID = %q, want tenant-alpha", gotTenant)
	}
}
