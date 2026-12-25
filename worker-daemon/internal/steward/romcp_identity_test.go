package steward

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
)

func TestStewardReadOnlyMCPClientsSendWorkerIdentityHeader(t *testing.T) {
	t.Parallel()

	const (
		bearerTok = "steward-minted-mcp-tok"
		workerID  = "worker-kind-steward-1"
	)

	var (
		mu       sync.Mutex
		recorded = map[string]string{}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+bearerTok {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":-32003,"message":"missing bearer token"}}`))
			return
		}
		gotID := r.Header.Get("X-Sortie-Worker-Identity")
		if gotID == "" {
			gotID = r.Header.Get("X-Custom-Worker-ID")
		}
		if gotID != workerID {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32003,"message":"missing worker identity header","data":{"http_status":401}}}`))
			return
		}
		mu.Lock()
		recorded[r.URL.Path] = gotID
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/mcp/ro/factory-state":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"prs\":[],\"runs\":[],\"builds\":[]}"}]}}`))
		case "/mcp/ro/openobserve-ro":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"hits\":[],\"total\":0}"}]}}`))
		case "/mcp/ro/cluster-ro":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"pods\":[]}"}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	tokFile := filepath.Join(t.TempDir(), "steward-token")
	if err := os.WriteFile(tokFile, []byte(bearerTok+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// 1. HTTPFactoryStateClient targeting /mcp/ro/factory-state (default X-Sortie-Worker-Identity).
	fsClient := &HTTPFactoryStateClient{
		BaseURL:   srv.URL + "/mcp/ro/factory-state",
		TokenFile: tokFile,
		WorkerID:  workerID,
		HTTP:      srv.Client(),
	}
	if _, err := fsClient.ReadFactoryState(ctx); err != nil {
		t.Fatalf("HTTPFactoryStateClient.ReadFactoryState: %v", err)
	}

	// 2. HTTPOpenObserveClient targeting /mcp/ro/openobserve-ro (default X-Sortie-Worker-Identity).
	ooClient := &HTTPOpenObserveClient{
		BaseURL:   srv.URL + "/mcp/ro/openobserve-ro",
		TokenFile: tokFile,
		WorkerID:  workerID,
		HTTP:      srv.Client(),
	}
	if _, err := ooClient.QueryTelemetry(ctx, time.Hour); err != nil {
		t.Fatalf("HTTPOpenObserveClient.QueryTelemetry: %v", err)
	}

	// 3. httpMCPCaller targeting /mcp/ro/cluster-ro (custom IdentityHeader).
	caller := &httpMCPCaller{
		endpoint: EndpointConfig{
			URL:       srv.URL + "/mcp/ro/cluster-ro",
			TokenFile: tokFile,
		},
		identityHeader: "X-Custom-Worker-ID",
		workerID:       workerID,
		http:           srv.Client(),
	}
	if _, err := caller.CallTool(ctx, "cluster-ro", "list_pods", map[string]any{"namespace": "ao-dev"}); err != nil {
		t.Fatalf("httpMCPCaller.CallTool(cluster-ro): %v", err)
	}

	// 4. release-steward MCPFactoryStateClient targeting /mcp/ro/factory-state.
	rsFS := releasesteward.NewMCPFactoryStateClient(releasesteward.MCPEndpoint{
		URL:       srv.URL + "/mcp/ro/factory-state",
		TokenFile: tokFile,
		WorkerID:  workerID,
	}, srv.Client())
	if _, err := rsFS.ListPendingBuilds(ctx, "dev", "dev"); err != nil {
		t.Fatalf("releasesteward.MCPFactoryStateClient.ListPendingBuilds: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, wantPath := range []string{"/mcp/ro/factory-state", "/mcp/ro/openobserve-ro", "/mcp/ro/cluster-ro"} {
		if recorded[wantPath] != workerID {
			t.Errorf("endpoint %s recorded worker ID %q, want %q", wantPath, recorded[wantPath], workerID)
		}
	}
}
