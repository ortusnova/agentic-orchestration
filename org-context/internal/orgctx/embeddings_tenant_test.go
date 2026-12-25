package orgctx

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestEgressEmbeddingClientPropagatesTenantHeader(t *testing.T) {
	var mu sync.Mutex
	var seenTenants []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenTenants = append(seenTenants, r.Header.Get(DefaultTenantHeader))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float64{0.1, 0.2, 0.3}}},
		})
	}))
	defer srv.Close()

	client, err := NewEgressEmbeddingClient(EmbeddingConfig{
		EgressURL:       srv.URL,
		ModelAlias:      "embed",
		Dimensions:      3,
		Token:           "internal-tok",
		DefaultTenantID: "tenant-default",
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewEgressEmbeddingClient: %v", err)
	}

	// 1. Explicit verified tenant_id from context takes precedence.
	ctxA := WithCorrelation(context.Background(), CorrelationAttrs{TenantID: "tenant-a"})
	if _, err := client.Embed(ctxA, []string{"hello"}); err != nil {
		t.Fatalf("Embed(tenant-a): %v", err)
	}

	// 2. Missing context tenant falls back to configured DefaultTenantID.
	if _, err := client.Embed(context.Background(), []string{"world"}); err != nil {
		t.Fatalf("Embed(default): %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenTenants) != 2 || seenTenants[0] != "tenant-a" || seenTenants[1] != "tenant-default" {
		t.Fatalf("seen X-Tenant-ID headers = %v, want [tenant-a tenant-default]", seenTenants)
	}
}
