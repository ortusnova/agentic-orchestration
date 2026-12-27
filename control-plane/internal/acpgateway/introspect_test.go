package acpgateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestControlPlaneURLIntrospectionFullClaims(t *testing.T) {
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != tokenIntrospectPath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer cp-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(TokenGrant{
			TenantID:     "tenant-test",
			Job:          "ONS-99",
			Attempt:      3,
			Flow:         "acp",
			WorkstreamID: "ws-99",
			WorkClass:    "autonomous-feature",
			SpawnDepth:   1,
			AllowedMCP:   []string{"openobserve-ro"},
			Principal:    "alice@example.org",
			SessionID:    "sess-99",
			SessionMode:  "interactive",
		})
	}))
	t.Cleanup(cp.Close)

	introspector, err := NewTokenIntrospector(cp.URL, secret.New("cp-secret"), nil, cp.Client())
	if err != nil {
		t.Fatal(err)
	}
	grant, err := introspector.Introspect(t.Context(), "ao_tok_abc")
	if err != nil {
		t.Fatal(err)
	}
	if grant == nil || grant.Job != "ONS-99" || grant.Attempt != 3 || grant.Workstream() != "ws-99" ||
		grant.WorkClass != "autonomous-feature" || grant.Principal != "alice@example.org" || grant.SessionID != "sess-99" {
		t.Fatalf("unexpected grant: %+v", grant)
	}
}
