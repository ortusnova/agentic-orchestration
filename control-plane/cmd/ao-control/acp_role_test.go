package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPACPProviderRouteLookup(t *testing.T) {
	t.Parallel()

	var gotAuth, gotTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != internalProviderRoutesPath {
			http.NotFound(w, r)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		gotTenant = r.URL.Query().Get("tenant_id")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"provider_routes": []map[string]any{
				{
					"alias":        "build",
					"provider":     "deepinfra",
					"model":        "deepseek-ai/DeepSeek-V4.1-Flash-1214",
					"billing_mode": "api",
					"priority":     10,
					"enabled":      true,
				},
			},
		})
	}))
	defer srv.Close()

	lookup, err := newHTTPACPProviderRouteLookup(srv.URL, "ctrl-secret-tok")
	if err != nil {
		t.Fatalf("newHTTPACPProviderRouteLookup: %v", err)
	}
	routes, err := lookup(context.Background(), "ortus-nova")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if gotAuth != "Bearer ctrl-secret-tok" {
		t.Fatalf("Authorization = %q, want Bearer ctrl-secret-tok", gotAuth)
	}
	if gotTenant != "ortus-nova" {
		t.Fatalf("tenant_id = %q, want ortus-nova", gotTenant)
	}
	if len(routes) != 1 || routes[0].Provider != "deepinfra" || routes[0].Model != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("unexpected routes: %+v", routes)
	}
}

func TestExtractAssistantContentAndThinking(t *testing.T) {
	t.Parallel()

	reply, thinking := extractAssistantContentAndThinking("Hello!", "Let me think briefly.", "")
	if reply != "Hello!" || thinking != "Let me think briefly." {
		t.Fatalf("reasoning_content case: got reply=%q thinking=%q", reply, thinking)
	}

	reply, thinking = extractAssistantContentAndThinking("Hello!", "", "Alt reasoning field.")
	if reply != "Hello!" || thinking != "Alt reasoning field." {
		t.Fatalf("reasoning case: got reply=%q thinking=%q", reply, thinking)
	}

	reply, thinking = extractAssistantContentAndThinking("<think>Step 1</think>\nFinal answer.", "", "")
	if reply != "Final answer." || thinking != "Step 1" {
		t.Fatalf("inline <think> case: got reply=%q thinking=%q", reply, thinking)
	}
}
