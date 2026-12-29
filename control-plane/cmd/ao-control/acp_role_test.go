package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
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

	lookup, err := newHTTPACPProviderRouteLookup(srv.URL, secret.New("ctrl-secret-tok"))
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

func TestInteractivePromptRunnerFailsClosedWithoutSandbox(t *testing.T) {
	t.Parallel()

	runner := buildInteractivePromptRunner(nil, nil)
	ctx := authtest.ContextWithPrincipal(context.Background(), authtest.NewOperator("ortus-nova", "alice"))

	// 1. Failed sandbox lease surfaces the real lease_reason fail-closed.
	_, err := runner(ctx, domain.Session{
		ID:     "isess-fail-1",
		Status: domain.SessionStatusFailed,
		Metadata: map[string]any{
			"lease_reason": "workspace: git clone failed: CONNECT tunnel failed, response 407",
		},
	}, "hi", nil)
	if err == nil || !strings.Contains(err.Error(), "git clone failed") {
		t.Fatalf("expected failed sandbox reason surfaced, got %v", err)
	}

	// 2. Running session with no attached sandbox BrokerURL fails closed (no stateless fallback).
	_, err = runner(ctx, domain.Session{
		ID:     "isess-nobroker-1",
		Status: domain.SessionStatusRunning,
	}, "hi", nil)
	if err == nil || !strings.Contains(err.Error(), "no live sandbox is attached") {
		t.Fatalf("expected fail-closed error when no sandbox attached, got %v", err)
	}
}
