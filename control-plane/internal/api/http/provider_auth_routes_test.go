package apihttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestProviderAuthRoutesConnectModelsAndRevoke(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC))
	st, err := store.Open(context.Background(), store.Config{Now: clk.Now})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	seedTenants(t, st, testTenantID)
	eng := newTestFilesPolicyEngine(t, clk.Now)
	auth := newTestSessionAuthenticator(t)

	// Fake acp-gateway server matching control-plane/internal/acpgateway wire contract.
	var gwMu sync.Mutex
	connectedInOpenBao := map[string]bool{}
	var seenHeaders []http.Header

	gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gw-control-secret" {
			writeError(w, http.StatusUnauthorized, "unauthorized", "bad gateway token")
			return
		}
		gwMu.Lock()
		seenHeaders = append(seenHeaders, r.Header.Clone())
		gwMu.Unlock()

		principal := r.Header.Get(headerOrtusPrincipal)
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/providers":
			gwMu.Lock()
			hasPersonal := connectedInOpenBao[principal+"/claude-sub"]
			gwMu.Unlock()
			entries := []GatewayProviderEntry{
				{
					ID:          "anthropic",
					Adapter:     "pi-http",
					Scope:       "org",
					BillingMode: "api",
					Models:      []string{"claude-sonnet-4-5"},
					Available:   true,
				},
			}
			providers := map[string][]string{"anthropic": {"claude-sonnet-4-5"}}
			if hasPersonal {
				entries = append(entries, GatewayProviderEntry{
					ID:              "claude-sub",
					Adapter:         "acp-sub",
					Scope:           "personal",
					BillingMode:     "subscription",
					Models:          []string{"claude-opus-4"},
					Available:       true,
					CredentialOwner: principal,
				})
				providers["claude-sub"] = []string{"claude-opus-4"}
			}
			writeJSON(w, http.StatusOK, GatewayCatalogResponse{
				Principal:   principal,
				SessionMode: r.Header.Get(headerOrtusSessionMode),
				Providers:   providers,
				Entries:     entries,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/auth/providers/claude-sub/connect":
			var req GatewayConnectProviderRequest
			dec := json.NewDecoder(r.Body)
			dec.DisallowUnknownFields()
			if derr := dec.Decode(&req); derr != nil {
				writeError(w, http.StatusBadRequest, "bad_request", derr.Error())
				return
			}
			if req.Credential == "" {
				writeError(w, http.StatusBadRequest, "bad_request", "credential required")
				return
			}
			gwMu.Lock()
			connectedInOpenBao[principal+"/claude-sub"] = true
			gwMu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{
				"status":    "connected",
				"principal": principal,
				"provider":  "claude-sub",
				"account":   req.Account,
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/auth/providers/claude-sub/revoke":
			var req GatewayRevokeProviderRequest
			dec := json.NewDecoder(r.Body)
			dec.DisallowUnknownFields()
			if derr := dec.Decode(&req); derr != nil {
				writeError(w, http.StatusBadRequest, "bad_request", derr.Error())
				return
			}
			gwMu.Lock()
			delete(connectedInOpenBao, principal+"/claude-sub")
			gwMu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{
				"status":    "revoked",
				"revoked":   true,
				"principal": principal,
				"provider":  "claude-sub",
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gwSrv.Close()

	gwClient, err := NewHTTPACPGatewayClient(HTTPACPGatewayConfig{
		BaseURL:      gwSrv.URL,
		ControlToken: "gw-control-secret",
		HTTPClient:   gwSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPACPGatewayClient: %v", err)
	}

	mux := http.NewServeMux()
	RegisterProviderAuthRoutes(mux, auth, ProviderAuthRouteDeps{
		Store:       st,
		ACPGateway:  gwClient,
		FilesPolicy: eng,
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Cross-origin POST /api/v1/auth/connect is rejected with 403 CSRF.
	badReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/auth/connect", strings.NewReader(`{"provider":"claude-sub","credential":"sk-ant-secret"}`))
	badReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(badReq, "alice", "eng", "https://evil.example")
	resp, err := srv.Client().Do(badReq)
	if err != nil {
		t.Fatalf("bad origin connect: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin connect, got %d", resp.StatusCode)
	}

	// 2. Valid POST /api/v1/auth/connect sends credential to acp-gateway and stores metadata ONLY in Postgres.
	rawSecret := "sk-ant-personal-secret-token-do-not-store-in-db"
	connReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/auth/connect", strings.NewReader(`{
		"provider": "claude-sub",
		"credential": "`+rawSecret+`",
		"account": "alice-pro",
		"opt_in_autonomous": true,
		"scopes": ["interactive"]
	}`))
	connReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(connReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(connReq)
	if err != nil {
		t.Fatalf("connect POST: %v", err)
	}
	var connResp map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&connResp)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 connect, got %d (%+v)", resp.StatusCode, connResp)
	}

	// Verify raw credential NEVER entered api_store (Postgres).
	var storedConns []domain.UserProviderConnection
	err = st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var listErr error
		storedConns, listErr = repos.Connections.ListProviderConnections(context.Background(), "user:alice", true)
		return listErr
	})
	if err != nil || len(storedConns) != 1 {
		t.Fatalf("expected 1 stored connection for alice, got %+v (%v)", storedConns, err)
	}
	storedJSON, _ := json.Marshal(storedConns)
	if strings.Contains(string(storedJSON), rawSecret) {
		t.Fatalf("raw credential leaked into Postgres user_provider_connections: %s", string(storedJSON))
	}

	// 3. GET /api/v1/auth/providers returns alice's connection, and bob sees 0 (cross-user isolation).
	aliceProvReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/auth/providers", nil)
	setProxyHeaders(aliceProvReq, "alice", "eng", "")
	resp, err = srv.Client().Do(aliceProvReq)
	if err != nil {
		t.Fatalf("alice providers GET: %v", err)
	}
	var aliceProvs struct {
		Total     int                     `json:"total"`
		Providers []ProviderConnectionDTO `json:"providers"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&aliceProvs)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || aliceProvs.Total != 1 || aliceProvs.Providers[0].Provider != "claude-sub" {
		t.Fatalf("unexpected alice providers: %+v", aliceProvs)
	}

	bobProvReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/auth/providers", nil)
	setProxyHeaders(bobProvReq, "bob", "eng", "")
	resp, err = srv.Client().Do(bobProvReq)
	if err != nil {
		t.Fatalf("bob providers GET: %v", err)
	}
	var bobProvs struct {
		Total int `json:"total"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&bobProvs)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || bobProvs.Total != 0 {
		t.Fatalf("expected 0 providers for bob, got %+v", bobProvs)
	}

	// 4. GET /api/v1/models aggregates acp-gateway catalog + alice's connected personal provider.
	modelsReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/models", nil)
	setProxyHeaders(modelsReq, "alice", "eng", "")
	resp, err = srv.Client().Do(modelsReq)
	if err != nil {
		t.Fatalf("models GET: %v", err)
	}
	var modelsResp ModelsResponse
	_ = json.NewDecoder(resp.Body).Decode(&modelsResp)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(modelsResp.Models) != 2 || len(modelsResp.ConnectedProviders) != 1 {
		t.Fatalf("unexpected models response: status=%d body=%+v", resp.StatusCode, modelsResp)
	}

	// 5. POST /api/v1/auth/revoke revokes in acp-gateway and marks revoked in store.
	revReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/auth/revoke", strings.NewReader(`{"provider":"claude-sub"}`))
	revReq.Header.Set("Content-Type", "application/json")
	setProxyHeaders(revReq, "alice", "eng", srv.URL)
	resp, err = srv.Client().Do(revReq)
	if err != nil {
		t.Fatalf("revoke POST: %v", err)
	}
	var revResp map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&revResp)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || revResp["revoked"] != true {
		t.Fatalf("unexpected revoke response: status=%d body=%+v", resp.StatusCode, revResp)
	}

	// After revoke, GET /api/v1/auth/providers (without include_revoked) returns 0;
	// GET /api/v1/models no longer includes claude-sub.
	modelsReq2, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/models", nil)
	setProxyHeaders(modelsReq2, "alice", "eng", "")
	resp, err = srv.Client().Do(modelsReq2)
	if err != nil {
		t.Fatalf("models GET after revoke: %v", err)
	}
	var modelsResp2 ModelsResponse
	_ = json.NewDecoder(resp.Body).Decode(&modelsResp2)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(modelsResp2.Models) != 1 || len(modelsResp2.ConnectedProviders) != 0 {
		t.Fatalf("expected 1 org model and 0 connected providers after revoke, got %+v", modelsResp2)
	}

	// 6. GET /api/v1/providers/supported requires auth and serves the canonical Go provider catalog.
	unauthSupReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/providers/supported", nil)
	unauthSupResp, err := srv.Client().Do(unauthSupReq)
	if err != nil {
		t.Fatalf("unauth supported providers GET: %v", err)
	}
	_ = unauthSupResp.Body.Close()
	if unauthSupResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/providers/supported = %d, want 401", unauthSupResp.StatusCode)
	}

	supReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/providers/supported", nil)
	setProxyHeaders(supReq, "alice", "eng", "")
	supResp, err := srv.Client().Do(supReq)
	if err != nil {
		t.Fatalf("supported providers GET: %v", err)
	}
	var supDoc struct {
		Providers []domain.SupportedProvider `json:"providers"`
		Total     int                        `json:"total"`
	}
	_ = json.NewDecoder(supResp.Body).Decode(&supDoc)
	_ = supResp.Body.Close()
	if supResp.StatusCode != http.StatusOK || supDoc.Total != len(domain.SupportedProviders()) || supDoc.Total < 3 {
		t.Fatalf("unexpected supported providers response: status=%d doc=%+v", supResp.StatusCode, supDoc)
	}
	for _, sp := range supDoc.Providers {
		if sp.Ready {
			t.Fatalf("expected unconfigured provider %q to report ready=false, got true", sp.ID)
		}
	}

	// 7. Configuring an enabled route + connection flips ready=true (and api_key_optional needs only a route).
	err = st.WithTx(context.Background(), testTenantID, func(repos store.Repos) error {
		if _, err := repos.Catalog.CreateProviderRoute(context.Background(), domain.ProviderRoute{
			ID:          "rt-deepinfra",
			Alias:       "build",
			Provider:    "deepinfra",
			Model:       "deepseek-ai/DeepSeek-V4.1-Flash-1214",
			BillingMode: "api",
			Priority:    10,
			Enabled:     true,
		}); err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateProviderRoute(context.Background(), domain.ProviderRoute{
			ID:          "rt-local",
			Alias:       "local",
			Provider:    "custom-openai",
			Model:       "qwen3-coder",
			BillingMode: "local",
			Priority:    10,
			Enabled:     true,
		}); err != nil {
			return err
		}
		_, err := repos.Connections.UpsertProviderConnection(context.Background(), domain.UserProviderConnection{
			Principal: "user:alice",
			Provider:  "deepinfra",
			Status:    domain.ProviderConnectionConnected,
			Scopes:    []string{"org"},
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed routes/connection: %v", err)
	}
	supReq2, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/providers/supported", nil)
	setProxyHeaders(supReq2, "alice", "eng", "")
	supResp2, err := srv.Client().Do(supReq2)
	if err != nil {
		t.Fatalf("supported providers GET 2: %v", err)
	}
	var supDoc2 struct {
		Providers []domain.SupportedProvider `json:"providers"`
	}
	_ = json.NewDecoder(supResp2.Body).Decode(&supDoc2)
	_ = supResp2.Body.Close()
	readyByID := map[string]bool{}
	for _, sp := range supDoc2.Providers {
		readyByID[sp.ID] = sp.Ready
	}
	if !readyByID["deepinfra"] || !readyByID["custom-openai"] || readyByID["antigravity"] {
		t.Fatalf("unexpected provider readiness map: %+v", readyByID)
	}
}

func TestHTTPACPGatewayClientScrubsSecretsOnError(t *testing.T) {
	rawCred := "sk-secret-provider-key-999"
	gwToken := "gw-token-888"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("echoing " + rawCred + " and " + gwToken))
	}))
	defer srv.Close()

	client, err := NewHTTPACPGatewayClient(HTTPACPGatewayConfig{
		BaseURL:      srv.URL,
		ControlToken: gwToken,
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPACPGatewayClient: %v", err)
	}
	_, err = client.ConnectProvider(context.Background(), GatewayConnectProviderRequest{
		Principal:  "user:alice",
		Provider:   "claude-sub",
		Credential: rawCred,
	})
	if err == nil {
		t.Fatal("expected error on HTTP 500")
	}
	if strings.Contains(err.Error(), rawCred) || strings.Contains(err.Error(), gwToken) {
		t.Fatalf("gateway error leaked secrets: %v", err)
	}
}
