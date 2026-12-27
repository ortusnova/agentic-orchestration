package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type recordingSubagentDispatcher struct {
	mu   sync.Mutex
	reqs []apihttp.TaskDispatchRequest
}

func (d *recordingSubagentDispatcher) DispatchTask(_ context.Context, req apihttp.TaskDispatchRequest) (apihttp.TaskDispatchReceipt, error) {
	d.mu.Lock()
	d.reqs = append(d.reqs, req)
	d.mu.Unlock()
	return apihttp.TaskDispatchReceipt{
		WorkflowRunID:   "run-" + req.TaskID,
		HatchetStatus:   "QUEUED",
		Status:          domain.WorkstreamStatusQueued,
		DispatchBackend: "hatchet",
	}, nil
}

func (d *recordingSubagentDispatcher) GetTaskStatus(_ context.Context, _, _ string, _ apihttp.TraceContext) (apihttp.TaskLiveStatus, error) {
	return apihttp.TaskLiveStatus{Status: domain.WorkstreamStatusRunning}, nil
}

func (d *recordingSubagentDispatcher) CancelTask(_ context.Context, _, _, _ string, _ apihttp.TraceContext) error {
	return nil
}

// TestSubagentDelegationMultiTenantAndPerUserIsolation proves end-to-end across
// real acpgateway.Gateway + real OpenBao KV v2 isolation + inProcessACPClient +
// RemoteTaskService + /mcp/remote that:
//   - Any configured provider/model (acp-sub personal antigravity OR pi-http org anthropic)
//     can be discovered via list_providers and delegated via dispatch_task.
//   - Personal subscriptions (antigravity) require explicit opt_in_autonomous AND stay
//     strictly isolated per (tenant_id, user_id): neither another user in the same tenant
//     nor the same user in another tenant can discover or delegate to Alice's antigravity.
func TestSubagentDelegationMultiTenantAndPerUserIsolation(t *testing.T) {
	// 1. Fake OpenBao KV v2 containing ONLY tenant-a / user:alice / antigravity (opted in)
	//    and tenant-a / user:bob / antigravity (NOT opted in for autonomous delegation).
	baoSecrets := map[string]map[string]any{
		"/v1/secret/data/tenants/tenant-a/users/alice/antigravity": {
			"data": map[string]any{
				"account":          "alice@example.com",
				"allow_delegation": true,
				"files":            map[string]any{"oauth.json": `{"ok":true}`},
			},
			"metadata": map[string]any{"version": 1},
		},
		"/v1/secret/data/tenants/tenant-a/users/bob/antigravity": {
			"data": map[string]any{
				"account":          "bob@example.com",
				"allow_delegation": false,
				"files":            map[string]any{"oauth.json": `{"ok":true}`},
			},
			"metadata": map[string]any{"version": 1},
		},
	}
	baoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != "test-bao-token" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if doc, ok := baoSecrets[r.URL.Path]; ok {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": doc})
			return
		}
		http.NotFound(w, r)
	}))
	defer baoSrv.Close()

	// 2. Real acpgateway.Gateway configured with both personal acp-sub (antigravity)
	//    and org pi-http (anthropic) providers.
	policyJSON := `{
		"default_policy": "build",
		"agents": {
			"agy": {
				"provider": "antigravity",
				"adapter": "acp-sub",
				"driver": "agy",
				"binary": "agy",
				"scope": "personal",
				"billing_mode": "subscription",
				"models": ["gemini-4-neon-high", "claude-opus-5-5-high"]
			},
			"anthropic-pi": {
				"provider": "anthropic",
				"adapter": "pi-http",
				"driver": "pi-http",
				"scope": "org",
				"billing_mode": "api",
				"egress_url": "http://127.0.0.1:7691",
				"models": ["claude-opus-5-5"]
			}
		},
		"policies": {
			"build": {"agent": "anthropic-pi", "model": "claude-opus-5-5"}
		}
	}`
	pol, err := acpgateway.ParsePolicy([]byte(policyJSON), nil)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	acpGW, err := acpgateway.New(acpgateway.Config{
		ControlPlaneURL: "http://127.0.0.1:8793",
		ControlToken:    secret.New("ctrl-secret"),
		PolicyStore:     acpgateway.NewPolicyStore(pol, nil),
		OpenBao: acpgateway.OpenBaoConfig{
			Addr:             baoSrv.URL,
			Token:            secret.New("test-bao-token"),
			AllowHTTP:        true,
			HydrationBaseDir: t.TempDir(),
		},
	}, nil)
	if err != nil {
		t.Fatalf("acpgateway.New: %v", err)
	}
	defer acpGW.Close()

	// 3. Tenant-isolated SQLite store with tenant-a and tenant-b + forward-auth authenticator.
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{
		SQLitePath: filepath.Join(t.TempDir(), "subagent.db"),
	})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	if err := st.System(ctx, func(sys system.Repos) error {
		for _, tid := range []domain.TenantID{"tenant-a", "tenant-b"} {
			if _, cerr := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     tid,
				Slug:   string(tid),
				Name:   string(tid),
				Status: domain.TenantStatusActive,
			}); cerr != nil {
				return cerr
			}
		}
		for _, m := range []domain.TenantMembership{
			{Issuer: "authentik_proxy", Subject: "alice", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator}},
			{Issuer: "authentik_proxy", Subject: "bob", TenantID: "tenant-a", Roles: []domain.Role{domain.RoleOperator}},
			{Issuer: "authentik_proxy", Subject: "alice", TenantID: "tenant-b", Roles: []domain.Role{domain.RoleOperator}},
		} {
			if _, merr := sys.Tenants.UpsertMembership(ctx, m); merr != nil {
				return merr
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants/memberships: %v", err)
	}

	auth, err := apihttp.NewAuthenticator(apihttp.AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32", "192.0.2.0/24"},
		Proxy: apihttp.ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ao-operator"},
		},
		SystemStore: st,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	wcCat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("workclass.LoadPresets: %v", err)
	}

	disp := &recordingSubagentDispatcher{}
	acpClient := &inProcessACPClient{gw: acpGW, controlToken: "ctrl-secret"}
	svc := apihttp.NewRemoteTaskService(apihttp.RemoteTaskConfig{
		Store:           st,
		Catalog:         wcCat,
		Dispatcher:      disp,
		ProviderCatalog: acpClient,
	})

	mux := http.NewServeMux()
	apihttp.RegisterMCPRoutes(mux, auth, apihttp.MCPRouteDeps{RemoteTasks: svc})

	callAs := func(user, tenant string, rpcPayload map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		raw, _ := json.Marshal(rpcPayload)
		req := httptest.NewRequest(http.MethodPost, "/mcp/remote", bytes.NewReader(raw))
		req.RemoteAddr = "127.0.0.1:43210"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "http://"+req.Host)
		req.Header.Set("X-authentik-username", user)
		req.Header.Set("X-authentik-uid", user)
		req.Header.Set("X-authentik-groups", "ao-operator")
		req.Header.Set("X-Tenant-ID", tenant)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// Alice in tenant-a sees BOTH personal antigravity (opted in) AND org anthropic.
	recAliceList := callAs("alice", "tenant-a", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "list_providers", "arguments": map[string]any{}},
	})
	if recAliceList.Code != http.StatusOK {
		t.Fatalf("alice list_providers = %d: %s", recAliceList.Code, recAliceList.Body.String())
	}
	if !strings.Contains(recAliceList.Body.String(), `"antigravity"`) || !strings.Contains(recAliceList.Body.String(), `"anthropic"`) {
		t.Fatalf("alice should see antigravity and anthropic, got: %s", recAliceList.Body.String())
	}

	// Alice can delegate subagent tasks to BOTH antigravity (acp-sub) and anthropic (pi-http).
	for _, tc := range []struct{ prov, model string }{
		{"antigravity", "gemini-4-neon-high"},
		{"anthropic", "claude-opus-5-5"},
	} {
		rec := callAs("alice", "tenant-a", map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{
				"name": "dispatch_task",
				"arguments": map[string]any{
					"workclass": "research-spike",
					"title":     "Delegate to " + tc.prov,
					"prompt":    "Run analysis",
					"provider":  tc.prov,
					"model":     tc.model,
				},
			},
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("alice dispatch_task(%s) = %d: %s", tc.prov, rec.Code, rec.Body.String())
		}
	}

	// Bob in tenant-a (opt_in_autonomous=false) sees anthropic ONLY, NOT antigravity, and cannot delegate to antigravity.
	recBobList := callAs("bob", "tenant-a", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "list_providers", "arguments": map[string]any{}},
	})
	if recBobList.Code != http.StatusOK {
		t.Fatalf("bob list_providers = %d: %s", recBobList.Code, recBobList.Body.String())
	}
	if strings.Contains(recBobList.Body.String(), `"antigravity"`) {
		t.Fatalf("bob must NOT see non-opted-in antigravity: %s", recBobList.Body.String())
	}
	recBobDeny := callAs("bob", "tenant-a", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     "Bob tries antigravity",
				"provider":  "antigravity",
				"model":     "gemini-4-neon-high",
			},
		},
	})
	if recBobDeny.Code != http.StatusForbidden || !strings.Contains(recBobDeny.Body.String(), "provider_not_authorized") {
		t.Fatalf("bob dispatch_task(antigravity) expected 403 provider_not_authorized, got %d: %s", recBobDeny.Code, recBobDeny.Body.String())
	}

	// Alice in tenant-b MUST NOT see tenant-a's antigravity credential (strict cross-tenant isolation).
	recCrossTenant := callAs("alice", "tenant-b", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     "Cross-tenant antigravity attempt",
				"provider":  "antigravity",
				"model":     "gemini-4-neon-high",
			},
		},
	})
	if recCrossTenant.Code != http.StatusForbidden || !strings.Contains(recCrossTenant.Body.String(), "provider_not_authorized") {
		t.Fatalf("tenant-b alice dispatch_task(antigravity) expected 403 provider_not_authorized, got %d: %s", recCrossTenant.Code, recCrossTenant.Body.String())
	}
}
