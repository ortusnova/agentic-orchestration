package romcp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type staticAuth struct {
	id Identity
}

func (a staticAuth) Authenticate(_ context.Context, _ string, _ *http.Request) (Identity, *AuthError) {
	return a.id, nil
}

func TestROMCP_MultiTenantFailClosedAndPropagation(t *testing.T) {
	var (
		gotGoalsTenant string
		gotGoalsID     Identity
		gotPlanTenant  string
		gotSpendTenant string
		providerCalls  int
	)
	planning := &stubPlanningProvider{
		goalsFn: func(ctx context.Context, _ string, _ int) (any, error) {
			providerCalls++
			gotGoalsTenant = TenantIDFromContext(ctx)
			gotGoalsID, _ = IdentityFromContext(ctx)
			return map[string]any{"goals": []any{}}, nil
		},
		planStatusFn: func(ctx context.Context, _, _ string, _ int) (any, error) {
			providerCalls++
			gotPlanTenant = TenantIDFromContext(ctx)
			return map[string]any{"changes": []any{}}, nil
		},
	}

	auth := &IntrospectAuthenticator{
		IdentityHeader: DefaultIdentityHeader,
		InternalTokens: []secret.Secret{secret.New("static-internal-secret")},
		Introspect: func(_ context.Context, token string) (*TokenGrant, error) {
			switch token {
			case "tok-tenant-a":
				return &TokenGrant{
					TenantID:     "tenant-a",
					Job:          "ONS-101",
					Attempt:      2,
					Flow:         "mcp",
					WorkstreamID: "ws-a",
				}, nil
			case "tok-empty-tenant":
				return &TokenGrant{
					Job:     "ONS-102",
					Attempt: 1,
					Flow:    "mcp",
				}, nil
			default:
				return nil, nil
			}
		},
	}

	router, err := NewRouter(Config{
		Authenticator: auth,
		FactoryState: FactoryStateConfig{
			PlanningProvider: planning,
			EgressUsageProvider: func(ctx context.Context, _, _ string) (any, error) {
				providerCalls++
				gotSpendTenant = TenantIDFromContext(ctx)
				return map[string]any{"ok": true}, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	// 1. Introspected token without tenant_id fails closed 403 in multi-tenant mode.
	rec, rpc := doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "w1", "tok-empty-tenant", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusForbidden || rpc.Error == nil {
		t.Fatalf("empty tenant_id status=%d rpcErr=%+v, want 403", rec.Code, rpc.Error)
	}

	// 2. Unscoped static InternalTokens without verified tenant context fails closed 403.
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "", "static-internal-secret", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusForbidden || rpc.Error == nil {
		t.Fatalf("unscoped internal token status=%d rpcErr=%+v, want 403", rec.Code, rpc.Error)
	}
	if providerCalls != 0 {
		t.Fatalf("provider called %d times on refused requests, want 0", providerCalls)
	}

	// 3. Introspected token with tenant_id succeeds and propagates TenantID & Identity into providers.
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "w1", "tok-tenant-a", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("tenant-a get_goals status=%d rpcErr=%+v, want 200", rec.Code, rpc.Error)
	}
	if gotGoalsTenant != "tenant-a" || gotGoalsID.TenantID != "tenant-a" || gotGoalsID.Job != "ONS-101" {
		t.Fatalf("propagated goals tenant=%q id=%+v, want tenant-a/ONS-101", gotGoalsTenant, gotGoalsID)
	}

	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "w1", "tok-tenant-a", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "get_egress_spend", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("tenant-a get_egress_spend status=%d rpcErr=%+v, want 200", rec.Code, rpc.Error)
	}
	if gotSpendTenant != "tenant-a" {
		t.Fatalf("propagated egress spend tenant=%q, want tenant-a", gotSpendTenant)
	}

	// 4. Static InternalTokens paired with verified tenant context succeeds and propagates tenant_id.
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "get_plan_status", "arguments": map[string]any{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp/ro/factory-state", bytes.NewReader(body))
	req = req.WithContext(ContextWithTenantID(req.Context(), "tenant-b"))
	req.Header.Set("Authorization", "Bearer static-internal-secret")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("scoped internal token status=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	if gotPlanTenant != "tenant-b" {
		t.Fatalf("propagated plan status tenant=%q, want tenant-b", gotPlanTenant)
	}

	// 4b. Static InternalTokens with explicit X-Tenant-ID header (e.g. steward-worker)
	//     succeeds and propagates tenant_id; malformed X-Tenant-ID fails closed 403.
	gotPlanTenant = ""
	hdrReq := httptest.NewRequest(http.MethodPost, "/mcp/ro/factory-state", bytes.NewReader(body))
	hdrReq.Header.Set("Authorization", "Bearer static-internal-secret")
	hdrReq.Header.Set("X-Tenant-ID", "tenant-c")
	hdrReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, hdrReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("header-scoped internal token status=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	if gotPlanTenant != "tenant-c" {
		t.Fatalf("propagated header tenant=%q, want tenant-c", gotPlanTenant)
	}

	badHdrReq := httptest.NewRequest(http.MethodPost, "/mcp/ro/factory-state", bytes.NewReader(body))
	badHdrReq.Header.Set("Authorization", "Bearer static-internal-secret")
	badHdrReq.Header.Set("X-Tenant-ID", "../escape")
	badHdrReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, badHdrReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("malformed X-Tenant-ID internal token status=%d, want 403", rec.Code)
	}

	// 5. Defense-in-depth: Server.ServeHTTP rejects empty Identity.TenantID in multi-tenant mode
	//    even when a custom Authenticator omits TenantID.
	srv, err := NewFactoryStateServer(FactoryStateConfig{
		Authenticator:    staticAuth{id: Identity{Worker: "custom", Flow: "mcp"}},
		PlanningProvider: planning,
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "w1", "any", map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/list",
	})
	if rec.Code != http.StatusForbidden || rpc.Error == nil {
		t.Fatalf("server defense-in-depth status=%d rpcErr=%+v, want 403", rec.Code, rpc.Error)
	}
}

func TestROMCP_SingleTenantDefaultAndExplicitOverride(t *testing.T) {
	var seenTenants []string
	planning := &stubPlanningProvider{
		goalsFn: func(ctx context.Context, _ string, _ int) (any, error) {
			seenTenants = append(seenTenants, TenantIDFromContext(ctx))
			return map[string]any{"goals": []any{}}, nil
		},
		planStatusFn: func(ctx context.Context, _, _ string, _ int) (any, error) {
			seenTenants = append(seenTenants, TenantIDFromContext(ctx))
			return map[string]any{"changes": []any{}}, nil
		},
	}

	auth := &IntrospectAuthenticator{
		IdentityHeader: DefaultIdentityHeader,
		InternalTokens: []secret.Secret{secret.New("static-internal-secret")},
		Introspect: func(_ context.Context, token string) (*TokenGrant, error) {
			switch token {
			case "tok-no-tenant":
				return &TokenGrant{Job: "ONS-1", Attempt: 1, Flow: "mcp"}, nil
			case "tok-explicit":
				return &TokenGrant{TenantID: "acme", Job: "ONS-2", Attempt: 1, Flow: "mcp"}, nil
			default:
				return nil, nil
			}
		},
	}

	router, err := NewRouter(Config{
		Authenticator: auth,
		FactoryState: FactoryStateConfig{
			PlanningProvider: planning,
		},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	// Token without tenant_id always fails closed 403.
	rec, _ := doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "w1", "tok-no-tenant", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing tenant token status=%d, want 403", rec.Code)
	}

	// Unscoped internal token without verified tenant context fails closed 403.
	rec, _ = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "", "static-internal-secret", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "get_plan_status", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unscoped internal token status=%d, want 403", rec.Code)
	}

	// Explicit tenant_id on token grant succeeds and propagates to provider context.
	rec, rpc := doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "w1", "tok-explicit", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("explicit tenant token status=%d rpcErr=%+v", rec.Code, rpc.Error)
	}
	if len(seenTenants) != 1 || seenTenants[0] != "acme" {
		t.Fatalf("seenTenants=%v, want [acme]", seenTenants)
	}
}
