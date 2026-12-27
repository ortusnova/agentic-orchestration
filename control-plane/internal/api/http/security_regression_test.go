package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

func TestSecurityRegression_EmptyTrustedProxyCIDRsFailsClosed(t *testing.T) {
	// Startup/config validation must fail closed when TrustProxyHeaders is enabled
	// without explicit TrustedProxyCIDRs.
	_, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ops"},
		},
	})
	if err == nil {
		t.Fatal("expected NewAuthenticator to fail closed when TrustProxyHeaders=true and TrustedProxyCIDRs is empty")
	}

	// Runtime guard also fails closed even if struct fields were mutated.
	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ops"},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	auth.cfg.trustedProxyNets = nil
	req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.RemoteAddr = "10.0.0.5:1234"
	if auth.isTrustedProxyRequest(req) {
		t.Fatal("expected isTrustedProxyRequest to return false when trustedProxyNets is empty")
	}
}

func TestSecurityRegression_ProxyAuthCSRFFailsClosedWithoutOriginOrReferer(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	handler := auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	// Proxy-auth POST with neither Origin nor Referer MUST be rejected (403 csrf_forbidden).
	noHeadersReq := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/action", strings.NewReader(`{}`))
	noHeadersReq.RemoteAddr = "10.0.0.10:5000"
	noHeadersReq.Header.Set("X-authentik-username", "alice")
	noHeadersReq.Header.Set("X-authentik-groups", "approvers")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, noHeadersReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("proxy-auth POST without Origin/Referer = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// Same-origin Origin header passes cleanly.
	withOriginReq := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/action", strings.NewReader(`{}`))
	withOriginReq.RemoteAddr = "10.0.0.10:5000"
	withOriginReq.Header.Set("X-authentik-username", "alice")
	withOriginReq.Header.Set("X-authentik-groups", "approvers")
	withOriginReq.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	withOriginReq.Header.Set("Origin", "https://ao.example.com")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, withOriginReq)
	if rec2.Code != http.StatusOK {
		t.Fatalf("proxy-auth POST with same-origin Origin = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
}

func TestSecurityRegression_NonExistentClaimTenantRejected(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	auth, err := NewAuthenticator(AuthConfig{
		SystemStore:       st,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			OperatorGroups: []string{"ops"},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)

	// Claiming a non-existent tenant in MultiTenant mode MUST fail closed with 403.
	req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.RemoteAddr = "10.0.0.9:1234"
	req.Header.Set("X-authentik-username", "mallory")
	req.Header.Set("X-authentik-groups", "ops")
	req.Header.Set("X-Authentik-Tenant-ID", "ghost-tenant-does-not-exist")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-existent claim tenant status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
}

func TestSecurityRegression_CallbackServicePrincipalLacksApproverRole(t *testing.T) {
	p := callbackServicePrincipal("isess-123", domain.TenantID("tenant-a"))
	if p.CanApprove() {
		t.Fatalf("callbackServicePrincipal MUST NOT hold RoleApprover: roles=%+v", p.Roles)
	}
	if !p.CanOperate() {
		t.Fatalf("callbackServicePrincipal should hold RoleOperator: roles=%+v", p.Roles)
	}
	if !isSessionCallbackPrincipal(p, "isess-123") {
		t.Fatal("expected callback principal to match its own session ID")
	}
	if isSessionCallbackPrincipal(p, "isess-other") {
		t.Fatal("callback principal must NOT match another session ID")
	}
}

func TestSecurityRegression_ApprovalPolicyMFAAndRejectReasonEnforced(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	auth, err := NewAuthenticator(AuthConfig{
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	const gateID = "gate-mfa-reason-1"
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		_, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-mfa-1",
			GateID:       gateID,
			Kind:         domain.AttentionKindHITLGate,
			Title:        "High risk deploy",
			DecisionMode: domain.DecisionModeRuntimeHITL,
		})
		return err
	}); err != nil {
		t.Fatalf("seed attention item: %v", err)
	}

	mux := http.NewServeMux()
	RegisterAORoutes(mux, auth, AORouteDeps{
		Store:                  st,
		RequireMFAForApprovals: true,
		RequireReasonOnReject:  true,
	})
	if _, err := RegisterWorkLedgerRoutes(mux, WorkLedgerConfig{
		Auth:                  auth,
		Store:                 st,
		RequireMFA:            true,
		RequireReasonOnReject: true,
	}); err != nil {
		t.Fatalf("RegisterWorkLedgerRoutes: %v", err)
	}

	// 1. POST /api/v1/inbox MUST enforce RequireMFA (reject approver without MFA AMR).
	inboxNoMFA := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/v1/inbox", strings.NewReader(`{"kind":"hitl_gate","title":"Manual gate"}`))
	inboxNoMFA.RemoteAddr = "10.0.0.1:443"
	inboxNoMFA.Header.Set("X-authentik-username", "alice")
	inboxNoMFA.Header.Set("X-authentik-groups", "approvers")
	inboxNoMFA.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	inboxNoMFA.Header.Set("Origin", "https://ao.example.com")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, inboxNoMFA)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST /api/v1/inbox without MFA = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Rejecting a gate WITH MFA but EMPTY reason MUST fail when RequireReasonOnReject=true.
	rejNoReason := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/ao/gates/"+gateID+"/decision", strings.NewReader(`{"decision":"reject","reason":""}`))
	rejNoReason.RemoteAddr = "10.0.0.1:443"
	rejNoReason.Header.Set("X-authentik-username", "alice")
	rejNoReason.Header.Set("X-authentik-groups", "approvers")
	rejNoReason.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	rejNoReason.Header.Set("X-authentik-amr", "mfa,hwk")
	rejNoReason.Header.Set("Origin", "https://ao.example.com")
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, rejNoReason)
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("reject gate with empty reason = %d, want 400; body=%s", rec2.Code, rec2.Body.String())
	}

	// 3. Rejecting WITH MFA AND non-empty reason succeeds.
	rejWithReason := httptest.NewRequest(http.MethodPost, "https://ao.example.com/api/ao/gates/"+gateID+"/decision", strings.NewReader(`{"decision":"reject","reason":"insufficient rollback plan"}`))
	rejWithReason.RemoteAddr = "10.0.0.1:443"
	rejWithReason.Header.Set("X-authentik-username", "alice")
	rejWithReason.Header.Set("X-authentik-groups", "approvers")
	rejWithReason.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	rejWithReason.Header.Set("X-authentik-amr", "mfa,hwk")
	rejWithReason.Header.Set("Origin", "https://ao.example.com")
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, rejWithReason)
	if rec3.Code != http.StatusOK {
		t.Fatalf("reject gate with MFA and reason = %d, want 200; body=%s", rec3.Code, rec3.Body.String())
	}
}

func TestSecurityRegression_BoundaryProposalsFailClosedInMultiTenant(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	svc := NewStoreBoundaryProposalService(st)
	if _, err := svc.ListBoundaryProposals(ctx, "", false); err == nil {
		t.Fatal("expected ListBoundaryProposals without tenant context in multi-tenant mode to fail closed")
	}
}

func TestSecurityRegression_RemoteTasksSSESubscriberTenantIsolation(t *testing.T) {
	svc := NewRemoteTaskService(RemoteTaskConfig{})
	chA, unsubA := svc.subscribe(domain.TenantID("tenant-a"), "ws-shared")
	defer unsubA()
	chB, unsubB := svc.subscribe(domain.TenantID("tenant-b"), "ws-shared")
	defer unsubB()

	svc.PublishEventForTenant(domain.TenantID("tenant-a"), "ws-shared", TaskEvent{Seq: 1, Event: "status", Data: map[string]any{"msg": "secret-a"}})

	select {
	case ev := <-chA:
		if ev.Data["msg"] != "secret-a" {
			t.Fatalf("tenant-a got unexpected event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("tenant-a did not receive its own event")
	}

	select {
	case ev := <-chB:
		t.Fatalf("CROSS-TENANT SSE LEAK: tenant-b received tenant-a event: %+v", ev)
	case <-time.After(50 * time.Millisecond):
		// Expected: tenant-b receives nothing.
	}
}

func TestSecurityRegression_WorkClassCatalogValidationAndPUTEndpoints(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "approver-tok",
				Subject:  "sub-app",
				Username: "alice",
				TenantID: testTenantID,
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	mux := http.NewServeMux()
	RegisterCatalogRoutes(mux, auth, CatalogRouteDeps{Store: st})

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(method, path, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer approver-tok")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// Reject malformed budgets, invalid gates, unknown fields, and mandatory protected-path weakening fail-closed.
	badPayloads := []map[string]any{
		{"name": "bad-budget", "config_json": `{"budget":{"max_usd":-10}}`},
		{"name": "bad-gate", "config_json": `{"gates":{"pre_execute":"bypass_all"}}`},
		{"name": "weaken-secrets", "config_json": `{"scope":{"remove_protected_paths":["**/secrets/**"]}}`},
		{"name": "unknown-field", "config_json": `{"evil_flag":true}`},
	}
	for _, p := range badPayloads {
		rec := doReq(http.MethodPost, "/api/v1/catalog/workclasses", p)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for invalid workclass %v, got %d: %s", p["name"], rec.Code, rec.Body.String())
		}
	}

	// Valid workclass override creates and updates via PUT.
	rec := doReq(http.MethodPost, "/api/v1/catalog/workclasses", map[string]any{
		"name":        "autonomous-feature",
		"description": "Tighter budget",
		"config_json": `{"budget":{"max_usd":15,"concurrency":2}}`,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST valid workclass = %d: %s", rec.Code, rec.Body.String())
	}
	var created struct {
		WorkClass domain.WorkClassRecord `json:"workclass"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	// PUT with invalid policy fails closed.
	recBadPut := doReq(http.MethodPut, "/api/v1/catalog/workclasses/"+created.WorkClass.ID, map[string]any{
		"name":        "autonomous-feature",
		"config_json": `{"scope":{"remove_protected_paths":[".github/CODEOWNERS"]}}`,
	})
	if recBadPut.Code != http.StatusBadRequest {
		t.Fatalf("PUT weakening CODEOWNERS = %d, want 400", recBadPut.Code)
	}

	// Valid PUT updates workclass cleanly.
	recGoodPut := doReq(http.MethodPut, "/api/v1/catalog/workclasses/"+created.WorkClass.ID, map[string]any{
		"name":        "autonomous-feature",
		"description": "Updated budget",
		"config_json": `{"budget":{"max_usd":12,"concurrency":3}}`,
	})
	if recGoodPut.Code != http.StatusOK {
		t.Fatalf("PUT valid workclass = %d: %s", recGoodPut.Code, recGoodPut.Body.String())
	}

	// Verify TenantWorkClassResolver compiles the tenant's DB override onto the catalog.
	resolver := NewTenantWorkClassResolver(st, nil)
	cat, err := resolver.ResolveCatalog(ctx, testTenantID)
	if err != nil {
		t.Fatalf("ResolveCatalog: %v", err)
	}
	wc, ok := cat.Get("autonomous-feature")
	if !ok || wc.Budget.MaxUSD != 12 || wc.Budget.Concurrency != 3 {
		t.Fatalf("expected DB workclass override max_usd=12 concurrency=3, got ok=%v wc=%+v", ok, wc)
	}
}

func TestSecurityRegression_TenantsAndMembershipsAPI(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "acme", Slug: "acme", Name: "Acme", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "beta", Slug: "beta", Name: "Beta", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SystemStore: st,
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "acme-approver",
				Subject:  "sub-acme",
				Username: "alice",
				TenantID: "acme",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
			{
				Token:    "acme-op",
				Subject:  "sub-op",
				Username: "bob",
				TenantID: "acme",
				Roles:    []domain.Role{domain.RoleOperator},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	RegisterTenantRoutes(mux, auth, TenantRouteDeps{SystemStore: st})

	doReq := func(method, path, tok string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("Authorization", "Bearer "+tok)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// GET /api/me surfaces accessible tenants.
	recMe := doReq(http.MethodGet, "/api/me", "acme-approver", nil)
	if recMe.Code != http.StatusOK {
		t.Fatalf("GET /api/me = %d: %s", recMe.Code, recMe.Body.String())
	}
	var me meResponse
	_ = json.Unmarshal(recMe.Body.Bytes(), &me)
	if len(me.Tenants) != 1 || me.Tenants[0].ID != "acme" {
		t.Fatalf("expected /api/me tenants=[acme], got %+v", me.Tenants)
	}

	// GET /api/v1/tenants lists accessible tenants.
	recList := doReq(http.MethodGet, "/api/v1/tenants", "acme-op", nil)
	if recList.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/tenants = %d: %s", recList.Code, recList.Body.String())
	}

	// Operator cannot create tenants or manage memberships.
	if rec := doReq(http.MethodPost, "/api/v1/tenants", "acme-op", map[string]any{"id": "gamma", "name": "Gamma"}); rec.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/v1/tenants = %d, want 403", rec.Code)
	}

	// Tenant A approver CANNOT suspend or overwrite Tenant B via POST /api/v1/tenants (cross-tenant DoS blocked).
	if rec := doReq(http.MethodPost, "/api/v1/tenants", "acme-approver", map[string]any{
		"id": "beta", "name": "Hacked Beta", "status": "suspended",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("acme approver POST /api/v1/tenants for beta = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	// Verify beta remains active and unmodified in the DB.
	var betaAfter domain.Tenant
	if err := st.System(context.Background(), func(sys system.Repos) error {
		var gErr error
		betaAfter, gErr = sys.Tenants.GetTenant(context.Background(), "beta")
		return gErr
	}); err != nil {
		t.Fatalf("GetTenant(beta): %v", err)
	}
	if betaAfter.Status != domain.TenantStatusActive || betaAfter.Name != "Beta" {
		t.Fatalf("beta tenant was mutated by acme approver: %+v", betaAfter)
	}

	// Tenant A approver CANNOT provision an arbitrary new tenant or change own tenant status.
	if rec := doReq(http.MethodPost, "/api/v1/tenants", "acme-approver", map[string]any{
		"id": "gamma", "name": "Gamma",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("acme approver POST /api/v1/tenants for new gamma = %d, want 403", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v1/tenants", "acme-approver", map[string]any{
		"id": "acme", "name": "Acme", "status": "suspended",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("acme approver suspending own tenant = %d, want 403", rec.Code)
	}
	// Tenant A approver CAN update own tenant display name while keeping status unchanged.
	if rec := doReq(http.MethodPost, "/api/v1/tenants", "acme-approver", map[string]any{
		"id": "acme", "name": "Acme Corp",
	}); rec.Code != http.StatusOK {
		t.Fatalf("acme approver updating own tenant name = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Approver in acme CANNOT manage beta memberships (cross-tenant escalation blocked).
	if rec := doReq(http.MethodPost, "/api/v1/tenants/beta/memberships", "acme-approver", map[string]any{
		"issuer": "oidc", "subject": "user-1", "roles": []string{"operator"},
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("acme approver POST beta membership = %d, want 403", rec.Code)
	}

	// Approver in acme manages acme memberships cleanly (POST, GET, DELETE).
	if rec := doReq(http.MethodPost, "/api/v1/tenants/acme/memberships", "acme-approver", map[string]any{
		"issuer": "oidc", "subject": "user-1", "roles": []string{"operator", "planner"},
	}); rec.Code != http.StatusOK {
		t.Fatalf("acme approver POST membership = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/tenants/acme/memberships", "acme-approver", nil); rec.Code != http.StatusOK {
		t.Fatalf("acme approver GET memberships = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodDelete, "/api/v1/tenants/acme/memberships?issuer=oidc&subject=user-1", "acme-approver", nil); rec.Code != http.StatusOK {
		t.Fatalf("acme approver DELETE membership = %d: %s", rec.Code, rec.Body.String())
	}
}
