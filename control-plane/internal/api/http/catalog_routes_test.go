package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func setupCatalogRoutesTest(t *testing.T) (*http.ServeMux, *Authenticator, *spyObservability) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{
		SQLitePath: filepath.Join(t.TempDir(), "catalog.db"),
		Now:        func() time.Time { return time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.System(ctx, func(sys store.SystemRepos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "acme", Slug: "acme", Name: "Acme Corp"}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "beta", Slug: "beta", Name: "Beta Inc"}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	pwHash, err := HashScryptPassword("s3cr3t-pass")
	if err != nil {
		t.Fatalf("hash password: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant:    true,
		SystemStore:    st,
		SessionSecret:  "test-session-secret-0123456789abcdef",
		AllowedOrigins: []string{"http://catalog.example.test"},
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: pwHash,
			Username:     "cookie-planner",
			TenantID:     "acme",
			Roles:        []domain.Role{domain.RolePlanner},
		},
		BearerTokens: []BearerTokenConfig{
			{Token: "tok-acme-op", Subject: "u-op", Username: "alice", TenantID: "acme", Roles: []domain.Role{domain.RoleOperator}},
			{Token: "tok-acme-plan", Subject: "u-plan", Username: "bob", TenantID: "acme", Roles: []domain.Role{domain.RolePlanner}},
			{Token: "tok-acme-app", Subject: "u-app", Username: "carol", TenantID: "acme", Roles: []domain.Role{domain.RoleApprover}},
			{Token: "tok-beta-app", Subject: "u-b-app", Username: "dave", TenantID: "beta", Roles: []domain.Role{domain.RoleApprover}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	obs := &spyObservability{}
	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	RegisterCatalogRoutes(mux, auth, CatalogRouteDeps{
		Store:         st,
		Observability: obs,
	})
	return mux, auth, obs
}

func doCatalogReq(t *testing.T, mux http.Handler, method, target, bearer string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("marshal body: %v", err)
		}
	}
	req := httptest.NewRequest(method, target, &buf)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestCatalogRoutesCRUDRBACAndCrossTenantIsolation(t *testing.T) {
	mux, _, obs := setupCatalogRoutesTest(t)

	// 1. Unauthenticated request fails closed (401).
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/flows", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/v1/flows = %d, want 401", rec.Code)
	}

	// 2. RBAC: operator denied (403) on planner writes and approver writes.
	flowBody := map[string]any{
		"slug":               "feature-dev",
		"name":               "Feature Dev",
		"workclass":          "standard",
		"default_budget_usd": 12.5,
		"steps": []map[string]any{
			{"id": "plan", "name": "Plan", "kind": "agent"},
			{"id": "ship", "name": "Ship", "kind": "agent"},
		},
		"gates": []map[string]any{
			{"after_step": "plan", "kind": "hitl_approval", "required_role": "approver"},
		},
	}
	if rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/flows", "tok-acme-op", flowBody); rec.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/v1/flows = %d, want 403", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/projects", "tok-acme-op", map[string]any{"slug": "p1", "name": "P1"}); rec.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/v1/catalog/projects = %d, want 403", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/workclasses", "tok-acme-plan", map[string]any{"name": "wc1", "config_json": "{}"}); rec.Code != http.StatusForbidden {
		t.Fatalf("planner POST /api/v1/catalog/workclasses = %d, want 403 (requires approver)", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/metering/usage", "tok-acme-plan", map[string]any{"provider": "anthropic", "model": "claude-sonnet-4", "billing_mode": "api"}); rec.Code != http.StatusForbidden {
		t.Fatalf("planner POST /api/v1/metering/usage = %d, want 403 (requires approver)", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodPut, "/api/v1/metering/quotas", "tok-acme-plan", map[string]any{"scope": "tenant", "scope_id": "acme", "period": "monthly", "limit_usd": 100}); rec.Code != http.StatusForbidden {
		t.Fatalf("planner PUT /api/v1/metering/quotas = %d, want 403 (requires approver)", rec.Code)
	}

	// 3. Flows CRUD (planner write, operator read) + cross-tenant isolation.
	rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/flows", "tok-acme-plan", flowBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("planner POST /api/v1/flows = %d: %s", rec.Code, rec.Body.String())
	}
	var flowCreateResp struct {
		Flow domain.WorkstreamFlow `json:"flow"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &flowCreateResp); err != nil {
		t.Fatalf("decode flow response: %v", err)
	}
	flowID := flowCreateResp.Flow.ID
	if flowID == "" || !flowCreateResp.Flow.Enabled {
		t.Fatalf("unexpected created flow: %+v", flowCreateResp.Flow)
	}

	// Operator in acme can GET & list; approver in beta sees 404 / empty list.
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/flows/"+flowID, "tok-acme-op", nil); rec.Code != http.StatusOK {
		t.Fatalf("acme operator GET flow = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/flows/"+flowID, "tok-beta-app", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta GET acme flow = %d, want 404", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/flows", "tok-beta-app", nil); rec.Code != http.StatusOK {
		t.Fatalf("beta GET /api/v1/flows = %d", rec.Code)
	} else {
		var listResp struct {
			Flows []domain.WorkstreamFlow `json:"flows"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
		if len(listResp.Flows) != 0 {
			t.Fatalf("beta saw acme flows: %+v", listResp.Flows)
		}
	}

	// Update flow in acme via PUT.
	flowBody["name"] = "Feature Dev v2"
	if rec := doCatalogReq(t, mux, http.MethodPut, "/api/v1/flows/"+flowID, "tok-acme-plan", flowBody); rec.Code != http.StatusOK {
		t.Fatalf("planner PUT /api/v1/flows/%s = %d: %s", flowID, rec.Code, rec.Body.String())
	}
	// Beta cannot DELETE acme's flow.
	if rec := doCatalogReq(t, mux, http.MethodDelete, "/api/v1/flows/"+flowID, "tok-beta-app", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta DELETE acme flow = %d, want 404", rec.Code)
	}

	// 4. Projects & Repositories CRUD + cross-tenant isolation.
	rec = doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/projects", "tok-acme-plan", map[string]any{
		"slug":           "core",
		"name":           "Core Platform",
		"default_branch": "main",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST project = %d: %s", rec.Code, rec.Body.String())
	}
	var projResp struct {
		Project domain.ProjectRecord `json:"project"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &projResp)
	projID := projResp.Project.ID

	// Beta cannot attach a repository to acme's project.
	if rec := doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/repositories", "tok-beta-app", map[string]any{
		"project_id": projID,
		"forge_kind": "github",
		"slug":       "beta/hijack",
	}); rec.Code != http.StatusNotFound {
		t.Fatalf("beta POST repository on acme project = %d, want 404", rec.Code)
	}

	rec = doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/repositories", "tok-acme-plan", map[string]any{
		"project_id":     projID,
		"forge_kind":     "github",
		"slug":           "acme/core",
		"default_branch": "main",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST repository = %d: %s", rec.Code, rec.Body.String())
	}
	var repoResp struct {
		Repository domain.RepositoryRecord `json:"repository"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &repoResp)
	repoID := repoResp.Repository.ID

	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/catalog/repositories?project_id="+projID, "tok-acme-op", nil); rec.Code != http.StatusOK {
		t.Fatalf("GET repositories = %d", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodDelete, "/api/v1/catalog/repositories/"+repoID, "tok-acme-plan", nil); rec.Code != http.StatusOK {
		t.Fatalf("DELETE repository = %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doCatalogReq(t, mux, http.MethodDelete, "/api/v1/catalog/projects/"+projID, "tok-acme-plan", nil); rec.Code != http.StatusOK {
		t.Fatalf("DELETE project = %d: %s", rec.Code, rec.Body.String())
	}

	// 5. WorkClasses CRUD (approver write, operator read) + isolation.
	rec = doCatalogReq(t, mux, http.MethodPost, "/api/v1/catalog/workclasses", "tok-acme-app", map[string]any{
		"name":        "ops-strict",
		"description": "Strict ops policy",
		"config_json": `{"budget_usd":20}`,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("approver POST workclass = %d: %s", rec.Code, rec.Body.String())
	}
	var wcResp struct {
		WorkClass domain.WorkClassRecord `json:"workclass"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &wcResp)
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/catalog/workclasses/"+wcResp.WorkClass.ID, "tok-acme-op", nil); rec.Code != http.StatusOK {
		t.Fatalf("operator GET workclass = %d", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodGet, "/api/v1/catalog/workclasses/"+wcResp.WorkClass.ID, "tok-beta-app", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("beta GET acme workclass = %d, want 404", rec.Code)
	}
	if rec := doCatalogReq(t, mux, http.MethodDelete, "/api/v1/catalog/workclasses/"+wcResp.WorkClass.ID, "tok-acme-app", nil); rec.Code != http.StatusOK {
		t.Fatalf("approver DELETE workclass = %d", rec.Code)
	}

	// 6. Metering Usage & Quotas (approver write, operator read) + isolation.
	rec = doCatalogReq(t, mux, http.MethodPost, "/api/v1/metering/usage", "tok-acme-app", map[string]any{
		"workstream_id": "ws-1",
		"provider":      "anthropic",
		"model":         "claude-sonnet-4",
		"billing_mode":  "api",
		"input_tokens":  1000,
		"output_tokens": 250,
		"cached_tokens": 50,
		"cost_usd":      0.015,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("approver POST usage = %d: %s", rec.Code, rec.Body.String())
	}
	rec = doCatalogReq(t, mux, http.MethodGet, "/api/v1/metering/usage?workstream_id=ws-1", "tok-acme-op", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("operator GET usage = %d: %s", rec.Code, rec.Body.String())
	}
	var usageList struct {
		Records   []domain.UsageRecord `json:"records"`
		Aggregate store.UsageAggregate `json:"aggregate"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &usageList)
	if len(usageList.Records) != 1 || usageList.Aggregate.TotalTokens != 1300 {
		t.Fatalf("unexpected acme usage response: %+v", usageList)
	}
	// Beta sees zero records.
	rec = doCatalogReq(t, mux, http.MethodGet, "/api/v1/metering/usage", "tok-beta-app", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("beta GET usage = %d", rec.Code)
	}
	usageList = struct {
		Records   []domain.UsageRecord `json:"records"`
		Aggregate store.UsageAggregate `json:"aggregate"`
	}{}
	_ = json.Unmarshal(rec.Body.Bytes(), &usageList)
	if len(usageList.Records) != 0 || usageList.Aggregate.RecordCount != 0 {
		t.Fatalf("beta saw acme usage: %+v", usageList)
	}

	// Quota upsert + read + isolation.
	rec = doCatalogReq(t, mux, http.MethodPut, "/api/v1/metering/quotas", "tok-acme-app", map[string]any{
		"scope":        "tenant",
		"scope_id":     "acme",
		"period":       "monthly",
		"limit_usd":    250.0,
		"spent_usd":    12.5,
		"limit_tokens": 5000000,
		"spent_tokens": 1300,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("approver PUT quota = %d: %s", rec.Code, rec.Body.String())
	}
	rec = doCatalogReq(t, mux, http.MethodGet, "/api/v1/metering/quotas", "tok-acme-op", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("operator GET quotas = %d", rec.Code)
	}
	var quotaList struct {
		Quotas []domain.QuotaWindow `json:"quotas"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &quotaList)
	if len(quotaList.Quotas) != 1 || quotaList.Quotas[0].LimitUSD != 250.0 {
		t.Fatalf("unexpected acme quotas: %+v", quotaList.Quotas)
	}
	rec = doCatalogReq(t, mux, http.MethodGet, "/api/v1/metering/quotas", "tok-beta-app", nil)
	quotaList.Quotas = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &quotaList)
	if len(quotaList.Quotas) != 0 {
		t.Fatalf("beta saw acme quotas: %+v", quotaList.Quotas)
	}

	// Delete flow in acme cleanly.
	if rec := doCatalogReq(t, mux, http.MethodDelete, "/api/v1/flows/"+flowID, "tok-acme-plan", nil); rec.Code != http.StatusOK {
		t.Fatalf("acme planner DELETE flow = %d", rec.Code)
	}

	// Verify observability audit events were emitted through auth.Protect.
	if len(obs.audits) == 0 {
		t.Fatal("expected observability audit events from auth.Protect")
	}
}

func TestCatalogRoutesCSRFEnforcement(t *testing.T) {
	mux, _, _ := setupCatalogRoutesTest(t)

	// Sign in via local password to obtain a real signed session cookie.
	loginReq := httptest.NewRequest(http.MethodPost, "http://catalog.example.test/api/login", bytes.NewBufferString(`{"password":"s3cr3t-pass"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("Origin", "http://catalog.example.test")
	loginRec := httptest.NewRecorder()
	mux.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login status = %d: %s", loginRec.Code, loginRec.Body.String())
	}
	cookies := loginRec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("expected session cookie from /api/login")
	}

	payload := `{"slug":"csrf-proj","name":"CSRF Project"}`

	// 1. Cookie-authenticated POST with cross-origin Origin header -> 403 csrf_forbidden.
	reqBadOrigin := httptest.NewRequest(http.MethodPost, "http://catalog.example.test/api/v1/catalog/projects", bytes.NewBufferString(payload))
	reqBadOrigin.Header.Set("Content-Type", "application/json")
	reqBadOrigin.Header.Set("Origin", "https://evil.example.net")
	for _, c := range cookies {
		reqBadOrigin.AddCookie(c)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, reqBadOrigin)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin cookie POST = %d, want 403: %s", rec.Code, rec.Body.String())
	}

	// 2. Cookie-authenticated POST missing Origin & Referer -> 403 csrf_forbidden.
	reqNoOrigin := httptest.NewRequest(http.MethodPost, "http://catalog.example.test/api/v1/catalog/projects", bytes.NewBufferString(payload))
	reqNoOrigin.Header.Set("Content-Type", "application/json")
	for _, c := range cookies {
		reqNoOrigin.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqNoOrigin)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing-origin cookie POST = %d, want 403: %s", rec.Code, rec.Body.String())
	}

	// 3. Cookie-authenticated POST with matching Origin -> 201 Created.
	reqGood := httptest.NewRequest(http.MethodPost, "http://catalog.example.test/api/v1/catalog/projects", bytes.NewBufferString(payload))
	reqGood.Header.Set("Content-Type", "application/json")
	reqGood.Header.Set("Origin", "http://catalog.example.test")
	for _, c := range cookies {
		reqGood.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, reqGood)
	if rec.Code != http.StatusCreated {
		t.Fatalf("same-origin cookie POST = %d, want 201: %s", rec.Code, rec.Body.String())
	}
}
