package apihttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func TestOnboardingRoutes_IdempotentBootstrapAndPlatformAdminGuard(t *testing.T) {
	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a")

	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SystemStore: st,
		MultiTenant: true,
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "admin-tok",
				Subject:  "platform-admin",
				Username: "admin",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
			{
				Token:    "tenant-appr-tok",
				Subject:  "tenant-approver",
				Username: "alice",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	platformCheck := func(p domain.Principal) bool {
		return p.CanApprove() && p.Subject == "platform-admin"
	}

	mux := http.NewServeMux()
	RegisterOnboardingRoutes(mux, auth, OnboardingRouteDeps{
		Store:              st,
		SystemStore:        st,
		WorkClassCatalog:   cat,
		PlatformAdminCheck: platformCheck,
	})

	// 1. Initial onboarding status for tenant-a is not ready (0 projects, 0 repos).
	req := httptest.NewRequest(http.MethodGet, "/api/v1/onboarding/status", nil)
	req.Header.Set("Authorization", "Bearer tenant-appr-tok")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/onboarding/status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var stBefore onboardingStatusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &stBefore); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if stBefore.Ready {
		t.Fatalf("expected ready=false before bootstrap, got true")
	}

	bootstrapCustomerB := `{
		"tenant": {"id": "acme", "slug": "acme", "name": "Acme Corp"},
		"memberships": [
			{"issuer": "https://auth.example.com", "subject": "user-1", "roles": ["operator", "planner", "approver"]}
		],
		"projects": [
			{"slug": "core", "name": "Core Engineering", "default_branch": "main"}
		],
		"repositories": [
			{"project_slug": "core", "forge_kind": "github", "slug": "acme/platform", "default_branch": "main"},
			{"project_slug": "core", "forge_kind": "github", "slug": "acme/infra", "default_branch": "master"}
		],
		"quotas": [
			{"scope": "tenant", "period": "monthly", "limit_usd": 250.0, "limit_tokens": 25000000}
		],
		"provider_routes": [
			{"alias": "build", "provider": "deepinfra", "model": "deepseek-ai/DeepSeek-V4.1-Flash-1017", "billing_mode": "metered", "priority": 10}
		]
	}`

	// 2. Non-platform-admin approver CANNOT bootstrap another tenant (fail-closed 403).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/onboarding/bootstrap", strings.NewReader(bootstrapCustomerB))
	req.Header.Set("Authorization", "Bearer tenant-appr-tok")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin cross-tenant bootstrap = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// 3. Platform admin bootstraps tenant acme cleanly.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/onboarding/bootstrap", strings.NewReader(bootstrapCustomerB))
	req.Header.Set("Authorization", "Bearer admin-tok")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("platform admin bootstrap = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var res1 map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &res1); err != nil {
		t.Fatalf("decode bootstrap response: %v", err)
	}
	statusMap, _ := res1["status"].(map[string]any)
	if ready, _ := statusMap["ready"].(bool); !ready {
		t.Fatalf("expected status.ready=true after bootstrap: %s", rec.Body.String())
	}

	// 4. Re-running the exact same bootstrap payload is completely idempotent (no duplicates/conflicts).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/onboarding/bootstrap", strings.NewReader(bootstrapCustomerB))
	req.Header.Set("Authorization", "Bearer admin-tok")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("second idempotent bootstrap = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var res2 map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &res2); err != nil {
		t.Fatalf("decode second bootstrap response: %v", err)
	}
	statusMap2, _ := res2["status"].(map[string]any)
	if pc, _ := statusMap2["projects_count"].(float64); pc != 1 {
		t.Fatalf("projects_count after idempotent rerun = %v, want 1", pc)
	}
	if rc, _ := statusMap2["repositories_count"].(float64); rc != 2 {
		t.Fatalf("repositories_count after idempotent rerun = %v, want 2", rc)
	}
	if rrc, _ := statusMap2["provider_routes_count"].(float64); rrc != 1 {
		t.Fatalf("provider_routes_count after idempotent rerun = %v, want 1", rrc)
	}

	// 5. Tenant-a's own onboarding status remains completely isolated (0 projects, 0 repos).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/onboarding/status", nil)
	req.Header.Set("Authorization", "Bearer tenant-appr-tok")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/onboarding/status tenant-a = %d", rec.Code)
	}
	var stAfter onboardingStatusResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &stAfter)
	if stAfter.ProjectsCount != 0 || stAfter.RepositoriesCount != 0 {
		t.Fatalf("cross-tenant leak detected in tenant-a status: %+v", stAfter)
	}
	if slices.ContainsFunc(stAfter.Steps, func(s onboardingStepDTO) bool { return s.ID == "repositories" && s.Status == "done" }) {
		t.Fatalf("tenant-a repositories step unexpectedly done: %+v", stAfter.Steps)
	}
}
