package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// TestSingleConfigurationPlaneContract mechanically enforces PRODUCT.md Invariants #3/#4:
// single-tenant and multi-tenant modes MUST execute the exact same database-backed
// tenant configuration path (1 tenant row vs N tenant rows), with zero parallel
// static-flag fallbacks for tenant-scoped state.
func TestSingleConfigurationPlaneContract(t *testing.T) {
	t.Parallel()

	forbiddenPatterns := []struct {
		file    string
		pattern *regexp.Regexp
		reason  string
	}{
		{
			file:    "seed_bundles.go",
			pattern: regexp.MustCompile(`!.*MultiTenant.*ForgeRepos`),
			reason:  "single-tenant bundle seeder must not bypass DB catalog via static ForgeRepos",
		},
		{
			file:    "control.go",
			pattern: regexp.MustCompile(`UseTenantCatalog:\s*cfg\.MultiTenant`),
			reason:  "ForgeSyncService must enable UseTenantCatalog in both single-tenant and multi-tenant modes",
		},
		{
			file:    "control.go",
			pattern: regexp.MustCompile(`Repositories:\s*cfg\.ForgeRepos`),
			reason:  "ForgeSyncService must not wire deprecated static cfg.ForgeRepos",
		},
		{
			file:    filepath.Join("..", "..", "internal", "api", "http", "forge_sync.go"),
			pattern: regexp.MustCompile(`s\.multiTenant\s*&&\s*s\.useTenantCatalog`),
			reason:  "HasDynamicTargets must not gate DB tenant catalog polling on multi-tenant mode",
		},
	}

	for _, check := range forbiddenPatterns {
		raw, err := os.ReadFile(check.file)
		if err != nil {
			t.Fatalf("read %s: %v", check.file, err)
		}
		if check.pattern.Match(raw) {
			t.Errorf("%s matched forbidden split-brain pattern %q: %s", check.file, check.pattern.String(), check.reason)
		}
	}
}

// TestSingleTenantModeEnforcesOneTenantRow verifies that in single-tenant mode
// (MultiTenant=false), the system allows managing the single configured tenant
// row (`default`) via the exact same API as multi-tenant mode, and rejects
// creating or targeting additional tenant rows fail-closed (409 single_tenant_mode).
func TestSingleTenantModeEnforcesOneTenantRow(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	auth, err := apihttp.NewAuthenticator(apihttp.AuthConfig{
		MultiTenant:     false,
		DefaultTenantID: domain.DefaultTenantID,
		BearerTokens: []apihttp.BearerTokenConfig{{
			Token:    "op-tok",
			Username: "admin",
			Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		}},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	apihttp.RegisterTenantRoutes(mux, auth, apihttp.TenantRouteDeps{
		SystemStore: st,
		RequireMFA:  false,
	})
	apihttp.RegisterOnboardingRoutes(mux, auth, apihttp.OnboardingRouteDeps{
		SystemStore: st,
		Store:       st,
		RequireMFA:  false,
	})

	doPost := func(path string, body map[string]any) *httptest.ResponseRecorder {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer op-tok")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Updating the single configured tenant (`default`) succeeds.
	if rec := doPost("/api/v1/tenants", map[string]any{
		"id":   "default",
		"slug": "acme",
		"name": "Acme Single-Tenant",
	}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/tenants (default) = %d %s, want 200", rec.Code, rec.Body.String())
	}

	// 2. Creating a second tenant row in single-tenant mode fails closed 409.
	if rec := doPost("/api/v1/tenants", map[string]any{
		"id":   "second-tenant",
		"name": "Second Tenant",
	}); rec.Code != http.StatusConflict {
		t.Fatalf("POST /api/v1/tenants (second-tenant) = %d %s, want 409", rec.Code, rec.Body.String())
	}

	// 3. Bootstrapping the single tenant via /api/v1/onboarding/bootstrap succeeds.
	if rec := doPost("/api/v1/onboarding/bootstrap", map[string]any{
		"tenant": map[string]any{"id": "default", "slug": "acme", "name": "Acme"},
		"projects": []map[string]any{
			{"slug": "core", "name": "Core"},
		},
		"repositories": []map[string]any{
			{"project_slug": "core", "forge_kind": "github", "slug": "acme/core"},
		},
	}); rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/onboarding/bootstrap (default) = %d %s, want 200", rec.Code, rec.Body.String())
	}

	// 4. Bootstrapping a second tenant row in single-tenant mode fails closed 409.
	if rec := doPost("/api/v1/onboarding/bootstrap", map[string]any{
		"tenant": map[string]any{"id": "other-tenant", "name": "Other"},
	}); rec.Code != http.StatusConflict {
		t.Fatalf("POST /api/v1/onboarding/bootstrap (other-tenant) = %d %s, want 409", rec.Code, rec.Body.String())
	}

	// 5. Managing memberships for a second tenant row in single-tenant mode fails closed 409.
	if rec := doPost("/api/v1/tenants/other-tenant/memberships", map[string]any{
		"issuer":  "https://auth.example.com",
		"subject": "user-1",
		"roles":   []string{"operator"},
	}); rec.Code != http.StatusConflict {
		t.Fatalf("POST /api/v1/tenants/other-tenant/memberships = %d %s, want 409", rec.Code, rec.Body.String())
	}
}
