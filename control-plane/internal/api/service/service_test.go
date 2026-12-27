package service_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func openServiceStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{
		SQLitePath: filepath.Join(t.TempDir(), "ao.db"),
	})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestTenantService_InstallPlatformAdminAndAuthorization(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	svc := service.NewTenantService(st, nil)

	// Fresh store is unbootstrapped and fails closed.
	if _, err := svc.VerifyBootstrapped(ctx); !domain.IsCode(err, domain.ErrCodeFailedPrecondition) {
		t.Fatalf("VerifyBootstrapped(fresh) err = %v, want ErrCodeFailedPrecondition", err)
	}

	// Installing platform admin tenant succeeds once and binds initial admin.
	installed, err := svc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID:     "platform",
		Slug:         "platform",
		Name:         "Platform Admin",
		AdminIssuer:  "https://idp.example.test",
		AdminSubject: "alice",
	})
	if err != nil {
		t.Fatalf("InstallPlatformAdminTenant: %v", err)
	}
	if !installed.Tenant.IsPlatformAdmin || installed.Membership == nil {
		t.Fatalf("unexpected install result: %+v", installed)
	}

	// VerifyBootstrapped now passes.
	if boot, err := svc.VerifyBootstrapped(ctx); err != nil || boot.ID != "platform" {
		t.Fatalf("VerifyBootstrapped(installed) = (%+v, %v), want platform/nil", boot, err)
	}

	// Second install fails closed with ErrCodeConflict.
	if _, err := svc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID: "second-platform",
	}); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("second InstallPlatformAdminTenant err = %v, want ErrCodeConflict", err)
	}

	// Approver on platform admin tenant can provision a new tenant.
	platformApprover := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   "platform",
		Issuer:     "https://idp.example.test",
		Subject:    "alice",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
	})
	acme, err := svc.UpsertTenant(ctx, platformApprover, service.UpsertTenantRequest{
		ID:   "acme",
		Slug: "acme",
		Name: "Acme Corp",
	})
	if err != nil || acme.ID != "acme" || acme.IsPlatformAdmin {
		t.Fatalf("UpsertTenant(acme) = (%+v, %v), want non-platform active tenant", acme, err)
	}

	// Tenant-scoped approver on acme CANNOT provision or modify another tenant.
	acmeApprover := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   "acme",
		Issuer:     "https://idp.example.test",
		Subject:    "bob",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
	})
	if _, err := svc.UpsertTenant(ctx, acmeApprover, service.UpsertTenantRequest{
		ID: "beta",
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("non-admin UpsertTenant(beta) err = %v, want ErrCodeForbidden", err)
	}

	// Unverified/forged principal claiming platform tenant + approver role MUST fail closed.
	unverified := domain.Principal{
		TenantID: "platform",
		Subject:  "forged-admin",
		Roles:    []domain.Role{domain.RoleApprover},
	}
	if svc.IsPlatformAdmin(ctx, unverified) {
		t.Fatal("IsPlatformAdmin accepted unverified principal, want false")
	}
	svcWithCallback := service.NewTenantService(st, func(domain.Principal) bool { return true })
	if svcWithCallback.IsPlatformAdmin(ctx, unverified) {
		t.Fatal("IsPlatformAdmin with callback accepted unverified principal, want false")
	}
	if !svc.IsPlatformAdmin(ctx, platformApprover) {
		t.Fatal("IsPlatformAdmin rejected verified platform approver, want true")
	}
}

func TestCatalogAndOnboardingServices_WorkClassValidationAndBootstrap(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	baseCat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	tenantSvc := service.NewTenantService(st, nil)
	if _, err := tenantSvc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID: "platform",
	}); err != nil {
		t.Fatalf("InstallPlatformAdminTenant: %v", err)
	}

	catSvc := service.NewCatalogService(st, baseCat)
	onboardSvc := service.NewOnboardingService(st, st, baseCat, tenantSvc)

	// Invalid WorkClass JSON fails closed.
	if _, err := catSvc.CreateWorkClass(ctx, "platform", domain.WorkClassRecord{
		Name:       "autonomous-feature",
		ConfigJSON: `{"unknown_field": true}`,
		Enabled:    true,
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("CreateWorkClass(invalid) err = %v, want ErrCodeValidation", err)
	}

	admin := authtest.NewApprover("platform", "admin")
	res, err := onboardSvc.Bootstrap(ctx, admin, "platform", service.OnboardingBootstrapRequest{
		Projects: []domain.ProjectRecord{
			{Slug: "core", Name: "Core", DefaultBranch: "main"},
		},
		Repositories: []service.OnboardingRepoInput{
			{ProjectSlug: "core", ForgeKind: domain.ForgeKindGitHub, Slug: "acme/core", DefaultBranch: "main"},
		},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if !res.Status.Ready || len(res.Projects) != 1 || len(res.Repositories) != 1 {
		t.Fatalf("unexpected bootstrap result: %+v", res)
	}
}
