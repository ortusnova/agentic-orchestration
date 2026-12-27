package service_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestAuthMembershipService_UnconfiguredFailsClosed(t *testing.T) {
	ctx := context.Background()
	svc := service.NewAuthMembershipService(nil)
	if svc.Configured() {
		t.Fatal("expected Configured() == false for nil SystemStore")
	}
	if _, _, err := svc.LookupActiveMembership(ctx, "iss", "sub", "acme"); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("LookupActiveMembership err = %v, want ErrCodeStoreClosed", err)
	}
	if _, err := svc.ListActiveMemberships(ctx, "iss", "sub"); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("ListActiveMemberships err = %v, want ErrCodeStoreClosed", err)
	}
	if _, _, err := svc.CheckClaimTenantWithoutMembership(ctx, "iss", "sub", "acme"); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("CheckClaimTenantWithoutMembership err = %v, want ErrCodeStoreClosed", err)
	}
	if _, err := svc.ListActiveTenantIDs(ctx); !domain.IsCode(err, domain.ErrCodeStoreClosed) {
		t.Fatalf("ListActiveTenantIDs err = %v, want ErrCodeStoreClosed", err)
	}

	p := authtest.NewApprover("platform", "alice")
	if svc.IsPlatformAdmin(ctx, p) {
		t.Fatal("expected IsPlatformAdmin == false when unconfigured")
	}

	// Cookie auth without SystemStore fails closed with Unauthorized (401).
	oidcP := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   "acme",
		Issuer:     "https://idp.example.test",
		Subject:    "alice",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator},
	})
	_, err := svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: oidcP,
		ViaCookie: true,
	})
	tre, ok := errors.AsType[*service.TenantResolutionError](err)
	if !ok || !tre.Unauthorized || tre.Code != "tenant_store_unavailable" {
		t.Fatalf("cookie without store err = %v, want Unauthorized tenant_store_unavailable", err)
	}

	// Non-cookie OIDC without SystemStore trusts verified claim, rejects cross-tenant switch.
	resolved, err := svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: oidcP,
	})
	if err != nil || resolved.TenantID != "acme" {
		t.Fatalf("ResolveTenantContext(claim only) = (%+v, %v), want acme/nil", resolved, err)
	}
	_, err = svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal:       oidcP,
		RequestedTenant: "beta",
	})
	tre, ok = errors.AsType[*service.TenantResolutionError](err)
	if !ok || tre.Unauthorized || tre.Code != "tenant_forbidden" {
		t.Fatalf("cross-tenant without store err = %v, want 403 tenant_forbidden", err)
	}
}

func TestAuthMembershipService_MembershipsActiveTenantsAndPlatformAdmin(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantSvc := service.NewTenantService(st, nil)
	if _, err := tenantSvc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID:     "platform",
		Slug:         "platform",
		Name:         "Platform Admin",
		AdminIssuer:  "https://idp.example.test",
		AdminSubject: "root",
	}); err != nil {
		t.Fatalf("InstallPlatformAdminTenant: %v", err)
	}

	// Seed active tenant "acme" and suspended tenant "frozen".
	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
			ID: "acme", Slug: "acme", Name: "Acme", Status: domain.TenantStatusActive,
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
			ID: "frozen", Slug: "frozen", Name: "Frozen", Status: domain.TenantStatusSuspended,
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   "https://idp.example.test",
			Subject:  "alice",
			TenantID: "acme",
			Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner},
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer:   "https://idp.example.test",
			Subject:  "alice",
			TenantID: "frozen",
			Roles:    []domain.Role{domain.RoleApprover},
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants/memberships: %v", err)
	}

	svc := service.NewAuthMembershipService(st)
	if !svc.Configured() {
		t.Fatal("expected Configured() == true")
	}

	// Active membership lookup succeeds.
	m, ok, err := svc.LookupActiveMembership(ctx, "https://idp.example.test", "alice", "acme")
	if err != nil || !ok || m.TenantID != "acme" || !slices.Contains(m.Roles, domain.RolePlanner) {
		t.Fatalf("LookupActiveMembership(acme) = (%+v, %v, %v)", m, ok, err)
	}
	// Suspended tenant membership is rejected fail-closed.
	if _, ok, err := svc.LookupActiveMembership(ctx, "https://idp.example.test", "alice", "frozen"); err != nil || ok {
		t.Fatalf("LookupActiveMembership(frozen) = (%v, %v), want false/nil", ok, err)
	}
	// Missing membership returns (zero, false, nil).
	if _, ok, err := svc.LookupActiveMembership(ctx, "https://idp.example.test", "nobody", "acme"); err != nil || ok {
		t.Fatalf("LookupActiveMembership(nobody) = (%v, %v), want false/nil", ok, err)
	}

	// ListActiveMemberships excludes suspended tenants.
	activeMems, err := svc.ListActiveMemberships(ctx, "https://idp.example.test", "alice")
	if err != nil || len(activeMems) != 1 || activeMems[0].TenantID != "acme" {
		t.Fatalf("ListActiveMemberships(alice) = (%+v, %v), want [acme]", activeMems, err)
	}

	// CheckClaimTenantWithoutMembership distinguishes users with vs without membership rows.
	hasAny, active, err := svc.CheckClaimTenantWithoutMembership(ctx, "https://idp.example.test", "alice", "acme")
	if err != nil || !hasAny || !active {
		t.Fatalf("CheckClaimTenantWithoutMembership(alice, acme) = (%v, %v, %v), want (true, true, nil)", hasAny, active, err)
	}
	hasAny, active, err = svc.CheckClaimTenantWithoutMembership(ctx, "https://idp.example.test", "newuser", "frozen")
	if err != nil || hasAny || active {
		t.Fatalf("CheckClaimTenantWithoutMembership(newuser, frozen) = (%v, %v, %v), want (false, false, nil)", hasAny, active, err)
	}
	hasAny, active, err = svc.CheckClaimTenantWithoutMembership(ctx, "https://idp.example.test", "newuser", "acme")
	if err != nil || hasAny || !active {
		t.Fatalf("CheckClaimTenantWithoutMembership(newuser, acme) = (%v, %v, %v), want (false, true, nil)", hasAny, active, err)
	}

	// ListActiveTenantIDs returns platform + acme, never frozen.
	ids, err := svc.ListActiveTenantIDs(ctx)
	if err != nil {
		t.Fatalf("ListActiveTenantIDs: %v", err)
	}
	if !slices.Contains(ids, domain.TenantID("platform")) || !slices.Contains(ids, domain.TenantID("acme")) || slices.Contains(ids, domain.TenantID("frozen")) {
		t.Fatalf("unexpected active tenant IDs: %v", ids)
	}

	// Platform admin resolution checks verified approver bound to platform tenant.
	platformApprover := authtest.NewApprover("platform", "root")
	platformOperator := authtest.NewOperator("platform", "op")
	acmeApprover := authtest.NewApprover("acme", "alice")
	unverified := domain.Principal{TenantID: "platform", Subject: "root", Roles: []domain.Role{domain.RoleApprover}}
	if !svc.IsPlatformAdmin(ctx, platformApprover) {
		t.Fatal("expected platform approver to be platform admin")
	}
	if svc.IsPlatformAdmin(ctx, platformOperator) {
		t.Fatal("expected platform operator (non-approver) NOT to be platform admin")
	}
	if svc.IsPlatformAdmin(ctx, acmeApprover) {
		t.Fatal("expected non-platform tenant approver NOT to be platform admin")
	}
	if svc.IsPlatformAdmin(ctx, unverified) {
		t.Fatal("expected unverified principal literal NOT to be platform admin")
	}
}

func TestAuthMembershipService_ResolveTenantContextAndRaceSafety(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	if err := st.System(ctx, func(sys system.Repos) error {
		for _, tid := range []domain.TenantID{"acme", "beta"} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID: tid, Slug: string(tid), Name: string(tid), Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer: "https://idp.example.test", Subject: "multi", TenantID: "acme",
			Roles: []domain.Role{domain.RoleOperator},
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer: "https://idp.example.test", Subject: "multi", TenantID: "beta",
			Roles: []domain.Role{domain.RoleOperator, domain.RoleApprover},
		}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
			Issuer: "https://idp.example.test", Subject: "single", TenantID: "acme",
			Roles: []domain.Role{domain.RolePlanner},
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	svc := service.NewAuthMembershipService(st)

	// Unverified principal literal fails closed with 401.
	_, err := svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: domain.Principal{TenantID: "acme", Subject: "fake", Roles: []domain.Role{domain.RoleApprover}},
	})
	if tre, ok := errors.AsType[*service.TenantResolutionError](err); !ok || !tre.Unauthorized || tre.Code != "unauthorized" {
		t.Fatalf("unverified err = %v, want 401 unauthorized", err)
	}

	// Single-membership user without claim resolves unambiguously and returns membership roles.
	singleP := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer: "https://idp.example.test", Subject: "single", AuthMethod: domain.AuthMethodOIDC,
	})
	got, err := svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{Principal: singleP})
	if err != nil || got.TenantID != "acme" || !slices.Contains(got.Roles, domain.RolePlanner) {
		t.Fatalf("single user resolve = (%+v, %v), want acme+planner", got, err)
	}

	// Multi-membership user without claim or selector fails closed with tenant_ambiguous.
	multiP := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer: "https://idp.example.test", Subject: "multi", AuthMethod: domain.AuthMethodOIDC,
	})
	_, err = svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{Principal: multiP})
	if tre, ok := errors.AsType[*service.TenantResolutionError](err); !ok || tre.Code != "tenant_ambiguous" {
		t.Fatalf("multi ambiguous err = %v, want tenant_ambiguous", err)
	}

	// Multi-membership user selecting beta gets beta + approver roles.
	got, err = svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: multiP, RequestedTenant: "beta",
	})
	if err != nil || got.TenantID != "beta" || !slices.Contains(got.Roles, domain.RoleApprover) {
		t.Fatalf("multi select beta = (%+v, %v), want beta+approver", got, err)
	}

	// Cookie auth re-verifies membership and fails closed when revoked.
	cookieP := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID: "acme", Issuer: "https://idp.example.test", Subject: "revoked-user",
		AuthMethod: domain.AuthMethodOIDC, Roles: []domain.Role{domain.RoleOperator},
	})
	_, err = svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: cookieP, ViaCookie: true,
	})
	if tre, ok := errors.AsType[*service.TenantResolutionError](err); !ok || !tre.Unauthorized || tre.Code != "membership_revoked" {
		t.Fatalf("revoked cookie err = %v, want 401 membership_revoked", err)
	}

	// Static bearer token cannot switch tenant.
	bearerP := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID: "acme", Issuer: "token", Subject: "bot",
		AuthMethod: domain.AuthMethodBearerToken, Roles: []domain.Role{domain.RoleOperator},
	})
	_, err = svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
		Principal: bearerP, RequestedTenant: "beta",
	})
	if tre, ok := errors.AsType[*service.TenantResolutionError](err); !ok || tre.Code != "tenant_forbidden" {
		t.Fatalf("bearer cross-tenant err = %v, want tenant_forbidden", err)
	}

	// Concurrent resolution across goroutines stays race-free.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			res, rerr := svc.ResolveTenantContext(ctx, service.ResolveTenantContextRequest{
				Principal: multiP, RequestedTenant: "acme",
			})
			if rerr != nil || res.TenantID != "acme" || slices.Contains(res.Roles, domain.RoleApprover) {
				t.Errorf("concurrent resolve got (%+v, %v), want acme operator-only", res, rerr)
			}
		})
	}
	wg.Wait()
}
