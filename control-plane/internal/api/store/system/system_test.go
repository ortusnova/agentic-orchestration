package system

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()

	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		t.Fatalf("enable foreign_keys: %v", err)
	}

	// Apply all versioned SQLite migrations (001 through 008) so
	// control_tokens, multi-tenant FKs, and platform admin triggers match
	// production schema constraints exactly.
	migDir := filepath.Join("..", "migrations", "sqlite")
	migs := []string{
		"001_execution_state.sql",
		"002_interactive_sessions.sql",
		"003_work_and_approvals.sql",
		"004_control_tokens.sql",
		"005_multi_tenant.sql",
		"006_domain_entities.sql",
		"007_immutability_and_runtime_wiring.sql",
		"008_platform_admin_tenant.sql",
	}
	for _, name := range migs {
		raw, err := os.ReadFile(filepath.Join(migDir, name))
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := db.ExecContext(ctx, string(raw)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}
	return db
}

func TestRebind(t *testing.T) {
	q := `SELECT * FROM tenants WHERE id = ? AND name <> '?' AND note <> 'it''s ?' AND status = ?`
	if got := rebind(DialectSQLite, q); got != q {
		t.Fatalf("sqlite rebind mutated query:\ngot:  %s\nwant: %s", got, q)
	}
	wantPG := `SELECT * FROM tenants WHERE id = $1 AND name <> '?' AND note <> 'it''s ?' AND status = $2`
	if got := rebind(DialectPostgres, q); got != wantPG {
		t.Fatalf("postgres rebind mismatch:\ngot:  %s\nwant: %s", got, wantPG)
	}
}

func TestTenantRepoCRUDAndValidation(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	repos := NewRepos(db, DialectSQLite, func() time.Time { return now })

	// Fresh database must start with zero seeded tenants.
	if list, err := repos.Tenants.ListTenants(ctx); err != nil {
		t.Fatalf("ListTenants(fresh): %v", err)
	} else if len(list) != 0 {
		t.Fatalf("fresh DB seeded %d tenant(s), want 0: %+v", len(list), list)
	}
	if _, err := repos.Tenants.GetPlatformAdminTenant(ctx); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetPlatformAdminTenant(fresh) err = %v, want ErrCodeNotFound", err)
	}

	// Provisioning the sole immutable platform admin tenant succeeds once.
	adminTenant, err := repos.Tenants.ProvisionPlatformAdminTenant(ctx, domain.Tenant{
		ID:   "platform",
		Slug: "platform",
		Name: "Platform Admin",
	}, &domain.TenantMembership{
		Issuer:  "https://idp.example.test",
		Subject: "root-admin",
	})
	if err != nil {
		t.Fatalf("ProvisionPlatformAdminTenant: %v", err)
	}
	if !adminTenant.IsPlatformAdmin || adminTenant.Status != domain.TenantStatusActive {
		t.Fatalf("unexpected platform admin tenant: %+v", adminTenant)
	}
	// Second platform admin tenant fails closed with ErrCodeConflict.
	if _, err := repos.Tenants.ProvisionPlatformAdminTenant(ctx, domain.Tenant{ID: "platform-2"}, nil); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("second ProvisionPlatformAdminTenant err = %v, want ErrCodeConflict", err)
	}
	// DB triggers reject flipping is_platform_admin, suspending, or deleting it.
	if _, err := db.ExecContext(ctx, `UPDATE tenants SET is_platform_admin = 0 WHERE id = 'platform'`); err == nil {
		t.Fatal("expected trigger error when demoting is_platform_admin, got nil")
	}
	if _, err := db.ExecContext(ctx, `UPDATE tenants SET status = 'suspended' WHERE id = 'platform'`); err == nil {
		t.Fatal("expected trigger error when suspending platform admin tenant, got nil")
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM tenants WHERE id = 'platform'`); err == nil {
		t.Fatal("expected trigger error when deleting platform admin tenant, got nil")
	}
	// Partial unique index rejects raw SQL insertion of a second platform admin tenant.
	if _, err := db.ExecContext(ctx, `INSERT INTO tenants (id, slug, name, status, is_platform_admin, created_at) VALUES ('rogue', 'rogue', 'Rogue', 'active', 1, 1)`); err == nil {
		t.Fatal("expected unique index violation on second is_platform_admin=1 tenant, got nil")
	}

	// Missing tenant returns ErrCodeNotFound.
	if _, err := repos.Tenants.GetTenant(ctx, "no-such-tenant"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetTenant(missing) err = %v, want ErrCodeNotFound", err)
	}

	// Fail-closed validation on empty/invalid TenantID and invalid status.
	for _, badID := range []domain.TenantID{"", "   ", "bad tenant", "bad/id"} {
		if _, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: badID}); !domain.IsCode(err, domain.ErrCodeValidation) {
			t.Fatalf("UpsertTenant(%q) err = %v, want ErrCodeValidation", badID, err)
		}
		if _, err := repos.Tenants.GetTenant(ctx, badID); !domain.IsCode(err, domain.ErrCodeValidation) {
			t.Fatalf("GetTenant(%q) err = %v, want ErrCodeValidation", badID, err)
		}
	}
	if _, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "acme", Status: "deleted"}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("UpsertTenant(invalid status) err = %v, want ErrCodeValidation", err)
	}

	// Defaults: Slug -> ID, Name -> Slug, Status -> active.
	acme, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "  acme  "})
	if err != nil {
		t.Fatalf("UpsertTenant(acme): %v", err)
	}
	if acme.ID != "acme" || acme.Slug != "acme" || acme.Name != "acme" || acme.Status != domain.TenantStatusActive {
		t.Fatalf("unexpected defaulted tenant: %+v", acme)
	}
	if acme.CreatedAt.Unix() != now.Unix() {
		t.Fatalf("acme.CreatedAt = %v, want %v", acme.CreatedAt, now)
	}

	// Updating preserves CreatedAt while updating Slug, Name, Status.
	now = now.Add(2 * time.Hour)
	acmeUpdated, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{
		ID:     "acme",
		Slug:   "acme-corp",
		Name:   "Acme Corp",
		Status: domain.TenantStatusSuspended,
	})
	if err != nil {
		t.Fatalf("UpsertTenant(acme update): %v", err)
	}
	if acmeUpdated.Slug != "acme-corp" || acmeUpdated.Name != "Acme Corp" || acmeUpdated.Status != domain.TenantStatusSuspended {
		t.Fatalf("unexpected updated tenant: %+v", acmeUpdated)
	}
	if !acmeUpdated.CreatedAt.Equal(acme.CreatedAt) {
		t.Fatalf("CreatedAt mutated on upsert update: got %v, want %v", acmeUpdated.CreatedAt, acme.CreatedAt)
	}

	// Create beta tenant and verify ListTenants ordering (id ASC).
	if _, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "beta", Name: "Beta Inc"}); err != nil {
		t.Fatalf("UpsertTenant(beta): %v", err)
	}
	list, err := repos.Tenants.ListTenants(ctx)
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	var ids []domain.TenantID
	for _, item := range list {
		ids = append(ids, item.ID)
	}
	wantIDs := []domain.TenantID{"acme", "beta", "platform"}
	if !slices.Equal(ids, wantIDs) {
		t.Fatalf("ListTenants ids = %v, want %v", ids, wantIDs)
	}
}

func TestTenantMembershipCRUDAndRoleNormalization(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	repos := NewRepos(db, DialectSQLite, func() time.Time { return now })

	for _, id := range []domain.TenantID{"tenant-a", "tenant-b"} {
		if _, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: id}); err != nil {
			t.Fatalf("seed tenant %s: %v", id, err)
		}
	}

	// Fail-closed validation on empty Issuer, Subject, or invalid TenantID.
	if _, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{Issuer: "", Subject: "sub-1", TenantID: "tenant-a"}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("empty issuer err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{Issuer: "https://idp.test", Subject: "  ", TenantID: "tenant-a"}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("empty subject err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{Issuer: "https://idp.test", Subject: "sub-1", TenantID: ""}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("empty tenant_id err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tenants.GetMembership(ctx, "https://idp.test", "sub-1", ""); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("GetMembership empty tenant err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tenants.ListMembershipsForTenant(ctx, ""); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("ListMembershipsForTenant empty tenant err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tenants.ListMembershipsForPrincipal(ctx, "", "sub-1"); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("ListMembershipsForPrincipal empty issuer err = %v, want ErrCodeValidation", err)
	}
	if err := repos.Tenants.DeleteMembership(ctx, "https://idp.test", "sub-1", ""); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("DeleteMembership empty tenant err = %v, want ErrCodeValidation", err)
	}

	// Missing membership returns ErrCodeNotFound.
	if _, err := repos.Tenants.GetMembership(ctx, "https://idp.test", "sub-1", "tenant-a"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetMembership(missing) err = %v, want ErrCodeNotFound", err)
	}

	// Upsert normalizes roles (trims, lowercases, deduplicates, drops unknown roles).
	m1, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{
		Issuer:   " https://idp.test ",
		Subject:  " alice ",
		TenantID: "tenant-b",
		Roles: []domain.Role{
			" OPERATOR ",
			"superadmin",
			domain.RoleApprover,
			"operator",
			"",
		},
	})
	if err != nil {
		t.Fatalf("UpsertMembership(alice, tenant-b): %v", err)
	}
	if m1.Issuer != "https://idp.test" || m1.Subject != "alice" || m1.TenantID != "tenant-b" {
		t.Fatalf("unexpected membership identity: %+v", m1)
	}
	wantRoles := []domain.Role{domain.RoleOperator, domain.RoleApprover}
	if !slices.Equal(m1.Roles, wantRoles) {
		t.Fatalf("normalized roles = %v, want %v", m1.Roles, wantRoles)
	}

	// Second membership for same principal in tenant-a (check ordering: tenant-a < tenant-b).
	if _, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{
		Issuer:   "https://idp.test",
		Subject:  "alice",
		TenantID: "tenant-a",
		Roles:    []domain.Role{domain.RolePlanner},
	}); err != nil {
		t.Fatalf("UpsertMembership(alice, tenant-a): %v", err)
	}
	// Another principal in tenant-a for ListMembershipsForTenant ordering.
	if _, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{
		Issuer:   "https://alpha-idp.test",
		Subject:  "zoe",
		TenantID: "tenant-a",
		Roles:    []domain.Role{domain.RoleOperator},
	}); err != nil {
		t.Fatalf("UpsertMembership(zoe, tenant-a): %v", err)
	}

	// Update existing membership: preserves CreatedAt, advances UpdatedAt, replaces Roles.
	now = now.Add(30 * time.Minute)
	m1Updated, err := repos.Tenants.UpsertMembership(ctx, domain.TenantMembership{
		Issuer:   "https://idp.test",
		Subject:  "alice",
		TenantID: "tenant-b",
		Roles:    []domain.Role{domain.RolePlanner},
	})
	if err != nil {
		t.Fatalf("UpsertMembership update: %v", err)
	}
	if !slices.Equal(m1Updated.Roles, []domain.Role{domain.RolePlanner}) {
		t.Fatalf("updated roles = %v, want [planner]", m1Updated.Roles)
	}
	if !m1Updated.CreatedAt.Equal(m1.CreatedAt) {
		t.Fatalf("CreatedAt changed on update: got %v, want %v", m1Updated.CreatedAt, m1.CreatedAt)
	}
	if !m1Updated.UpdatedAt.After(m1.UpdatedAt) {
		t.Fatalf("UpdatedAt did not advance: old=%v new=%v", m1.UpdatedAt, m1Updated.UpdatedAt)
	}

	// ListMembershipsForPrincipal ordered by tenant_id ASC.
	byPrincipal, err := repos.Tenants.ListMembershipsForPrincipal(ctx, "https://idp.test", "alice")
	if err != nil {
		t.Fatalf("ListMembershipsForPrincipal: %v", err)
	}
	if len(byPrincipal) != 2 || byPrincipal[0].TenantID != "tenant-a" || byPrincipal[1].TenantID != "tenant-b" {
		t.Fatalf("unexpected ListMembershipsForPrincipal order/result: %+v", byPrincipal)
	}

	// ListMembershipsForTenant ordered by issuer ASC, subject ASC.
	byTenant, err := repos.Tenants.ListMembershipsForTenant(ctx, "tenant-a")
	if err != nil {
		t.Fatalf("ListMembershipsForTenant: %v", err)
	}
	if len(byTenant) != 2 || byTenant[0].Issuer != "https://alpha-idp.test" || byTenant[1].Issuer != "https://idp.test" {
		t.Fatalf("unexpected ListMembershipsForTenant order/result: %+v", byTenant)
	}

	// DeleteMembership removes the row and subsequent GetMembership returns ErrCodeNotFound.
	if err := repos.Tenants.DeleteMembership(ctx, "https://idp.test", "alice", "tenant-b"); err != nil {
		t.Fatalf("DeleteMembership: %v", err)
	}
	if _, err := repos.Tenants.GetMembership(ctx, "https://idp.test", "alice", "tenant-b"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetMembership after delete err = %v, want ErrCodeNotFound", err)
	}
	// Idempotent delete on already-removed membership succeeds.
	if err := repos.Tenants.DeleteMembership(ctx, "https://idp.test", "alice", "tenant-b"); err != nil {
		t.Fatalf("second DeleteMembership: %v", err)
	}
}

func TestControlTokenRepoLifecycleAndCrossTenantIsolation(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	repos := NewRepos(db, DialectSQLite, nil)

	for _, id := range []domain.TenantID{"tenant-a", "tenant-b"} {
		if _, err := repos.Tenants.UpsertTenant(ctx, domain.Tenant{ID: id}); err != nil {
			t.Fatalf("seed tenant %s: %v", id, err)
		}
	}

	baseNS := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC).UnixNano()
	futureNS := baseNS + int64(time.Hour)

	// Fail-closed validation on empty/invalid TenantID and empty selectors.
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{TokenHash: "h1", TenantID: ""}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Put(empty tenant) err = %v, want ErrCodeValidation", err)
	}
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{TokenHash: "h1", TenantID: "bad tenant"}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Put(invalid tenant) err = %v, want ErrCodeValidation", err)
	}
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{TokenHash: "", TenantID: "tenant-a"}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Put(empty hash) err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tokens.RevokeByJob(ctx, "", "story-1", 0); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RevokeByJob(empty tenant) err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tokens.RevokeByJob(ctx, "tenant-a", "", 0); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RevokeByJob(empty job) err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tokens.RevokeBySession(ctx, "", "sess-1"); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RevokeBySession(empty tenant) err = %v, want ErrCodeValidation", err)
	}
	if _, err := repos.Tokens.RevokeBySession(ctx, "tenant-a", ""); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RevokeBySession(empty session) err = %v, want ErrCodeValidation", err)
	}

	// Put + Lookup round-trip.
	want := ControlTokenRecord{
		TokenHash:   "hash-a-job-1",
		TenantID:    "tenant-a",
		Job:         "story-1",
		Attempt:     1,
		GrantJSON:   `{"tenant_id":"tenant-a","job":"story-1","attempt":1}`,
		CreatedAtNS: baseNS,
		ExpiresAtNS: futureNS,
	}
	if err := repos.Tokens.Put(ctx, want); err != nil {
		t.Fatalf("Put(hash-a-job-1): %v", err)
	}
	got, err := repos.Tokens.Lookup(ctx, "hash-a-job-1", baseNS+1000)
	if err != nil {
		t.Fatalf("Lookup(hash-a-job-1): %v", err)
	}
	if got == nil || *got != want {
		t.Fatalf("Lookup mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}

	// Put upserts existing token_hash in place.
	updatedWant := want
	updatedWant.GrantJSON = `{"tenant_id":"tenant-a","job":"story-1","attempt":1,"updated":true}`
	if err := repos.Tokens.Put(ctx, updatedWant); err != nil {
		t.Fatalf("Put upsert(hash-a-job-1): %v", err)
	}
	got, err = repos.Tokens.Lookup(ctx, "hash-a-job-1", baseNS+1000)
	if err != nil {
		t.Fatalf("Lookup after upsert: %v", err)
	}
	if got == nil || *got != updatedWant {
		t.Fatalf("Lookup after upsert mismatch:\ngot:  %+v\nwant: %+v", got, updatedWant)
	}

	// Missing token lookup returns (nil, nil).
	if miss, err := repos.Tokens.Lookup(ctx, "missing-hash", baseNS); err != nil || miss != nil {
		t.Fatalf("Lookup(missing) = (%+v, %v), want (nil, nil)", miss, err)
	}

	// Lookup on expired token deletes the row and returns (nil, nil).
	expRec := ControlTokenRecord{
		TokenHash:   "hash-expired",
		TenantID:    "tenant-a",
		Job:         "story-exp",
		Attempt:     1,
		GrantJSON:   `{"tenant_id":"tenant-a"}`,
		CreatedAtNS: baseNS,
		ExpiresAtNS: baseNS + 500,
	}
	if err := repos.Tokens.Put(ctx, expRec); err != nil {
		t.Fatalf("Put(hash-expired): %v", err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-expired", baseNS+500); err != nil || got != nil {
		t.Fatalf("Lookup(expired) = (%+v, %v), want (nil, nil)", got, err)
	}
	// Verify expired row was physically deleted (RevokeByHash sees 0 rows).
	if n, err := repos.Tokens.RevokeByHash(ctx, "hash-expired"); err != nil || n != 0 {
		t.Fatalf("RevokeByHash(already-deleted expired) = (%d, %v), want (0, nil)", n, err)
	}

	// RevokeByHash deletes an active token and returns 1, then 0.
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{
		TokenHash:   "hash-revoke-one",
		TenantID:    "tenant-a",
		Job:         "story-hash",
		Attempt:     1,
		GrantJSON:   `{}`,
		CreatedAtNS: baseNS,
		ExpiresAtNS: futureNS,
	}); err != nil {
		t.Fatalf("Put(hash-revoke-one): %v", err)
	}
	if n, err := repos.Tokens.RevokeByHash(ctx, "hash-revoke-one"); err != nil || n != 1 {
		t.Fatalf("RevokeByHash = (%d, %v), want (1, nil)", n, err)
	}
	if n, err := repos.Tokens.RevokeByHash(ctx, "hash-revoke-one"); err != nil || n != 0 {
		t.Fatalf("second RevokeByHash = (%d, %v), want (0, nil)", n, err)
	}

	// Cross-tenant isolation on RevokeByJob:
	// Both Tenant A and Tenant B hold tokens for job="story-1" (attempts 1 & 2).
	for _, rec := range []ControlTokenRecord{
		{TokenHash: "hash-a-job-2", TenantID: "tenant-a", Job: "story-1", Attempt: 2, GrantJSON: `{}`, CreatedAtNS: baseNS, ExpiresAtNS: futureNS},
		{TokenHash: "hash-b-job-1", TenantID: "tenant-b", Job: "story-1", Attempt: 1, GrantJSON: `{}`, CreatedAtNS: baseNS, ExpiresAtNS: futureNS},
		{TokenHash: "hash-b-job-2", TenantID: "tenant-b", Job: "story-1", Attempt: 2, GrantJSON: `{}`, CreatedAtNS: baseNS, ExpiresAtNS: futureNS},
	} {
		if err := repos.Tokens.Put(ctx, rec); err != nil {
			t.Fatalf("Put(%s): %v", rec.TokenHash, err)
		}
	}

	// Tenant A revoking attempt 1 only deletes hash-a-job-1.
	n, err := repos.Tokens.RevokeByJob(ctx, "tenant-a", "story-1", 1)
	if err != nil || n != 1 {
		t.Fatalf("RevokeByJob(tenant-a, story-1, 1) = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-a-job-1", baseNS); err != nil || got != nil {
		t.Fatalf("hash-a-job-1 should be revoked, got (%+v, %v)", got, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-a-job-2", baseNS); err != nil || got == nil {
		t.Fatalf("hash-a-job-2 should remain active, got (%+v, %v)", got, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-b-job-1", baseNS); err != nil || got == nil || got.TenantID != "tenant-b" {
		t.Fatalf("Tenant B token hash-b-job-1 was affected by Tenant A revoke: (%+v, %v)", got, err)
	}

	// Tenant A revoking all attempts (attempt=0) deletes hash-a-job-2 and MUST NOT delete Tenant B's tokens.
	n, err = repos.Tokens.RevokeByJob(ctx, "tenant-a", "story-1", 0)
	if err != nil || n != 1 {
		t.Fatalf("RevokeByJob(tenant-a, story-1, 0) = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-a-job-2", baseNS); err != nil || got != nil {
		t.Fatalf("hash-a-job-2 should be revoked, got (%+v, %v)", got, err)
	}
	for _, h := range []string{"hash-b-job-1", "hash-b-job-2"} {
		if got, err := repos.Tokens.Lookup(ctx, h, baseNS); err != nil || got == nil || got.TenantID != "tenant-b" {
			t.Fatalf("Tenant B token %s must survive Tenant A RevokeByJob: (%+v, %v)", h, got, err)
		}
	}

	// Cross-tenant isolation on RevokeBySession:
	for _, rec := range []ControlTokenRecord{
		{TokenHash: "hash-a-sess", TenantID: "tenant-a", SessionID: "sess-1", GrantJSON: `{}`, CreatedAtNS: baseNS, ExpiresAtNS: futureNS},
		{TokenHash: "hash-b-sess", TenantID: "tenant-b", SessionID: "sess-1", GrantJSON: `{}`, CreatedAtNS: baseNS, ExpiresAtNS: futureNS},
	} {
		if err := repos.Tokens.Put(ctx, rec); err != nil {
			t.Fatalf("Put(%s): %v", rec.TokenHash, err)
		}
	}
	n, err = repos.Tokens.RevokeBySession(ctx, "tenant-a", "sess-1")
	if err != nil || n != 1 {
		t.Fatalf("RevokeBySession(tenant-a, sess-1) = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-a-sess", baseNS); err != nil || got != nil {
		t.Fatalf("hash-a-sess should be revoked, got (%+v, %v)", got, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-b-sess", baseNS); err != nil || got == nil || got.TenantID != "tenant-b" {
		t.Fatalf("Tenant B session token must survive Tenant A RevokeBySession: (%+v, %v)", got, err)
	}

	// SweepExpired removes only rows with expires_at_ns > 0 && expires_at_ns <= nowNS,
	// leaving non-expiring (expires_at_ns == 0) and future tokens intact.
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{
		TokenHash:   "hash-no-expiry",
		TenantID:    "tenant-a",
		SessionID:   "sess-forever",
		GrantJSON:   `{}`,
		CreatedAtNS: baseNS,
		ExpiresAtNS: 0,
	}); err != nil {
		t.Fatalf("Put(hash-no-expiry): %v", err)
	}
	if err := repos.Tokens.Put(ctx, ControlTokenRecord{
		TokenHash:   "hash-sweep-me",
		TenantID:    "tenant-b",
		SessionID:   "sess-old",
		GrantJSON:   `{}`,
		CreatedAtNS: baseNS,
		ExpiresAtNS: baseNS + 100,
	}); err != nil {
		t.Fatalf("Put(hash-sweep-me): %v", err)
	}

	swept, err := repos.Tokens.SweepExpired(ctx, baseNS+100)
	if err != nil || swept != 1 {
		t.Fatalf("SweepExpired = (%d, %v), want (1, nil)", swept, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-sweep-me", baseNS); err != nil || got != nil {
		t.Fatalf("hash-sweep-me should be swept, got (%+v, %v)", got, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-no-expiry", futureNS*2); err != nil || got == nil {
		t.Fatalf("hash-no-expiry should never expire, got (%+v, %v)", got, err)
	}
	if got, err := repos.Tokens.Lookup(ctx, "hash-b-sess", baseNS+100); err != nil || got == nil {
		t.Fatalf("hash-b-sess should remain active after sweep, got (%+v, %v)", got, err)
	}
}

func TestReposWorkInsideExternalTx(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	now := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)

	// Rolled-back tx leaves zero persisted rows.
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	r1 := NewRepos(tx1, DialectSQLite, func() time.Time { return now })
	if _, err := r1.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "rolled-back"}); err != nil {
		t.Fatalf("upsert in tx1: %v", err)
	}
	if err := r1.Tokens.Put(ctx, ControlTokenRecord{
		TokenHash:   "hash-rb",
		TenantID:    "rolled-back",
		Job:         "job-rb",
		CreatedAtNS: now.UnixNano(),
	}); err != nil {
		t.Fatalf("put token in tx1: %v", err)
	}
	if err := tx1.Rollback(); err != nil {
		t.Fatalf("rollback tx1: %v", err)
	}

	rootRepos := NewRepos(db, DialectSQLite, func() time.Time { return now })
	if _, err := rootRepos.Tenants.GetTenant(ctx, "rolled-back"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("rolled-back tenant visible: err=%v", err)
	}
	if got, err := rootRepos.Tokens.Lookup(ctx, "hash-rb", now.UnixNano()); err != nil || got != nil {
		t.Fatalf("rolled-back token visible: (%+v, %v)", got, err)
	}

	// Committed tx persists both tenant and token atomically.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	r2 := NewRepos(tx2, DialectSQLite, func() time.Time { return now })
	if _, err := r2.Tenants.UpsertTenant(ctx, domain.Tenant{ID: "committed"}); err != nil {
		t.Fatalf("upsert in tx2: %v", err)
	}
	if err := r2.Tokens.Put(ctx, ControlTokenRecord{
		TokenHash:   "hash-ok",
		TenantID:    "committed",
		Job:         "job-ok",
		CreatedAtNS: now.UnixNano(),
	}); err != nil {
		t.Fatalf("put token in tx2: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}

	if got, err := rootRepos.Tenants.GetTenant(ctx, "committed"); err != nil || got.ID != "committed" {
		t.Fatalf("committed tenant lookup failed: (%+v, %v)", got, err)
	}
	if got, err := rootRepos.Tokens.Lookup(ctx, "hash-ok", now.UnixNano()); err != nil || got == nil || got.TenantID != "committed" {
		t.Fatalf("committed token lookup failed: (%+v, %v)", got, err)
	}
}

func TestSystemJSONRoleSlicePropagatesErrors(t *testing.T) {
	if _, err := unmarshalJSONRoleSlice("[corrupt"); err == nil {
		t.Fatal("unmarshalJSONRoleSlice(corrupt) = nil, want error")
	}
	if roles, err := unmarshalJSONRoleSlice(""); err != nil || len(roles) != 0 {
		t.Fatalf("unmarshalJSONRoleSlice('') = (%v, %v), want empty slice", roles, err)
	}
	raw, err := marshalJSONRoleSlice([]domain.Role{domain.RoleOperator, domain.RoleApprover})
	if err != nil {
		t.Fatalf("marshalJSONRoleSlice: %v", err)
	}
	decoded, err := unmarshalJSONRoleSlice(raw)
	if err != nil || len(decoded) != 2 {
		t.Fatalf("unmarshalJSONRoleSlice(%q) = (%v, %v), want 2 roles", raw, decoded, err)
	}
}
