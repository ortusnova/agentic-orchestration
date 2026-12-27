package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/tenant"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func openTestStore(ctx context.Context, t *testing.T) *Store {
	t.Helper()
	nowFn := func() time.Time {
		return time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	}
	st, err := Open(ctx, Config{
		SQLitePath: filepath.Join(t.TempDir(), "ao.db"),
		Now:        nowFn,
	})
	if err != nil {
		t.Fatalf("Open sqlite store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func testApprover(tenantID domain.TenantID) domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "https://auth.example.com",
		Subject:    "approver-1",
		Username:   "approver",
		Name:       "Alice Approver",
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodOIDC,
		AMR:        []string{"mfa", "hwk"},
	})
}

func TestMigrationsIdempotencyAndFiveVersions(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(ctx, t)

	applied, err := st.AppliedMigrations(ctx)
	if err != nil {
		t.Fatalf("AppliedMigrations: %v", err)
	}
	if len(applied) != 9 {
		t.Fatalf("applied migrations = %d, want 9: %+v", len(applied), applied)
	}
	for i, want := range []int{1, 2, 3, 4, 5, 6, 7, 8, 9} {
		if applied[i].Version != want {
			t.Fatalf("applied[%d].Version = %d, want %d", i, applied[i].Version, want)
		}
	}

	// Re-running Migrate must be a clean no-op.
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if err := st.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	// Fresh installations must NOT seed a default tenant in migrations;
	// the sole superadmin platform tenant is provisioned pre-HTTP via `ao-control install`.
	var tenants []domain.Tenant
	if err := st.System(ctx, func(sys system.Repos) error {
		var listErr error
		tenants, listErr = sys.Tenants.ListTenants(ctx)
		return listErr
	}); err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if len(tenants) != 0 {
		t.Fatalf("fresh DB seeded %d tenant(s) in migrations, want 0: %+v", len(tenants), tenants)
	}
}

func TestPostgresMigrationsParseAndIncludeRLS(t *testing.T) {
	migs, err := LoadMigrations(DialectPostgres)
	if err != nil {
		t.Fatalf("LoadMigrations(postgres): %v", err)
	}
	if len(migs) != 9 {
		t.Fatalf("postgres migration count = %d, want 9", len(migs))
	}
	var mig5, mig6 Migration
	for _, m := range migs {
		stmts, err := SplitSQLStatements(m.SQL)
		if err != nil {
			t.Fatalf("SplitSQLStatements(%s): %v", m.Name, err)
		}
		if len(stmts) == 0 {
			t.Fatalf("migration %s split into 0 statements", m.Name)
		}
		if m.Version == 5 {
			mig5 = m
		}
		if m.Version == 6 {
			mig6 = m
		}
	}
	for _, mustContain := range []string{
		"CREATE TABLE IF NOT EXISTS tenants",
		"CREATE TABLE IF NOT EXISTS tenant_memberships",
		"ENABLE ROW LEVEL SECURITY",
		"FORCE ROW LEVEL SECURITY",
		"app.tenant_id",
		"WITH CHECK",
		"DISABLE TRIGGER approval_audit_no_update",
		"ENABLE TRIGGER approval_audit_no_update",
	} {
		if !strings.Contains(mig5.SQL, mustContain) {
			t.Fatalf("postgres 005_multi_tenant.sql missing %q", mustContain)
		}
	}
	for _, mustContain := range []string{
		"CREATE TABLE IF NOT EXISTS workstream_flows",
		"CREATE TABLE IF NOT EXISTS projects",
		"CREATE TABLE IF NOT EXISTS repositories",
		"CREATE TABLE IF NOT EXISTS workclasses",
		"CREATE TABLE IF NOT EXISTS usage_records",
		"CREATE TABLE IF NOT EXISTS quota_windows",
		"ENABLE ROW LEVEL SECURITY",
		"FORCE ROW LEVEL SECURITY",
		"app.tenant_id",
		"WITH CHECK",
	} {
		if !strings.Contains(mig6.SQL, mustContain) {
			t.Fatalf("postgres 006_domain_entities.sql missing %q", mustContain)
		}
	}
}

func TestUpgradeFromPre005DatabaseBackfillsDefaultTenantAndPreservesTriggers(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "upgrade.db")

	// Apply only 001..004 manually to simulate an existing single-tenant DB.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	rawDB.SetMaxOpenConns(1)
	if _, err := rawDB.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		t.Fatalf("pragma foreign_keys: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at REAL NOT NULL)`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	migs, err := LoadMigrations(DialectSQLite)
	if err != nil {
		t.Fatalf("LoadMigrations(sqlite): %v", err)
	}
	for _, m := range migs {
		if m.Version >= 5 {
			continue
		}
		stmts, err := SplitSQLStatements(m.SQL)
		if err != nil {
			t.Fatalf("split %s: %v", m.Name, err)
		}
		for _, stmt := range stmts {
			if _, err := rawDB.ExecContext(ctx, stmt); err != nil {
				t.Fatalf("exec %s: %v", m.Name, err)
			}
		}
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, 1.0)`, m.Version, m.Name); err != nil {
			t.Fatalf("record migration %d: %v", m.Version, err)
		}
	}

	// Seed pre-005 rows including parent/child interactive_sessions + approval_audit + control_tokens.
	for _, q := range []string{
		`INSERT INTO stories (id, title, created_at, updated_at) VALUES ('s-legacy', 'Legacy story', 1.0, 1.0)`,
		`INSERT INTO approval_audit (story_id, principal, auth_method, decision, created_at) VALUES ('s-legacy', 'user:alice', 'oidc', 'approve', 1.0)`,
		`INSERT INTO interactive_sessions (id, owner_principal, owner_key, profile, workspace_uri, last_activity_at, created_at, updated_at) VALUES ('sess-legacy', 'user:alice', 'iss|sub', 'standard', 'scratch://x', 1.0, 1.0, 1.0)`,
		`INSERT INTO interactive_session_grants (id, session_id, grant_kind, target, granted_by, expires_at, created_at) VALUES ('grant-legacy', 'sess-legacy', 'path', '/ws', 'user:alice', 9999.0, 1.0)`,
		`INSERT INTO interactive_session_events (session_id, event_type, created_at) VALUES ('sess-legacy', 'created', 1.0)`,
		`INSERT INTO control_tokens (token_hash, job, attempt, session_id, grant_json, created_at_ns, expires_at_ns) VALUES ('hash-legacy', 'job-1', 1, '', '{}', 10, 0)`,
	} {
		if _, err := rawDB.ExecContext(ctx, q); err != nil {
			t.Fatalf("seed pre-005 row (%s): %v", q, err)
		}
	}
	_ = rawDB.Close()

	// Opening Store must apply 005 cleanly, backfill all rows to 'default', and preserve triggers.
	st, err := Open(ctx, Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("Open upgraded store: %v", err)
	}
	defer func() { _ = st.Close() }()

	const legacyBackfillTenant = domain.TenantID("default")
	if err := st.Read(ctx, legacyBackfillTenant, func(repos tenant.Repos) error {
		s, err := repos.Work.GetStory(ctx, "s-legacy")
		if err != nil || s.Title != "Legacy story" {
			return errors.New("legacy story missing after 005 upgrade")
		}
		audits, err := repos.Approvals.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: "s-legacy"})
		if err != nil || len(audits) != 1 {
			return errors.New("legacy approval_audit missing after 005 upgrade")
		}
		grants, err := repos.Sessions.ListSessionGrants(ctx, "sess-legacy", false, time.Time{})
		if err != nil || len(grants) != 1 {
			return errors.New("legacy session grant missing after 005 upgrade")
		}
		events, err := repos.Sessions.ListSessionEvents(ctx, "sess-legacy", 0, 10)
		if err != nil || len(events) != 1 {
			return errors.New("legacy session event missing after 005 upgrade")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify upgraded default tenant data: %v", err)
	}

	if err := st.System(ctx, func(sys system.Repos) error {
		rec, err := sys.Tokens.Lookup(ctx, "hash-legacy", 20)
		if err != nil || rec == nil || rec.TenantID != legacyBackfillTenant {
			return errors.New("legacy control_token not backfilled to default tenant")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify upgraded control_token: %v", err)
	}

	// Verify approval_audit immutability triggers survived 005 rebuild.
	if _, err := st.db.ExecContext(ctx, "UPDATE approval_audit SET reason = 'tampered' WHERE story_id = 's-legacy'"); err == nil {
		t.Fatal("expected approval_audit UPDATE to be rejected by trigger after 005 upgrade")
	}
	if _, err := st.db.ExecContext(ctx, "DELETE FROM approval_audit WHERE story_id = 's-legacy'"); err == nil {
		t.Fatal("expected approval_audit DELETE to be rejected by trigger after 005 upgrade")
	}
}

func TestUoWAtomicityPanicRollbackAndNonReentrancy(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(ctx, t)
	const testTenant = domain.TenantID("tenant-uow")
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: testTenant, Slug: "tenant-uow", Name: "UoW Tenant", Status: domain.TenantStatusActive})
		return err
	}); err != nil {
		t.Fatalf("provision test tenant: %v", err)
	}

	// Empty TenantID fails closed without opening a transaction.
	if err := st.Read(ctx, "", func(tenant.Repos) error { return nil }); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Read empty tenant = %v, want ErrCodeValidation", err)
	}
	if err := st.WithTx(ctx, "   ", func(tenant.Repos) error { return nil }); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("WithTx empty tenant = %v, want ErrCodeValidation", err)
	}

	// Multi-repo write rollback on error leaves zero partial state.
	errBoom := errors.New("simulated audit failure")
	if err := st.WithTx(ctx, testTenant, func(repos tenant.Repos) error {
		if _, err := repos.Work.CreateStory(ctx, domain.Story{ID: "s-rollback", Title: "Should roll back", Source: domain.StorySourceNative}); err != nil {
			return err
		}
		return errBoom
	}); !errors.Is(err, errBoom) {
		t.Fatalf("WithTx rollback err = %v, want errBoom", err)
	}
	if err := st.Read(ctx, testTenant, func(repos tenant.Repos) error {
		_, err := repos.Work.GetStory(ctx, "s-rollback")
		if !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("expected s-rollback to be rolled back, got err=%v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("Read after rollback: %v", err)
	}

	// Panic inside WithTx rolls back and re-panics.
	func() {
		defer func() {
			r := recover()
			if r != "boom-panic" {
				t.Fatalf("expected re-panic 'boom-panic', got %v", r)
			}
		}()
		_ = st.WithTx(ctx, testTenant, func(repos tenant.Repos) error {
			_, _ = repos.Work.CreateStory(ctx, domain.Story{ID: "s-panic", Title: "Panic story", Source: domain.StorySourceNative})
			panic("boom-panic")
		})
	}()
	if err := st.Read(ctx, testTenant, func(repos tenant.Repos) error {
		_, err := repos.Work.GetStory(ctx, "s-panic")
		if !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("expected s-panic to be rolled back, got err=%v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("Read after panic rollback: %v", err)
	}

	// Non-reentrancy fails fast instead of deadlocking SQLite SetMaxOpenConns(1).
	if err := st.WithTx(ctx, testTenant, func(tenant.Repos) error {
		return st.Read(ctx, testTenant, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("nested Read inside WithTx = %v, want ErrCodeValidation", err)
	}
	if err := st.Read(ctx, testTenant, func(tenant.Repos) error {
		return st.WithTx(ctx, testTenant, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("nested WithTx inside Read = %v, want ErrCodeValidation", err)
	}
	if err := st.System(ctx, func(system.Repos) error {
		return st.System(ctx, func(system.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("nested System inside System = %v, want ErrCodeValidation", err)
	}
	if err := st.System(ctx, func(system.Repos) error {
		return st.Read(ctx, testTenant, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("nested Read inside System = %v, want ErrCodeValidation", err)
	}
}

func TestTryAdvisoryLockSQLiteMutualExclusion(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(ctx, t)

	rel1, ok1, err := st.TryAdvisoryLock(ctx, 42)
	if err != nil || !ok1 || rel1 == nil {
		t.Fatalf("first TryAdvisoryLock = (%v, %v), want true/nil", ok1, err)
	}
	rel2, ok2, err := st.TryAdvisoryLock(ctx, 42)
	if err != nil || ok2 || rel2 != nil {
		t.Fatalf("second TryAdvisoryLock = (%v, %v), want false/nil", ok2, err)
	}
	rel1()
	rel1() // idempotent
	rel3, ok3, err := st.TryAdvisoryLock(ctx, 42)
	if err != nil || !ok3 || rel3 == nil {
		t.Fatalf("third TryAdvisoryLock after release = (%v, %v), want true/nil", ok3, err)
	}
	rel3()
}

func TestRetryPostgresStartup(t *testing.T) {
	ctx := context.Background()
	attempts := 0
	err := retryPostgresStartup(ctx, 2*time.Second, 10*time.Millisecond, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("dial tcp 127.0.0.1:5432: connect: connection refused")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("retryPostgresStartup = %v, want nil", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}

	// Permanent auth/config errors MUST fail fast on attempt 1 instead of retrying.
	for _, permErr := range []string{
		`failed to connect: FATAL: password authentication failed for user "ao_app" (SQLSTATE 28P01)`,
		`failed to connect: FATAL: database "ao_missing" does not exist (SQLSTATE 3D000)`,
		`failed to connect: FATAL: no pg_hba.conf entry for host (SQLSTATE 28000)`,
	} {
		permAttempts := 0
		gotErr := retryPostgresStartup(ctx, 2*time.Second, 10*time.Millisecond, func(context.Context) error {
			permAttempts++
			return errors.New(permErr)
		})
		if gotErr == nil || permAttempts != 1 {
			t.Fatalf("permanent error %q: attempts=%d err=%v, want 1 attempt fail-fast", permErr, permAttempts, gotErr)
		}
	}
}

func TestCrossTenantIsolation(t *testing.T) {
	ctx := context.Background()
	t.Run("sqlite", func(t *testing.T) {
		st := openTestStore(ctx, t)
		runCrossTenantIsolationSuite(t, ctx, st, false)
	})

	if pgURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_URL")); pgURL != "" {
		t.Run("postgres_rls_nobypassrls", func(t *testing.T) {
			st, err := Open(ctx, Config{DatabaseURL: pgURL})
			if err != nil {
				t.Fatalf("Open postgres store: %v", err)
			}
			defer func() { _ = st.Close() }()
			runCrossTenantIsolationSuite(t, ctx, st, true)
		})
	}
}

func runCrossTenantIsolationSuite(t *testing.T, ctx context.Context, st *Store, assertPostgresRLS bool) {
	t.Helper()
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	tenantA := domain.TenantID("tenant-a-" + suffix)
	tenantB := domain.TenantID("tenant-b-" + suffix)

	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantA, Slug: string(tenantA), Name: "Tenant A"}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantB, Slug: string(tenantB), Name: "Tenant B"}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants A & B: %v", err)
	}

	// Seed identical IDs in Tenant A and Tenant B (proving composite PKs allow independent ID spaces).
	const (
		storyID   = "story-shared-id"
		sessionID = "sess-shared-id"
		flowID    = "flow-shared-id"
		projectID = "proj-shared-id"
		usageID   = "usg-shared-id"
	)
	if err := st.WithTx(ctx, tenantA, func(repos tenant.Repos) error {
		if _, err := repos.Work.CreateStory(ctx, domain.Story{
			ID: storyID, Project: "proj", PlanKey: "c1/s1", Title: "Tenant A Story", Source: domain.StorySourceNative,
		}); err != nil {
			return err
		}
		if _, _, err := repos.Approvals.RecordApproval(ctx, testApprover(tenantA), domain.DecisionRequest{
			StoryID: storyID, Decision: domain.DecisionApprove, Reason: "approved in A",
		}); err != nil {
			return err
		}
		if _, err := repos.Sessions.CreateSession(ctx, domain.Session{
			ID: sessionID, Mode: domain.SessionModeHybrid, WorkstreamID: "ws-a", OwnerPrincipal: "user:alice", OwnerKey: "iss|a", Profile: "standard", WorkspaceURI: "scratch://a",
		}); err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateFlow(ctx, domain.WorkstreamFlow{
			ID:      flowID,
			Slug:    "feature-dev",
			Name:    "Tenant A Flow",
			Enabled: true,
			Steps:   []domain.FlowStep{{ID: "plan", Name: "Plan", Kind: "agent"}},
		}); err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
			ID:   projectID,
			Slug: "core-proj",
			Name: "Tenant A Project",
		}); err != nil {
			return err
		}
		if _, err := repos.Metering.RecordUsage(ctx, domain.UsageRecord{
			ID:           usageID,
			WorkstreamID: "ws-a",
			Provider:     "anthropic",
			Model:        "claude-sonnet-4",
			BillingMode:  "api",
			InputTokens:  500,
			OutputTokens: 100,
			CostUSD:      0.01,
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenant A: %v", err)
	}

	// Tenant B cannot see Tenant A's story, audit rows, session, flow, project, or usage.
	if err := st.Read(ctx, tenantB, func(repos tenant.Repos) error {
		if _, err := repos.Work.GetStory(ctx, storyID); !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("tenant B saw tenant A story: err=%v", err)
		}
		if stories, err := repos.Work.ListStories(ctx, StoryFilter{}); err != nil || len(stories) != 0 {
			t.Fatalf("tenant B ListStories = %d, err=%v; want 0", len(stories), err)
		}
		if audits, err := repos.Approvals.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: storyID}); err != nil || len(audits) != 0 {
			t.Fatalf("tenant B saw tenant A approval_audit: %d, err=%v", len(audits), err)
		}
		if _, err := repos.Sessions.GetSession(ctx, sessionID); !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("tenant B saw tenant A session: err=%v", err)
		}
		if _, err := repos.Catalog.GetFlow(ctx, flowID); !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("tenant B saw tenant A flow: err=%v", err)
		}
		if _, err := repos.Catalog.GetProject(ctx, projectID); !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("tenant B saw tenant A project: err=%v", err)
		}
		if _, err := repos.Metering.GetUsage(ctx, usageID); !domain.IsCode(err, domain.ErrCodeNotFound) {
			t.Fatalf("tenant B saw tenant A usage record: err=%v", err)
		}
		if usageList, err := repos.Metering.ListUsage(ctx, UsageFilter{}); err != nil || len(usageList) != 0 {
			t.Fatalf("tenant B ListUsage = %d, err=%v; want 0", len(usageList), err)
		}
		return nil
	}); err != nil {
		t.Fatalf("read tenant B: %v", err)
	}

	// Tenant B cannot attach a session grant to Tenant A's session (composite FK enforcement).
	if err := st.WithTx(ctx, tenantB, func(repos tenant.Repos) error {
		_, err := repos.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
			ID: "grant-xtenant", SessionID: sessionID, GrantKind: domain.SessionGrantPath, Target: "/secret", GrantedBy: "user:mallory", ExpiresAt: time.Now().Add(time.Hour),
		})
		return err
	}); err == nil {
		t.Fatal("expected composite FK to reject tenant B grant pointing to tenant A session")
	}

	// Tenant B can create its own story, flow, project, and usage record with identical IDs without colliding with Tenant A.
	if err := st.WithTx(ctx, tenantB, func(repos tenant.Repos) error {
		if _, err := repos.Work.CreateStory(ctx, domain.Story{
			ID: storyID, Project: "proj", PlanKey: "c1/s1", Title: "Tenant B Story", Source: domain.StorySourceNative,
		}); err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateFlow(ctx, domain.WorkstreamFlow{
			ID:      flowID,
			Slug:    "feature-dev",
			Name:    "Tenant B Flow",
			Enabled: true,
			Steps:   []domain.FlowStep{{ID: "plan", Name: "Plan", Kind: "agent"}},
		}); err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
			ID:   projectID,
			Slug: "core-proj",
			Name: "Tenant B Project",
		}); err != nil {
			return err
		}
		if _, err := repos.Metering.RecordUsage(ctx, domain.UsageRecord{
			ID:           usageID,
			WorkstreamID: "ws-b",
			Provider:     "openai",
			Model:        "gpt-4.1",
			BillingMode:  "api",
			InputTokens:  700,
			OutputTokens: 200,
			CostUSD:      0.02,
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenant B same-ID entities: %v", err)
	}

	// Verify Tenant A's story is untouched and Tenant B's is separate.
	var titleA, titleB string
	_ = st.Read(ctx, tenantA, func(repos tenant.Repos) error {
		s, err := repos.Work.GetStory(ctx, storyID)
		if err == nil {
			titleA = s.Title
		}
		return err
	})
	_ = st.Read(ctx, tenantB, func(repos tenant.Repos) error {
		s, err := repos.Work.GetStory(ctx, storyID)
		if err == nil {
			titleB = s.Title
		}
		return err
	})
	if titleA != "Tenant A Story" || titleB != "Tenant B Story" {
		t.Fatalf("story isolation broken: titleA=%q titleB=%q", titleA, titleB)
	}

	// Cross-tenant control_token revocation isolation.
	if err := st.System(ctx, func(sys system.Repos) error {
		if err := sys.Tokens.Put(ctx, ControlTokenRecord{TokenHash: "tok-a-" + string(tenantA), TenantID: tenantA, Job: "story-1", Attempt: 1, GrantJSON: "{}", CreatedAtNS: 1}); err != nil {
			return err
		}
		if err := sys.Tokens.Put(ctx, ControlTokenRecord{TokenHash: "tok-b-" + string(tenantB), TenantID: tenantB, Job: "story-1", Attempt: 1, GrantJSON: "{}", CreatedAtNS: 1}); err != nil {
			return err
		}
		if n, err := sys.Tokens.RevokeByJob(ctx, tenantA, "story-1", 0); err != nil || n != 1 {
			t.Fatalf("RevokeByJob(tenantA) = (%d, %v), want (1, nil)", n, err)
		}
		recB, err := sys.Tokens.Lookup(ctx, "tok-b-"+string(tenantB), 2)
		if err != nil || recB == nil || recB.TenantID != tenantB {
			t.Fatalf("tenant B token unexpectedly revoked or altered: %+v, err=%v", recB, err)
		}
		return nil
	}); err != nil {
		t.Fatalf("token isolation check: %v", err)
	}

	// On PostgreSQL (running as a NOBYPASSRLS role), directly prove FORCE ROW LEVEL SECURITY
	// blocks raw SQL reads and mismatched tenant_id inserts even when WHERE tenant_id is omitted.
	if assertPostgresRLS {
		tx, err := st.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin raw pg rls tx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(tenantA)); err != nil {
			t.Fatalf("set app.tenant_id: %v", err)
		}
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM stories WHERE id = $1", storyID).Scan(&count); err != nil {
			t.Fatalf("raw RLS select: %v", err)
		}
		if count != 1 {
			t.Fatalf("Postgres FORCE RLS select without tenant_id predicate returned %d rows, want 1 (only tenant A)", count)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO stories (tenant_id, id, title, created_at, updated_at) VALUES ($1, $2, 'spoof', 1.0, 1.0)", string(tenantB), "rls-spoof-id"); err == nil {
			t.Fatal("Postgres FORCE RLS WITH CHECK failed to reject mismatched tenant_id insert")
		}
		_ = tx.Rollback()

		// Open a fresh transaction after the expected RLS rejection (PostgreSQL aborts the tx on SQL errors).
		tx2, err := st.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin raw pg rls tx2: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()
		if _, err := tx2.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(tenantA)); err != nil {
			t.Fatalf("set app.tenant_id on tx2: %v", err)
		}
		var flowCount int
		if err := tx2.QueryRowContext(ctx, "SELECT COUNT(*) FROM workstream_flows WHERE id = $1", flowID).Scan(&flowCount); err != nil {
			t.Fatalf("raw RLS select on workstream_flows: %v", err)
		}
		if flowCount != 1 {
			t.Fatalf("Postgres FORCE RLS select on workstream_flows without tenant_id predicate returned %d rows, want 1 (only tenant A)", flowCount)
		}
		if _, err := tx2.ExecContext(ctx, "INSERT INTO workstream_flows (tenant_id, id, slug, name, created_at, updated_at) VALUES ($1, $2, 'spoof', 'Spoof', 1.0, 1.0)", string(tenantB), "rls-spoof-flow"); err == nil {
			t.Fatal("Postgres FORCE RLS WITH CHECK on workstream_flows failed to reject mismatched tenant_id insert")
		}
	}
}

func TestActiveTxGuardSQLiteOnlyAndPostgresZeroOverhead(t *testing.T) {
	ctx := context.Background()

	t.Run("sqlite_nested_tx_rejected", func(t *testing.T) {
		st := openTestStore(ctx, t)
		const tid domain.TenantID = "sqlite-nested"
		if err := st.System(ctx, func(sys system.Repos) error {
			if st.activeTxCount.Load() != 1 || !st.isSameGoroutineActiveTx() {
				t.Fatalf("expected activeTxCount=1 and same-goroutine guard active inside SQLite System tx")
			}
			if nestedErr := st.System(ctx, func(system.Repos) error { return nil }); !domain.IsCode(nestedErr, domain.ErrCodeValidation) {
				t.Fatalf("nested System inside System err = %v, want ErrCodeValidation", nestedErr)
			}
			_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tid, Slug: string(tid), Name: "SQLite Nested"})
			return err
		}); err != nil {
			t.Fatalf("seed tenant: %v", err)
		}
		if st.activeTxCount.Load() != 0 {
			t.Fatalf("activeTxCount after System = %d, want 0", st.activeTxCount.Load())
		}

		if err := st.WithTx(ctx, tid, func(tenant.Repos) error {
			if st.activeTxCount.Load() != 1 || !st.isSameGoroutineActiveTx() {
				t.Fatalf("expected activeTxCount=1 and same-goroutine guard active inside SQLite WithTx")
			}
			if nestedErr := st.WithTx(ctx, tid, func(tenant.Repos) error { return nil }); !domain.IsCode(nestedErr, domain.ErrCodeValidation) {
				t.Fatalf("nested WithTx err = %v, want ErrCodeValidation", nestedErr)
			}
			if nestedErr := st.Read(ctx, tid, func(tenant.Repos) error { return nil }); !domain.IsCode(nestedErr, domain.ErrCodeValidation) {
				t.Fatalf("nested Read inside WithTx err = %v, want ErrCodeValidation", nestedErr)
			}
			if nestedErr := st.System(ctx, func(system.Repos) error { return nil }); !domain.IsCode(nestedErr, domain.ErrCodeValidation) {
				t.Fatalf("nested System inside WithTx err = %v, want ErrCodeValidation", nestedErr)
			}
			return nil
		}); err != nil {
			t.Fatalf("WithTx: %v", err)
		}
		if st.activeTxCount.Load() != 0 {
			t.Fatalf("activeTxCount after WithTx = %d, want 0", st.activeTxCount.Load())
		}
	})

	t.Run("postgres_dialect_guard_is_noop", func(t *testing.T) {
		pgStub := &Store{dialect: DialectPostgres}
		release := pgStub.acquireActiveTxOwner()
		if pgStub.activeTxCount.Load() != 0 {
			t.Fatalf("postgres activeTxCount = %d, want 0 (zero runtime.Stack tracking)", pgStub.activeTxCount.Load())
		}
		if pgStub.isSameGoroutineActiveTx() {
			t.Fatal("postgres isSameGoroutineActiveTx() = true, want false")
		}
		release()
		if pgStub.activeTxCount.Load() != 0 {
			t.Fatalf("postgres activeTxCount after release = %d, want 0", pgStub.activeTxCount.Load())
		}
	})

	pgURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_URL"))
	if pgURL == "" && os.Getenv("AO_REQUIRE_POSTGRES_TESTS") == "1" {
		t.Fatal("AO_REQUIRE_POSTGRES_TESTS=1 is set but AO_TEST_POSTGRES_URL is empty")
	}
	if pgURL != "" {
		t.Run("postgres_live_tx_zero_tracking", func(t *testing.T) {
			st, err := Open(ctx, Config{DatabaseURL: pgURL})
			if err != nil {
				t.Fatalf("Open postgres store: %v", err)
			}
			defer func() { _ = st.Close() }()

			tid := domain.TenantID(fmt.Sprintf("pg-tx-clean-%x", time.Now().UnixNano()))
			if err := st.System(ctx, func(sys system.Repos) error {
				if st.activeTxCount.Load() != 0 || st.isSameGoroutineActiveTx() {
					t.Fatalf("expected zero activeTx tracking on Postgres System tx")
				}
				_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tid, Slug: string(tid), Name: "PG Clean"})
				return err
			}); err != nil {
				t.Fatalf("postgres System: %v", err)
			}
			if err := st.WithTx(ctx, tid, func(repos tenant.Repos) error {
				if st.activeTxCount.Load() != 0 || st.isSameGoroutineActiveTx() {
					t.Fatalf("expected zero activeTx tracking on Postgres WithTx")
				}
				_, err := repos.Work.CreateStory(ctx, domain.Story{ID: "pg-clean-s1", Title: "Clean PG Tx"})
				return err
			}); err != nil {
				t.Fatalf("postgres WithTx: %v", err)
			}
			if err := st.Read(ctx, tid, func(repos tenant.Repos) error {
				if st.activeTxCount.Load() != 0 || st.isSameGoroutineActiveTx() {
					t.Fatalf("expected zero activeTx tracking on Postgres Read")
				}
				got, err := repos.Work.GetStory(ctx, "pg-clean-s1")
				if err != nil || got.Title != "Clean PG Tx" {
					t.Fatalf("GetStory = (%+v, %v)", got, err)
				}
				return nil
			}); err != nil {
				t.Fatalf("postgres Read: %v", err)
			}
		})
	}
}
