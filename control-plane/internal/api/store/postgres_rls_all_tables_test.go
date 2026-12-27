package store

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/tenant"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

var all24TenantTables = []string{
	"deliveries",
	"attention_items",
	"workstreams",
	"forge_sync_state",
	"forge_webhook_events",
	"ao_goals",
	"ao_gate_audit",
	"interactive_sessions",
	"interactive_session_grants",
	"interactive_session_events",
	"user_provider_connections",
	"epics",
	"stories",
	"story_dependencies",
	"approval_audit",
	"hitl_approvals",
	"workstream_flows",
	"projects",
	"repositories",
	"workclasses",
	"usage_records",
	"quota_windows",
	"execution_attempts",
	"provider_routes",
}

var all5AppendOnlyTables = []string{
	"approval_audit",
	"ao_gate_audit",
	"forge_webhook_events",
	"interactive_session_events",
	"usage_records",
}

var explicitPublicSystemTables = map[string]bool{
	"schema_migrations":  true,
	"tenants":            true,
	"tenant_memberships": true,
	"control_tokens":     true,
}

func requirePostgresTestsEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("AO_REQUIRE_POSTGRES_TESTS"))) {
	case "1", "true":
		return true
	default:
		return false
	}
}

func skipOrFatalPostgresUnavailable(t *testing.T, format string, args ...any) {
	t.Helper()
	if requirePostgresTestsEnabled() {
		t.Fatalf("AO_REQUIRE_POSTGRES_TESTS is enabled: "+format, args...)
	}
	t.Skipf(format, args...)
}

// startTestPostgres returns (adminURL, runtimeURL) against either
// AO_TEST_POSTGRES_ADMIN_URL (preferred when AO_TEST_POSTGRES_URL points to a
// strict NOSUPERUSER NOBYPASSRLS runtime role), AO_TEST_POSTGRES_URL, or an
// ephemeral local PostgreSQL instance booted via initdb/pg_ctl on a Unix domain
// socket.
func startTestPostgres(t *testing.T) (adminURL, runtimeURL string) {
	t.Helper()
	if envURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_ADMIN_URL")); envURL != "" {
		return setupPostgresRuntimeRole(t, envURL)
	}
	if envURL := strings.TrimSpace(os.Getenv("AO_TEST_POSTGRES_URL")); envURL != "" {
		return setupPostgresRuntimeRole(t, envURL)
	}

	initdbBin, err := exec.LookPath("initdb")
	if err != nil {
		skipOrFatalPostgresUnavailable(t, "AO_TEST_POSTGRES_URL not set and initdb not on PATH: %v", err)
	}
	pgCtlBin, err := exec.LookPath("pg_ctl")
	if err != nil {
		skipOrFatalPostgresUnavailable(t, "AO_TEST_POSTGRES_URL not set and pg_ctl not on PATH: %v", err)
	}

	// Use a short directory under /tmp so Unix socket sun_path stays well under 107 bytes.
	pgRoot, err := os.MkdirTemp("/tmp", "ao-pgtest-*")
	if err != nil {
		t.Fatalf("MkdirTemp for postgres: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(pgRoot) })

	dataDir := filepath.Join(pgRoot, "data")
	sockDir := filepath.Join(pgRoot, "sock")
	logFile := filepath.Join(pgRoot, "postgres.log")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatalf("mkdir sockDir: %v", err)
	}

	initCmd := exec.Command(initdbBin, "-D", dataDir, "-U", "postgres", "-A", "trust", "--encoding=UTF8", "--no-locale")
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("initdb failed: %v\n%s", err, string(out))
	}

	pgOpts := fmt.Sprintf("-k %s -h '' -c fsync=off -c synchronous_commit=off -c full_page_writes=off", sockDir)
	startCmd := exec.Command(pgCtlBin, "-D", dataDir, "-l", logFile, "-o", pgOpts, "-w", "start")
	if out, err := startCmd.CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(logFile)
		t.Fatalf("pg_ctl start failed: %v\n%s\nlog:\n%s", err, string(out), string(logBytes))
	}
	t.Cleanup(func() {
		stopCmd := exec.Command(pgCtlBin, "-D", dataDir, "-m", "immediate", "-w", "stop")
		_ = stopCmd.Run()
	})

	u := &url.URL{
		Scheme: "postgres",
		User:   url.User("postgres"),
		Path:   "/postgres",
	}
	q := u.Query()
	q.Set("host", sockDir)
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	return setupPostgresRuntimeRole(t, u.String())
}

func setupPostgresRuntimeRole(t *testing.T, baseURL string) (adminURL, runtimeURL string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Create an isolated test database so AO_TEST_POSTGRES_URL runs are hermetic.
	baseDB, err := sql.Open("pgx", baseURL)
	if err != nil {
		t.Fatalf("open base postgres: %v", err)
	}
	defer func() { _ = baseDB.Close() }()

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
	dbName := "ao_rls_test_" + suffix
	roleName := "ao_rls_runtime_" + suffix
	rolePass := "rls_test_pass_" + suffix

	if _, err := baseDB.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE %s", dbName)); err != nil {
		t.Fatalf("create test database %s: %v", dbName, err)
	}
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		db, err := sql.Open("pgx", baseURL)
		if err != nil {
			return
		}
		defer func() { _ = db.Close() }()
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid()", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP DATABASE IF EXISTS %s", dbName))
		_, _ = db.ExecContext(cleanCtx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleName))
	})

	parsedAdmin, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse baseURL: %v", err)
	}
	parsedAdmin.Path = "/" + dbName
	adminURL = parsedAdmin.String()

	// Run migrations 001..007 as admin.
	adminStore, err := Open(ctx, Config{DatabaseURL: adminURL})
	if err != nil {
		t.Fatalf("Open admin postgres store (migrations 001..007): %v", err)
	}
	if err := adminStore.Close(); err != nil {
		t.Fatalf("close admin store: %v", err)
	}

	// Provision a strict NOSUPERUSER NOBYPASSRLS runtime role with DML privileges.
	adminDB, err := sql.Open("pgx", adminURL)
	if err != nil {
		t.Fatalf("open admin test db: %v", err)
	}
	defer func() { _ = adminDB.Close() }()

	roleStmts := []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS", roleName, rolePass),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", dbName, roleName),
		fmt.Sprintf("GRANT USAGE ON SCHEMA public TO %s", roleName),
		fmt.Sprintf("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %s", roleName),
		fmt.Sprintf("GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO %s", roleName),
	}
	for _, stmt := range roleStmts {
		if _, err := adminDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("setup runtime role (%s): %v", stmt, err)
		}
	}

	parsedRuntime, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse adminURL: %v", err)
	}
	parsedRuntime.User = url.UserPassword(roleName, rolePass)
	runtimeURL = parsedRuntime.String()
	return adminURL, runtimeURL
}

func TestPostgresRLSAll24TenantTablesAndImmutability(t *testing.T) {
	ctx := context.Background()
	_, runtimeURL := startTestPostgres(t)

	now := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
	st, err := Open(ctx, Config{
		DatabaseURL: runtimeURL,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("Open runtime NOBYPASSRLS store: %v", err)
	}
	defer func() { _ = st.Close() }()

	// 1. Confirm current role is strictly NOSUPERUSER + NOBYPASSRLS.
	var isSuper, canBypass bool
	if err := st.db.QueryRowContext(ctx, "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user").Scan(&isSuper, &canBypass); err != nil {
		t.Fatalf("query pg_roles: %v", err)
	}
	if isSuper || canBypass {
		t.Fatalf("expected NOSUPERUSER NOBYPASSRLS role, got super=%v bypassrls=%v", isSuper, canBypass)
	}

	// 2. Confirm all 9 migrations applied.
	applied, err := st.AppliedMigrations(ctx)
	if err != nil {
		t.Fatalf("AppliedMigrations: %v", err)
	}
	if len(applied) < 9 || applied[len(applied)-1].Version != 9 {
		t.Fatalf("expected migrations 1..9 applied, got %+v", applied)
	}

	// 3. Dynamically inspect EVERY table in schema 'public' via pg_tables/pg_class/
	// pg_attribute/pg_policies so any newly added table lacking tenant_id NOT NULL,
	// ENABLE/FORCE RLS, or an active RLS policy fails closed immediately.
	rows, err := st.db.QueryContext(ctx, `
		SELECT
			t.tablename,
			c.relrowsecurity,
			c.relforcerowsecurity,
			EXISTS (
				SELECT 1
				FROM pg_attribute a
				WHERE a.attrelid = c.oid
				  AND a.attname = 'tenant_id'
				  AND a.attnum > 0
				  AND NOT a.attisdropped
				  AND a.attnotnull
			) AS has_not_null_tenant_id,
			(
				SELECT COUNT(*)
				FROM pg_policies p
				WHERE p.schemaname = t.schemaname
				  AND p.tablename = t.tablename
			) AS policy_count
		FROM pg_tables t
		JOIN pg_namespace n ON n.nspname = t.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
		WHERE t.schemaname = 'public'
		ORDER BY t.tablename
	`)
	if err != nil {
		t.Fatalf("query public tables for dynamic RLS audit: %v", err)
	}
	defer func() { _ = rows.Close() }()

	seenSystem := make(map[string]bool, len(explicitPublicSystemTables))
	var dynamicTenantTables []string
	var rlsViolations []string
	for rows.Next() {
		var (
			tbl                string
			rlsEnabled         bool
			rlsForced          bool
			hasNotNullTenantID bool
			policyCount        int
		)
		if err := rows.Scan(&tbl, &rlsEnabled, &rlsForced, &hasNotNullTenantID, &policyCount); err != nil {
			t.Fatalf("scan public table RLS metadata: %v", err)
		}
		if explicitPublicSystemTables[tbl] {
			seenSystem[tbl] = true
			continue
		}
		dynamicTenantTables = append(dynamicTenantTables, tbl)
		if !hasNotNullTenantID {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s missing NOT NULL tenant_id column", tbl))
		}
		if !rlsEnabled || !rlsForced {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s missing ENABLE/FORCE RLS: enabled=%v forced=%v", tbl, rlsEnabled, rlsForced))
		}
		if policyCount < 1 {
			rlsViolations = append(rlsViolations, fmt.Sprintf("table %s has 0 active RLS policies in pg_policies", tbl))
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate public table RLS metadata: %v", err)
	}
	for sysTbl := range explicitPublicSystemTables {
		if !seenSystem[sysTbl] {
			rlsViolations = append(rlsViolations, fmt.Sprintf("allowlisted system table %s not found in schema public", sysTbl))
		}
	}
	if len(rlsViolations) > 0 {
		t.Fatalf("dynamic PostgreSQL RLS schema audit failed:\n- %s", strings.Join(rlsViolations, "\n- "))
	}

	// Ensure the explicit seed/test list all24TenantTables stays strictly in sync
	// with the dynamically discovered tenant tables so nothing can drift silently.
	expectedTenantTables := slices.Clone(all24TenantTables)
	sort.Strings(expectedTenantTables)
	sort.Strings(dynamicTenantTables)
	if !slices.Equal(dynamicTenantTables, expectedTenantTables) {
		t.Fatalf("all24TenantTables drifted from dynamic public tenant tables:\n  dynamic = %v\n  listed  = %v", dynamicTenantTables, expectedTenantTables)
	}

	// 4. Seed two tenants via Store.System.
	tenantA := domain.TenantID("tenant-alpha")
	tenantB := domain.TenantID("tenant-beta")
	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantA, Slug: "alpha", Name: "Alpha Corp", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantB, Slug: "beta", Name: "Beta Corp", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	// 5. Populate ALL 24 tenant tables in tenantA via canonical tenant repositories.
	seedAll24TablesForTenant(t, ctx, st, tenantA, now)

	// 6. Verify RLS USING + WITH CHECK across ALL 24 tenant tables under NOBYPASSRLS runtime role.
	for _, tbl := range all24TenantTables {
		t.Run("RLS_"+tbl, func(t *testing.T) {
			// 6a. tenantA sees >= 1 row.
			countA := countRowsUnderTenant(t, ctx, st.db, string(tenantA), tbl)
			if countA < 1 {
				t.Fatalf("expected >= 1 row in %s for tenantA, got %d", tbl, countA)
			}

			// 6b. tenantB sees 0 rows (USING blocks cross-tenant SELECT).
			countB := countRowsUnderTenant(t, ctx, st.db, string(tenantB), tbl)
			if countB != 0 {
				t.Fatalf("RLS USING leak on %s: tenantB saw %d rows from tenantA", tbl, countB)
			}

			// 6c. Unset app.tenant_id sees 0 rows (fail-closed NULLIF).
			countUnset := countRowsUnderTenant(t, ctx, st.db, "", tbl)
			if countUnset != 0 {
				t.Fatalf("RLS USING leak on %s: empty app.tenant_id saw %d rows", tbl, countUnset)
			}

			// 6d. Cross-tenant UPDATE affects 0 rows (or rejected by immutability trigger).
			txUpd, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin cross-tenant update tx: %v", err)
			}
			if _, err := txUpd.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(tenantB)); err != nil {
				_ = txUpd.Rollback()
				t.Fatalf("set_config tenantB: %v", err)
			}
			res, updErr := txUpd.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET tenant_id = $1 WHERE tenant_id = $2", tbl), string(tenantB), string(tenantA))
			if updErr == nil {
				affected, _ := res.RowsAffected()
				if affected != 0 {
					_ = txUpd.Rollback()
					t.Fatalf("RLS USING leak on %s: tenantB UPDATE affected %d rows of tenantA", tbl, affected)
				}
			}
			_ = txUpd.Rollback()

			// 6e. Cross-tenant DELETE affects 0 rows (or rejected by immutability trigger).
			txDel, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin cross-tenant delete tx: %v", err)
			}
			if _, err := txDel.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(tenantB)); err != nil {
				_ = txDel.Rollback()
				t.Fatalf("set_config tenantB: %v", err)
			}
			resDel, delErr := txDel.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE tenant_id = $1", tbl), string(tenantA))
			if delErr == nil {
				affected, _ := resDel.RowsAffected()
				if affected != 0 {
					_ = txDel.Rollback()
					t.Fatalf("RLS USING leak on %s: tenantB DELETE affected %d rows of tenantA", tbl, affected)
				}
			}
			_ = txDel.Rollback()

			// 6f. Cross-tenant INSERT (app.tenant_id = tenantB, row tenant_id = tenantA) MUST FAIL WITH CHECK!
			verifyCrossTenantInsertBlockedPG(t, ctx, st.db, tbl, string(tenantA), string(tenantB), now)
		})
	}

	// 7. Verify ALL 5 append-only tables reject UPDATE and DELETE even by the OWNING tenant!
	verifyAll5AppendOnlyImmutable(t, ctx, st, tenantA)

	// 8. Verify composite (tenant_id, ...) integrity triggers/FKs on PostgreSQL.
	verifyCompositeTenantConstraints(t, ctx, st, tenantA, tenantB)

	// 9. Verify non-reentrancy guard on PostgreSQL (including WithActiveTxContext).
	verifyReentrancyGuard(t, ctx, st, tenantA)

	// 10. Verify DeleteSession soft-deletes session while preserving immutable interactive_session_events.
	verifySoftDeletePreservesSessionEvents(t, ctx, st, tenantA)
}

func TestSQLiteParityImmutabilityConstraintsAndReentrancy(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
	st, err := Open(ctx, Config{
		SQLitePath: filepath.Join(t.TempDir(), "parity.sqlite3"),
		Now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("Open sqlite store: %v", err)
	}
	defer func() { _ = st.Close() }()

	tenantA := domain.TenantID("tenant-alpha")
	tenantB := domain.TenantID("tenant-beta")
	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantA, Slug: "alpha", Name: "Alpha Corp", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantB, Slug: "beta", Name: "Beta Corp", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	seedAll24TablesForTenant(t, ctx, st, tenantA, now)
	verifyAll5AppendOnlyImmutable(t, ctx, st, tenantA)
	verifyCompositeTenantConstraints(t, ctx, st, tenantA, tenantB)
	verifyReentrancyGuard(t, ctx, st, tenantA)
	verifySoftDeletePreservesSessionEvents(t, ctx, st, tenantA)
}

func seedAll24TablesForTenant(t *testing.T, ctx context.Context, st *Store, tid domain.TenantID, now time.Time) {
	t.Helper()
	approver := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer: "oidc", Subject: "approver@example.test", Name: "Approver",
		TenantID: tid, Roles: []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodOIDC, AMR: []string{"mfa"},
	})

	if err := st.WithTx(ctx, tid, func(r tenant.Repos) error {
		// 1. deliveries
		if _, _, err := r.Execution.RecordDelivery(ctx, domain.Delivery{
			Project: "proj-1", PlanKey: "chg-1/s-1", ForgeKind: domain.ForgeKindGitHub,
			Repository: "org/repo", PRNumber: 10, Attribution: domain.AttributionBranch, Source: domain.DeliverySourceWebhook,
		}); err != nil {
			return fmt.Errorf("deliveries: %w", err)
		}
		// 2. attention_items + 7. ao_gate_audit + 15. approval_audit + 16. hitl_approvals
		if _, _, err := r.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID: "att-rls-1", GateID: "gate-rls-1", Kind: domain.AttentionKindHITLGate, Title: "Approve deploy", Project: "proj-1",
		}); err != nil {
			return fmt.Errorf("attention_items: %w", err)
		}
		if _, err := r.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID: "gate-rls-1", RequestedWorkClass: "ops-repair", Title: "Approve deploy",
		}); err != nil {
			return fmt.Errorf("hitl_approvals: %w", err)
		}
		if _, err := r.Approvals.ResolveGate(ctx, "gate-rls-1", approver, domain.DecisionApprove, "verified", "ok"); err != nil {
			return fmt.Errorf("resolve_gate: %w", err)
		}
		// 3. workstreams (including new migration 007 columns)
		ws, err := r.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID: "ws-rls-1", Project: "proj-1", PlanKey: "chg-1/s-1", Kind: "engineering",
			Status: domain.WorkstreamStatusRunning, Repository: "org/repo",
			FlowID: "flow-rls-1", ParentWorkstreamID: "ws-root", CurrentStage: "implement",
			GoalID: "goal-rls-1", StoryID: "s-rls-1",
		})
		if err != nil {
			return fmt.Errorf("workstreams: %w", err)
		}
		if ws.FlowID != "flow-rls-1" || ws.CurrentStage != "implement" || ws.StoryID != "s-rls-1" {
			return fmt.Errorf("workstream 007 columns did not round-trip: %+v", ws)
		}
		// 4. forge_sync_state + 5. forge_webhook_events
		if _, err := r.Forge.RecordWebhookReceipt(ctx, domain.ForgeKindGitHub, "org/repo", "deliv-rls-1"); err != nil {
			return fmt.Errorf("forge_sync_state: %w", err)
		}
		if _, err := r.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
			ForgeKind: domain.ForgeKindGitHub, DeliveryID: "deliv-rls-1", EventType: "pull_request", Repository: "org/repo",
		}); err != nil {
			return fmt.Errorf("forge_webhook_events: %w", err)
		}
		// 6. ao_goals
		if _, err := r.Execution.CreateGoal(ctx, domain.Goal{ID: "goal-rls-1", Title: "Ship RLS", Priority: 10}); err != nil {
			return fmt.Errorf("ao_goals: %w", err)
		}
		// 8. interactive_sessions + 9. interactive_session_grants + 10. interactive_session_events
		sess, err := r.Sessions.CreateSession(ctx, domain.Session{
			ID: "isess-rls-1", OwnerPrincipal: "user:alice", OwnerKey: "oidc|alice",
			Profile: "dev", Status: domain.SessionStatusRunning, WorkspaceURI: "files://a",
			Mode: domain.SessionModeHybrid, WorkstreamID: "ws-rls-1",
		})
		if err != nil {
			return fmt.Errorf("interactive_sessions: %w", err)
		}
		if _, err := r.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
			SessionID: sess.ID, GrantKind: domain.SessionGrantPath, Target: "/workspace", GrantedBy: "user:alice",
			ExpiresAt: now.Add(time.Hour),
		}); err != nil {
			return fmt.Errorf("interactive_session_grants: %w", err)
		}
		if _, err := r.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "started", map[string]any{"k": "v"}); err != nil {
			return fmt.Errorf("interactive_session_events: %w", err)
		}
		// 11. user_provider_connections
		if _, err := r.Connections.UpsertProviderConnection(ctx, domain.UserProviderConnection{
			Principal: "user:alice", Provider: "anthropic", Account: "acct-1",
		}); err != nil {
			return fmt.Errorf("user_provider_connections: %w", err)
		}
		// 12. epics + 13. stories + 14. story_dependencies
		ep, err := r.Work.UpsertEpic(ctx, domain.Epic{
			ID: "ep-rls-1", Project: "proj-1", ChangeName: "chg-1", Title: "Epic 1", Source: domain.StorySourceNative,
		})
		if err != nil {
			return fmt.Errorf("epics: %w", err)
		}
		if _, err := r.Work.CreateStory(ctx, domain.Story{
			ID: "s-rls-1", EpicID: ep.ID, Project: "proj-1", Title: "Story 1", Source: domain.StorySourceNative,
		}); err != nil {
			return fmt.Errorf("stories 1: %w", err)
		}
		if _, err := r.Work.CreateStory(ctx, domain.Story{
			ID: "s-rls-2", EpicID: ep.ID, Project: "proj-1", Title: "Story 2", Source: domain.StorySourceNative,
		}); err != nil {
			return fmt.Errorf("stories 2: %w", err)
		}
		if err := r.Work.ReplaceStoryDependencies(ctx, "s-rls-2", []domain.StoryDependency{
			{BlockerID: "s-rls-1", BlockedID: "s-rls-2", Kind: domain.DependencyBlocks},
		}); err != nil {
			return fmt.Errorf("story_dependencies: %w", err)
		}
		// 17. workstream_flows
		if _, err := r.Catalog.CreateFlow(ctx, domain.WorkstreamFlow{
			ID: "flow-rls-1", Slug: "feature-dev", Name: "Feature Dev", WorkClass: "feature-development",
			Steps:   []domain.FlowStep{{ID: "implement", Name: "Implement", Kind: "engineering"}},
			Enabled: true,
		}); err != nil {
			return fmt.Errorf("workstream_flows: %w", err)
		}
		// 18. projects + 19. repositories + 20. workclasses
		proj, err := r.Catalog.CreateProject(ctx, domain.ProjectRecord{
			ID: "proj-rls-1", Slug: "core", Name: "Core Project",
		})
		if err != nil {
			return fmt.Errorf("projects: %w", err)
		}
		if _, err := r.Catalog.CreateRepository(ctx, domain.RepositoryRecord{
			ID: "repo-rls-1", ProjectID: proj.ID, ForgeKind: domain.ForgeKindGitHub, Slug: "org/repo",
		}); err != nil {
			return fmt.Errorf("repositories: %w", err)
		}
		if _, err := r.Catalog.CreateWorkClass(ctx, domain.WorkClassRecord{
			ID: "wc-rls-1", Name: "custom-ops", Description: "Custom ops",
			ConfigJSON: `{"budget":{"max_usd":25,"concurrency":2}}`, Enabled: true,
		}); err != nil {
			return fmt.Errorf("workclasses: %w", err)
		}
		// 21. usage_records + 22. quota_windows
		if _, err := r.Metering.RecordUsage(ctx, domain.UsageRecord{
			ID: "usg-rls-1", WorkstreamID: "ws-rls-1", SessionID: sess.ID,
			Provider: "anthropic", Model: "claude-sonnet", BillingMode: "api",
			InputTokens: 100, OutputTokens: 50, CostUSD: 0.01,
		}); err != nil {
			return fmt.Errorf("usage_records: %w", err)
		}
		if _, err := r.Metering.UpsertQuotaWindow(ctx, domain.QuotaWindow{
			ID: "qw-rls-1", Scope: "tenant", ScopeID: string(tid), Period: "daily", LimitUSD: 50, SpentUSD: 1,
		}); err != nil {
			return fmt.Errorf("quota_windows: %w", err)
		}
		// 23. execution_attempts
		att, err := r.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
			ID: "att-exec-1", WorkstreamID: "ws-rls-1", StoryID: "s-rls-1", SessionID: sess.ID,
			AttemptNumber: 1, WorkflowRunID: "hrun-1", WorkerID: "w-1", SandboxRuntime: "smolvm",
			WorkClass: "feature-development", Status: domain.ExecutionAttemptRunning,
		})
		if err != nil {
			return fmt.Errorf("execution_attempts: %w", err)
		}
		if att.WorkflowRunID != "hrun-1" {
			return fmt.Errorf("unexpected execution attempt: %+v", att)
		}
		// 24. provider_routes
		pr, err := r.Catalog.CreateProviderRoute(ctx, domain.ProviderRoute{
			ID: "pr-rls-1", Alias: "coding-primary", Provider: "anthropic", Model: "claude-sonnet-4",
			BillingMode: "api", Priority: 10, Enabled: true,
		})
		if err != nil {
			return fmt.Errorf("provider_routes: %w", err)
		}
		if pr.Alias != "coding-primary" {
			return fmt.Errorf("unexpected provider route: %+v", pr)
		}
		return nil
	}); err != nil {
		t.Fatalf("seedAll24TablesForTenant(%s): %v", tid, err)
	}
}

func countRowsUnderTenant(t *testing.T, ctx context.Context, db *sql.DB, tenantID, table string) int {
	t.Helper()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin read tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
		t.Fatalf("set_config: %v", err)
	}
	var count int
	if err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s", table)).Scan(&count); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM %s: %v", table, err)
	}
	return count
}

func verifyCrossTenantInsertBlockedPG(t *testing.T, ctx context.Context, db *sql.DB, table, targetTenant, sessionTenant string, now time.Time) {
	t.Helper()
	epoch := float64(now.Unix())
	insertSQL := map[string]struct {
		query string
		args  []any
	}{
		"deliveries": {
			"INSERT INTO deliveries (tenant_id, plan_key, change_name, story_id, forge_kind, repository, pr_number, pr_ref, attribution, source, recorded_at) VALUES ($1,'c/s','c','s','github','o/r',99,'o/r#99','branch','webhook',$2)",
			[]any{targetTenant, epoch},
		},
		"attention_items": {
			"INSERT INTO attention_items (tenant_id, id, kind, title, created_at, updated_at) VALUES ($1,'att-x','hitl_gate','t',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"workstreams": {
			"INSERT INTO workstreams (tenant_id, id, created_at, updated_at) VALUES ($1,'ws-x',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"forge_sync_state": {
			"INSERT INTO forge_sync_state (tenant_id, forge_kind, repository, updated_at) VALUES ($1,'github','o/x',$2)",
			[]any{targetTenant, epoch},
		},
		"forge_webhook_events": {
			"INSERT INTO forge_webhook_events (tenant_id, forge_kind, delivery_id, received_at) VALUES ($1,'github','d-x',$2)",
			[]any{targetTenant, epoch},
		},
		"ao_goals": {
			"INSERT INTO ao_goals (tenant_id, id, title, created_at, updated_at) VALUES ($1,'g-x','t',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"ao_gate_audit": {
			"INSERT INTO ao_gate_audit (tenant_id, gate_id, decision, actor_key, created_at) VALUES ($1,'gt-x','approve','k',$2)",
			[]any{targetTenant, epoch},
		},
		"interactive_sessions": {
			"INSERT INTO interactive_sessions (tenant_id, id, owner_principal, profile, status, workspace_uri, last_activity_at, created_at, updated_at) VALUES ($1,'is-x','u','p','running','files://x',$2,$2,$2)",
			[]any{targetTenant, epoch},
		},
		"interactive_session_grants": {
			"INSERT INTO interactive_session_grants (tenant_id, id, session_id, grant_kind, target, granted_by, expires_at, created_at) VALUES ($1,'gr-x','isess-rls-1','path','/tmp','u',$2,$2)",
			[]any{targetTenant, epoch + 60},
		},
		"interactive_session_events": {
			"INSERT INTO interactive_session_events (tenant_id, session_id, event_type, created_at) VALUES ($1,'isess-rls-1','ev',$2)",
			[]any{targetTenant, epoch},
		},
		"user_provider_connections": {
			"INSERT INTO user_provider_connections (tenant_id, principal, provider, connected_at, updated_at) VALUES ($1,'u','openai',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"epics": {
			"INSERT INTO epics (tenant_id, id, change_name, title, created_at, updated_at) VALUES ($1,'ep-x','chg-x','t',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"stories": {
			"INSERT INTO stories (tenant_id, id, title, created_at, updated_at) VALUES ($1,'st-x','t',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"story_dependencies": {
			"INSERT INTO story_dependencies (tenant_id, blocker_id, blocked_id, kind, created_at) VALUES ($1,'s-rls-1','s-rls-2','blocks',$2)",
			[]any{targetTenant, epoch},
		},
		"approval_audit": {
			"INSERT INTO approval_audit (tenant_id, story_id, principal, auth_method, decision, created_at) VALUES ($1,'s-rls-1','u','oidc','approve',$2)",
			[]any{targetTenant, epoch},
		},
		"hitl_approvals": {
			"INSERT INTO hitl_approvals (tenant_id, id, requested_workclass, created_at, updated_at) VALUES ($1,'h-x','ops',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"workstream_flows": {
			"INSERT INTO workstream_flows (tenant_id, id, slug, name, created_at, updated_at) VALUES ($1,'fl-x','fl-x','F',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"projects": {
			"INSERT INTO projects (tenant_id, id, slug, name, created_at, updated_at) VALUES ($1,'pr-x','pr-x','P',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"repositories": {
			"INSERT INTO repositories (tenant_id, id, project_id, forge_kind, slug, created_at, updated_at) VALUES ($1,'rp-x','proj-rls-1','github','o/x',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"workclasses": {
			"INSERT INTO workclasses (tenant_id, id, name, created_at, updated_at) VALUES ($1,'wc-x','wc-x',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"usage_records": {
			"INSERT INTO usage_records (tenant_id, id, provider, model, billing_mode, recorded_at) VALUES ($1,'u-x','anthropic','m','api',$2)",
			[]any{targetTenant, epoch},
		},
		"quota_windows": {
			"INSERT INTO quota_windows (tenant_id, id, scope, scope_id, period, updated_at) VALUES ($1,'q-x','tenant','t','daily',$2)",
			[]any{targetTenant, epoch},
		},
		"execution_attempts": {
			"INSERT INTO execution_attempts (tenant_id, id, started_at, updated_at) VALUES ($1,'ea-x',$2,$2)",
			[]any{targetTenant, epoch},
		},
		"provider_routes": {
			"INSERT INTO provider_routes (tenant_id, id, alias, provider, model, created_at, updated_at) VALUES ($1,'proute-x','a-x','p','m',$2,$2)",
			[]any{targetTenant, epoch},
		},
	}

	spec, ok := insertSQL[table]
	if !ok {
		t.Fatalf("missing cross-tenant INSERT test spec for table %s", table)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin cross-tenant insert tx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", sessionTenant); err != nil {
		t.Fatalf("set_config: %v", err)
	}
	_, execErr := tx.ExecContext(ctx, spec.query, spec.args...)
	if execErr == nil {
		t.Fatalf("RLS WITH CHECK FAILED on %s: tenant %s inserted row for tenant %s!", table, sessionTenant, targetTenant)
	}
	msg := strings.ToLower(execErr.Error())
	if !strings.Contains(msg, "row-level security") && !strings.Contains(msg, "42501") {
		t.Fatalf("expected RLS WITH CHECK violation on %s, got unexpected error: %v", table, execErr)
	}
}

func verifyAll5AppendOnlyImmutable(t *testing.T, ctx context.Context, st *Store, tid domain.TenantID) {
	t.Helper()
	updates := map[string]string{
		"approval_audit":             "UPDATE approval_audit SET reason = 'tampered' WHERE tenant_id = ?",
		"ao_gate_audit":              "UPDATE ao_gate_audit SET reason = 'tampered' WHERE tenant_id = ?",
		"forge_webhook_events":       "UPDATE forge_webhook_events SET status = 'tampered' WHERE tenant_id = ?",
		"interactive_session_events": "UPDATE interactive_session_events SET event_type = 'tampered' WHERE tenant_id = ?",
		"usage_records":              "UPDATE usage_records SET cost_usd = 0 WHERE tenant_id = ?",
	}
	deletes := map[string]string{
		"approval_audit":             "DELETE FROM approval_audit WHERE tenant_id = ?",
		"ao_gate_audit":              "DELETE FROM ao_gate_audit WHERE tenant_id = ?",
		"forge_webhook_events":       "DELETE FROM forge_webhook_events WHERE tenant_id = ?",
		"interactive_session_events": "DELETE FROM interactive_session_events WHERE tenant_id = ?",
		"usage_records":              "DELETE FROM usage_records WHERE tenant_id = ?",
	}

	for _, tbl := range all5AppendOnlyTables {
		t.Run("Immutable_"+string(st.Dialect())+"_"+tbl, func(t *testing.T) {
			for kind, q := range map[string]string{"UPDATE": updates[tbl], "DELETE": deletes[tbl]} {
				tx, err := st.db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("begin tx: %v", err)
				}
				if st.Dialect() == DialectPostgres {
					if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", string(tid)); err != nil {
						_ = tx.Rollback()
						t.Fatalf("set_config: %v", err)
					}
				}
				_, err = tx.ExecContext(ctx, st.rebind(q), string(tid))
				_ = tx.Rollback()
				if err == nil {
					t.Fatalf("immutability breach on %s (%s): %s succeeded!", tbl, st.Dialect(), kind)
				}
			}
		})
	}
}

func verifyCompositeTenantConstraints(t *testing.T, ctx context.Context, st *Store, tenantA, tenantB domain.TenantID) {
	t.Helper()
	// 1. stories.epic_id referencing a non-existent or cross-tenant epic MUST FAIL.
	err := st.WithTx(ctx, tenantB, func(r tenant.Repos) error {
		_, err := r.Work.CreateStory(ctx, domain.Story{
			ID: "cross-epic-story", EpicID: "ep-rls-1", Project: "proj-1", Title: "Hijack epic", Source: domain.StorySourceNative,
		})
		return err
	})
	if err == nil {
		t.Fatalf("(%s) expected composite tenant FK/trigger to block story referencing tenantA epic", st.Dialect())
	}

	// 2. story_dependencies:
	//    (a) blocked_id pointing to another tenant's story OR a nonexistent story
	//        MUST FAIL identically (no cross-tenant attachment and no oracle).
	//    (b) blocker_id pointing to another tenant's story vs a nonexistent story
	//        MUST behave identically (zero cross-tenant existence oracle: Tenant B
	//        cannot distinguish whether an arbitrary ID belongs to Tenant A vs
	//        does not exist, and Tenant B still cannot read Tenant A's story).
	errBlockedCross := st.WithTx(ctx, tenantB, func(r tenant.Repos) error {
		return r.Work.ReplaceStoryDependencies(ctx, "s-rls-1", []domain.StoryDependency{
			{BlockerID: "s-beta-0", BlockedID: "s-rls-1", Kind: domain.DependencyBlocks},
		})
	})
	errBlockedMissing := st.WithTx(ctx, tenantB, func(r tenant.Repos) error {
		return r.Work.ReplaceStoryDependencies(ctx, "s-nonexistent-999", []domain.StoryDependency{
			{BlockerID: "s-beta-0", BlockedID: "s-nonexistent-999", Kind: domain.DependencyBlocks},
		})
	})
	if errBlockedCross == nil || errBlockedMissing == nil {
		t.Fatalf("(%s) expected blocked_id FK violation for both cross-tenant and missing story: cross=%v missing=%v", st.Dialect(), errBlockedCross, errBlockedMissing)
	}

	err = st.WithTx(ctx, tenantB, func(r tenant.Repos) error {
		if _, err := r.Work.CreateStory(ctx, domain.Story{
			ID: "s-beta-1", Project: "proj-b", Title: "Beta story", Source: domain.StorySourceNative,
		}); err != nil {
			return err
		}
		// Probing tenantA's story ID ("s-rls-1") vs a nonexistent ID MUST produce
		// the exact same result (both allowed as unresolved forward refs in tenantB)
		// without leaking any cross-tenant existence signal.
		if err := r.Work.ReplaceStoryDependencies(ctx, "s-beta-1", []domain.StoryDependency{
			{BlockerID: "s-rls-1", BlockedID: "s-beta-1", Kind: domain.DependencyBlocks},
		}); err != nil {
			return fmt.Errorf("probing tenantA story id behaved differently from nonexistent id: %w", err)
		}
		if err := r.Work.ReplaceStoryDependencies(ctx, "s-beta-1", []domain.StoryDependency{
			{BlockerID: "s-nonexistent-999", BlockedID: "s-beta-1", Kind: domain.DependencyBlocks},
		}); err != nil {
			return fmt.Errorf("nonexistent forward ref failed: %w", err)
		}
		// Tenant B still cannot read Tenant A's story.
		if _, err := r.Work.GetStory(ctx, "s-rls-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
			return fmt.Errorf("tenantB read tenantA story: err=%v, want ErrCodeNotFound", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("(%s) story_dependencies oracle isolation check failed: %v", st.Dialect(), err)
	}

	// 3. hitl_approvals referencing a non-existent or cross-tenant approval_audit_id MUST FAIL.
	var auditIDFromA int64
	if err := st.Read(ctx, tenantA, func(r tenant.Repos) error {
		audits, err := r.Approvals.ListApprovalAudit(ctx, tenant.ApprovalAuditFilter{})
		if err != nil || len(audits) == 0 {
			return fmt.Errorf("expected audit row in tenantA, got %d err=%v", len(audits), err)
		}
		auditIDFromA = audits[0].ID
		return nil
	}); err != nil {
		t.Fatalf("lookup tenantA audit id: %v", err)
	}
	err = st.WithTx(ctx, tenantB, func(r tenant.Repos) error {
		_, err := r.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 "hitl-hijack-audit",
			RequestedWorkClass: "ops-repair",
			ApprovalAuditID:    &auditIDFromA,
		})
		return err
	})
	if err == nil {
		t.Fatalf("(%s) expected composite tenant FK/trigger to block hitl_approval referencing tenantA approval_audit_id", st.Dialect())
	}
}

func verifyReentrancyGuard(t *testing.T, ctx context.Context, st *Store, tid domain.TenantID) {
	t.Helper()
	if st.Dialect() != DialectSQLite {
		// On PostgreSQL, the runtime.Stack() goroutine-ID re-entrancy guard is
		// intentionally disabled to avoid per-transaction stack-capture overhead.
		// Verify zero activeTxCount tracking and clean transaction execution.
		if err := st.WithTx(ctx, tid, func(tenant.Repos) error {
			if st.activeTxCount.Load() != 0 || st.isSameGoroutineActiveTx() {
				t.Fatalf("(postgres) expected zero activeTx tracking inside WithTx")
			}
			return st.Read(ctx, tid, func(tenant.Repos) error {
				if st.activeTxCount.Load() != 0 || st.isSameGoroutineActiveTx() {
					t.Fatalf("(postgres) expected zero activeTx tracking inside Read")
				}
				return nil
			})
		}); err != nil {
			t.Fatalf("(%s) postgres tx with zero stack tracking failed: %v", st.Dialect(), err)
		}
		return
	}
	if err := st.WithTx(ctx, tid, func(tenant.Repos) error {
		return st.Read(ctx, tid, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("(%s) nested Read inside WithTx = %v, want ErrCodeValidation", st.Dialect(), err)
	}
	if err := st.Read(ctx, tid, func(tenant.Repos) error {
		return st.WithTx(ctx, tid, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("(%s) nested WithTx inside Read = %v, want ErrCodeValidation", st.Dialect(), err)
	}
	if err := st.System(ctx, func(system.Repos) error {
		return st.Read(ctx, tid, func(tenant.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("(%s) nested Read inside System = %v, want ErrCodeValidation", st.Dialect(), err)
	}
	if err := st.System(ctx, func(system.Repos) error {
		return st.System(ctx, func(system.Repos) error { return nil })
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("(%s) nested System inside System = %v, want ErrCodeValidation", st.Dialect(), err)
	}
}

func TestPostgresMigration009SecurityAndImmutability(t *testing.T) {
	ctx := context.Background()
	adminURL, runtimeURL := startTestPostgres(t)

	now := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
	st, err := Open(ctx, Config{
		DatabaseURL: runtimeURL,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("Open runtime NOBYPASSRLS store: %v", err)
	}
	defer func() { _ = st.Close() }()

	tenantA := domain.TenantID("tenant-m009-a")
	tenantB := domain.TenantID("tenant-m009-b")
	if err := st.System(ctx, func(sys system.Repos) error {
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantA, Slug: "m009-a", Name: "M009 A", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: tenantB, Slug: "m009-b", Name: "M009 B", Status: domain.TenantStatusActive}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	seedAll24TablesForTenant(t, ctx, st, tenantA, now)
	verifyPostgresTruncateGuardsAndNoSecurityDefinerOracle(t, ctx, adminURL, st.db)
	verifyCompositeTenantConstraints(t, ctx, st, tenantA, tenantB)
}

func TestPostgresPoolLimitsAndConcurrentHAMigrateAdvisoryLock(t *testing.T) {
	ctx := context.Background()
	adminURL, _ := startTestPostgres(t)

	// Verify MaxOpenConns=1 does not deadlock Store.Migrate because migration
	// queries and transactions execute directly on the advisory lock connection.
	stSingle, err := Open(ctx, Config{
		DatabaseURL:  adminURL,
		MaxOpenConns: 1,
		MaxIdleConns: 1,
	})
	if err != nil {
		t.Fatalf("Open postgres store with MaxOpenConns=1: %v", err)
	}
	if err := stSingle.Migrate(ctx); err != nil {
		_ = stSingle.Close()
		t.Fatalf("Migrate with MaxOpenConns=1 deadlocked/failed: %v", err)
	}
	if got := stSingle.db.Stats().MaxOpenConnections; got != 1 {
		_ = stSingle.Close()
		t.Fatalf("MaxOpenConnections = %d, want 1", got)
	}
	_ = stSingle.Close()

	// Open with custom pool bounds and verify db.Stats().MaxOpenConnections reflects config.
	st, err := Open(ctx, Config{
		DatabaseURL:     adminURL,
		MaxOpenConns:    12,
		MaxIdleConns:    4,
		ConnMaxLifetime: 10 * time.Minute,
		ConnMaxIdleTime: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Open postgres store with pool limits: %v", err)
	}
	defer func() { _ = st.Close() }()
	if got := st.db.Stats().MaxOpenConnections; got != 12 {
		t.Fatalf("MaxOpenConnections = %d, want 12", got)
	}

	// Verify default pool limits when unset.
	stDefault, err := Open(ctx, Config{DatabaseURL: adminURL})
	if err != nil {
		t.Fatalf("Open postgres store with default pool limits: %v", err)
	}
	defer func() { _ = stDefault.Close() }()
	if got := stDefault.db.Stats().MaxOpenConnections; got != defaultPostgresMaxOpenConns {
		t.Fatalf("default MaxOpenConnections = %d, want %d", got, defaultPostgresMaxOpenConns)
	}

	// Verify concurrent Store.Migrate calls serialize cleanly via pg_advisory_lock.
	errCh := make(chan error, 4)
	for range 4 {
		go func() {
			errCh <- st.Migrate(ctx)
		}()
	}
	for range 4 {
		if mErr := <-errCh; mErr != nil {
			t.Fatalf("concurrent Migrate failed: %v", mErr)
		}
	}
}

func verifyPostgresTruncateGuardsAndNoSecurityDefinerOracle(t *testing.T, ctx context.Context, adminURL string, runtimeDB *sql.DB) {
	t.Helper()

	// 1. Dynamically verify story_dependencies_tenant_fk_check is SECURITY INVOKER (prosecdef = false).
	var isSecDef bool
	if err := runtimeDB.QueryRowContext(ctx, `
		SELECT p.prosecdef
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'public' AND p.proname = 'story_dependencies_tenant_fk_check'
	`).Scan(&isSecDef); err != nil {
		t.Fatalf("query pg_proc for story_dependencies_tenant_fk_check: %v", err)
	}
	if isSecDef {
		t.Fatal("story_dependencies_tenant_fk_check MUST be SECURITY INVOKER (prosecdef=false), got SECURITY DEFINER")
	}

	// 2. Dynamically verify BEFORE TRUNCATE statement triggers exist in pg_trigger
	//    on ALL 5 append-only tables AND tenants.
	protectedTables := append(slices.Clone(all5AppendOnlyTables), "tenants")
	for _, tbl := range protectedTables {
		var trigCount int
		// tgtype bitmask in PostgreSQL: BEFORE=2, TRUNCATE=32 (row=1 unset for statement-level).
		if err := runtimeDB.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM pg_trigger tg
			JOIN pg_class c ON c.oid = tg.tgrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public'
			  AND c.relname = $1
			  AND NOT tg.tgisinternal
			  AND (tg.tgtype & 2) <> 0
			  AND (tg.tgtype & 32) <> 0
		`, tbl).Scan(&trigCount); err != nil {
			t.Fatalf("query pg_trigger for BEFORE TRUNCATE on %s: %v", tbl, err)
		}
		if trigCount < 1 {
			t.Fatalf("table %s missing BEFORE TRUNCATE trigger in pg_trigger", tbl)
		}
	}

	// 3. Execute live TRUNCATE against BOTH admin (table owner/superuser, proving
	//    the trigger itself rejects TRUNCATE rather than permission denied) AND
	//    the runtime NOBYPASSRLS role on all 5 append-only tables + tenants.
	adminDB, err := sql.Open("pgx", adminURL)
	if err != nil {
		t.Fatalf("open admin DB for live TRUNCATE test: %v", err)
	}
	defer func() { _ = adminDB.Close() }()

	for _, tbl := range protectedTables {
		t.Run("TruncateBlocked_"+tbl, func(t *testing.T) {
			if _, err := adminDB.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE %s CASCADE", tbl)); err == nil {
				t.Fatalf("TRUNCATE TABLE %s CASCADE SUCCEEDED as admin — BEFORE TRUNCATE trigger missing or broken!", tbl)
			} else {
				msg := strings.ToLower(err.Error())
				if !strings.Contains(msg, "append-only") && !strings.Contains(msg, "cannot be truncated") {
					t.Fatalf("expected BEFORE TRUNCATE trigger exception on %s, got: %v", tbl, err)
				}
			}
			if _, err := runtimeDB.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE %s", tbl)); err == nil {
				t.Fatalf("TRUNCATE TABLE %s SUCCEEDED as runtime role!", tbl)
			}
		})
	}
}

func verifySoftDeletePreservesSessionEvents(t *testing.T, ctx context.Context, st *Store, tid domain.TenantID) {
	t.Helper()
	if err := st.WithTx(ctx, tid, func(r tenant.Repos) error {
		deleted, err := r.Sessions.DeleteSession(ctx, "isess-rls-1")
		if err != nil || !deleted {
			return fmt.Errorf("DeleteSession: deleted=%v err=%v", deleted, err)
		}
		if _, err := r.Sessions.GetSession(ctx, "isess-rls-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
			return fmt.Errorf("expected ErrCodeNotFound after DeleteSession, got %v", err)
		}
		events, err := r.Sessions.ListSessionEvents(ctx, "isess-rls-1", 0, 50)
		if err != nil || len(events) == 0 {
			return fmt.Errorf("expected immutable session events to survive soft-delete, got %d err=%v", len(events), err)
		}
		return nil
	}); err != nil {
		t.Fatalf("(%s) verifySoftDeletePreservesSessionEvents: %v", st.Dialect(), err)
	}
}
