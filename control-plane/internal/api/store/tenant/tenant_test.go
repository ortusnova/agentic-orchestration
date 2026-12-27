package tenant

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

type testRunner struct {
	db    *sql.DB
	nowFn func() time.Time
}

func (r *testRunner) Read(ctx context.Context, tenantID domain.TenantID, fn func(Repos) error) error {
	if err := tenantID.Validate(); err != nil {
		return err
	}
	return fn(NewRepos(r.db, tenantID, DialectSQLite, r.nowFn))
}

func (r *testRunner) WithTx(ctx context.Context, tenantID domain.TenantID, fn func(Repos) error) error {
	if err := tenantID.Validate(); err != nil {
		return err
	}
	return fn(NewRepos(r.db, tenantID, DialectSQLite, r.nowFn))
}

func (r *testRunner) repos(tenantID domain.TenantID) Repos {
	return NewRepos(r.db, tenantID, DialectSQLite, r.nowFn)
}

func openTestRunner(t *testing.T, clock *time.Time) *testRunner {
	t.Helper()
	ctx := context.Background()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		t.Fatalf("enable foreign_keys: %v", err)
	}

	// Apply real SQLite migrations 001..005 from ../migrations/sqlite.
	migDir := filepath.Join("..", "migrations", "sqlite")
	entries, err := os.ReadDir(migDir)
	if err != nil {
		t.Fatalf("read sqlite migrations dir: %v", err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	if len(names) < 5 {
		t.Fatalf("expected at least 5 sqlite migrations, got %v", names)
	}
	for _, name := range names {
		raw, err := os.ReadFile(filepath.Join(migDir, name))
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		stmts := splitTestSQL(t, string(raw))
		for idx, stmt := range stmts {
			if _, execErr := db.ExecContext(ctx, stmt); execErr != nil {
				t.Fatalf("exec migration %s stmt %d: %v\nSQL:\n%s", name, idx+1, execErr, stmt)
			}
		}
	}

	// Provision test tenants explicitly (fresh migrations seed zero tenants).
	for _, tc := range []struct {
		id, slug, name string
	}{
		{"default", "default", "Default Test Tenant"},
		{"tenant-a", "tenant-a", "Tenant A"},
		{"tenant-b", "tenant-b", "Tenant B"},
	} {
		if _, err := db.ExecContext(
			ctx,
			"INSERT OR IGNORE INTO tenants (id, slug, name, status, created_at) VALUES (?, ?, ?, 'active', 1700000000)",
			tc.id, tc.slug, tc.name,
		); err != nil {
			t.Fatalf("seed tenant %s: %v", tc.id, err)
		}
	}

	nowFn := func() time.Time {
		if clock != nil {
			return *clock
		}
		return time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	}
	return &testRunner{db: db, nowFn: nowFn}
}

func splitTestSQL(t *testing.T, script string) []string {
	t.Helper()
	var stmts []string
	var buf strings.Builder
	inSingle := false
	inLineComment := false
	triggerBeginDepth := 0

	isIdent := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
	}
	isWord := func(s string, idx int, kw string) bool {
		if idx+len(kw) > len(s) || !strings.EqualFold(s[idx:idx+len(kw)], kw) {
			return false
		}
		if idx > 0 && isIdent(s[idx-1]) {
			return false
		}
		if idx+len(kw) < len(s) && isIdent(s[idx+len(kw)]) {
			return false
		}
		return true
	}

	n := len(script)
	for i := 0; i < n; {
		ch := script[i]
		if inLineComment {
			if ch == '\n' {
				inLineComment = false
				buf.WriteByte(ch)
			}
			i++
			continue
		}
		if inSingle {
			buf.WriteByte(ch)
			if ch == '\'' {
				if i+1 < n && script[i+1] == '\'' {
					buf.WriteByte('\'')
					i += 2
					continue
				}
				inSingle = false
			}
			i++
			continue
		}
		if ch == '-' && i+1 < n && script[i+1] == '-' {
			inLineComment = true
			i += 2
			continue
		}
		if ch == '\'' {
			inSingle = true
			buf.WriteByte(ch)
			i++
			continue
		}
		if isWord(script, i, "BEGIN") && strings.Contains(strings.ToUpper(buf.String()), "CREATE TRIGGER") {
			triggerBeginDepth++
			buf.WriteString(script[i : i+5])
			i += 5
			continue
		}
		if triggerBeginDepth > 0 && isWord(script, i, "END") {
			triggerBeginDepth--
			buf.WriteString(script[i : i+3])
			i += 3
			continue
		}
		if ch == ';' && triggerBeginDepth == 0 {
			if stmt := strings.TrimSpace(buf.String()); stmt != "" {
				stmts = append(stmts, stmt)
			}
			buf.Reset()
			i++
			continue
		}
		buf.WriteByte(ch)
		i++
	}
	if tail := strings.TrimSpace(buf.String()); tail != "" {
		stmts = append(stmts, tail)
	}
	return stmts
}

func testApprover(tenantID domain.TenantID) domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "proxy",
		Subject:    "approver-uid-1",
		Username:   "alice",
		Name:       "Alice Approver",
		Email:      "alice@example.test",
		Roles:      []domain.Role{domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodAuthentikProxy,
		AMR:        []string{"pwd", "hwk"},
	})
}

func testPlannerOnly(tenantID domain.TenantID) domain.Principal {
	return authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantID,
		Issuer:     "proxy",
		Subject:    "planner-uid-2",
		Username:   "bob",
		Name:       "Bob Planner",
		Roles:      []domain.Role{domain.RolePlanner},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	})
}

func TestRebindPostgresPlaceholders(t *testing.T) {
	b := repoBase{dialect: DialectPostgres}
	got := b.rebind("SELECT * FROM stories WHERE title = '?' AND note = 'don''t?' AND tenant_id = ? AND id = ?")
	want := "SELECT * FROM stories WHERE title = '?' AND note = 'don''t?' AND tenant_id = $1 AND id = $2"
	if got != want {
		t.Fatalf("rebind = %q, want %q", got, want)
	}

	bSQLite := repoBase{dialect: DialectSQLite}
	raw := "SELECT * FROM stories WHERE tenant_id = ? AND id = ?"
	if got := bSQLite.rebind(raw); got != raw {
		t.Fatalf("sqlite rebind mutated query: %q", got)
	}
}

func TestReposFailClosedOnEmptyTenantID(t *testing.T) {
	ctx := context.Background()
	runner := openTestRunner(t, nil)
	bad := NewRepos(runner.db, "", DialectSQLite, nil)
	if bad.TenantID() != "" {
		t.Fatalf("expected empty TenantID, got %q", bad.TenantID())
	}

	if _, err := bad.Work.ListEpics(ctx, EpicFilter{}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Work.ListEpics empty tenant err = %v, want validation", err)
	}
	if _, err := bad.Approvals.ListApprovalAudit(ctx, ApprovalAuditFilter{}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Approvals.ListApprovalAudit empty tenant err = %v, want validation", err)
	}
	if _, err := bad.Execution.ListGoals(ctx, GoalFilter{}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Execution.ListGoals empty tenant err = %v, want validation", err)
	}
	if _, err := bad.Forge.ListForgeSyncStates(ctx, "", ""); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Forge.ListForgeSyncStates empty tenant err = %v, want validation", err)
	}
	if _, err := bad.Sessions.ListSessions(ctx, InteractiveSessionFilter{}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Sessions.ListSessions empty tenant err = %v, want validation", err)
	}
	if _, err := bad.Connections.ListProviderConnections(ctx, "user:alice", true); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("Connections.ListProviderConnections empty tenant err = %v, want validation", err)
	}
}

func TestCrossTenantIsolationAllRepositories(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)

	repoA := runner.repos("tenant-a")
	repoB := runner.repos("tenant-b")
	if repoA.TenantID() != "tenant-a" || repoB.TenantID() != "tenant-b" {
		t.Fatalf("unexpected TenantID accessors: %q / %q", repoA.TenantID(), repoB.TenantID())
	}

	// 1. Work: colliding epic IDs, story IDs, plan keys, and dependencies.
	epA, err := repoA.Work.UpsertEpic(ctx, domain.Epic{
		ID: "ep-1", Project: "core", ChangeName: "shared-change", Title: "Tenant A Epic", Source: domain.StorySourceNative,
	})
	if err != nil {
		t.Fatalf("tenant-a UpsertEpic: %v", err)
	}
	epB, err := repoB.Work.UpsertEpic(ctx, domain.Epic{
		ID: "ep-1", Project: "core", ChangeName: "shared-change", Title: "Tenant B Epic", Source: domain.StorySourceNative,
	})
	if err != nil {
		t.Fatalf("tenant-b UpsertEpic: %v", err)
	}
	if epA.Title != "Tenant A Epic" || epB.Title != "Tenant B Epic" {
		t.Fatalf("epics collided: A=%+v B=%+v", epA, epB)
	}
	if _, err := repoA.Work.CreateStory(ctx, domain.Story{
		ID: "story-shared", PlanKey: "shared-change/s1", EpicID: epA.ID, Project: "core", Title: "Story A", StoryDigest: "sha256:a",
	}); err != nil {
		t.Fatalf("tenant-a CreateStory: %v", err)
	}
	if _, err := repoB.Work.CreateStory(ctx, domain.Story{
		ID: "story-shared", PlanKey: "shared-change/s1", EpicID: epB.ID, Project: "core", Title: "Story B", StoryDigest: "sha256:b",
	}); err != nil {
		t.Fatalf("tenant-b CreateStory: %v", err)
	}
	if _, err := repoA.Work.CreateStory(ctx, domain.Story{
		ID: "story-only-a", Project: "core", Title: "Only A",
	}); err != nil {
		t.Fatalf("tenant-a CreateStory only-a: %v", err)
	}
	if _, err := repoB.Work.GetStory(ctx, "story-only-a"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a story: err=%v, want ErrCodeNotFound", err)
	}
	if err := repoA.Work.ReplaceStoryDependencies(ctx, "story-shared", []domain.StoryDependency{
		{BlockerID: "story-only-a", BlockedID: "story-shared", Kind: domain.DependencyBlocks},
	}); err != nil {
		t.Fatalf("tenant-a ReplaceStoryDependencies: %v", err)
	}
	depsB, err := repoB.Work.ListStoryDependencies(ctx, "story-shared")
	if err != nil || len(depsB) != 0 {
		t.Fatalf("tenant-b leaked dependencies from tenant-a: %+v err=%v", depsB, err)
	}

	// 2. Approvals: approving in tenant-a must not affect tenant-b's story or audit log.
	if _, _, err := repoA.Approvals.RecordApproval(ctx, testApprover("tenant-a"), domain.DecisionRequest{
		StoryID: "story-shared", Decision: domain.DecisionApprove, Reason: "approved for A",
	}); err != nil {
		t.Fatalf("tenant-a RecordApproval: %v", err)
	}
	storyB, err := repoB.Work.GetStory(ctx, "story-shared")
	if err != nil || storyB.Status != domain.StoryStatusDraft {
		t.Fatalf("tenant-b story status mutated by tenant-a approval: %+v err=%v", storyB, err)
	}
	auditsB, err := repoB.Approvals.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: "story-shared"})
	if err != nil || len(auditsB) != 0 {
		t.Fatalf("tenant-b leaked approval_audit from tenant-a: %+v err=%v", auditsB, err)
	}

	// 3. Deliveries, AttentionItems, Workstreams, Goals.
	if _, created, err := repoA.Execution.RecordDelivery(ctx, domain.Delivery{
		Project: "", PlanKey: "chg/s1", Repository: "org/repo", PRNumber: 7,
		Attribution: domain.AttributionBranch, Source: domain.DeliverySourceWebhook,
	}); err != nil || !created {
		t.Fatalf("tenant-a RecordDelivery: created=%v err=%v", created, err)
	}
	if _, created, err := repoB.Execution.RecordDelivery(ctx, domain.Delivery{
		Project: "proj-b", PlanKey: "chg/s1", Repository: "org/repo", PRNumber: 7,
		Attribution: domain.AttributionBranch, Source: domain.DeliverySourceWebhook,
	}); err != nil || !created {
		t.Fatalf("tenant-b RecordDelivery colliding key should succeed: created=%v err=%v", created, err)
	}
	// Empty-project delivery in tenant-a must NOT leak into tenant-b's DeliveredPlanKeys(ctx, "other").
	keysB, err := repoB.Execution.DeliveredPlanKeys(ctx, "other")
	if err != nil || len(keysB) != 0 {
		t.Fatalf("tenant-b leaked empty-project delivery from tenant-a: %v err=%v", keysB, err)
	}

	if _, _, err := repoA.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
		ID: "att-1", GateID: "gate-shared", Kind: domain.AttentionKindHITLGate, Title: "Gate A", Project: "p1",
	}); err != nil {
		t.Fatalf("tenant-a CreateAttentionItem: %v", err)
	}
	if _, err := repoB.Execution.GetAttentionItem(ctx, "gate-shared"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a attention item: err=%v", err)
	}
	if _, err := repoA.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
		ID: "gate-shared", RequestedWorkClass: "ops", Title: "HITL A",
	}); err != nil {
		t.Fatalf("tenant-a CreateHITLApproval: %v", err)
	}
	if _, err := repoB.Approvals.GetHITLApproval(ctx, "gate-shared"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a HITL approval: err=%v", err)
	}
	if _, err := repoA.Execution.UpsertWorkstream(ctx, domain.Workstream{ID: "ws-1", Project: "p1", Status: domain.WorkstreamStatusRunning}); err != nil {
		t.Fatalf("tenant-a UpsertWorkstream: %v", err)
	}
	if _, err := repoB.Execution.GetWorkstream(ctx, "ws-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a workstream: err=%v", err)
	}
	if _, err := repoA.Execution.CreateGoal(ctx, domain.Goal{ID: "goal-1", Title: "Goal A", Priority: 10}); err != nil {
		t.Fatalf("tenant-a CreateGoal: %v", err)
	}
	if _, err := repoB.Execution.GetGoal(ctx, "goal-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a goal: err=%v", err)
	}

	// 4. Forge sync & webhook deduplication.
	isNewA, err := repoA.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind: domain.ForgeKindGitHub, DeliveryID: "deliv-1", Repository: "org/repo",
	})
	if err != nil || !isNewA {
		t.Fatalf("tenant-a RecordWebhookEvent: isNew=%v err=%v", isNewA, err)
	}
	isNewB, err := repoB.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind: domain.ForgeKindGitHub, DeliveryID: "deliv-1", Repository: "org/repo",
	})
	if err != nil || !isNewB {
		t.Fatalf("tenant-b RecordWebhookEvent colliding delivery_id should be new: isNew=%v err=%v", isNewB, err)
	}
	if _, err := repoA.Forge.RecordWebhookReceipt(ctx, domain.ForgeKindGitHub, "org/repo", "deliv-1"); err != nil {
		t.Fatalf("tenant-a RecordWebhookReceipt: %v", err)
	}
	if _, err := repoB.Forge.GetForgeSyncState(ctx, domain.ForgeKindGitHub, "org/repo"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a forge sync state: err=%v", err)
	}

	// 5. Sessions, grants, events: composite FK prevents cross-tenant grant/event attachment.
	if _, err := repoA.Sessions.CreateSession(ctx, domain.Session{
		ID: "isess-only-a", OwnerPrincipal: "user:alice", OwnerKey: "proxy|a", Profile: "dev",
		Status: domain.SessionStatusRunning, WorkspaceURI: "files://a",
	}); err != nil {
		t.Fatalf("tenant-a CreateSession: %v", err)
	}
	if _, err := repoB.Sessions.GetSession(ctx, "isess-only-a"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b read tenant-a session: err=%v", err)
	}
	if _, err := repoB.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
		SessionID: "isess-only-a", GrantKind: domain.SessionGrantPath, Target: "/tmp", GrantedBy: "user:bob",
		ExpiresAt: now.Add(time.Hour),
	}); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b attached grant to tenant-a session: err=%v", err)
	}
	if _, err := repoB.Sessions.AppendSessionEvent(ctx, "isess-only-a", "hijack", nil); err == nil {
		t.Fatal("expected composite FK to reject cross-tenant session event insert")
	}
	if deleted, err := repoB.Sessions.DeleteSession(ctx, "isess-only-a"); err != nil || deleted {
		t.Fatalf("tenant-b deleted tenant-a session: deleted=%v err=%v", deleted, err)
	}

	// 6. Connections: per-tenant user_provider_connections isolation.
	if _, err := repoA.Connections.UpsertProviderConnection(ctx, domain.UserProviderConnection{
		Principal: "user:alice", Provider: "anthropic", Account: "acct-a",
	}); err != nil {
		t.Fatalf("tenant-a UpsertProviderConnection: %v", err)
	}
	connsB, err := repoB.Connections.ListProviderConnections(ctx, "user:alice", true)
	if err != nil || len(connsB) != 0 {
		t.Fatalf("tenant-b leaked provider connection from tenant-a: %+v err=%v", connsB, err)
	}
	if _, err := repoB.Connections.RevokeProviderConnection(ctx, "user:alice", "anthropic"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant-b revoked tenant-a connection: err=%v", err)
	}
}

func TestWorkLedgerAndImmutableApprovalAudit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	repos := runner.repos(domain.TenantID("tenant-a"))

	ep, err := repos.Work.UpsertEpic(ctx, domain.Epic{
		Project: "core", ChangeName: "native-work", Title: "Native Work Epic", Source: domain.StorySourceNative,
	})
	if err != nil || ep.ID != "core:native-work" {
		t.Fatalf("UpsertEpic: %+v err=%v", ep, err)
	}

	s1, err := repos.Work.CreateStory(ctx, domain.Story{
		ID: "story-1", EpicID: ep.ID, Project: "core", Title: "First story",
		Source: domain.StorySourceNative, StoryDigest: "sha256:111", CreatedBy: "user:bob",
	})
	if err != nil {
		t.Fatalf("CreateStory s1: %v", err)
	}
	s2, err := repos.Work.CreateStory(ctx, domain.Story{
		ID: "story-2", EpicID: ep.ID, Project: "core", Title: "Second story",
		Source: domain.StorySourceNative, StoryDigest: "sha256:222",
	})
	if err != nil {
		t.Fatalf("CreateStory s2: %v", err)
	}

	if err := repos.Work.ReplaceStoryDependencies(ctx, s2.ID.String(), []domain.StoryDependency{
		{BlockerID: s1.ID, BlockedID: s2.ID, Kind: domain.DependencyBlocks},
	}); err != nil {
		t.Fatalf("ReplaceStoryDependencies: %v", err)
	}
	deps, err := repos.Work.ListStoryDependencies(ctx, s2.ID.String())
	if err != nil || len(deps) != 1 || deps[0].BlockerID != s1.ID {
		t.Fatalf("ListStoryDependencies = %+v err=%v", deps, err)
	}

	// Fail-closed RBAC: planner-only must be refused.
	if _, _, err := repos.Approvals.RecordApproval(ctx, testPlannerOnly(domain.TenantID("tenant-a")), domain.DecisionRequest{
		StoryID: s1.ID, Decision: domain.DecisionApprove,
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("expected ErrCodeForbidden for planner-only, got %v", err)
	}

	// Approver succeeds and appends immutable audit row.
	approved, rec, err := repos.Approvals.RecordApproval(ctx, testApprover(domain.TenantID("tenant-a")), domain.DecisionRequest{
		StoryID: s1.ID, Decision: domain.DecisionApprove, Reason: "meets spec", RequireMFA: true,
	})
	if err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}
	if approved.Status != domain.StoryStatusApproved || approved.ApprovedDigest != "sha256:111" {
		t.Fatalf("unexpected approved story: %+v", approved)
	}
	if rec.ID <= 0 || rec.Principal != "user:alice" {
		t.Fatalf("unexpected audit record: %+v", rec)
	}

	audits, err := repos.Approvals.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: s1.ID.String()})
	if err != nil || len(audits) != 1 || audits[0].Reason != "meets spec" {
		t.Fatalf("ListApprovalAudit = %+v err=%v", audits, err)
	}

	// Database triggers must still forbid UPDATE and DELETE on approval_audit after migration 005.
	if _, err := runner.db.ExecContext(ctx, "UPDATE approval_audit SET reason = 'tampered' WHERE id = ?", rec.ID); err == nil {
		t.Fatal("expected UPDATE on approval_audit to fail via immutability trigger")
	}
	if _, err := runner.db.ExecContext(ctx, "DELETE FROM approval_audit WHERE id = ?", rec.ID); err == nil {
		t.Fatal("expected DELETE on approval_audit to fail via immutability trigger")
	}

	// Execution lifecycle transitions.
	for _, next := range []domain.StoryStatus{domain.StoryStatusQueued, domain.StoryStatusRunning, domain.StoryStatusDelivered} {
		if _, err := repos.Work.UpdateStoryStatus(ctx, s1.ID.String(), next); err != nil {
			t.Fatalf("UpdateStoryStatus(%s): %v", next, err)
		}
	}
	if _, _, err := repos.Approvals.RecordApproval(ctx, testApprover(domain.TenantID("tenant-a")), domain.DecisionRequest{
		StoryID: s1.ID, Decision: domain.DecisionReject,
	}); !domain.IsCode(err, domain.ErrCodeInvalidTransition) {
		t.Fatalf("expected ErrCodeInvalidTransition on delivered story, got %v", err)
	}
}

func TestHITLApprovalsAndDualAuditResolveGate(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	repos := runner.repos(domain.TenantID("tenant-b"))

	// 1. Standalone HITLApproval create + resolve + double-resolve conflict.
	created, err := repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
		ID:                 "apr-standalone",
		RequestedWorkClass: "arch-boundary",
		ParentWorkstreamID: "ws-parent-1",
		Title:              "Update lock",
		TargetPaths:        []string{".ael/system.k"},
	})
	if err != nil || created.Status != domain.HITLApprovalPending {
		t.Fatalf("CreateHITLApproval: %+v err=%v", created, err)
	}
	listPending, err := repos.Approvals.ListHITLApprovals(ctx, HITLApprovalFilter{Status: domain.HITLApprovalPending})
	if err != nil || len(listPending) != 1 {
		t.Fatalf("ListHITLApprovals: %+v err=%v", listPending, err)
	}
	if _, _, err := repos.Approvals.ResolveHITLApproval(ctx, created.ID, testPlannerOnly(domain.TenantID("tenant-b")), domain.DecisionApprove, "no"); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("expected ErrCodeForbidden for planner-only, got %v", err)
	}
	resolved, audit, err := repos.Approvals.ResolveHITLApproval(ctx, created.ID, testApprover(domain.TenantID("tenant-b")), domain.DecisionApprove, "reviewed")
	if err != nil || resolved.Status != domain.HITLApprovalApproved || resolved.ApprovalAuditID == nil || *resolved.ApprovalAuditID != audit.ID {
		t.Fatalf("ResolveHITLApproval: %+v audit=%+v err=%v", resolved, audit, err)
	}
	if _, _, err := repos.Approvals.ResolveHITLApproval(ctx, created.ID, testApprover(domain.TenantID("tenant-b")), domain.DecisionReject, "late"); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("expected ErrCodeConflict on double resolve, got %v", err)
	}

	// 2. Paired attention_item + hitl_approval resolved atomically via ResolveGate.
	const gateID = "gate-paired-42"
	if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
		ID: "att-42", GateID: gateID, Kind: domain.AttentionKindHITLGate, Title: "Deploy gate", Project: "ao",
	}); err != nil {
		t.Fatalf("CreateAttentionItem: %v", err)
	}
	if _, err := repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
		ID: gateID, RequestedWorkClass: "ops-repair", Title: "Deploy gate",
	}); err != nil {
		t.Fatalf("CreateHITLApproval paired: %v", err)
	}

	gateRes, err := repos.Approvals.ResolveGate(ctx, gateID, testApprover(domain.TenantID("tenant-b")), domain.DecisionApprove, "verified in vm", "ship it")
	if err != nil {
		t.Fatalf("ResolveGate: %v", err)
	}
	if gateRes.GateAuditID <= 0 || gateRes.ApprovalAuditID <= 0 || !gateRes.HITLSettled || gateRes.Item.Status != domain.AttentionStatusApproved {
		t.Fatalf("unexpected GateResolution: %+v", gateRes)
	}
	gateAudits, err := repos.Approvals.ListGateAudits(ctx, gateID)
	if err != nil || len(gateAudits) != 1 || gateAudits[0].Comment != "ship it" {
		t.Fatalf("ListGateAudits = %+v err=%v", gateAudits, err)
	}
	settledHITL, err := repos.Approvals.GetHITLApproval(ctx, gateID)
	if err != nil || settledHITL.Status != domain.HITLApprovalApproved || settledHITL.ApprovalAuditID == nil || *settledHITL.ApprovalAuditID != gateRes.ApprovalAuditID {
		t.Fatalf("paired HITL approval not settled atomically: %+v err=%v", settledHITL, err)
	}
}

func TestExecutionAndForgeRepositories(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	repos := runner.repos(domain.TenantID("tenant-a"))

	// Deliveries idempotency.
	d1, created, err := repos.Execution.RecordDelivery(ctx, domain.Delivery{
		Project: "alpha", PlanKey: "change-a/story-1", ForgeKind: domain.ForgeKindGitHub,
		Repository: "org/repo", PRNumber: 101, Attribution: domain.AttributionBranch, Source: domain.DeliverySourceWebhook,
	})
	if err != nil || !created || d1.PRRef != "org/repo#101" {
		t.Fatalf("RecordDelivery #1: d=%+v created=%v err=%v", d1, created, err)
	}
	_, createdAgain, err := repos.Execution.RecordDelivery(ctx, domain.Delivery{
		Project: "alpha", PlanKey: "change-a/story-1", ForgeKind: domain.ForgeKindGitHub,
		Repository: "org/repo", PRNumber: 101, Attribution: domain.AttributionBranch, Source: domain.DeliverySourcePoll,
	})
	if err != nil || createdAgain {
		t.Fatalf("RecordDelivery #2 should be idempotent: created=%v err=%v", createdAgain, err)
	}
	deliveries, err := repos.Execution.ListDeliveries(ctx, DeliveryFilter{Project: "alpha"})
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("ListDeliveries: %+v err=%v", deliveries, err)
	}

	// Forge sync cursor vs webhook receipt invariant.
	cursor1 := "2026-04-01T10:00:00Z"
	pr1 := 42
	pollAt := now
	st, err := repos.Forge.UpdateForgeSyncState(ctx, ForgeSyncUpdate{
		ForgeKind: domain.ForgeKindGitHub, Repository: "org/repo",
		CursorUpdatedAt: &cursor1, LastPRNumber: &pr1, LastPollAt: &pollAt, SyncedDelta: 3,
	})
	if err != nil || st.CursorUpdatedAt != cursor1 || st.LastPRNumber != 42 || st.SyncedCount != 3 {
		t.Fatalf("UpdateForgeSyncState: %+v err=%v", st, err)
	}
	isNew, err := repos.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind: domain.ForgeKindGitHub, DeliveryID: "deliv-999", EventType: "pull_request", Repository: "org/repo",
	})
	if err != nil || !isNew {
		t.Fatalf("RecordWebhookEvent first: isNew=%v err=%v", isNew, err)
	}
	isReplay, err := repos.Forge.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind: domain.ForgeKindGitHub, DeliveryID: "deliv-999", EventType: "pull_request", Repository: "org/repo",
	})
	if err != nil || isReplay {
		t.Fatalf("RecordWebhookEvent replay: isReplay=%v err=%v", isReplay, err)
	}
	afterWH, err := repos.Forge.RecordWebhookReceipt(ctx, domain.ForgeKindGitHub, "org/repo", "deliv-999")
	if err != nil || afterWH.CursorUpdatedAt != cursor1 || afterWH.LastPRNumber != 42 || afterWH.LastDeliveryID != "deliv-999" {
		t.Fatalf("RecordWebhookReceipt violated cursor invariant: %+v err=%v", afterWH, err)
	}

	// Workstreams & Goals & Backlog reconciliation.
	ws, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
		ID: "ws-1", Project: "alpha", PlanKey: "change-a/story-1", Status: domain.WorkstreamStatusRunning,
	})
	if err != nil || ws.CompletedAt != nil {
		t.Fatalf("UpsertWorkstream running: %+v err=%v", ws, err)
	}
	wsDone, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
		ID: "ws-1", Status: domain.WorkstreamStatusCompleted,
	})
	if err != nil || wsDone.CompletedAt == nil || wsDone.Project != "alpha" {
		t.Fatalf("UpsertWorkstream completed: %+v err=%v", wsDone, err)
	}
	wsList, err := repos.Execution.ListWorkstreams(ctx, WorkstreamFilter{Project: "alpha"})
	if err != nil || len(wsList) != 1 {
		t.Fatalf("ListWorkstreams: %+v err=%v", wsList, err)
	}

	goal, err := repos.Execution.CreateGoal(ctx, domain.Goal{Title: "Ship UoW store", Priority: 10, Project: "alpha", Tags: []string{"core"}})
	if err != nil {
		t.Fatalf("CreateGoal: %v", err)
	}
	paused, err := repos.Execution.UpdateGoalStatus(ctx, goal.ID, domain.GoalStatusPaused, "review")
	if err != nil || paused.Status != domain.GoalStatusPaused {
		t.Fatalf("UpdateGoalStatus: %+v err=%v", paused, err)
	}
	repri, err := repos.Execution.ReprioritizeGoal(ctx, goal.ID, 5, "urgent")
	if err != nil || repri.Priority != 5 {
		t.Fatalf("ReprioritizeGoal: %+v err=%v", repri, err)
	}

	if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
		ID: "rt-1", Kind: domain.AttentionKindHITLGate, Category: domain.AttentionCategoryRuntime, Title: "Runtime gate", Project: "alpha",
	}); err != nil {
		t.Fatalf("CreateAttentionItem runtime: %v", err)
	}
	rec1, err := repos.Execution.ReconcileBacklogItems(ctx, "alpha", []domain.AttentionItem{
		{ID: "bk-1", Kind: domain.AttentionKindOperatorTask, Title: "Task 1", DecisionMode: domain.DecisionModeInformational},
		{ID: "bk-2", Kind: domain.AttentionKindOperatorTask, Title: "Task 2", DecisionMode: domain.DecisionModeInformational},
	})
	if err != nil || rec1.Upserted != 2 || rec1.Resolved != 0 {
		t.Fatalf("ReconcileBacklogItems #1: %+v err=%v", rec1, err)
	}
	rec2, err := repos.Execution.ReconcileBacklogItems(ctx, "alpha", []domain.AttentionItem{
		{ID: "bk-1", Kind: domain.AttentionKindOperatorTask, Title: "Task 1 updated", DecisionMode: domain.DecisionModeInformational},
	})
	if err != nil || rec2.Upserted != 1 || rec2.Resolved != 1 {
		t.Fatalf("ReconcileBacklogItems #2: %+v err=%v", rec2, err)
	}
	pending, err := repos.Execution.ListAttentionItems(ctx, AttentionFilter{Project: "alpha"})
	if err != nil || len(pending) != 2 {
		t.Fatalf("expected 2 pending items, got %d (%+v)", len(pending), pending)
	}
}

func TestSessionsGrantsEventsAndConnections(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	repos := runner.repos(domain.TenantID("tenant-a"))

	sess, err := repos.Sessions.CreateSession(ctx, domain.Session{
		ID:                 "isess-1",
		OwnerPrincipal:     "user:alice",
		OwnerKey:           "proxy|u1",
		OwnerGroups:        []string{"engineering"},
		Profile:            "default-dev",
		WorkClass:          "interactive",
		Status:             domain.SessionStatusRunning,
		WorkspaceURI:       "files://org/workspace",
		IdleTimeoutSeconds: 300,
	})
	if err != nil || sess.Backend != "gvisor" || sess.ACPSessionID != "isess-1" {
		t.Fatalf("CreateSession: %+v err=%v", sess, err)
	}

	idleNow, err := repos.Sessions.ListIdleSessions(ctx, now.Add(100*time.Second))
	if err != nil || len(idleNow) != 0 {
		t.Fatalf("expected 0 idle sessions at +100s, got %d", len(idleNow))
	}
	idleLater, err := repos.Sessions.ListIdleSessions(ctx, now.Add(301*time.Second))
	if err != nil || len(idleLater) != 1 || idleLater[0].ID != "isess-1" {
		t.Fatalf("expected 1 idle session at +301s, got %+v", idleLater)
	}

	grant, err := repos.Sessions.RecordSessionGrant(ctx, domain.SessionGrant{
		SessionID: sess.ID, GrantKind: domain.SessionGrantPath, Target: "/workspace/docs",
		GrantedBy: "user:alice", ExpiresAt: now.Add(10 * time.Minute),
	})
	if err != nil || !grant.IsActive(now) {
		t.Fatalf("RecordSessionGrant: %+v err=%v", grant, err)
	}
	activeGrants, err := repos.Sessions.ListSessionGrants(ctx, sess.ID.String(), true, now.Add(time.Minute))
	if err != nil || len(activeGrants) != 1 {
		t.Fatalf("expected 1 active grant, got %d", len(activeGrants))
	}
	expiredGrants, err := repos.Sessions.ListSessionGrants(ctx, sess.ID.String(), true, now.Add(20*time.Minute))
	if err != nil || len(expiredGrants) != 0 {
		t.Fatalf("expected 0 active grants after expiry, got %d", len(expiredGrants))
	}

	ev1, err := repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "started", map[string]any{"worker": "w1"})
	if err != nil || ev1.Seq <= 0 {
		t.Fatalf("AppendSessionEvent #1: %+v err=%v", ev1, err)
	}
	ev2, err := repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "checkpointed", map[string]any{"ref": "chk-1"})
	if err != nil || ev2.Seq <= ev1.Seq {
		t.Fatalf("AppendSessionEvent #2: %+v err=%v", ev2, err)
	}
	afterEv1, err := repos.Sessions.ListSessionEvents(ctx, sess.ID.String(), ev1.Seq, 100)
	if err != nil || len(afterEv1) != 1 || afterEv1[0].EventType != "checkpointed" {
		t.Fatalf("ListSessionEvents: %+v err=%v", afterEv1, err)
	}

	hib := domain.SessionStatusHibernated
	chk := "s3://checkpoints/isess-1"
	updated, err := repos.Sessions.UpdateSession(ctx, sess.ID.String(), InteractiveSessionUpdate{
		Status: &hib, CheckpointRef: &chk,
	})
	if err != nil || updated.Status != domain.SessionStatusHibernated || updated.HibernatedAt == nil {
		t.Fatalf("UpdateSession hibernate: %+v err=%v", updated, err)
	}
	deleted, err := repos.Sessions.DeleteSession(ctx, sess.ID.String())
	if err != nil || !deleted {
		t.Fatalf("DeleteSession: deleted=%v err=%v", deleted, err)
	}
	if _, err := repos.Sessions.GetSession(ctx, sess.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("expected ErrCodeNotFound after DeleteSession, got %v", err)
	}

	pc, err := repos.Connections.UpsertProviderConnection(ctx, domain.UserProviderConnection{
		Principal: "user:alice", Provider: "anthropic", Account: "alice-acct", OptInAutonomous: true, Scopes: []string{"messages:write"},
	})
	if err != nil || pc.Status != domain.ProviderConnectionConnected || !pc.OptInAutonomous {
		t.Fatalf("UpsertProviderConnection: %+v err=%v", pc, err)
	}
	revoked, err := repos.Connections.RevokeProviderConnection(ctx, "user:alice", "anthropic")
	if err != nil || revoked.Status != domain.ProviderConnectionRevoked || revoked.OptInAutonomous {
		t.Fatalf("RevokeProviderConnection: %+v err=%v", revoked, err)
	}
	connectedOnly, err := repos.Connections.ListProviderConnections(ctx, "user:alice", false)
	if err != nil || len(connectedOnly) != 0 {
		t.Fatalf("expected 0 connected providers after revoke, got %d", len(connectedOnly))
	}
	allConns, err := repos.Connections.ListProviderConnections(ctx, "user:alice", true)
	if err != nil || len(allConns) != 1 {
		t.Fatalf("expected 1 total provider connection, got %d", len(allConns))
	}
}

func TestJSONHelpers_PropagateMarshalAndUnmarshalErrors(t *testing.T) {
	if _, err := marshalJSONObj(map[string]any{"bad": make(chan int)}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("marshalJSONObj(chan) err = %v, want ErrCodeValidation", err)
	}
	if _, err := marshalJSONSlice([]any{make(chan int)}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("marshalJSONSlice(chan) err = %v, want ErrCodeValidation", err)
	}
	if _, err := unmarshalJSONObj("{corrupt json"); err == nil {
		t.Fatal("unmarshalJSONObj(corrupt) = nil, want error")
	}
	if _, err := unmarshalJSONStringSlice("[corrupt"); err == nil {
		t.Fatal("unmarshalJSONStringSlice(corrupt) = nil, want error")
	}
	if _, err := unmarshalJSONRoleSlice("[corrupt"); err == nil {
		t.Fatal("unmarshalJSONRoleSlice(corrupt) = nil, want error")
	}
	if _, err := unmarshalJSONMapSlice("[corrupt"); err == nil {
		t.Fatal("unmarshalJSONMapSlice(corrupt) = nil, want error")
	}

	// Empty / blank values still decode cleanly to initialized non-nil containers.
	if obj, err := unmarshalJSONObj(""); err != nil || obj == nil || len(obj) != 0 {
		t.Fatalf("unmarshalJSONObj('') = (%v, %v), want empty non-nil map", obj, err)
	}
	if sl, err := unmarshalJSONStringSlice(""); err != nil || sl == nil || len(sl) != 0 {
		t.Fatalf("unmarshalJSONStringSlice('') = (%v, %v), want empty non-nil slice", sl, err)
	}
}
