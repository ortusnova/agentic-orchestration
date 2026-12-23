package store

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func openTestStore(t *testing.T, clock *time.Time) *Store {
	t.Helper()
	nowFn := func() time.Time {
		if clock != nil {
			return *clock
		}
		return time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	}
	st, err := Open(context.Background(), Config{Now: nowFn})
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func testApprover() domain.Principal {
	return domain.Principal{
		Issuer:     "proxy",
		Subject:    "approver-uid-1",
		Username:   "alice",
		Name:       "Alice Approver",
		Email:      "alice@example.test",
		Roles:      []domain.Role{domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodAuthentikProxy,
		AMR:        []string{"pwd", "hwk"},
	}
}

func testPlannerOnly() domain.Principal {
	return domain.Principal{
		Issuer:     "proxy",
		Subject:    "planner-uid-2",
		Username:   "bob",
		Name:       "Bob Planner",
		Roles:      []domain.Role{domain.RolePlanner},
		AuthMethod: domain.AuthMethodAuthentikProxy,
	}
}

func TestMigrationsIdempotencyAndRetiredSignedGitConstraint(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	st := openTestStore(t, &now)

	// Re-running Migrate must be idempotent.
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}
	applied, err := st.AppliedMigrations(ctx)
	if err != nil {
		t.Fatalf("AppliedMigrations: %v", err)
	}
	if len(applied) != 4 {
		t.Fatalf("got %d applied migrations, want 4: %+v", len(applied), applied)
	}
	if applied[0].Version != 1 || applied[1].Version != 2 || applied[2].Version != 3 || applied[3].Version != 4 {
		t.Fatalf("unexpected migration versions: %+v", applied)
	}

	// Verify attention_signed_git_readonly was retired by migration 003:
	// an authorized approver can resolve an item with decision_mode='signed_git'.
	item, created, err := st.CreateAttentionItem(ctx, domain.AttentionItem{
		ID:           "att-legacy-signed",
		Kind:         domain.AttentionKindDraftApprovalBatch,
		Category:     domain.AttentionCategoryBacklog,
		Title:        "Legacy batch approval",
		DecisionMode: domain.DecisionModeSignedGit,
		Project:      "demo",
	})
	if err != nil || !created {
		t.Fatalf("CreateAttentionItem: created=%v err=%v", created, err)
	}

	res, err := st.ResolveGate(ctx, item.GateID, testApprover(), domain.DecisionApprove, "RBAC approved", "verified")
	if err != nil {
		t.Fatalf("ResolveGate on signed_git item failed (constraint not retired?): %v", err)
	}
	if res.Item.Status != domain.AttentionStatusApproved {
		t.Fatalf("item status = %q, want approved", res.Item.Status)
	}
}

func TestUpgradeFromPre003DatabasePreservesRows(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "upgrade.sqlite")

	// Simulate an existing production database at migration 002 (with attention_signed_git_readonly active).
	st0, err := Open(ctx, Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("bootstrap db: %v", err)
	}
	_ = st0.Close()

	// Create a fresh DB applying ONLY migrations 001 and 002 manually.
	dbPath2 := filepath.Join(t.TempDir(), "legacy-002.sqlite")
	migs, err := LoadMigrations(DialectSQLite)
	if err != nil {
		t.Fatalf("LoadMigrations: %v", err)
	}
	if len(migs) != 4 {
		t.Fatalf("expected 4 sqlite migrations, got %d", len(migs))
	}

	// Open with sqlite driver directly by constructing a temporary Store and applying 001+002 only.
	legacyStore, err := Open(ctx, Config{SQLitePath: dbPath2})
	if err != nil {
		t.Fatalf("open temp: %v", err)
	}
	// Reset to pre-003 state to simulate live upgrade from 002 -> 003.
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS hitl_approvals",
		"DROP TABLE IF EXISTS approval_audit",
		"DROP TABLE IF EXISTS story_dependencies",
		"DROP TABLE IF EXISTS stories",
		"DROP TABLE IF EXISTS epics",
		"DROP TABLE IF EXISTS attention_items",
		"DELETE FROM schema_migrations WHERE version >= 3",
	} {
		if _, err := legacyStore.DB().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("reset stmt %q: %v", stmt, err)
		}
	}
	stmts001, err := SplitSQLStatements(migs[0].SQL)
	if err != nil {
		t.Fatalf("split 001: %v", err)
	}
	for _, stmt := range stmts001 {
		if _, err := legacyStore.DB().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("reapply 001: %v", err)
		}
	}
	// Insert a pre-existing signed_git pending row and confirm 001 constraint blocks direct approval.
	if _, err := legacyStore.DB().ExecContext(ctx, `
		INSERT INTO attention_items (id, kind, category, title, status, decision_mode, gate_id, created_at, updated_at)
		VALUES ('pre-003-row', 'draft_approval_batch', 'backlog', 'Pre-003 row', 'pending', 'signed_git', 'pre-003-row', 1000, 1000)
	`); err != nil {
		t.Fatalf("insert pre-003 row: %v", err)
	}
	if _, err := legacyStore.DB().ExecContext(ctx, "UPDATE attention_items SET status = 'approved' WHERE id = 'pre-003-row'"); err == nil {
		t.Fatal("expected pre-003 CHECK constraint attention_signed_git_readonly to block approval")
	}
	_ = legacyStore.Close()

	// Re-open with Store.Open (applies migration 003 automatically).
	upgraded, err := Open(ctx, Config{SQLitePath: dbPath2})
	if err != nil {
		t.Fatalf("upgrade to 003 failed: %v", err)
	}
	defer func() { _ = upgraded.Close() }()

	row, err := upgraded.GetAttentionItem(ctx, "pre-003-row")
	if err != nil {
		t.Fatalf("pre-003 row missing after migration 003: %v", err)
	}
	if row.Title != "Pre-003 row" {
		t.Fatalf("preserved row title = %q, want %q", row.Title, "Pre-003 row")
	}
	if _, err := upgraded.ResolveGate(ctx, "pre-003-row", testApprover(), domain.DecisionApprove, "migrated", ""); err != nil {
		t.Fatalf("expected upgraded row to resolve after 003 retired constraint: %v", err)
	}
}

func TestPostgresMigrationsParseAndRebindCleanly(t *testing.T) {
	migs, err := LoadMigrations(DialectPostgres)
	if err != nil {
		t.Fatalf("LoadMigrations(postgres): %v", err)
	}
	if len(migs) != 4 {
		t.Fatalf("got %d postgres migrations, want 4", len(migs))
	}

	requiredMarkers := map[int][]string{
		1: {
			"CREATE TABLE IF NOT EXISTS deliveries",
			"CREATE TABLE IF NOT EXISTS attention_items",
			"CONSTRAINT attention_signed_git_readonly",
			"CREATE TABLE IF NOT EXISTS workstreams",
			"CREATE TABLE IF NOT EXISTS forge_sync_state",
			"CREATE TABLE IF NOT EXISTS forge_webhook_events",
			"CREATE TABLE IF NOT EXISTS ao_goals",
			"CREATE TABLE IF NOT EXISTS ao_gate_audit",
		},
		2: {
			"CREATE TABLE IF NOT EXISTS interactive_sessions",
			"CREATE TABLE IF NOT EXISTS interactive_session_grants",
			"CREATE TABLE IF NOT EXISTS interactive_session_events",
			"CREATE TABLE IF NOT EXISTS user_provider_connections",
		},
		3: {
			"ALTER TABLE attention_items DROP CONSTRAINT IF EXISTS attention_signed_git_readonly",
			"CREATE TABLE IF NOT EXISTS epics",
			"CREATE TABLE IF NOT EXISTS stories",
			"CREATE TABLE IF NOT EXISTS story_dependencies",
			"CREATE TABLE IF NOT EXISTS approval_audit",
			"CREATE OR REPLACE FUNCTION approval_audit_immutable()",
			"CREATE TRIGGER approval_audit_no_update",
			"CREATE TRIGGER approval_audit_no_delete",
			"CREATE TABLE IF NOT EXISTS hitl_approvals",
		},
		4: {
			"CREATE TABLE IF NOT EXISTS control_tokens",
			"CREATE INDEX IF NOT EXISTS control_tokens_job_attempt_idx",
			"CREATE INDEX IF NOT EXISTS control_tokens_session_idx",
			"CREATE INDEX IF NOT EXISTS control_tokens_expires_idx",
		},
	}

	for _, mig := range migs {
		stmts, err := SplitSQLStatements(mig.SQL)
		if err != nil {
			t.Fatalf("SplitSQLStatements(%s): %v", mig.Name, err)
		}
		if len(stmts) == 0 {
			t.Fatalf("migration %s split into 0 statements", mig.Name)
		}
		for idx, stmt := range stmts {
			if strings.Count(stmt, "(") != strings.Count(stmt, ")") {
				t.Errorf("%s stmt %d has unbalanced parens: %s", mig.Name, idx+1, stmt)
			}
		}
		joined := strings.Join(stmts, "\n;\n")
		for _, marker := range requiredMarkers[mig.Version] {
			if !strings.Contains(joined, marker) {
				t.Errorf("postgres migration %s missing marker %q", mig.Name, marker)
			}
		}
	}

	// Verify PL/pgSQL dollar-quoted function body stayed intact as one statement.
	stmts3, err := SplitSQLStatements(migs[2].SQL)
	if err != nil {
		t.Fatal(err)
	}
	foundFn := false
	for _, stmt := range stmts3 {
		if strings.Contains(stmt, "CREATE OR REPLACE FUNCTION approval_audit_immutable()") {
			foundFn = true
			if !strings.Contains(stmt, "RAISE EXCEPTION") || !strings.Contains(stmt, "LANGUAGE plpgsql") {
				t.Fatalf("dollar-quoted PL/pgSQL function was split prematurely: %s", stmt)
			}
		}
	}
	if !foundFn {
		t.Fatal("did not find approval_audit_immutable function statement")
	}

	// Verify Postgres placeholder rebinding skips '?' inside string literals.
	pgStore := &Store{dialect: DialectPostgres}
	got := pgStore.rebind("SELECT * FROM stories WHERE title = '?' AND id = ? AND project = ?")
	want := "SELECT * FROM stories WHERE title = '?' AND id = $1 AND project = $2"
	if got != want {
		t.Fatalf("rebind = %q, want %q", got, want)
	}
}

func TestWorkLedgerAndImmutableApprovalAudit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	st := openTestStore(t, &now)

	ep, err := st.UpsertEpic(ctx, domain.Epic{
		Project:    "core",
		ChangeName: "native-work",
		Title:      "Native Work Epic",
		Source:     domain.StorySourceNative,
	})
	if err != nil {
		t.Fatalf("UpsertEpic: %v", err)
	}
	if ep.ID != "core:native-work" {
		t.Fatalf("epic ID = %q, want core:native-work", ep.ID)
	}

	s1, err := st.CreateStory(ctx, domain.Story{
		ID:          "story-1",
		EpicID:      ep.ID,
		Project:     "core",
		Title:       "First native story",
		Source:      domain.StorySourceNative,
		StoryDigest: "sha256:111",
		CreatedBy:   "user:bob",
	})
	if err != nil {
		t.Fatalf("CreateStory s1: %v", err)
	}
	s2, err := st.CreateStory(ctx, domain.Story{
		ID:          "story-2",
		EpicID:      ep.ID,
		Project:     "core",
		Title:       "Second native story",
		Source:      domain.StorySourceNative,
		StoryDigest: "sha256:222",
	})
	if err != nil {
		t.Fatalf("CreateStory s2: %v", err)
	}

	if err := st.ReplaceStoryDependencies(ctx, s2.ID, []domain.StoryDependency{
		{BlockerID: s1.ID, BlockedID: s2.ID, Kind: domain.DependencyBlocks},
	}); err != nil {
		t.Fatalf("ReplaceStoryDependencies: %v", err)
	}
	deps, err := st.ListStoryDependencies(ctx, s2.ID)
	if err != nil || len(deps) != 1 || deps[0].BlockerID != s1.ID {
		t.Fatalf("ListStoryDependencies = %+v, err=%v", deps, err)
	}

	// Fail-closed RBAC: planner without approver role must be refused.
	if _, _, err := st.RecordApproval(ctx, testPlannerOnly(), domain.DecisionRequest{
		StoryID:  s1.ID,
		Decision: domain.DecisionApprove,
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("expected ErrCodeForbidden for planner-only, got %v", err)
	}

	// Valid approver succeeds and writes append-only audit row.
	approved, rec, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:    s1.ID,
		Decision:   domain.DecisionApprove,
		Reason:     "meets spec",
		RequireMFA: true,
	})
	if err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}
	if approved.Status != domain.StoryStatusApproved || approved.ApprovedDigest != "sha256:111" {
		t.Fatalf("unexpected approved story: %+v", approved)
	}
	if rec.ID <= 0 || rec.Principal != "user:alice" || rec.AuthMethod != domain.AuthMethodAuthentikProxy {
		t.Fatalf("unexpected approval audit record: %+v", rec)
	}

	audits, err := st.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: s1.ID})
	if err != nil || len(audits) != 1 || audits[0].Reason != "meets spec" {
		t.Fatalf("ListApprovalAudit = %+v, err=%v", audits, err)
	}

	// Immutability check: database triggers must forbid UPDATE and DELETE on approval_audit.
	if _, err := st.DB().ExecContext(ctx, "UPDATE approval_audit SET reason = 'tampered' WHERE id = ?", rec.ID); err == nil {
		t.Fatal("expected UPDATE on approval_audit to fail via immutability trigger")
	}
	if _, err := st.DB().ExecContext(ctx, "DELETE FROM approval_audit WHERE id = ?", rec.ID); err == nil {
		t.Fatal("expected DELETE on approval_audit to fail via immutability trigger")
	}

	// Lifecycle transition: approved -> queued -> running -> delivered.
	for _, next := range []domain.StoryStatus{domain.StoryStatusQueued, domain.StoryStatusRunning, domain.StoryStatusDelivered} {
		if _, err := st.UpdateStoryStatus(ctx, s1.ID, next); err != nil {
			t.Fatalf("UpdateStoryStatus(%s): %v", next, err)
		}
	}
	// Delivered is terminal; cannot reject via RecordApproval.
	if _, _, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:  s1.ID,
		Decision: domain.DecisionReject,
	}); !domain.IsCode(err, domain.ErrCodeInvalidTransition) {
		t.Fatalf("expected ErrCodeInvalidTransition on delivered story, got %v", err)
	}
}

func TestHITLApprovalsPersistAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "hitl.sqlite")

	st1, err := Open(ctx, Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("Open st1: %v", err)
	}
	created, err := st1.CreateHITLApproval(ctx, domain.HITLApproval{
		ID:                 "apr-arch-001",
		RequestedWorkClass: "arch-boundary",
		CallerWorkClass:    "planner-steward",
		ParentWorkstreamID: "ws-parent-1",
		ChildSpawnDepth:    1,
		Repository:         "example/repo",
		Title:              "Update architecture lock",
		TargetPaths:        []string{".ael/system.k"},
		DenialReason:       "protected_path",
		Message:            "requires human approval",
	})
	if err != nil {
		t.Fatalf("CreateHITLApproval: %v", err)
	}
	if created.Status != domain.HITLApprovalPending {
		t.Fatalf("status = %q, want pending", created.Status)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("Close st1: %v", err)
	}

	// Re-open store from disk to verify durability across pod restart.
	st2, err := Open(ctx, Config{SQLitePath: dbPath})
	if err != nil {
		t.Fatalf("Open st2: %v", err)
	}
	defer func() { _ = st2.Close() }()

	reloaded, err := st2.GetHITLApproval(ctx, "apr-arch-001")
	if err != nil {
		t.Fatalf("GetHITLApproval after reopen: %v", err)
	}
	if reloaded.Title != "Update architecture lock" || len(reloaded.TargetPaths) != 1 || reloaded.TargetPaths[0] != ".ael/system.k" {
		t.Fatalf("unexpected reloaded HITLApproval: %+v", reloaded)
	}

	// Non-approver cannot resolve.
	if _, _, err := st2.ResolveHITLApproval(ctx, reloaded.ID, testPlannerOnly(), domain.DecisionApprove, "nope"); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("expected ErrCodeForbidden, got %v", err)
	}

	// Approver resolves durably with linked approval_audit entry.
	resolved, audit, err := st2.ResolveHITLApproval(ctx, reloaded.ID, testApprover(), domain.DecisionApprove, "reviewed diff")
	if err != nil {
		t.Fatalf("ResolveHITLApproval: %v", err)
	}
	if resolved.Status != domain.HITLApprovalApproved || resolved.ApprovalAuditID == nil || *resolved.ApprovalAuditID != audit.ID {
		t.Fatalf("unexpected resolved HITLApproval: %+v (audit=%+v)", resolved, audit)
	}

	// Re-resolving returns ErrCodeConflict.
	if _, _, err := st2.ResolveHITLApproval(ctx, reloaded.ID, testApprover(), domain.DecisionReject, "too late"); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("expected ErrCodeConflict on double resolve, got %v", err)
	}
}

func TestExecutionStateAndForgeWebhookCursorInvariant(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	st := openTestStore(t, &now)

	// 1. Deliveries idempotency.
	d1, created, err := st.RecordDelivery(ctx, domain.Delivery{
		Project:     "alpha",
		PlanKey:     "change-a/story-1",
		ForgeKind:   domain.ForgeKindGitHub,
		Repository:  "org/repo",
		PRNumber:    101,
		Attribution: domain.AttributionBranch,
		Source:      domain.DeliverySourceWebhook,
	})
	if err != nil || !created || d1.PRRef != "org/repo#101" {
		t.Fatalf("RecordDelivery #1: d=%+v created=%v err=%v", d1, created, err)
	}
	_, createdAgain, err := st.RecordDelivery(ctx, domain.Delivery{
		Project:     "alpha",
		PlanKey:     "change-a/story-1",
		ForgeKind:   domain.ForgeKindGitHub,
		Repository:  "org/repo",
		PRNumber:    101,
		Attribution: domain.AttributionBranch,
		Source:      domain.DeliverySourcePoll,
	})
	if err != nil || createdAgain {
		t.Fatalf("RecordDelivery #2 should be idempotent: created=%v err=%v", createdAgain, err)
	}
	keys, err := st.DeliveredPlanKeys(ctx, "alpha")
	if err != nil {
		t.Fatalf("DeliveredPlanKeys: %v", err)
	}
	if _, ok := keys["change-a/story-1"]; !ok {
		t.Fatalf("expected change-a/story-1 in delivered keys: %v", keys)
	}

	// 2. Forge sync cursor vs webhook receipt invariant:
	//    webhook recording MUST NEVER advance cursor_updated_at or last_pr_number.
	cursor1 := "2026-04-01T10:00:00Z"
	pr1 := 42
	pollAt := now
	syncState, err := st.UpdateForgeSyncState(ctx, ForgeSyncUpdate{
		ForgeKind:       domain.ForgeKindGitHub,
		Repository:      "org/repo",
		CursorUpdatedAt: &cursor1,
		LastPRNumber:    &pr1,
		LastPollAt:      &pollAt,
		SyncedDelta:     3,
	})
	if err != nil {
		t.Fatalf("UpdateForgeSyncState: %v", err)
	}
	if syncState.CursorUpdatedAt != cursor1 || syncState.LastPRNumber != 42 || syncState.SyncedCount != 3 {
		t.Fatalf("unexpected syncState: %+v", syncState)
	}

	// Record webhook event (new -> true, replay -> false).
	isNew, err := st.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind:  domain.ForgeKindGitHub,
		DeliveryID: "deliv-999",
		EventType:  "pull_request",
		Repository: "org/repo",
	})
	if err != nil || !isNew {
		t.Fatalf("RecordWebhookEvent first: isNew=%v err=%v", isNew, err)
	}
	isReplay, err := st.RecordWebhookEvent(ctx, domain.ForgeWebhookEvent{
		ForgeKind:  domain.ForgeKindGitHub,
		DeliveryID: "deliv-999",
		EventType:  "pull_request",
		Repository: "org/repo",
	})
	if err != nil || isReplay {
		t.Fatalf("RecordWebhookEvent replay: isReplay=%v err=%v", isReplay, err)
	}

	afterWH, err := st.RecordWebhookReceipt(ctx, domain.ForgeKindGitHub, "org/repo", "deliv-999")
	if err != nil {
		t.Fatalf("RecordWebhookReceipt: %v", err)
	}
	if afterWH.CursorUpdatedAt != cursor1 || afterWH.LastPRNumber != 42 {
		t.Fatalf("webhook receipt mutated poll cursor! got cursor=%q pr=%d", afterWH.CursorUpdatedAt, afterWH.LastPRNumber)
	}
	if afterWH.LastDeliveryID != "deliv-999" || afterWH.LastWebhookAt == nil {
		t.Fatalf("expected webhook receipt metadata updated, got %+v", afterWH)
	}

	// Older poll cursor must not regress state.
	olderCursor := "2026-03-01T00:00:00Z"
	prOld := 999
	noRegress, err := st.UpdateForgeSyncState(ctx, ForgeSyncUpdate{
		ForgeKind:       domain.ForgeKindGitHub,
		Repository:      "org/repo",
		CursorUpdatedAt: &olderCursor,
		LastPRNumber:    &prOld,
	})
	if err != nil {
		t.Fatalf("UpdateForgeSyncState older: %v", err)
	}
	if noRegress.CursorUpdatedAt != cursor1 || noRegress.LastPRNumber != 42 {
		t.Fatalf("poll cursor regressed: %+v", noRegress)
	}

	// 3. Workstreams & Goals & Backlog reconciliation.
	ws, err := st.UpsertWorkstream(ctx, domain.Workstream{
		ID:      "ws-1",
		Project: "alpha",
		PlanKey: "change-a/story-1",
		Status:  domain.WorkstreamStatusRunning,
	})
	if err != nil || ws.CompletedAt != nil {
		t.Fatalf("UpsertWorkstream running: ws=%+v err=%v", ws, err)
	}
	wsDone, err := st.UpsertWorkstream(ctx, domain.Workstream{
		ID:     "ws-1",
		Status: domain.WorkstreamStatusCompleted,
	})
	if err != nil || wsDone.CompletedAt == nil || wsDone.Project != "alpha" {
		t.Fatalf("UpsertWorkstream completed: ws=%+v err=%v", wsDone, err)
	}

	goal, err := st.AddGoal(ctx, domain.Goal{Title: "Ship Go control plane", Priority: 10, Project: "alpha", Tags: []string{"core"}})
	if err != nil {
		t.Fatalf("AddGoal: %v", err)
	}
	paused, err := st.SetGoalStatus(ctx, goal.ID, domain.GoalStatusPaused, "waiting on review")
	if err != nil || paused.Status != domain.GoalStatusPaused {
		t.Fatalf("SetGoalStatus: %+v err=%v", paused, err)
	}
	repri, err := st.ReprioritizeGoal(ctx, goal.ID, 5, "urgent")
	if err != nil || repri.Priority != 5 {
		t.Fatalf("ReprioritizeGoal: %+v err=%v", repri, err)
	}

	// Runtime item must remain untouched across backlog reconciliation.
	_, _, err = st.CreateAttentionItem(ctx, domain.AttentionItem{
		ID:       "rt-gate-1",
		Kind:     domain.AttentionKindHITLGate,
		Category: domain.AttentionCategoryRuntime,
		Title:    "Runtime gate",
		Project:  "alpha",
	})
	if err != nil {
		t.Fatalf("CreateAttentionItem runtime: %v", err)
	}
	rec1, err := st.ReconcileBacklogItems(ctx, "alpha", []domain.AttentionItem{
		{ID: "bk-1", Kind: domain.AttentionKindOperatorTask, Title: "Task 1", DecisionMode: domain.DecisionModeInformational},
		{ID: "bk-2", Kind: domain.AttentionKindOperatorTask, Title: "Task 2", DecisionMode: domain.DecisionModeInformational},
	})
	if err != nil || rec1.Upserted != 2 || rec1.Resolved != 0 {
		t.Fatalf("ReconcileBacklogItems #1: %+v err=%v", rec1, err)
	}
	rec2, err := st.ReconcileBacklogItems(ctx, "alpha", []domain.AttentionItem{
		{ID: "bk-1", Kind: domain.AttentionKindOperatorTask, Title: "Task 1 updated", DecisionMode: domain.DecisionModeInformational},
	})
	if err != nil || rec2.Upserted != 1 || rec2.Resolved != 1 {
		t.Fatalf("ReconcileBacklogItems #2: %+v err=%v", rec2, err)
	}
	pending, err := st.ListAttentionItems(ctx, AttentionFilter{Project: "alpha"})
	if err != nil || len(pending) != 2 {
		t.Fatalf("expected 2 pending items (1 runtime + 1 backlog), got %d (%+v)", len(pending), pending)
	}
}

func TestInteractiveSessionsGrantsEventsAndProviders(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	st := openTestStore(t, &now)

	sess, err := st.CreateSession(ctx, domain.Session{
		ID:                 "isess-1",
		OwnerPrincipal:     "user:alice",
		OwnerKey:           "proxy|u1",
		OwnerGroups:        []string{"engineering", "approvers"},
		Profile:            "default-dev",
		WorkClass:          "interactive",
		Status:             domain.SessionStatusRunning,
		WorkspaceURI:       "files://org/workspace",
		IdleTimeoutSeconds: 300,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if sess.Backend != "gvisor" || sess.ACPSessionID != "isess-1" {
		t.Fatalf("unexpected defaults on session: %+v", sess)
	}

	// Idle check: not idle yet, then idle after 301s.
	idleNow, err := st.ListIdleSessions(ctx, now.Add(100*time.Second))
	if err != nil || len(idleNow) != 0 {
		t.Fatalf("expected 0 idle sessions at +100s, got %d", len(idleNow))
	}
	idleLater, err := st.ListIdleSessions(ctx, now.Add(301*time.Second))
	if err != nil || len(idleLater) != 1 || idleLater[0].ID != "isess-1" {
		t.Fatalf("expected 1 idle session at +301s, got %+v", idleLater)
	}

	// Grants and events.
	grant, err := st.RecordSessionGrant(ctx, domain.SessionGrant{
		SessionID: sess.ID,
		GrantKind: domain.SessionGrantPath,
		Target:    "/workspace/docs",
		GrantedBy: "user:alice",
		ExpiresAt: now.Add(10 * time.Minute),
	})
	if err != nil || !grant.IsActive(now) {
		t.Fatalf("RecordSessionGrant: %+v err=%v", grant, err)
	}
	activeGrants, err := st.ListSessionGrants(ctx, sess.ID, true, now.Add(time.Minute))
	if err != nil || len(activeGrants) != 1 {
		t.Fatalf("expected 1 active grant, got %d", len(activeGrants))
	}
	expiredGrants, err := st.ListSessionGrants(ctx, sess.ID, true, now.Add(20*time.Minute))
	if err != nil || len(expiredGrants) != 0 {
		t.Fatalf("expected 0 active grants after expiry, got %d", len(expiredGrants))
	}

	ev1, err := st.AppendSessionEvent(ctx, sess.ID, "started", map[string]any{"worker": "w1"})
	if err != nil || ev1.Seq <= 0 {
		t.Fatalf("AppendSessionEvent #1: %+v err=%v", ev1, err)
	}
	ev2, err := st.AppendSessionEvent(ctx, sess.ID, "checkpointed", map[string]any{"ref": "chk-1"})
	if err != nil || ev2.Seq <= ev1.Seq {
		t.Fatalf("AppendSessionEvent #2: %+v err=%v", ev2, err)
	}
	afterEv1, err := st.ListSessionEvents(ctx, sess.ID, ev1.Seq, 100)
	if err != nil || len(afterEv1) != 1 || afterEv1[0].EventType != "checkpointed" {
		t.Fatalf("ListSessionEvents afterSeq=%d: %+v err=%v", ev1.Seq, afterEv1, err)
	}

	// Update session to hibernated.
	hib := domain.SessionStatusHibernated
	chk := "s3://checkpoints/isess-1"
	updated, err := st.UpdateSession(ctx, sess.ID, SessionPatch{
		Status:        &hib,
		CheckpointRef: &chk,
	})
	if err != nil || updated.Status != domain.SessionStatusHibernated || updated.HibernatedAt == nil {
		t.Fatalf("UpdateSession hibernate: %+v err=%v", updated, err)
	}

	// Delete session cascades grants & events.
	deleted, err := st.DeleteSession(ctx, sess.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteSession: deleted=%v err=%v", deleted, err)
	}
	if _, err := st.GetSession(ctx, sess.ID); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("expected ErrCodeNotFound after DeleteSession, got %v", err)
	}

	// Per-user provider connections.
	pc, err := st.UpsertProviderConnection(ctx, domain.UserProviderConnection{
		Principal:       "user:alice",
		Provider:        "anthropic",
		Account:         "alice-acct",
		OptInAutonomous: true,
		Scopes:          []string{"messages:write"},
	})
	if err != nil || pc.Status != domain.ProviderConnectionConnected || !pc.OptInAutonomous {
		t.Fatalf("UpsertProviderConnection: %+v err=%v", pc, err)
	}
	revoked, err := st.RevokeProviderConnection(ctx, "user:alice", "anthropic")
	if err != nil || revoked.Status != domain.ProviderConnectionRevoked || revoked.OptInAutonomous {
		t.Fatalf("RevokeProviderConnection: %+v err=%v", revoked, err)
	}
	connectedOnly, err := st.ListProviderConnections(ctx, "user:alice", false)
	if err != nil || len(connectedOnly) != 0 {
		t.Fatalf("expected 0 connected providers after revoke, got %d", len(connectedOnly))
	}
	allConns, err := st.ListProviderConnections(ctx, "user:alice", true)
	if err != nil || len(allConns) != 1 {
		t.Fatalf("expected 1 total provider connection, got %d", len(allConns))
	}
}

func TestRetryPostgresStartup(t *testing.T) {
	t.Parallel()

	if isRetryableStartupDBError(nil) {
		t.Fatal("nil error must not be retryable")
	}
	if isRetryableStartupDBError(context.Canceled) {
		t.Fatal("context.Canceled must not be retryable")
	}
	if isRetryableStartupDBError(errors.New("syntax error at or near SELECT")) {
		t.Fatal("SQL syntax error must not be retryable")
	}
	for _, msg := range []string{
		`FATAL: database "workbench" does not exist (SQLSTATE 3D000)`,
		`FATAL: password authentication failed for user "workbench" (SQLSTATE 28P01)`,
		`dial tcp 10.96.0.10:5432: connect: connection refused`,
	} {
		if !isRetryableStartupDBError(errors.New(msg)) {
			t.Fatalf("expected %q to be retryable", msg)
		}
	}

	// Transient CNPG bootstrap errors succeed once the database appears.
	attempts := 0
	err := retryPostgresStartup(context.Background(), 200*time.Millisecond, 5*time.Millisecond, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New(`FATAL: database "workbench" does not exist (SQLSTATE 3D000)`)
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("expected success on attempt 3, got attempts=%d err=%v", attempts, err)
	}

	// Non-retryable error returns immediately on attempt 1.
	nonRetryCalls := 0
	err = retryPostgresStartup(context.Background(), 200*time.Millisecond, 5*time.Millisecond, func(context.Context) error {
		nonRetryCalls++
		return errors.New("unsupported SSL mode")
	})
	if err == nil || nonRetryCalls != 1 {
		t.Fatalf("expected immediate failure on non-retryable error, calls=%d err=%v", nonRetryCalls, err)
	}

	// Context cancellation aborts wait promptly.
	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	err = retryPostgresStartup(cancelCtx, time.Second, 50*time.Millisecond, func(context.Context) error {
		return errors.New("connection refused")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Exhausting timeout returns the last startup error.
	timeoutCalls := 0
	err = retryPostgresStartup(context.Background(), 25*time.Millisecond, 10*time.Millisecond, func(context.Context) error {
		timeoutCalls++
		return errors.New(`FATAL: role "workbench" does not exist`)
	})
	if err == nil || timeoutCalls < 2 {
		t.Fatalf("expected timeout error after retries, calls=%d err=%v", timeoutCalls, err)
	}
}
