package tenant

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

func copyRealOpenSpecSchemas(t *testing.T, storeRoot string) {
	t.Helper()
	srcDir := filepath.Join("..", "..", "..", "..", "..", "pkg", "openspec", "testdata", "schemas", "planning")
	dstDir := filepath.Join(storeRoot, filepath.FromSlash(openspec.SchemaDir))
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan.schema.json", "breakdown.schema.json", "plan-graph.schema.json"} {
		raw, err := os.ReadFile(filepath.Join(srcDir, name))
		if err != nil {
			t.Fatalf("read real schema %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dstDir, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func writeSpecFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func buildRealOpenSpecFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	copyRealOpenSpecSchemas(t, root)

	writeSpecFile(t, root, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: core-ledger
    depends_on: []
  - name: ui-console
    depends_on: [core-ledger]
`)

	writeSpecFile(t, root, "openspec/changes/core-ledger/proposal.md", `# Change: Core Ledger

## Why

Provide durable RBAC approval custody in Postgres.
`)
	writeSpecFile(t, root, "openspec/changes/core-ledger/specs/ledger/spec.md", `# ledger Delta

## ADDED Requirements

### Requirement: Append-Only Approval Audit
Approvals MUST be recorded in an append-only Postgres table.

#### Scenario: Approver approves a story
- **GIVEN** an authenticated approver
- **WHEN** the approver approves a draft story
- **THEN** an immutable approval_audit row is recorded
`)
	writeSpecFile(t, root, "openspec/changes/core-ledger/breakdown.yaml", `schema_version: 1
repository: agentic-orchestration
deliverables:
  - id: schema-and-store
    title: Implement schema and store
    kind: story
    depends_on: []
    covers:
      - "ledger#Append-Only Approval Audit"
    acceptance_criteria:
      - "Migrations apply idempotently."
  - id: rbac-api
    title: Wire RBAC approval endpoint
    kind: story
    depends_on: [schema-and-store]
    covers:
      - "ledger#Append-Only Approval Audit"
    acceptance_criteria:
      - "Non-approvers receive 403."
`)

	writeSpecFile(t, root, "openspec/changes/ui-console/proposal.md", `# Change: UI Console

## Why

Surface story approvals in the embedded UI.
`)
	writeSpecFile(t, root, "openspec/changes/ui-console/specs/console/spec.md", `# console Delta

## ADDED Requirements

### Requirement: Story Approval Controls
Operators with approver role MUST see approve/reject controls.
`)
	writeSpecFile(t, root, "openspec/changes/ui-console/breakdown.yaml", `schema_version: 1
repository: agentic-orchestration
deliverables:
  - id: approve-buttons
    title: Add approve buttons
    kind: story
    depends_on: [core-ledger/rbac-api]
    covers:
      - "console#Story Approval Controls"
    acceptance_criteria:
      - "Calls /api/v1/stories/{id}/approve."
`)

	return root
}

func TestPlanSyncerRequiresValidRunnerAndTenantID(t *testing.T) {
	runner := openTestRunner(t, nil)

	if _, err := NewPlanSyncer(nil, PlanSyncConfig{TenantID: "tenant-a", StoreRoot: t.TempDir()}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("expected validation error for nil runner, got %v", err)
	}
	if _, err := NewPlanSyncer(runner, PlanSyncConfig{TenantID: "", StoreRoot: t.TempDir()}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("expected fail-closed validation error for empty TenantID, got %v", err)
	}
	if _, err := NewPlanSyncer(runner, PlanSyncConfig{TenantID: "bad tenant!", StoreRoot: t.TempDir()}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("expected fail-closed validation error for invalid TenantID, got %v", err)
	}
	for _, bad := range []string{
		"--upload-pack=evil",
		"https://user:pass@github.com/org/repo.git",
		"ssh://git@github.com/org/repo.git",
		"relative/path/repo",
	} {
		if _, err := NewPlanSyncer(runner, PlanSyncConfig{
			TenantID:  "tenant-a",
			StoreRoot: t.TempDir(),
			RepoURL:   bad,
		}); err == nil {
			t.Fatalf("expected NewPlanSyncer to reject repo_url %q", bad)
		}
	}
}

func TestPlanSyncerImportPreserveStaleAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	specRoot := buildRealOpenSpecFixture(t)

	repoA := runner.repos("tenant-a")
	repoB := runner.repos("tenant-b")

	// Native story in tenant-a must stay untouched by OpenSpec sync.
	nativeStory, err := repoA.Work.CreateStory(ctx, domain.Story{
		ID: "native-ops-1", Project: "factory", Title: "Native operational story", Source: domain.StorySourceNative,
	})
	if err != nil {
		t.Fatalf("CreateStory native: %v", err)
	}

	syncer, err := NewPlanSyncer(runner, PlanSyncConfig{
		TenantID:     "tenant-a",
		Project:      "factory",
		StoreRoot:    specRoot,
		PollInterval: 50 * time.Millisecond,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	// 1. Initial sync into tenant-a.
	sum1, err := syncer.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce #1: %v (validation=%+v)", err, sum1.ValidationErrors)
	}
	if sum1.TenantID != "tenant-a" || sum1.EpicsUpserted != 2 || sum1.StoriesUpserted != 3 || sum1.DependenciesSynced != 3 {
		t.Fatalf("unexpected SyncOnce #1 summary: %+v", sum1)
	}

	// Tenant-b must remain completely isolated (0 epics/stories).
	epicsB, err := repoB.Work.ListEpics(ctx, EpicFilter{Project: "factory"})
	if err != nil || len(epicsB) != 0 {
		t.Fatalf("tenant-b leaked epics from tenant-a plan sync: %+v err=%v", epicsB, err)
	}
	storiesB, err := repoB.Work.ListStories(ctx, StoryFilter{Project: "factory"})
	if err != nil || len(storiesB) != 0 {
		t.Fatalf("tenant-b leaked stories from tenant-a plan sync: %+v err=%v", storiesB, err)
	}

	sSchema, err := repoA.Work.GetStoryByPlanKey(ctx, "factory", "core-ledger/schema-and-store")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey schema-and-store: %v", err)
	}
	sAPI, err := repoA.Work.GetStoryByPlanKey(ctx, "factory", "core-ledger/rbac-api")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey rbac-api: %v", err)
	}
	sUI, err := repoA.Work.GetStoryByPlanKey(ctx, "factory", "ui-console/approve-buttons")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey approve-buttons: %v", err)
	}

	uiDeps, err := repoA.Work.ListStoryDependencies(ctx, sUI.ID.String())
	if err != nil || len(uiDeps) != 1 || uiDeps[0].BlockerID != sAPI.ID || uiDeps[0].Kind != domain.DependencyBlocks {
		t.Fatalf("unexpected ui story deps: %+v err=%v", uiDeps, err)
	}

	// 2. Record RBAC decisions in tenant-a.
	approver := testApprover("tenant-a")
	if _, _, err := repoA.Approvals.RecordApproval(ctx, approver, domain.DecisionRequest{
		StoryID: sSchema.ID, Decision: domain.DecisionApprove, Reason: "approved v1",
	}); err != nil {
		t.Fatalf("approve schema-and-store: %v", err)
	}
	if _, _, err := repoA.Approvals.RecordApproval(ctx, approver, domain.DecisionRequest{
		StoryID: sAPI.ID, Decision: domain.DecisionReject, Reason: "needs auth details",
	}); err != nil {
		t.Fatalf("reject rbac-api: %v", err)
	}
	if _, _, err := repoA.Approvals.RecordApproval(ctx, approver, domain.DecisionRequest{
		StoryID: sUI.ID, Decision: domain.DecisionCancel, Reason: "deferred",
	}); err != nil {
		t.Fatalf("cancel approve-buttons: %v", err)
	}

	// 3. Re-sync unchanged -> statuses & audit preserved.
	sum2, err := syncer.SyncOnce(ctx)
	if err != nil || sum2.StoriesPreserved != 3 || sum2.StoriesStaled != 0 {
		t.Fatalf("SyncOnce #2: %+v err=%v", sum2, err)
	}

	// 4. Modify acceptance criteria -> digest changes -> stale & reset to draft.
	writeSpecFile(t, specRoot, "openspec/changes/core-ledger/breakdown.yaml", `schema_version: 1
repository: agentic-orchestration
deliverables:
  - id: schema-and-store
    title: Implement schema and store
    kind: story
    depends_on: []
    covers:
      - "ledger#Append-Only Approval Audit"
    acceptance_criteria:
      - "Migrations apply idempotently."
      - "New acceptance criterion requiring re-approval."
  - id: rbac-api
    title: Wire RBAC approval endpoint
    kind: story
    depends_on: [schema-and-store]
    covers:
      - "ledger#Append-Only Approval Audit"
    acceptance_criteria:
      - "Non-approvers receive 403."
`)
	sum3, err := syncer.SyncOnce(ctx)
	if err != nil || sum3.StoriesStaled != 1 || sum3.StoriesPreserved != 2 {
		t.Fatalf("SyncOnce #3: %+v err=%v", sum3, err)
	}
	sSchema3, _ := repoA.Work.GetStory(ctx, sSchema.ID.String())
	if sSchema3.Status != domain.StoryStatusDraft || !sSchema3.NeedsReapproval {
		t.Fatalf("expected modified approved story to reset to draft with needs_reapproval=true, got %+v", sSchema3)
	}
	stillNative, err := repoA.Work.GetStory(ctx, nativeStory.ID.String())
	if err != nil || stillNative.Title != "Native operational story" {
		t.Fatalf("native story altered: %+v err=%v", stillNative, err)
	}

	// 5. Validation failure fails closed without corrupting DB.
	writeSpecFile(t, specRoot, "openspec/plan.yaml", "schema_version: 1\nchanges: [not-a-valid-object]\n")
	sumBad, err := syncer.SyncOnce(ctx)
	if err == nil || len(sumBad.ValidationErrors) == 0 {
		t.Fatalf("expected validation error, got err=%v summary=%+v", err, sumBad)
	}
}

func installWriteCounter(t *testing.T, r *testRunner) func() int {
	t.Helper()
	stmts := []string{
		`CREATE TABLE _test_write_counter (n INTEGER NOT NULL)`,
		`INSERT INTO _test_write_counter (n) VALUES (0)`,
		`CREATE TRIGGER _tr_epics_ins AFTER INSERT ON epics BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_epics_upd AFTER UPDATE ON epics BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_epics_del AFTER DELETE ON epics BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_stories_ins AFTER INSERT ON stories BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_stories_upd AFTER UPDATE ON stories BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_stories_del AFTER DELETE ON stories BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_deps_ins AFTER INSERT ON story_dependencies BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_deps_upd AFTER UPDATE ON story_dependencies BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
		`CREATE TRIGGER _tr_deps_del AFTER DELETE ON story_dependencies BEGIN UPDATE _test_write_counter SET n = n + 1; END`,
	}
	for _, sqlStmt := range stmts {
		if _, err := r.db.Exec(sqlStmt); err != nil {
			t.Fatalf("install write counter (%s): %v", sqlStmt, err)
		}
	}
	return func() int {
		t.Helper()
		var n int
		if err := r.db.QueryRow(`SELECT n FROM _test_write_counter`).Scan(&n); err != nil {
			t.Fatalf("read write counter: %v", err)
		}
		return n
	}
}

func TestPlanSyncerRunPassSkipsDBWritesWhenUnchangedAndResyncsOnChange(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	writeCount := installWriteCounter(t, runner)
	specRoot := buildRealOpenSpecFixture(t)

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	var onSyncedCalls int
	syncer, err := NewPlanSyncer(runner, PlanSyncConfig{
		TenantID:  "tenant-a",
		Project:   "idle-proj",
		StoreRoot: specRoot,
		Logger:    log,
		Now:       func() time.Time { return now },
		OnSynced: func(PlanSyncSummary) {
			onSyncedCalls++
		},
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	syncer.RunPass(ctx)
	writesAfterFirst := writeCount()
	if writesAfterFirst == 0 || onSyncedCalls != 1 {
		t.Fatalf("initial runPass: writes=%d onSynced=%d", writesAfterFirst, onSyncedCalls)
	}

	// Idle ticks execute 0 DB writes.
	logBuf.Reset()
	for i := range 3 {
		now = now.Add(30 * time.Second)
		syncer.RunPass(ctx)
		if got := writeCount(); got != writesAfterFirst {
			t.Fatalf("unchanged runPass #%d executed %d DB writes, want 0", i+2, got-writesAfterFirst)
		}
	}
	if onSyncedCalls != 1 || logBuf.Len() != 0 {
		t.Fatalf("unchanged runPass: onSynced=%d logs=%q", onSyncedCalls, logBuf.String())
	}

	// Second replica against the same tenant DB skips writes while hydrating once.
	var replicaSynced int
	replica, err := NewPlanSyncer(runner, PlanSyncConfig{
		TenantID:  "tenant-a",
		Project:   "idle-proj",
		StoreRoot: specRoot,
		OnSynced: func(s PlanSyncSummary) {
			if !s.SkippedUnchanged {
				t.Errorf("expected replica initial sync SkippedUnchanged=true")
			}
			replicaSynced++
		},
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer replica: %v", err)
	}
	replica.RunPass(ctx)
	replica.RunPass(ctx)
	if got := writeCount(); got != writesAfterFirst || replicaSynced != 1 {
		t.Fatalf("replica: writes=%d (want %d) synced=%d (want 1)", got, writesAfterFirst, replicaSynced)
	}

	// Spec change triggers fresh DB sync.
	writeSpecFile(t, specRoot, "openspec/changes/core-ledger/proposal.md", "# Change: Core Ledger\n\n## Why\n\nUpdated description.\n")
	syncer.RunPass(ctx)
	if got := writeCount(); got <= writesAfterFirst || onSyncedCalls != 2 {
		t.Fatalf("post-change sync: writes=%d (prev=%d) onSynced=%d", got, writesAfterFirst, onSyncedCalls)
	}
}

func runGitTestCmd(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
}

func TestPlanSyncerRunLoopAndGitAutoHydration(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	srcDir := buildRealOpenSpecFixture(t)
	runGitTestCmd(t, srcDir, "init", "--initial-branch=main")
	runGitTestCmd(t, srcDir, "add", ".")
	runGitTestCmd(t, srcDir, "commit", "-m", "initial specs")

	bareDir := t.TempDir()
	runGitTestCmd(t, bareDir, "init", "--bare", "--initial-branch=main")
	runGitTestCmd(t, srcDir, "remote", "add", "origin", bareDir)
	runGitTestCmd(t, srcDir, "push", "origin", "main")

	emptyTarget := t.TempDir()
	runner := openTestRunner(t, nil)
	syncer, err := NewPlanSyncer(runner, PlanSyncConfig{
		TenantID:     "tenant-a",
		Project:      "git-proj",
		StoreRoot:    emptyTarget,
		RepoURL:      bareDir,
		RepoBranch:   "main",
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- syncer.RunLoop(ctx)
	}()

	repoA := runner.repos("tenant-a")
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stories, err := repoA.Work.ListStories(context.Background(), StoryFilter{Project: "git-proj"})
		if err == nil && len(stories) == 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()

	select {
	case runErr := <-done:
		if runErr != context.Canceled {
			t.Fatalf("RunLoop returned %v, want context.Canceled", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PlanSyncer.RunLoop did not stop on context cancel")
	}

	stories, err := repoA.Work.ListStories(context.Background(), StoryFilter{Project: "git-proj"})
	if err != nil || len(stories) != 3 {
		t.Fatalf("expected 3 synced stories from RunLoop, got %d (err=%v)", len(stories), err)
	}
}
