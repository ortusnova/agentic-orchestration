package store

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/openspec"
)

func copyRealOpenSpecSchemas(t *testing.T, storeRoot string) {
	t.Helper()
	srcDir := filepath.Join("..", "..", "..", "..", "pkg", "openspec", "testdata", "schemas", "planning")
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

func TestPlanSyncerImportPreserveAndStaleReapproval(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	st := openTestStore(t, &now)
	specRoot := buildRealOpenSpecFixture(t)

	// Create a native story alongside OpenSpec stories to verify isolation.
	nativeStory, err := st.CreateStory(ctx, domain.Story{
		ID:      "native-ops-1",
		Project: "factory",
		Title:   "Native operational story",
		Source:  domain.StorySourceNative,
	})
	if err != nil {
		t.Fatalf("CreateStory native: %v", err)
	}

	syncer, err := NewPlanSyncer(PlanSyncConfig{
		Store:        st,
		Project:      "factory",
		StoreRoot:    specRoot,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	// 1. Initial sync imports 2 epics, 3 stories, and 3 dependency edges
	//    (1 epic_blocks + 2 story blocks).
	sum1, err := syncer.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce #1: %v (validation=%+v)", err, sum1.ValidationErrors)
	}
	if sum1.EpicsUpserted != 2 || sum1.StoriesUpserted != 3 || sum1.DependenciesSynced != 3 {
		t.Fatalf("unexpected SyncOnce #1 summary: %+v", sum1)
	}

	epics, err := st.ListEpics(ctx, EpicFilter{Project: "factory"})
	if err != nil || len(epics) != 2 {
		t.Fatalf("ListEpics: len=%d err=%v", len(epics), err)
	}
	sSchema, err := st.GetStoryByPlanKey(ctx, "factory", "core-ledger/schema-and-store")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey schema-and-store: %v", err)
	}
	sAPI, err := st.GetStoryByPlanKey(ctx, "factory", "core-ledger/rbac-api")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey rbac-api: %v", err)
	}
	sUI, err := st.GetStoryByPlanKey(ctx, "factory", "ui-console/approve-buttons")
	if err != nil {
		t.Fatalf("GetStoryByPlanKey approve-buttons: %v", err)
	}
	if sSchema.Status != domain.StoryStatusDraft || sSchema.StoryDigest == "" {
		t.Fatalf("unexpected initial story state: %+v", sSchema)
	}

	// Verify cross-change story dependency edge was synced.
	uiDeps, err := st.ListStoryDependencies(ctx, sUI.ID)
	if err != nil || len(uiDeps) != 1 || uiDeps[0].BlockerID != sAPI.ID || uiDeps[0].Kind != domain.DependencyBlocks {
		t.Fatalf("unexpected ui story deps: %+v err=%v", uiDeps, err)
	}

	// 2. Record RBAC decisions: approve schema-and-store, reject rbac-api, cancel approve-buttons.
	if _, _, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:  sSchema.ID,
		Decision: domain.DecisionApprove,
		Reason:   "approved v1",
	}); err != nil {
		t.Fatalf("approve schema-and-store: %v", err)
	}
	if _, _, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:  sAPI.ID,
		Decision: domain.DecisionReject,
		Reason:   "needs auth details",
	}); err != nil {
		t.Fatalf("reject rbac-api: %v", err)
	}
	if _, _, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:  sUI.ID,
		Decision: domain.DecisionCancel,
		Reason:   "deferred",
	}); err != nil {
		t.Fatalf("cancel approve-buttons: %v", err)
	}

	// 3. Re-sync with UNCHANGED spec digests -> all Postgres RBAC statuses & audit rows preserved!
	sum2, err := syncer.SyncOnce(ctx)
	if err != nil {
		t.Fatalf("SyncOnce #2: %v", err)
	}
	if sum2.StoriesPreserved != 3 || sum2.StoriesStaled != 0 {
		t.Fatalf("expected 3 preserved and 0 staled on unchanged re-sync, got %+v", sum2)
	}
	sSchema2, _ := st.GetStory(ctx, sSchema.ID)
	sAPI2, _ := st.GetStory(ctx, sAPI.ID)
	sUI2, _ := st.GetStory(ctx, sUI.ID)
	if sSchema2.Status != domain.StoryStatusApproved || sSchema2.NeedsReapproval {
		t.Fatalf("expected schema-and-store to stay approved, got %+v", sSchema2)
	}
	if sAPI2.Status != domain.StoryStatusRejected || sUI2.Status != domain.StoryStatusCanceled {
		t.Fatalf("expected rejected/canceled statuses preserved, got api=%q ui=%q", sAPI2.Status, sUI2.Status)
	}

	// 4. Modify acceptance_criteria of schema-and-store -> digest changes ->
	//    must flag needs_reapproval=true and reset approved story back to draft!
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
	if err != nil {
		t.Fatalf("SyncOnce #3 (modified spec): %v", err)
	}
	if sum3.StoriesStaled != 1 || sum3.StoriesPreserved != 2 {
		t.Fatalf("expected 1 staled and 2 preserved, got %+v", sum3)
	}

	sSchema3, _ := st.GetStory(ctx, sSchema.ID)
	if sSchema3.Status != domain.StoryStatusDraft || !sSchema3.NeedsReapproval {
		t.Fatalf("expected modified approved story to reset to draft with needs_reapproval=true, got status=%q needs_reapproval=%v", sSchema3.Status, sSchema3.NeedsReapproval)
	}
	if sSchema3.StoryDigest == sSchema3.ApprovedDigest {
		t.Fatalf("expected StoryDigest (%q) != ApprovedDigest (%q)", sSchema3.StoryDigest, sSchema3.ApprovedDigest)
	}

	// Audit history must remain intact (still has v1 approval).
	audits, err := st.ListApprovalAudit(ctx, ApprovalAuditFilter{StoryID: sSchema.ID})
	if err != nil || len(audits) != 1 {
		t.Fatalf("expected 1 preserved audit record, got %d (err=%v)", len(audits), err)
	}

	// Re-approving updates approved_digest and clears needs_reapproval.
	reapproved, _, err := st.RecordApproval(ctx, testApprover(), domain.DecisionRequest{
		StoryID:  sSchema.ID,
		Decision: domain.DecisionApprove,
		Reason:   "re-approved v2",
	})
	if err != nil {
		t.Fatalf("re-approve v2: %v", err)
	}
	if reapproved.Status != domain.StoryStatusApproved || reapproved.NeedsReapproval || reapproved.ApprovedDigest != reapproved.StoryDigest {
		t.Fatalf("unexpected re-approved story: %+v", reapproved)
	}

	// Native story must remain completely untouched.
	stillNative, err := st.GetStory(ctx, nativeStory.ID)
	if err != nil || stillNative.Title != "Native operational story" {
		t.Fatalf("native story unexpectedly altered: %+v err=%v", stillNative, err)
	}

	// 5. Validation failure must fail closed and leave DB untouched.
	writeSpecFile(t, specRoot, "openspec/plan.yaml", "schema_version: 1\nchanges: [not-a-valid-object]\n")
	sumBad, err := syncer.SyncOnce(ctx)
	if err == nil || len(sumBad.ValidationErrors) == 0 {
		t.Fatalf("expected validation error on broken plan.yaml, got err=%v summary=%+v", err, sumBad)
	}
	afterBad, err := st.GetStory(ctx, sSchema.ID)
	if err != nil || afterBad.Status != domain.StoryStatusApproved {
		t.Fatalf("failed sync corrupted existing story: %+v err=%v", afterBad, err)
	}
}

func TestPlanSyncerRunPollsAndStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	st := openTestStore(t, nil)
	specRoot := buildRealOpenSpecFixture(t)

	syncer, err := NewPlanSyncer(PlanSyncConfig{
		Store:        st,
		Project:      "poll-proj",
		StoreRoot:    specRoot,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- syncer.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stories, err := st.ListStories(context.Background(), StoryFilter{Project: "poll-proj"})
		if err == nil && len(stories) == 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()

	select {
	case runErr := <-done:
		if runErr != context.Canceled {
			t.Fatalf("Run returned %v, want context.Canceled", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PlanSyncer.Run did not stop on context cancel")
	}

	stories, err := st.ListStories(context.Background(), StoryFilter{Project: "poll-proj"})
	if err != nil || len(stories) != 3 {
		t.Fatalf("expected 3 synced stories from Run, got %d (err=%v)", len(stories), err)
	}
}

func TestPlanSyncerRunPassSkipsUninitializedStoreWithoutWarning(t *testing.T) {
	st := openTestStore(t, nil)
	emptyRoot := t.TempDir()

	var logBuf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	syncer, err := NewPlanSyncer(PlanSyncConfig{
		Store:     st,
		Project:   "empty-proj",
		StoreRoot: emptyRoot,
		Logger:    log,
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	syncer.runPass(context.Background())
	if strings.Contains(logBuf.String(), "openspec plan sync failed") {
		t.Fatalf("expected empty uninitialized store to skip without warning, got logs: %s", logBuf.String())
	}

	// Once openspec/ exists but is invalid, runPass MUST log the warning so SRE alerts fire.
	if err := os.MkdirAll(filepath.Join(emptyRoot, "openspec"), 0o755); err != nil {
		t.Fatal(err)
	}
	syncer.runPass(context.Background())
	if !strings.Contains(logBuf.String(), "openspec plan sync failed") {
		t.Fatalf("expected invalid initialized openspec dir to log warning, got logs: %s", logBuf.String())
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

func TestPlanSyncerGitAutoHydratesEmptyDirAndPullsUpdates(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	// Build a real local bare Git remote populated with a valid OpenSpec store.
	srcDir := buildRealOpenSpecFixture(t)
	runGitTestCmd(t, srcDir, "init", "--initial-branch=main")
	runGitTestCmd(t, srcDir, "add", ".")
	runGitTestCmd(t, srcDir, "commit", "-m", "initial specs")

	bareDir := t.TempDir()
	runGitTestCmd(t, bareDir, "init", "--bare", "--initial-branch=main")
	runGitTestCmd(t, srcDir, "remote", "add", "origin", bareDir)
	runGitTestCmd(t, srcDir, "push", "origin", "main")

	// Start with a completely empty target directory (mirroring Talos emptyDir).
	emptyTarget := t.TempDir()
	st := openTestStore(t, nil)
	var syncedCalls int
	syncer, err := NewPlanSyncer(PlanSyncConfig{
		Store:      st,
		Project:    "git-proj",
		StoreRoot:  emptyTarget,
		RepoURL:    bareDir,
		RepoBranch: "main",
		OnSynced: func(SyncSummary) {
			syncedCalls++
		},
	})
	if err != nil {
		t.Fatalf("NewPlanSyncer: %v", err)
	}

	syncer.runPass(context.Background())

	epics, err := st.ListEpics(context.Background(), EpicFilter{Project: "git-proj"})
	if err != nil || len(epics) != 2 {
		t.Fatalf("expected 2 epics hydrated from git remote, got %d (err=%v)", len(epics), err)
	}
	stories, err := st.ListStories(context.Background(), StoryFilter{Project: "git-proj"})
	if err != nil || len(stories) != 3 {
		t.Fatalf("expected 3 stories hydrated from git remote, got %d (err=%v)", len(stories), err)
	}
	if syncedCalls != 1 {
		t.Fatalf("expected OnSynced called once, got %d", syncedCalls)
	}

	// Push an update to the remote and ensure the second pass pulls it cleanly.
	writeSpecFile(t, srcDir, "openspec/plan.yaml", `schema_version: 1
changes:
  - name: core-ledger
    depends_on: []
  - name: ui-console
    depends_on: [core-ledger]
  - name: extra-epic
    depends_on: []
`)
	writeSpecFile(t, srcDir, "openspec/changes/extra-epic/proposal.md", "# Change: Extra Epic\n\n## Why\nTest pull.\n")
	runGitTestCmd(t, srcDir, "add", ".")
	runGitTestCmd(t, srcDir, "commit", "-m", "add extra-epic")
	runGitTestCmd(t, srcDir, "push", "origin", "main")

	syncer.runPass(context.Background())

	epics, err = st.ListEpics(context.Background(), EpicFilter{Project: "git-proj"})
	if err != nil || len(epics) != 3 {
		t.Fatalf("expected 3 epics after git pull, got %d (err=%v)", len(epics), err)
	}
	if syncedCalls != 2 {
		t.Fatalf("expected OnSynced called twice, got %d", syncedCalls)
	}
}

func TestPlanSyncerRejectsInvalidRepoURL(t *testing.T) {
	st := openTestStore(t, nil)
	for _, bad := range []string{
		"--upload-pack=evil",
		"https://user:pass@github.com/org/repo.git",
		"ssh://git@github.com/org/repo.git",
		"relative/path/repo",
	} {
		_, err := NewPlanSyncer(PlanSyncConfig{
			Store:     st,
			StoreRoot: t.TempDir(),
			RepoURL:   bad,
		})
		if err == nil {
			t.Fatalf("expected NewPlanSyncer to reject repo_url %q", bad)
		}
	}
}
