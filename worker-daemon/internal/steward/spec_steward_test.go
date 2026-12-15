package steward

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordingPRCreator struct {
	mu      sync.Mutex
	created []recordedPR
}

type recordedPR struct {
	repo  string
	base  string
	head  string
	title string
	body  string
}

func (r *recordingPRCreator) CreatePR(_ context.Context, repo, base, head, title, body string) (PRResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.created = append(r.created, recordedPR{
		repo:  repo,
		base:  base,
		head:  head,
		title: title,
		body:  body,
	})
	num := 100 + len(r.created)
	return PRResult{
		Number: num,
		URL:    fmt.Sprintf("https://github.com/%s/pull/%d", repo, num),
		Branch: head,
	}, nil
}

func initTestPlanningRepo(t *testing.T, files map[string]string, commitTimes map[string]time.Time) string {
	t.Helper()
	dir := t.TempDir()
	runGit(t, dir, time.Time{}, "init", "-b", "main")
	runGit(t, dir, time.Time{}, "config", "user.name", "Test Operator")
	runGit(t, dir, time.Time{}, "config", "user.email", "operator@example.com")

	// Write files with specific timestamps first so git log reflects age.
	for rel, content := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		ts := commitTimes[rel]
		if !ts.IsZero() {
			runGit(t, dir, ts, "add", "--", rel)
			runGit(t, dir, ts, "commit", "-m", "seed "+rel)
		}
	}

	// Commit remaining files at default baseline time.
	runGit(t, dir, time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC), "add", "-A")
	out := runGitOutput(t, dir, "status", "--porcelain")
	if strings.TrimSpace(out) != "" {
		runGit(t, dir, time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC), "commit", "-m", "seed planning_store")
	}
	return dir
}

func runGit(t *testing.T, dir string, ts time.Time, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if !ts.IsZero() {
		iso := ts.UTC().Format(time.RFC3339)
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_DATE="+iso, "GIT_COMMITTER_DATE="+iso)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func runGitOutput(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return string(out)
}

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return sha256.Sum256(data)
}

func assertZeroProtectedDiff(t *testing.T, repoDir, branch string, decisionHash, keysHash [32]byte) {
	t.Helper()
	diffFiles := strings.TrimSpace(runGitOutput(t, repoDir, "diff", "--name-only", "main.."+branch))
	for f := range strings.SplitSeq(diffFiles, "\n") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if err := ValidateMutablePlanningPath(f); err != nil {
			t.Fatalf("hygiene branch %s mutated protected path %q: %v", branch, f, err)
		}
	}
	// Verify byte-for-byte identity of decision.json and keys.yaml on BOTH main
	// and the hygiene branch.
	for _, ref := range []string{"main", branch} {
		decContent := runGitOutput(t, repoDir, "show", ref+":openspec/decisions/story-1/decision.json")
		if sha256.Sum256([]byte(decContent)) != decisionHash {
			t.Fatalf("openspec/decisions/story-1/decision.json changed on %s", ref)
		}
		keysContent := runGitOutput(t, repoDir, "show", ref+":keys.yaml")
		if sha256.Sum256([]byte(keysContent)) != keysHash {
			t.Fatalf("keys.yaml changed on %s", ref)
		}
	}
	if sha256File(t, filepath.Join(repoDir, "openspec/decisions/story-1/decision.json")) != decisionHash {
		t.Fatal("working tree openspec/decisions/story-1/decision.json was mutated")
	}
	if sha256File(t, filepath.Join(repoDir, "keys.yaml")) != keysHash {
		t.Fatal("working tree keys.yaml was mutated")
	}
}

func TestValidateMutablePlanningPathGuardsProtectedFiles(t *testing.T) {
	forbidden := []string{
		"",
		"/etc/passwd",
		"../outside.md",
		"openspec/../../escape.md",
		".git/HEAD",
		"openspec/decisions/story-1/decision.json",
		"openspec/decisions/notes.md",
		"decisions/story-1/decision.json",
		"keys.yaml",
		"openspec/keys.yaml",
		"nested/dir/keys.yml",
		"openspec/allowed_signers",
		"some/dir/decision.json",
		".ael/system.k",
		"pkg/workclass/schema.go",
		"pkg/openspec/validate.go",
		"workclasses.json",
	}
	for _, p := range forbidden {
		if err := ValidateMutablePlanningPath(p); !errors.Is(err, ErrProtectedPathMutation) {
			t.Errorf("ValidateMutablePlanningPath(%q) = %v, want ErrProtectedPathMutation", p, err)
		}
	}

	allowed := []string{
		"openspec/changes/my-change/tasks.md",
		"openspec/changes/archive/2026-12-10-my-change/proposal.md",
		"openspec/triage/spec-steward-report.md",
	}
	for _, p := range allowed {
		if err := ValidateMutablePlanningPath(p); err != nil {
			t.Errorf("ValidateMutablePlanningPath(%q) unexpected error: %v", p, err)
		}
	}
}

func TestSpecStewardPRMergedTicksVerifiedTasksAndProtectsDecisions(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
goals:
  - id: goal-active
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Deliver active change
    linked_changes: [alpha-change]
`
	decisionJSON := `{"story_id":"story-1","state":"approved","signed_by":"operator"}` + "\n"
	keysYAML := "signers:\n  - name: operator\n    key: ssh-ed25519 AAAA\n"

	repoDir := initTestPlanningRepo(t, map[string]string{
		"goals.yaml": goalsYAML,
		"keys.yaml":  keysYAML,
		"openspec/decisions/story-1/decision.json":  decisionJSON,
		"openspec/changes/alpha-change/proposal.md": "# Alpha Change\n",
		"openspec/changes/alpha-change/tasks.md": strings.Join([]string{
			"# Tasks",
			"- [ ] 1.1 Implement planner parser (alpha-change--story-1)",
			"- [ ] 1.10 Ensure token boundary does not false-tick 1.10",
			"- [ ] 1.2 Unverified future task",
			"- [x] 0.1 Already checked task",
			"",
		}, "\n"),
	}, nil)

	decHash := sha256.Sum256([]byte(decisionJSON))
	keysHash := sha256.Sum256([]byte(keysYAML))

	prCreator := &recordingPRCreator{}
	store := &GitPlanningStore{
		Dir:       repoDir,
		PRCreator: prCreator,
	}
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv:         "prod",
			PlanningStoreName: "ortus-nova-specs",
			PlanningStoreRepo: "ortusnova/ortus-nova-specs",
			Clock:             func() time.Time { return now },
			Logger:            discardSlog(),
		},
		Store:        store,
		Writer:       store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	report, err := steward.Run(context.Background(), SpecStewardInput{
		Trigger: TriggerPRMerged,
		MergedPR: &MergedPR{
			Repository: "ortusnova/agentic-orchestration",
			Number:     251,
			MergeSHA:   "abc123def456",
			ChangeID:   "alpha-change",
			StoryID:    "alpha-change--story-1",
			TaskRefs:   []string{"1.1"},
			Verified:   true,
		},
	})
	if err != nil {
		t.Fatalf("spec-steward pr.merged failed: %v", err)
	}
	if !report.PROpened || report.PR == nil {
		t.Fatalf("expected hygiene PR to be opened, got %+v", report)
	}
	if len(report.TickedTasks) != 1 || report.TickedTasks[0].LineNumber != 2 {
		t.Fatalf("expected exactly 1 ticked task on line 2 (1.1), got %+v", report.TickedTasks)
	}
	if len(report.ArchivedChanges) != 0 {
		t.Fatalf("partially completed change must not archive yet: %+v", report.ArchivedChanges)
	}

	// Inspect the committed tasks.md on the hygiene branch.
	updatedTasks := runGitOutput(t, repoDir, "show", report.PR.Branch+":openspec/changes/alpha-change/tasks.md")
	if !strings.Contains(updatedTasks, "- [x] 1.1 Implement planner parser") {
		t.Fatalf("task 1.1 was not ticked:\n%s", updatedTasks)
	}
	if !strings.Contains(updatedTasks, "- [ ] 1.10 Ensure token boundary does not false-tick 1.10") {
		t.Fatalf("task 1.10 was falsely ticked by token 1.1:\n%s", updatedTasks)
	}
	if !strings.Contains(updatedTasks, "- [ ] 1.2 Unverified future task") {
		t.Fatalf("unverified task 1.2 was mutated:\n%s", updatedTasks)
	}

	// Prove zero mutation to openspec/decisions/ and keys.yaml.
	assertZeroProtectedDiff(t, repoDir, report.PR.Branch, decHash, keysHash)
}

func TestSpecStewardReleasePromotedArchivesDeliveredAndTriagesStaleSuperseded(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	staleTime := now.Add(-30 * 24 * time.Hour)
	recentTime := now.Add(-2 * 24 * time.Hour)

	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
goals:
  - id: g-active
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Keep active work running
    linked_changes: [still-active]
  - id: g-paused
    priority: 2
    status: paused
    default_work_class: maintenance
    outcome: Paused initiative
    linked_changes: [paused-spec]
  - id: g-done
    priority: 3
    status: done
    default_work_class: bugfix
    outcome: Finished change
    linked_changes: [delivered-change]
`
	decisionJSON := `{"story_id":"story-1","state":"approved","signed_by":"operator"}` + "\n"
	keysYAML := "signers:\n  - name: operator\n    key: ssh-ed25519 BBBB\n"

	repoDir := initTestPlanningRepo(t, map[string]string{
		"goals.yaml": goalsYAML,
		"keys.yaml":  keysYAML,
		"openspec/decisions/story-1/decision.json":      decisionJSON,
		"openspec/changes/delivered-change/proposal.md": "# Delivered Change\n",
		"openspec/changes/delivered-change/tasks.md": strings.Join([]string{
			"- [x] 1.1 First story already merged",
			"- [ ] 1.2 Final story (delivered-change--final-story)",
			"",
		}, "\n"),
		"openspec/changes/still-active/proposal.md":                "# Still Active\n",
		"openspec/changes/still-active/tasks.md":                   "- [ ] 1.1 Active work\n",
		"openspec/changes/paused-spec/proposal.md":                 "# Paused Spec\n",
		"openspec/changes/paused-spec/tasks.md":                    "- [ ] 1.1 Waiting\n",
		"openspec/changes/stale-unlinked/proposal.md":              "# Stale Legacy Proposal\n",
		"openspec/changes/stale-unlinked/tasks.md":                 "- [ ] 1.1 Forgotten task\n",
		"openspec/changes/old-superseded/proposal.md":              "# Old Proposal\nSuperseded by: still-active\n",
		"openspec/changes/old-superseded/tasks.md":                 "- [ ] 1.1 Replaced task\n",
		"openspec/changes/archive/2026-11-01-dup-arch/proposal.md": "# Archived\n",
		"openspec/changes/dup-arch/proposal.md":                    "# Leftover duplicate dir\n",
	}, map[string]time.Time{
		"openspec/changes/stale-unlinked/proposal.md": staleTime,
		"openspec/changes/stale-unlinked/tasks.md":    staleTime,
		"openspec/changes/still-active/proposal.md":   recentTime,
		"openspec/changes/still-active/tasks.md":      recentTime,
	})

	decHash := sha256.Sum256([]byte(decisionJSON))
	keysHash := sha256.Sum256([]byte(keysYAML))

	prCreator := &recordingPRCreator{}
	store := &GitPlanningStore{Dir: repoDir, PRCreator: prCreator}
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv:         "prod",
			PlanningStoreName: "ortus-nova-specs",
			PlanningStoreRepo: "ortusnova/ortus-nova-specs",
			StaleThreshold:    14 * 24 * time.Hour,
			Clock:             func() time.Time { return now },
			Logger:            discardSlog(),
		},
		Store:        store,
		Writer:       store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	// Dry run first: verifies full plan without opening a PR or creating a branch.
	dryReport, err := steward.Run(context.Background(), SpecStewardInput{
		Trigger: TriggerReleasePromoted,
		DryRun:  true,
		PromotedRelease: &PromotedRelease{
			Repository:  "ortusnova/agentic-orchestration",
			Digest:      "sha256:9999aaaa",
			Tag:         "v1.4.0",
			Environment: "prod",
			ChangeID:    "delivered-change",
			StoryIDs:    []string{"delivered-change--final-story"},
			Verified:    true,
		},
	})
	if err != nil {
		t.Fatalf("spec-steward dry_run failed: %v", err)
	}
	if dryReport.PROpened || dryReport.SkippedReason != "dry_run" || len(prCreator.created) != 0 {
		t.Fatalf("dry_run must not open PR: %+v", dryReport)
	}
	if len(dryReport.ArchivedChanges) != 1 || dryReport.ArchivedChanges[0].ChangeID != "delivered-change" {
		t.Fatalf("expected delivered-change archived in dry_run, got %+v", dryReport.ArchivedChanges)
	}

	// Real execution: ticks final task, archives delivered-change, writes
	// triage report classifying active/parked/superseded, opens clean PR.
	report, err := steward.Run(context.Background(), SpecStewardInput{
		Trigger: TriggerReleasePromoted,
		PromotedRelease: &PromotedRelease{
			Repository:  "ortusnova/agentic-orchestration",
			Digest:      "sha256:9999aaaa",
			Tag:         "v1.4.0",
			Environment: "prod",
			ChangeID:    "delivered-change",
			StoryIDs:    []string{"delivered-change--final-story"},
			Verified:    true,
		},
	})
	if err != nil {
		t.Fatalf("spec-steward release.promoted failed: %v", err)
	}
	if !report.PROpened || report.PR == nil || len(prCreator.created) != 1 {
		t.Fatalf("expected 1 hygiene PR, got %+v", report)
	}
	if len(report.TickedTasks) != 1 {
		t.Fatalf("expected 1 ticked task, got %+v", report.TickedTasks)
	}
	if len(report.ArchivedChanges) != 1 || report.ArchivedChanges[0].ArchiveDir != "openspec/changes/archive/2026-12-10-delivered-change" {
		t.Fatalf("unexpected archived changes: %+v", report.ArchivedChanges)
	}

	// Verify archive contains ticked tasks.md and old source directory was removed.
	archivedTasks := runGitOutput(t, repoDir, "show", report.PR.Branch+":openspec/changes/archive/2026-12-10-delivered-change/tasks.md")
	if !strings.Contains(archivedTasks, "- [x] 1.2 Final story") {
		t.Fatalf("archived tasks.md did not include ticked task:\n%s", archivedTasks)
	}
	lsOld := runGitOutput(t, repoDir, "ls-tree", "-r", "--name-only", report.PR.Branch, "openspec/changes/delivered-change")
	if strings.TrimSpace(lsOld) != "" {
		t.Fatalf("delivered-change source files were not removed: %s", lsOld)
	}

	// Verify structured triage classifications.
	gotClass := make(map[string]TriageClass)
	for _, entry := range report.Triage.Entries {
		gotClass[entry.ChangeID] = entry.Classification
	}
	wantClass := map[string]TriageClass{
		"still-active":   TriageActive,
		"paused-spec":    TriageParked,
		"stale-unlinked": TriageParked,
		"old-superseded": TriageSuperseded,
		"dup-arch":       TriageSuperseded,
	}
	for id, want := range wantClass {
		if got := gotClass[id]; got != want {
			t.Errorf("triage[%s] = %q, want %q", id, got, want)
		}
	}
	if report.Triage.ActiveCount != 1 || report.Triage.ParkedCount != 2 || report.Triage.SupersededCount != 2 {
		t.Fatalf("unexpected triage counts: active=%d parked=%d superseded=%d",
			report.Triage.ActiveCount, report.Triage.ParkedCount, report.Triage.SupersededCount)
	}

	// Verify triage report committed on the hygiene branch and included in PR body.
	committedTriage := runGitOutput(t, repoDir, "show", report.PR.Branch+":"+DefaultTriageReportPath)
	if !strings.Contains(committedTriage, "`old-superseded` | `superseded`") || !strings.Contains(committedTriage, "`stale-unlinked` | `parked`") {
		t.Fatalf("triage report missing expected rows:\n%s", committedTriage)
	}
	if !strings.Contains(prCreator.created[0].body, "openspec/decisions/") {
		t.Fatalf("PR body missing decision immutability note:\n%s", prCreator.created[0].body)
	}

	// Prove zero mutation to openspec/decisions/ and keys.yaml.
	assertZeroProtectedDiff(t, repoDir, report.PR.Branch, decHash, keysHash)

	// Re-running with the same hygiene fingerprint already open in factory-state
	// must NOT open a duplicate PR.
	steward.FactoryState = fakeFactoryState{state: FactoryState{
		OpenHygienePRs: []string{report.HygieneFingerprint},
	}}
	dupReport, err := steward.Run(context.Background(), SpecStewardInput{
		Trigger: TriggerReleasePromoted,
		PromotedRelease: &PromotedRelease{
			Repository: "ortusnova/agentic-orchestration",
			Digest:     "sha256:9999aaaa",
			ChangeID:   "delivered-change",
			StoryIDs:   []string{"delivered-change--final-story"},
			Verified:   true,
		},
	})
	if err != nil {
		t.Fatalf("duplicate check run failed: %v", err)
	}
	if dupReport.PROpened || dupReport.SkippedReason != "identical_hygiene_pr_already_open" {
		t.Fatalf("expected duplicate hygiene PR to be skipped, got %+v", dupReport)
	}
}

func TestSpecStewardRejectsProtectedPathMutations(t *testing.T) {
	decisionJSON := `{"story_id":"story-1","state":"approved"}` + "\n"
	keysYAML := "signers: []\n"
	repoDir := initTestPlanningRepo(t, map[string]string{
		"keys.yaml": keysYAML,
		"openspec/decisions/story-1/decision.json": decisionJSON,
	}, nil)

	store := &GitPlanningStore{Dir: repoDir}

	// Direct writer rejection on openspec/decisions/ and keys.yaml.
	for _, target := range []string{"openspec/decisions/story-1/decision.json", "keys.yaml"} {
		_, err := store.OpenHygienePR(context.Background(), PRRequest{
			Branch: "steward/evil",
			Title:  "evil",
			Mutations: []FileMutation{
				{Kind: MutationWrite, Path: target, Content: []byte("tampered")},
			},
		})
		if !errors.Is(err, ErrProtectedPathMutation) {
			t.Fatalf("OpenHygienePR(%q) = %v, want ErrProtectedPathMutation", target, err)
		}
	}

	// Misconfigured TriageReportPath pointing at decisions/ or keys.yaml is rejected.
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			TriageReportPath: "openspec/decisions/report.md",
			Logger:           discardSlog(),
		},
		Store:  store,
		Writer: store,
	}
	if _, err := steward.Run(context.Background(), SpecStewardInput{Trigger: TriggerHygieneScheduled}); !errors.Is(err, ErrProtectedPathMutation) {
		t.Fatalf("expected ErrProtectedPathMutation for protected TriageReportPath, got %v", err)
	}

	// Verify files remain completely intact.
	gotDec, _ := os.ReadFile(filepath.Join(repoDir, "openspec/decisions/story-1/decision.json"))
	if !bytes.Equal(gotDec, []byte(decisionJSON)) {
		t.Fatalf("decision.json was modified: %q", string(gotDec))
	}
	gotKeys, _ := os.ReadFile(filepath.Join(repoDir, "keys.yaml"))
	if !bytes.Equal(gotKeys, []byte(keysYAML)) {
		t.Fatalf("keys.yaml was modified: %q", string(gotKeys))
	}
}

func TestSpecStewardPeriodicHygieneNoChangesNeeded(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	repoDir := initTestPlanningRepo(t, map[string]string{
		"goals.yaml": `
schema_version: 1
node: ortus-nova
goals:
  - id: g-clean
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Active work in progress
    linked_changes: [clean-active]
`,
		"openspec/changes/clean-active/proposal.md": "# Clean Active\n",
		"openspec/changes/clean-active/tasks.md":    "- [ ] 1.1 In progress\n",
	}, nil)

	prCreator := &recordingPRCreator{}
	store := &GitPlanningStore{Dir: repoDir, PRCreator: prCreator}
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv: "prod",
			Clock:     func() time.Time { return now },
			Logger:    discardSlog(),
		},
		Store:        store,
		Writer:       store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}
	report, err := steward.Run(context.Background(), SpecStewardInput{Trigger: TriggerHygieneScheduled})
	if err != nil {
		t.Fatalf("hygiene run failed: %v", err)
	}
	if report.PROpened || report.SkippedReason != "no_changes_needed" || len(prCreator.created) != 0 {
		t.Fatalf("clean store should not open empty PR: %+v", report)
	}
	if report.Triage.ActiveCount != 1 || report.Triage.ParkedCount != 0 || report.Triage.SupersededCount != 0 {
		t.Fatalf("unexpected triage counts: %+v", report.Triage)
	}
}

func TestSpecStewardInfersChangeIDFromBranchWithoutCrossChangeFalseTicks(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	repoDir := initTestPlanningRepo(t, map[string]string{
		"goals.yaml": `
schema_version: 1
node: ortus-nova
goals:
  - id: g-both
    priority: 1
    status: active
    default_work_class: bugfix
    outcome: Keep change attribution isolated
    linked_changes: [alpha-change, beta-change]
`,
		"openspec/changes/alpha-change/proposal.md": "# Alpha\n",
		"openspec/changes/alpha-change/tasks.md":    "- [ ] 1.1 Deliver story-1 in alpha\n- [ ] 1.2 Followup\n",
		"openspec/changes/beta-change/proposal.md":  "# Beta\n",
		"openspec/changes/beta-change/tasks.md":     "- [ ] 1.1 Deliver story-1 in beta\n",
	}, nil)

	prCreator := &recordingPRCreator{}
	store := &GitPlanningStore{Dir: repoDir, PRCreator: prCreator}
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv: "prod",
			Clock:     func() time.Time { return now },
			Logger:    discardSlog(),
		},
		Store:        store,
		Writer:       store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	// MergedPR omits ChangeID and carries only a sortie/<change>--<story> branch.
	report, err := steward.Run(context.Background(), SpecStewardInput{
		Trigger: TriggerPRMerged,
		MergedPR: &MergedPR{
			Repository: "ortusnova/agentic-orchestration",
			Number:     310,
			Branch:     "sortie/alpha-change--story-1",
			Verified:   true,
		},
	})
	if err != nil {
		t.Fatalf("spec-steward failed: %v", err)
	}
	if len(report.TickedTasks) != 1 || report.TickedTasks[0].ChangeID != "alpha-change" {
		t.Fatalf("expected only alpha-change task ticked, got %+v", report.TickedTasks)
	}
	betaTasks := runGitOutput(t, repoDir, "show", report.PR.Branch+":openspec/changes/beta-change/tasks.md")
	if !strings.Contains(betaTasks, "- [ ] 1.1 Deliver story-1 in beta") {
		t.Fatalf("beta-change task was falsely ticked:\n%s", betaTasks)
	}
}

func TestSpecStewardRejectsSymlinkMutationToProtectedFile(t *testing.T) {
	keysYAML := "signers:\n  - name: operator\n    key: ssh-ed25519 DDDD\n"
	repoDir := initTestPlanningRepo(t, map[string]string{
		"keys.yaml":                           keysYAML,
		"openspec/changes/tricky/proposal.md": "# Tricky\n",
	}, nil)

	linkPath := filepath.Join(repoDir, "openspec", "changes", "tricky", "tasks.md")
	if err := os.Symlink("../../../keys.yaml", linkPath); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	runGit(t, repoDir, time.Time{}, "add", "openspec/changes/tricky/tasks.md")
	runGit(t, repoDir, time.Time{}, "commit", "-m", "add symlink fixture")

	store := &GitPlanningStore{Dir: repoDir}
	_, err := store.OpenHygienePR(context.Background(), PRRequest{
		Branch: "steward/symlink-test",
		Title:  "symlink test",
		Mutations: []FileMutation{
			{Kind: MutationWrite, Path: "openspec/changes/tricky/tasks.md", Content: []byte("tampered\n")},
		},
	})
	if !errors.Is(err, ErrProtectedPathMutation) {
		t.Fatalf("expected ErrProtectedPathMutation for symlink write, got %v", err)
	}

	gotKeys, err := os.ReadFile(filepath.Join(repoDir, "keys.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if string(gotKeys) != keysYAML {
		t.Fatalf("keys.yaml was mutated through symlink: %q", string(gotKeys))
	}
	if status := strings.TrimSpace(runGitOutput(t, repoDir, "status", "--porcelain")); status != "" {
		t.Fatalf("working tree left dirty after rejected symlink mutation:\n%s", status)
	}
}

func TestSpecStewardCompactsLargeStoreSnapshotAndHydratesArchiveFiles(t *testing.T) {
	now := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	bulkProposal := strings.Repeat("# Proposal section\nDetails about architecture and rollout.\n", 600) // ~35 KiB
	bulkDesign := strings.Repeat("# Design section\nDetailed component diagrams and trade-offs.\n", 600) // ~36 KiB

	files := map[string]string{
		"goals.yaml": `
schema_version: 1
node: ortus-nova
goals:
  - id: g-delivered
    priority: 1
    status: done
    default_work_class: feature
    outcome: Delivered change ready to archive
    linked_changes: [delivered-change]
`,
		"openspec/changes/delivered-change/proposal.md":              bulkProposal,
		"openspec/changes/delivered-change/design.md":                bulkDesign,
		"openspec/changes/delivered-change/tasks.md":                 "- [x] 1.1 Shipped\n",
		"openspec/changes/delivered-change/specs/extra/spec.md":      "# Spec delta\n",
		"openspec/changes/superseded-change/proposal.md":             bulkProposal + "\n**Superseded-By**: `delivered-change`\n",
		"openspec/changes/superseded-change/tasks.md":                "- [ ] 1.1 Obsolete\n",
		"openspec/changes/dup-change/proposal.md":                    bulkProposal,
		"openspec/changes/dup-change/tasks.md":                       "- [ ] 1.1 Pending\n",
		"openspec/changes/archive/2026-11-01-dup-change/proposal.md": bulkProposal,
	}
	for i := range 55 {
		id := fmt.Sprintf("active-bulk-%02d", i)
		files["openspec/changes/"+id+"/proposal.md"] = bulkProposal
		files["openspec/changes/"+id+"/design.md"] = bulkDesign
		files["openspec/changes/"+id+"/tasks.md"] = fmt.Sprintf("- [ ] %d.1 Active task\n", i+1)
	}
	for i := range 55 {
		id := fmt.Sprintf("archived-bulk-%02d", i)
		files["openspec/changes/archive/2026-10-01-"+id+"/proposal.md"] = bulkProposal
		files["openspec/changes/archive/2026-10-01-"+id+"/design.md"] = bulkDesign
	}

	repoDir := initTestPlanningRepo(t, files, nil)
	store := &GitPlanningStore{Dir: repoDir}
	steward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv: "prod",
			Clock:     func() time.Time { return now },
			Logger:    discardSlog(),
		},
		Store:        store,
		Writer:       store,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	snap, err := steward.InspectStore(context.Background(), SpecStewardInput{Trigger: TriggerHygieneScheduled})
	if err != nil {
		t.Fatalf("InspectStore failed: %v", err)
	}
	encoded, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal SpecSnapshot: %v", err)
	}
	if len(encoded) >= 512<<10 {
		t.Fatalf("compacted SpecSnapshot too large: %d bytes (want < 512 KiB)", len(encoded))
	}
	for _, ch := range snap.Changes {
		if ch.Proposal != "" || ch.Design != "" || len(ch.Files) != 0 {
			t.Fatalf("uncompacted change leaked into SpecSnapshot: id=%s prop=%d design=%d files=%d",
				ch.ID, len(ch.Proposal), len(ch.Design), len(ch.Files))
		}
		if ch.Archived && ch.TasksMarkdown != "" {
			t.Fatalf("archived change leaked tasks_markdown into SpecSnapshot: %s", ch.ID)
		}
	}

	// Simulate Hatchet step boundary JSON round-trip before ComputeHygiene.
	var roundTripped SpecSnapshot
	if err := json.Unmarshal(encoded, &roundTripped); err != nil {
		t.Fatalf("unmarshal SpecSnapshot: %v", err)
	}
	plan, err := steward.ComputeHygiene(context.Background(), roundTripped)
	if err != nil {
		t.Fatalf("ComputeHygiene failed: %v", err)
	}
	if len(plan.ArchivedChanges) != 1 || plan.ArchivedChanges[0].ChangeID != "delivered-change" {
		t.Fatalf("expected delivered-change archived, got %+v", plan.ArchivedChanges)
	}
	// All 4 files (proposal.md, design.md, tasks.md, specs/extra/spec.md) must be hydrated and archived.
	if plan.ArchivedChanges[0].FileCount != 4 {
		t.Fatalf("expected 4 hydrated files archived for delivered-change, got %d", plan.ArchivedChanges[0].FileCount)
	}
	if plan.Triage.SupersededCount != 2 {
		t.Fatalf("expected 2 superseded changes (superseded-change + dup-change), got %+v", plan.Triage)
	}
}
