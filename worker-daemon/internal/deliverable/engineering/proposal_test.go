package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

func TestArchProposalVerifyAndShipOpensPRWithoutPrePRCIDeadlockOrAutoMerge(t *testing.T) {
	overlay := `{
		"version": "v1",
		"protected_paths": ["api/proto/**", "docs/adr/**"],
		"workclasses": {
			"arch-proposal": {
				"scope": {
					"repos": ["example/service"],
					"proposal_paths": ["api/proto/**"]
				}
			}
		}
	}`
	cat, err := workclass.ParseOverlay([]byte(overlay))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}
	wc, ok := cat.Get(workclass.PresetArchProposal)
	if !ok {
		t.Fatalf("preset %q not found", workclass.PresetArchProposal)
	}

	diffFiles := []workclass.DiffEntry{
		{Operation: workclass.DiffModify, Path: "api/proto/v1/service.proto"},
		{Operation: workclass.DiffAdd, Path: "internal/service/contract_stub.go"},
	}

	scm := &fakeSCM{}
	adapter := &Adapter{
		Workspaces: &fakeWorkspaces{},
		Sessions: &fakeSessions{out: ExecutionOutput{
			SessionID: "sess-prop-1",
			HeadSHA:   "head-prop-1",
			Branch:    "proposal/stage1",
			Summary:   "Stage 1 boundary proposal",
		}},
		Gates: &fakeGates{ev: GateEvidence{
			// CIStatus is "pending" before the PR exists; arch-proposal must NOT deadlock on require_ci.
			CIStatus:            "pending",
			TestsPassed:         true,
			LintPassed:          true,
			CriteriaPassed:      true,
			ChangedFiles:        diffFiles,
			BoundaryDiffSummary: "## Schema Diff\n- Added RPC CreateOrder",
			BreakingChange:      true,
		}},
		SCM:   scm,
		Diffs: &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-prop-1", Files: diffFiles}},
	}

	spec := StorySpec{
		StoryID:    "story-prop-1",
		Repository: "example/service",
		BaseBranch: "main",
		Branch:     "proposal/stage1",
		Title:      "Propose v1 order RPC boundary",
		WorkClass:  &wc,
		Approval: &ApprovalAttestation{
			ApprovedBy: "human-architect",
			Roles:      []string{"approver"},
			AuthMethod: "oidc",
			AuditID:    "audit-prop-1",
			Status:     "approved",
		},
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-prop-1",
		Input:        raw,
	}

	space, err := adapter.PrepareWorkspace(context.Background(), ws)
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}
	sess, err := adapter.ExecuteSession(context.Background(), ws, space)
	if err != nil {
		t.Fatalf("ExecuteSession: %v", err)
	}
	gate, err := adapter.VerifyGate(context.Background(), ws, space, sess)
	if err != nil {
		t.Fatalf("VerifyGate failed: %v", err)
	}
	if !gate.Passed {
		t.Fatalf("VerifyGate Passed=false (%s: %s), want true without pre-PR CI deadlock", gate.GateName, gate.VerdictReason)
	}
	if gate.Evidence["proposal_pr_only"] != "true" {
		t.Errorf("gate evidence proposal_pr_only = %q, want true", gate.Evidence["proposal_pr_only"])
	}
	if gate.Evidence["breaking_change"] != "true" {
		t.Errorf("gate evidence breaking_change = %q, want true", gate.Evidence["breaking_change"])
	}
	if !strings.Contains(gate.Evidence["boundary_diff_summary"], "Added RPC CreateOrder") {
		t.Errorf("gate evidence boundary_diff_summary = %q, want summary", gate.Evidence["boundary_diff_summary"])
	}
	var gateTouched []string
	if err := json.Unmarshal([]byte(gate.Evidence["touched_proposal_paths"]), &gateTouched); err != nil {
		t.Fatalf("unmarshal gate touched_proposal_paths: %v", err)
	}
	if !slices.Equal(gateTouched, []string{"api/proto/v1/service.proto"}) {
		t.Errorf("gate touched_proposal_paths = %v, want [api/proto/v1/service.proto]", gateTouched)
	}

	ship, err := adapter.ShipDeliverable(context.Background(), ws, space, sess, gate)
	if err != nil {
		t.Fatalf("ShipDeliverable failed: %v", err)
	}
	if !ship.Shipped {
		t.Fatalf("ShipDeliverable Shipped=false, want true (PR opened for human review)")
	}
	if scm.opened != 1 {
		t.Errorf("EnsurePullRequest calls = %d, want 1", scm.opened)
	}
	if scm.merged != 0 {
		t.Errorf("MergePullRequest calls = %d, want 0 (arch-proposal must NEVER auto-merge)", scm.merged)
	}
	if ship.Metadata["merged"] != "false" {
		t.Errorf("ship metadata merged = %q, want false", ship.Metadata["merged"])
	}
	if ship.Metadata["proposal_pr_only"] != "true" {
		t.Errorf("ship metadata proposal_pr_only = %q, want true", ship.Metadata["proposal_pr_only"])
	}
	if ship.Metadata["breaking_change"] != "true" {
		t.Errorf("ship metadata breaking_change = %q, want true", ship.Metadata["breaking_change"])
	}
	if !strings.Contains(ship.Metadata["boundary_diff_summary"], "Added RPC CreateOrder") {
		t.Errorf("ship metadata boundary_diff_summary = %q, want summary", ship.Metadata["boundary_diff_summary"])
	}
	var shipTouched []string
	if err := json.Unmarshal([]byte(ship.Metadata["touched_proposal_paths"]), &shipTouched); err != nil {
		t.Fatalf("unmarshal ship touched_proposal_paths: %v", err)
	}
	if !slices.Equal(shipTouched, []string{"api/proto/v1/service.proto"}) {
		t.Errorf("ship touched_proposal_paths = %v, want [api/proto/v1/service.proto]", shipTouched)
	}
}

func TestArchProposalRefusesNonProposableSecurityRootAndAutonomousFeatureStillEscalates(t *testing.T) {
	overlay := `{
		"version": "v1",
		"protected_paths": ["api/proto/**"],
		"workclasses": {
			"arch-proposal": {
				"scope": {
					"repos": ["example/service"],
					"proposal_paths": ["api/proto/**"]
				}
			},
			"autonomous-feature": {
				"scope": {
					"repos": ["example/service"]
				}
			}
		}
	}`
	cat, err := workclass.ParseOverlay([]byte(overlay))
	if err != nil {
		t.Fatalf("ParseOverlay: %v", err)
	}

	cases := []struct {
		name      string
		classID   string
		diffFiles []workclass.DiffEntry
	}{
		{
			name:    "arch-proposal touching non-proposable CI workflow escalates",
			classID: workclass.PresetArchProposal,
			diffFiles: []workclass.DiffEntry{
				{Operation: workclass.DiffModify, Path: "api/proto/v1/service.proto"},
				{Operation: workclass.DiffModify, Path: ".github/workflows/ci.yml"},
			},
		},
		{
			name:    "autonomous-feature touching protected proposal path escalates",
			classID: workclass.PresetAutonomousFeature,
			diffFiles: []workclass.DiffEntry{
				{Operation: workclass.DiffModify, Path: "api/proto/v1/service.proto"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wc, _ := cat.Get(tc.classID)
			adapter := &Adapter{
				Gates: &fakeGates{ev: GateEvidence{
					CIStatus:       "passed",
					TestsPassed:    true,
					LintPassed:     true,
					CriteriaPassed: true,
					ChangedFiles:   tc.diffFiles,
				}},
				Diffs: &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-sec", Files: tc.diffFiles}},
			}
			spec := StorySpec{
				StoryID:    "story-sec-1",
				Repository: "example/service",
				BaseBranch: "main",
				Branch:     "feat/test",
				Title:      "Test escalation",
				WorkClass:  &wc,
				Approval: &ApprovalAttestation{
					ApprovedBy: "human-architect",
					Roles:      []string{"approver"},
					AuthMethod: "oidc",
					AuditID:    "audit-sec-1",
					Status:     "approved",
				},
			}
			raw, _ := json.Marshal(spec)
			ws := deliverable.WorkstreamContext{WorkstreamID: "ws-sec", Input: raw}
			_, err := adapter.VerifyGate(context.Background(), ws, deliverable.Workspace{}, deliverable.SessionResult{
				Metadata: map[string]string{"head_sha": "head-sec"},
			})
			var esc *ArchBoundaryEscalationError
			if !errors.As(err, &esc) || !errors.Is(err, deliverable.ErrHumanWait) {
				t.Fatalf("VerifyGate error = %v, want *ArchBoundaryEscalationError wrapping ErrHumanWait", err)
			}
		})
	}
}

func TestWorkerDaemonAndDockerfileZeroAELCoupling(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", ".."))
	workerRoot := filepath.Join(repoRoot, "worker-daemon")
	dockerfile := filepath.Join(repoRoot, "control-plane", "images", "worker-daemon.Dockerfile")

	forbidden := []string{
		".ael/kcl.mod",
		"0xff-ai/ael",
		"ortusnova/ael",
		"ael --no-daemon",
		"check-ael-diff-coverage",
	}

	err := filepath.WalkDir(workerRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(raw)
		for _, bad := range forbidden {
			if strings.Contains(text, bad) {
				t.Errorf("%s contains forbidden AEL runtime coupling token %q", path, bad)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk worker-daemon: %v", err)
	}

	dfRaw, err := os.ReadFile(dockerfile)
	if err != nil {
		t.Fatalf("read %s: %v", dockerfile, err)
	}
	dfText := string(dfRaw)
	for _, bad := range append(forbidden, "/ael", "bin/ael") {
		if strings.Contains(dfText, bad) {
			t.Errorf("%s contains forbidden AEL binary/coupling token %q", dockerfile, bad)
		}
	}
}
