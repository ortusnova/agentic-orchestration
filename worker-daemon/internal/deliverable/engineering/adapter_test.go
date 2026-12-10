package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

type fakeDecisions struct {
	stateByStory map[string]StoryDecision
}

func (f *fakeDecisions) CheckStory(_ context.Context, storyID string) (StoryDecision, error) {
	if d, ok := f.stateByStory[storyID]; ok {
		return d, nil
	}
	return StoryDecision{StoryID: storyID, State: "draft"}, nil
}

type fakeWorkspaces struct {
	seeded   int
	restored []string
}

func (f *fakeWorkspaces) SeedBundle(_ context.Context, _ deliverable.WorkstreamContext, spec StorySpec) (string, string, error) {
	f.seeded++
	return "/work/" + spec.StoryID, "base-sha-1", nil
}

func (f *fakeWorkspaces) RestoreSnapshot(_ context.Context, _ deliverable.WorkstreamContext, spec StorySpec, snapshotRef string) (string, error) {
	f.restored = append(f.restored, snapshotRef)
	return "/work/" + spec.StoryID + "-resumed", nil
}

type fakeSessions struct {
	out ExecutionOutput
}

func (f *fakeSessions) RunSession(_ context.Context, _ deliverable.WorkstreamContext, _ StorySpec, _ deliverable.Workspace) (ExecutionOutput, error) {
	return f.out, nil
}

type fakeGates struct {
	ev GateEvidence
}

func (f *fakeGates) Evaluate(_ context.Context, _ deliverable.WorkstreamContext, _ StorySpec, _ string) (GateEvidence, error) {
	return f.ev, nil
}

type fakeSCM struct {
	opened int
	merged int
}

func (f *fakeSCM) EnsurePullRequest(_ context.Context, _ StorySpec, headSHA, _ string) (PullRequest, error) {
	f.opened++
	return PullRequest{Number: 42, URL: "https://github.com/ortusnova/agentic-orchestration/pull/42", HeadSHA: headSHA}, nil
}

func (f *fakeSCM) MergePullRequest(_ context.Context, _ StorySpec, _ PullRequest, _ string) (string, error) {
	f.merged++
	return "merge-sha-999", nil
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestEngineeringAdapterParityWithSortie(t *testing.T) {
	t.Run("approved_story_builds_verifies_and_auto_merges", func(t *testing.T) {
		wsMgr := &fakeWorkspaces{}
		scm := &fakeSCM{}
		adapter := &Adapter{
			Decisions: &fakeDecisions{stateByStory: map[string]StoryDecision{
				"ONS-301": {StoryID: "ONS-301", State: "approved", SignedBy: "sk-ssh-ed25519:brian", CommitSHA: "dec-1"},
			}},
			Workspaces: wsMgr,
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-1", HeadSHA: "head-abc", Branch: "feat/ons-301", Summary: "implemented"}},
			Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true}},
			SCM:        scm,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ctx := deliverable.WorkstreamContext{
			WorkstreamID: "ws-eng-1",
			RunID:        "run-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			WorkerID:     "taichi-dev",
			Input: mustJSON(t, StorySpec{
				StoryID:    "ONS-301",
				Repository: "ortusnova/agentic-orchestration",
				Branch:     "feat/ons-301",
				Title:      "Engineering parity test",
				ReviewMode: "criteria",
				RequireCI:  true,
				AutoMerge:  true,
			}),
		}
		out, err := deliverable.Run(context.Background(), reg, ctx, nil)
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if wsMgr.seeded != 1 || scm.opened != 1 || scm.merged != 1 || out.Ship.CommitSHA != "merge-sha-999" {
			t.Fatalf("unexpected outcome: seeded=%d opened=%d merged=%d ship=%+v", wsMgr.seeded, scm.opened, scm.merged, out.Ship)
		}
	})

	t.Run("unapproved_or_unsigned_story_refused_by_plan_decisions_in_git", func(t *testing.T) {
		for name, dec := range map[string]StoryDecision{
			"draft":     {StoryID: "ONS-302", State: "draft", SignedBy: "sk-ssh-ed25519:brian"},
			"withdrawn": {StoryID: "ONS-302", State: "withdrawn", SignedBy: "sk-ssh-ed25519:brian"},
			"unsigned":  {StoryID: "ONS-302", State: "approved", SignedBy: ""},
		} {
			t.Run(name, func(t *testing.T) {
				scm := &fakeSCM{}
				adapter := &Adapter{
					Decisions:  &fakeDecisions{stateByStory: map[string]StoryDecision{"ONS-302": dec}},
					Workspaces: &fakeWorkspaces{},
					Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-2", HeadSHA: "head-2"}},
					Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true}},
					SCM:        scm,
				}
				reg := deliverable.NewRegistry()
				_ = reg.Register(adapter)
				ws := deliverable.WorkstreamContext{
					WorkstreamID: "ws-unauth",
					RunID:        "run-2",
					Deliverable:  Kind,
					DeployEnv:    "prod",
					Input:        mustJSON(t, StorySpec{StoryID: "ONS-302", Repository: "ortusnova/homelab", Branch: "feat/x"}),
				}
				if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrNotAuthorized) {
					t.Fatalf("want ErrNotAuthorized, got %v", err)
				}
				if scm.opened != 0 || scm.merged != 0 {
					t.Fatalf("SCM must not be called for unauthorized story")
				}
			})
		}
	})

	t.Run("ui_review_requires_exact_head_click_proofs", func(t *testing.T) {
		scm := &fakeSCM{}
		gates := &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true, ClickProofsHead: "old-sha"}}
		adapter := &Adapter{
			Decisions: &fakeDecisions{stateByStory: map[string]StoryDecision{
				"ONS-303": {StoryID: "ONS-303", State: "approved", SignedBy: "sk-ssh-ed25519:brian"},
			}},
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-3", HeadSHA: "new-sha"}},
			Gates:      gates,
			SCM:        scm,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-ui",
			RunID:        "run-3",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input:        mustJSON(t, StorySpec{StoryID: "ONS-303", Repository: "ortusnova/agentic-orchestration", Branch: "feat/ui", ReviewMode: "ui", RequireCI: true, AutoMerge: true}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("stale click-proofs SHA must fail gate, got %v", err)
		}
		// Matching head SHA passes and merges.
		gates.ev.ClickProofsHead = "new-sha"
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil || out.Ship.Metadata["merged"] != "true" {
			t.Fatalf("matching click-proofs must ship: out=%+v err=%v", out, err)
		}
	})

	t.Run("human_gate_parks_without_shipping_and_quota_stop_halts", func(t *testing.T) {
		decisions := &fakeDecisions{stateByStory: map[string]StoryDecision{
			"ONS-304": {StoryID: "ONS-304", State: "approved", SignedBy: "sk-ssh-ed25519:brian"},
		}}
		scm := &fakeSCM{}
		adapter := &Adapter{
			Decisions:  decisions,
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-4", HeadSHA: "head-4"}},
			Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true, HumanApproved: false}},
			SCM:        scm,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-hitl",
			RunID:        "run-4",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input:        mustJSON(t, StorySpec{StoryID: "ONS-304", Repository: "ortusnova/homelab", Branch: "feat/h", ReviewMode: "human", RequireCI: true}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("human review must pause with ErrHumanWait, got %v", err)
		}
		if scm.opened != 0 {
			t.Fatalf("human-gated story must not ship before approval")
		}

		// Quota cutoff halts cleanly at execute_session.
		adapter.Sessions = &fakeSessions{out: ExecutionOutput{SessionID: "s-5", StopReason: "quota_exceeded"}}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrQuotaStopped) {
			t.Fatalf("quota cutoff must return ErrQuotaStopped, got %v", err)
		}
	})

	t.Run("cross_host_resume_restores_snapshot", func(t *testing.T) {
		wsMgr := &fakeWorkspaces{}
		adapter := &Adapter{
			Decisions: &fakeDecisions{stateByStory: map[string]StoryDecision{
				"ONS-305": {StoryID: "ONS-305", State: "approved", SignedBy: "sk-ssh-ed25519:brian"},
			}},
			Workspaces: wsMgr,
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-6", HeadSHA: "head-6"}},
			Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true}},
			SCM:        &fakeSCM{},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-resume",
			RunID:        "run-6",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			WorkerID:     "worker-b",
			Input: mustJSON(t, StorySpec{
				StoryID:            "ONS-305",
				Repository:         "ortusnova/homelab",
				Branch:             "feat/resume",
				ResumeSnapshotRef:  "s3://snapshots/ws-resume/turn-3.bundle",
				ResumeFromWorkerID: "worker-a",
			}),
		}
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil {
			t.Fatalf("resumed run failed: %v", err)
		}
		if wsMgr.seeded != 0 || len(wsMgr.restored) != 1 || out.Workspace.ResumedFrom != "worker-a" {
			t.Fatalf("expected snapshot restore instead of fresh seed: seeded=%d restored=%v ws=%+v", wsMgr.seeded, wsMgr.restored, out.Workspace)
		}
	})

	t.Run("spec_validation_and_pr_head_parity", func(t *testing.T) {
		for _, bad := range []StorySpec{
			{StoryID: "-bad", Repository: "o/r", Branch: "feat/x"},
			{StoryID: "ONS-1", Repository: "o/..", Branch: "feat/x"},
			{StoryID: "ONS-1", Repository: "o/r", Branch: "--exec=evil"},
			{StoryID: "ONS-1", Repository: "o/r", Branch: "feat/x", MergeStrategy: "fast-forward"},
		} {
			if _, err := parseSpec(mustJSON(t, bad)); err == nil {
				t.Fatalf("expected parseSpec to reject %+v", bad)
			}
		}
		staleSCM := &mismatchedHeadSCM{head: "old-unverified-sha"}
		adapter := &Adapter{
			Decisions:  &fakeDecisions{stateByStory: map[string]StoryDecision{"ONS-400": {StoryID: "ONS-400", State: "approved", SignedBy: "sk-ssh-ed25519:brian"}}},
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s", HeadSHA: "new-verified-sha"}},
			Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true}},
			SCM:        staleSCM,
		}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws", RunID: "run", Deliverable: Kind, DeployEnv: "prod",
			Input: mustJSON(t, StorySpec{StoryID: "ONS-400", Repository: "o/r", Branch: "feat/x", AutoMerge: true}),
		}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, deliverable.SessionResult{Metadata: map[string]string{"head_sha": "new-verified-sha"}}, deliverable.GateResult{Passed: true}); err == nil {
			t.Fatal("ShipDeliverable must fail when PR head SHA != gate-verified head SHA")
		}
		if staleSCM.merged != 0 {
			t.Fatal("MergePullRequest must not run when PR head SHA mismatches")
		}
	})
}

type mismatchedHeadSCM struct {
	head   string
	merged int
}

func (m *mismatchedHeadSCM) EnsurePullRequest(context.Context, StorySpec, string, string) (PullRequest, error) {
	return PullRequest{Number: 12, URL: "https://github.com/o/r/pull/12", HeadSHA: m.head}, nil
}

func (m *mismatchedHeadSCM) MergePullRequest(context.Context, StorySpec, PullRequest, string) (string, error) {
	m.merged++
	return "merge", nil
}
