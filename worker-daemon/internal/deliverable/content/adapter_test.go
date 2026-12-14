package content

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

type stageTracker struct {
	mu     sync.Mutex
	stages []string
}

func (s *stageTracker) record(stage string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stages = append(s.stages, stage)
}

func (s *stageTracker) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.stages)
}

type stubResearcher struct {
	tracker *stageTracker
	fn      func(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace) (ResearchOutput, error)
}

func (r *stubResearcher) Research(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace) (ResearchOutput, error) {
	if r.tracker != nil {
		r.tracker.record(StageResearch)
	}
	if r.fn != nil {
		return r.fn(ctx, ws, spec, space)
	}
	return ResearchOutput{
		Summary: "Synthesized primary references for " + spec.Title,
		Sources: []SourceRef{
			{Title: "Primary Spec", URL: "https://example.com/spec"},
		},
		KeyFindings: []string{"Key architecture fact"},
		Outline:     []string{"Introduction", "Body", "Conclusion"},
	}, nil
}

type stubDrafter struct {
	tracker *stageTracker
	fn      func(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput) (DraftOutput, error)
}

func (d *stubDrafter) Draft(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput) (DraftOutput, error) {
	if d.tracker != nil {
		d.tracker.record(StageDraft)
	}
	if d.fn != nil {
		return d.fn(ctx, ws, spec, space, research)
	}
	body := fmt.Sprintf("# %s\n\n%s\n", spec.Title, research.Summary)
	return DraftOutput{
		SessionID: "sess-" + ws.RunID,
		Title:     spec.Title,
		Summary:   "Drafted article for " + spec.Title,
		Files: []DraftFile{
			{
				Path:        spec.TargetPath,
				ContentType: "text/markdown",
				Content:     []byte(body),
			},
		},
	}, nil
}

type stubReviewer struct {
	tracker *stageTracker
	fn      func(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput, draft DraftOutput) (ReviewOutput, error)
}

func (r *stubReviewer) Review(ctx context.Context, ws deliverable.WorkstreamContext, spec ContentSpec, space deliverable.Workspace, research ResearchOutput, draft DraftOutput) (ReviewOutput, error) {
	if r.tracker != nil {
		r.tracker.record(StageReview)
	}
	if r.fn != nil {
		return r.fn(ctx, ws, spec, space, research, draft)
	}
	return ReviewOutput{
		Approved:   true,
		ReviewerID: "editorial-reviewer-v1",
		Score:      0.95,
		Summary:    "Editorial tone and factual grounding verified",
	}, nil
}

type stubNotifier struct {
	mu       sync.Mutex
	requests []ApprovalRequest
	err      error
}

func (n *stubNotifier) RequestApproval(_ context.Context, req ApprovalRequest) (ApprovalReceipt, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.err != nil {
		return ApprovalReceipt{}, n.err
	}
	n.requests = append(n.requests, req)
	return ApprovalReceipt{RequestID: fmt.Sprintf("hitl-req-%d", len(n.requests))}, nil
}

func (n *stubNotifier) snapshot() []ApprovalRequest {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.requests)
}

type stubPublisher struct {
	mu       sync.Mutex
	requests []PublishRequest
	err      error
}

func (p *stubPublisher) Publish(_ context.Context, req PublishRequest) (PublishResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return PublishResult{}, p.err
	}
	p.requests = append(p.requests, req)
	return PublishResult{
		ArtifactURL: "https://publish.example.com/content/" + req.ContentID,
		ExternalID:  "pub-" + req.ContentID,
		PublishedAt: time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC),
		Metadata: map[string]string{
			"provider": "stub-cms",
		},
	}, nil
}

func (p *stubPublisher) snapshot() []PublishRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.requests)
}

type recordingObserver struct {
	mu     sync.Mutex
	events []string
}

func (o *recordingObserver) OnStepStart(_ context.Context, _ deliverable.WorkstreamContext, step string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, "start:"+step)
}

func (o *recordingObserver) OnStepEnd(_ context.Context, _ deliverable.WorkstreamContext, step string, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		o.events = append(o.events, "err:"+step)
		return
	}
	o.events = append(o.events, "ok:"+step)
}

func (o *recordingObserver) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.events)
}

type mockAdminService struct {
	v1.AdminServiceClient
	workflows []*v1.CreateWorkflowVersionRequest
}

func (m *mockAdminService) PutWorkflow(_ context.Context, in *v1.CreateWorkflowVersionRequest, _ ...grpc.CallOption) (*v1.CreateWorkflowVersionResponse, error) {
	m.workflows = append(m.workflows, in)
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + in.GetName()}, nil
}

func mustSpecJSON(t *testing.T, spec ContentSpec) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal ContentSpec: %v", err)
	}
	return b
}

func newTestWorkstream(t *testing.T, wsID, runID string, spec ContentSpec) deliverable.WorkstreamContext {
	t.Helper()
	return deliverable.WorkstreamContext{
		WorkstreamID: wsID,
		RunID:        runID,
		Deliverable:  Kind,
		DeployEnv:    "dev",
		WorkerID:     "worker-content-1",
		Attempt:      1,
		Input:        mustSpecJSON(t, spec),
	}
}

func TestPublishPausesAtHITLGateUntilExactSHAApproval(t *testing.T) {
	fixedNow := time.Date(2026, 12, 11, 9, 30, 0, 0, time.UTC)
	tracker := &stageTracker{}
	approvals := NewMemoryApprovalStore()
	notifier := &stubNotifier{}
	publisher := &stubPublisher{}

	adapter := &Adapter{
		Config: Config{
			WorkspaceRoot: t.TempDir(),
		},
		Researcher: &stubResearcher{tracker: tracker},
		Drafter:    &stubDrafter{tracker: tracker},
		Reviewer:   &stubReviewer{tracker: tracker},
		Approvals:  approvals,
		Notifier:   notifier,
		Publisher:  publisher,
		Now:        func() time.Time { return fixedNow },
	}
	if adapter.Kind() != "content" {
		t.Fatalf("Kind() = %q, want %q", adapter.Kind(), "content")
	}

	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatalf("register content adapter: %v", err)
	}

	spec := ContentSpec{
		ContentID: "post-release-notes",
		Title:     "Q4 Platform Release Notes",
		Topic:     "Durable deliverables",
		Channel:   "docs-blog",
		Format:    "markdown",
	}

	// Attempt 1: No human approval recorded -> must pause with ErrHumanWait and never ship.
	ws1 := newTestWorkstream(t, "ws-content-1", "run-1", spec)
	obs1 := &recordingObserver{}
	out1, err := deliverable.Run(context.Background(), reg, ws1, obs1)
	if !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("attempt 1 err = %v, want ErrHumanWait", err)
	}
	if out1.Gate.Passed || !out1.Gate.NeedsHuman || out1.Gate.GateName != GateHumanApproval {
		t.Fatalf("attempt 1 gate = %+v, want Passed=false NeedsHuman=true GateName=%s", out1.Gate, GateHumanApproval)
	}
	if got := tracker.snapshot(); !slices.Equal(got, []string{StageResearch, StageDraft, StageReview}) {
		t.Fatalf("stage order = %v, want [research draft review]", got)
	}
	if slices.Contains(obs1.snapshot(), "start:"+deliverable.StepShipDeliverable) {
		t.Fatalf("ShipDeliverable must never be invoked before human approval: %v", obs1.snapshot())
	}
	if len(publisher.snapshot()) != 0 {
		t.Fatalf("publisher invoked %d times before human approval, want 0", len(publisher.snapshot()))
	}
	draftSHA := out1.Session.Metadata["draft_sha256"]
	if draftSHA == "" || out1.Gate.Evidence["draft_sha256"] != draftSHA {
		t.Fatalf("missing or mismatched draft_sha256: session=%q gate=%q", draftSHA, out1.Gate.Evidence["draft_sha256"])
	}
	if reqs := notifier.snapshot(); len(reqs) != 1 || reqs[0].DraftSHA256 != draftSHA || len(reqs[0].Files) != 1 {
		t.Fatalf("unexpected approval notification: %+v", reqs)
	}
	if _, err := os.Stat(filepath.Join(out1.Workspace.RootDir, bundleSubdirName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bundle directory must not exist prior to approval, stat err = %v", err)
	}

	// Attempt 2: Human approval recorded for a DIFFERENT draft SHA -> must STILL pause.
	if err := approvals.Record(HumanApproval{
		ApprovalID:   "appr-wrong-sha",
		WorkstreamID: ws1.WorkstreamID,
		DraftSHA256:  "0000000000000000000000000000000000000000000000000000000000000000",
		Status:       ApprovalApproved,
		ApprovedBy:   "editor-alice",
		ApprovedAt:   fixedNow,
	}); err != nil {
		t.Fatal(err)
	}
	ws2 := newTestWorkstream(t, "ws-content-1", "run-2", spec)
	out2, err := deliverable.Run(context.Background(), reg, ws2, nil)
	if !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("wrong-SHA approval err = %v, want ErrHumanWait", err)
	}
	if !out2.Gate.NeedsHuman || out2.Gate.Passed {
		t.Fatalf("wrong-SHA approval gate = %+v, want NeedsHuman=true Passed=false", out2.Gate)
	}
	if len(publisher.snapshot()) != 0 {
		t.Fatalf("publisher must not be invoked when approval SHA differs, got %d calls", len(publisher.snapshot()))
	}

	// Attempt 3: Explicit human approval matching exact draft_sha256 -> publishes and emits verified bundle.
	if err := approvals.Record(HumanApproval{
		ApprovalID:   "appr-exact-1",
		WorkstreamID: ws1.WorkstreamID,
		DraftSHA256:  draftSHA,
		Status:       ApprovalApproved,
		ApprovedBy:   "editor-alice",
		ApprovedAt:   fixedNow,
		Comment:      "LGTM for publication",
	}); err != nil {
		t.Fatal(err)
	}
	ws3 := newTestWorkstream(t, "ws-content-1", "run-3", spec)
	obs3 := &recordingObserver{}
	out3, err := deliverable.Run(context.Background(), reg, ws3, obs3)
	if err != nil {
		t.Fatalf("approved run failed: %v", err)
	}
	if !out3.Gate.Passed || out3.Gate.NeedsHuman {
		t.Fatalf("approved gate = %+v, want Passed=true NeedsHuman=false", out3.Gate)
	}
	if !out3.Ship.Shipped || out3.Ship.ArtifactURL != "https://publish.example.com/content/post-release-notes" {
		t.Fatalf("unexpected ship result: %+v", out3.Ship)
	}
	pubs := publisher.snapshot()
	if len(pubs) != 1 {
		t.Fatalf("publisher calls = %d, want 1", len(pubs))
	}
	if pubs[0].DraftSHA256 != draftSHA || pubs[0].Approval.ApprovedBy != "editor-alice" {
		t.Fatalf("unexpected publish request: %+v", pubs[0])
	}

	// Verify emitted artifact bundle (manifest.json + draft files) on disk.
	manifest, err := VerifyArtifactBundle(pubs[0].BundleDir)
	if err != nil {
		t.Fatalf("VerifyArtifactBundle failed: %v", err)
	}
	if manifest.DraftSHA256 != draftSHA || manifest.Approval.DraftSHA256 != draftSHA || manifest.Approval.ApprovedBy != "editor-alice" {
		t.Fatalf("unexpected bundle manifest: %+v", manifest)
	}
	if len(manifest.Files) != 1 || manifest.Files[0].Path != "draft.md" {
		t.Fatalf("unexpected bundle manifest files: %+v", manifest.Files)
	}
}

func TestDraftTamperingAfterApprovalFailsClosedBeforePublish(t *testing.T) {
	setupApprovedStage := func(t *testing.T) (*Adapter, *MemoryApprovalStore, *stubPublisher, deliverable.WorkstreamContext, deliverable.Workspace, deliverable.SessionResult, deliverable.GateResult) {
		t.Helper()
		approvals := NewMemoryApprovalStore()
		publisher := &stubPublisher{}
		adapter := &Adapter{
			Config:     Config{WorkspaceRoot: t.TempDir()},
			Researcher: &stubResearcher{},
			Drafter:    &stubDrafter{},
			Reviewer:   &stubReviewer{},
			Approvals:  approvals,
			Publisher:  publisher,
		}
		ws := newTestWorkstream(t, "ws-tamper", "run-1", ContentSpec{
			ContentID: "tamper-target",
			Title:     "Security Advisory",
			Channel:   "advisories",
		})
		ctx := context.Background()
		space, err := adapter.PrepareWorkspace(ctx, ws)
		if err != nil {
			t.Fatalf("PrepareWorkspace: %v", err)
		}
		session, err := adapter.ExecuteSession(ctx, ws, space)
		if err != nil {
			t.Fatalf("ExecuteSession: %v", err)
		}
		draftSHA := session.Metadata["draft_sha256"]
		if err := approvals.Record(HumanApproval{
			ApprovalID:   "appr-1",
			WorkstreamID: ws.WorkstreamID,
			DraftSHA256:  draftSHA,
			Status:       ApprovalApproved,
			ApprovedBy:   "security-lead",
		}); err != nil {
			t.Fatalf("record approval: %v", err)
		}
		gate, err := adapter.VerifyGate(ctx, ws, space, session)
		if err != nil || !gate.Passed || gate.NeedsHuman {
			t.Fatalf("VerifyGate before tamper: gate=%+v err=%v", gate, err)
		}
		return adapter, approvals, publisher, ws, space, session, gate
	}

	t.Run("on_disk_draft_modified_after_approval", func(t *testing.T) {
		adapter, _, publisher, ws, space, session, gate := setupApprovedStage(t)
		draftPath := filepath.Join(space.RootDir, draftSubdirName, "draft.md")
		if err := os.WriteFile(draftPath, []byte("# Tampered Advisory\n\nMalicious injection.\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrDraftTampered) || !errors.Is(err, deliverable.ErrNotAuthorized) {
			t.Fatalf("tampered draft err = %v, want ErrDraftTampered wrapping ErrNotAuthorized", err)
		}
		if kind := hatchet.Classify(err); kind != hatchet.ErrorKindNotAuthorized || !hatchet.ShouldNotRetry(kind) {
			t.Fatalf("hatchet classification = %q (shouldNotRetry=%t), want not_authorized/true", kind, hatchet.ShouldNotRetry(kind))
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked on tampered draft")
		}
		if _, statErr := os.Stat(filepath.Join(space.RootDir, bundleSubdirName)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("no bundle should be emitted on tampered draft, stat err = %v", statErr)
		}

		// VerifyGate must also detect on-disk tampering fail-closed.
		gateAfterTamper, gerr := adapter.VerifyGate(context.Background(), ws, space, session)
		if gerr != nil {
			t.Fatalf("VerifyGate after tamper unexpected error: %v", gerr)
		}
		if gateAfterTamper.Passed || gateAfterTamper.NeedsHuman || gateAfterTamper.GateName != GatePublishIntegrity {
			t.Fatalf("VerifyGate after tamper = %+v, want Passed=false NeedsHuman=false GateName=%s", gateAfterTamper, GatePublishIntegrity)
		}
	})

	t.Run("extra_file_injected_into_draft_dir", func(t *testing.T) {
		adapter, _, publisher, ws, space, session, gate := setupApprovedStage(t)
		extraPath := filepath.Join(space.RootDir, draftSubdirName, "injected.md")
		if err := os.WriteFile(extraPath, []byte("unapproved payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrDraftTampered) {
			t.Fatalf("extra file err = %v, want ErrDraftTampered", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked when extra file is injected")
		}
	})

	t.Run("draft_file_deleted_after_approval", func(t *testing.T) {
		adapter, _, publisher, ws, space, session, gate := setupApprovedStage(t)
		if err := os.Remove(filepath.Join(space.RootDir, draftSubdirName, "draft.md")); err != nil {
			t.Fatal(err)
		}
		_, err := adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrDraftTampered) {
			t.Fatalf("deleted draft err = %v, want ErrDraftTampered", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked when draft file is missing")
		}
	})

	t.Run("symlink_planted_in_draft_dir", func(t *testing.T) {
		adapter, _, publisher, ws, space, session, gate := setupApprovedStage(t)
		outsideFile := filepath.Join(t.TempDir(), "outside.md")
		if err := os.WriteFile(outsideFile, []byte("outside secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		draftPath := filepath.Join(space.RootDir, draftSubdirName, "draft.md")
		if err := os.Remove(draftPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideFile, draftPath); err != nil {
			t.Fatal(err)
		}
		_, err := adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrDraftTampered) {
			t.Fatalf("symlink draft err = %v, want ErrDraftTampered", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked when symlink is planted")
		}
	})

	t.Run("forged_session_and_gate_sha_mismatch_approval_store", func(t *testing.T) {
		adapter, _, publisher, ws, space, session, gate := setupApprovedStage(t)
		// Rewrite draft AND forge session/gate metadata to match the tampered file,
		// while ApprovalStore still holds approval only for the original SHA.
		tamperedBody := []byte("# Forged Post\n\nRewritten after human review.\n")
		if err := os.WriteFile(filepath.Join(space.RootDir, draftSubdirName, "draft.md"), tamperedBody, 0o600); err != nil {
			t.Fatal(err)
		}
		entries, _, err := ComputeManifestEntries([]DraftFile{{Path: "draft.md", ContentType: "text/markdown", Content: tamperedBody}})
		if err != nil {
			t.Fatal(err)
		}
		forgedSHA := computeDigestFromEntries(entries)
		entriesJSON, _ := json.Marshal(entries)
		session.Metadata["draft_sha256"] = forgedSHA
		session.Metadata["draft_files_json"] = string(entriesJSON)
		gate.Evidence["draft_sha256"] = forgedSHA
		gate.Evidence["approved_draft_sha256"] = forgedSHA

		_, err = adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrDraftTampered) {
			t.Fatalf("forged SHA vs approval store err = %v, want ErrDraftTampered", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked when approval store SHA differs")
		}
	})

	t.Run("forged_gate_with_no_approval_or_nil_store_fails_closed", func(t *testing.T) {
		publisher := &stubPublisher{}
		adapter := &Adapter{
			Config:     Config{WorkspaceRoot: t.TempDir()},
			Researcher: &stubResearcher{},
			Drafter:    &stubDrafter{},
			Reviewer:   &stubReviewer{},
			Approvals:  NewMemoryApprovalStore(),
			Publisher:  publisher,
		}
		ws := newTestWorkstream(t, "ws-forged", "run-1", ContentSpec{Title: "Unapproved Post"})
		ctx := context.Background()
		space, err := adapter.PrepareWorkspace(ctx, ws)
		if err != nil {
			t.Fatal(err)
		}
		session, err := adapter.ExecuteSession(ctx, ws, space)
		if err != nil {
			t.Fatal(err)
		}
		forgedGate := deliverable.GateResult{
			Passed:   true,
			GateName: GateHumanApproval,
			Evidence: map[string]string{
				"draft_sha256": session.Metadata["draft_sha256"],
			},
		}
		_, err = adapter.ShipDeliverable(ctx, ws, space, session, forgedGate)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("forged gate without approval err = %v, want ErrHumanWait", err)
		}
		adapter.Approvals = nil
		_, err = adapter.ShipDeliverable(ctx, ws, space, session, forgedGate)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("nil approval store err = %v, want ErrHumanWait", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked without authoritative approval")
		}
	})

	t.Run("rejected_invalid_or_cross_workstream_approval_fails_closed", func(t *testing.T) {
		adapter, approvals, publisher, ws, space, session, gate := setupApprovedStage(t)
		draftSHA := session.Metadata["draft_sha256"]

		// Case 1: Human explicitly rejected the draft.
		if err := approvals.Record(HumanApproval{
			ApprovalID:   "appr-reject",
			WorkstreamID: ws.WorkstreamID,
			DraftSHA256:  draftSHA,
			Status:       ApprovalRejected,
			ApprovedBy:   "editor-bob",
		}); err != nil {
			t.Fatal(err)
		}
		gateAfterReject, err := adapter.VerifyGate(context.Background(), ws, space, session)
		if err != nil {
			t.Fatalf("VerifyGate after reject unexpected error: %v", err)
		}
		if gateAfterReject.Passed || gateAfterReject.NeedsHuman {
			t.Fatalf("rejected draft should fail gate without NeedsHuman, got %+v", gateAfterReject)
		}
		_, err = adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, deliverable.ErrNotAuthorized) {
			t.Fatalf("ShipDeliverable on rejected approval err = %v, want ErrNotAuthorized", err)
		}

		// Case 2: Approval missing approver identity.
		if err := approvals.Record(HumanApproval{
			ApprovalID:   "appr-anon",
			WorkstreamID: ws.WorkstreamID,
			DraftSHA256:  draftSHA,
			Status:       ApprovalApproved,
			ApprovedBy:   "   ",
		}); err != nil {
			t.Fatal(err)
		}
		_, err = adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrApprovalInvalid) {
			t.Fatalf("ShipDeliverable on missing approver err = %v, want ErrApprovalInvalid", err)
		}

		// Case 3: Cross-workstream approval replay.
		adapter.Approvals = &staticApprovalStore{
			approval: HumanApproval{
				ApprovalID:   "appr-other-ws",
				WorkstreamID: "ws-other",
				DraftSHA256:  draftSHA,
				Status:       ApprovalApproved,
				ApprovedBy:   "editor-alice",
			},
			found: true,
		}
		_, err = adapter.ShipDeliverable(context.Background(), ws, space, session, gate)
		if !errors.Is(err, ErrApprovalInvalid) {
			t.Fatalf("ShipDeliverable on cross-workstream approval err = %v, want ErrApprovalInvalid", err)
		}
		if len(publisher.snapshot()) != 0 {
			t.Fatalf("publisher must never be invoked for rejected/invalid/cross-workstream approval")
		}
	})
}

type staticApprovalStore struct {
	approval HumanApproval
	found    bool
	err      error
}

func (s *staticApprovalStore) GetApproval(_ context.Context, _, _ string) (HumanApproval, bool, error) {
	return s.approval, s.found, s.err
}

func TestEditorialReviewRevisionsRejectionAndQuotaStops(t *testing.T) {
	t.Run("reviewer_revisions_become_hashed_draft", func(t *testing.T) {
		approvals := NewMemoryApprovalStore()
		publisher := &stubPublisher{}
		revisedBytes := []byte("# Polished Release Post\n\nCopy-edited content.\n")
		adapter := &Adapter{
			Config:     Config{WorkspaceRoot: t.TempDir()},
			Researcher: &stubResearcher{},
			Drafter:    &stubDrafter{},
			Reviewer: &stubReviewer{
				fn: func(_ context.Context, _ deliverable.WorkstreamContext, _ ContentSpec, _ deliverable.Workspace, _ ResearchOutput, _ DraftOutput) (ReviewOutput, error) {
					return ReviewOutput{
						Approved:   true,
						ReviewerID: "senior-editor",
						Score:      0.98,
						Summary:    "Tightened headline and phrasing",
						RevisedFiles: []DraftFile{
							{Path: "draft.md", ContentType: "text/markdown", Content: revisedBytes},
						},
					}, nil
				},
			},
			Approvals: approvals,
			Publisher: publisher,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := newTestWorkstream(t, "ws-revise", "run-1", ContentSpec{Title: "Release Post"})
		out1, err := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("expected ErrHumanWait, got %v", err)
		}
		wantSHA, err := ComputeDraftSHA256([]DraftFile{{Path: "draft.md", ContentType: "text/markdown", Content: revisedBytes}})
		if err != nil {
			t.Fatal(err)
		}
		if got := out1.Session.Metadata["draft_sha256"]; got != wantSHA {
			t.Fatalf("draft_sha256 = %s, want revised SHA %s", got, wantSHA)
		}

		_ = approvals.Record(HumanApproval{
			ApprovalID:   "appr-rev-1",
			WorkstreamID: ws.WorkstreamID,
			DraftSHA256:  wantSHA,
			Status:       ApprovalApproved,
			ApprovedBy:   "editor-carol",
		})
		out2, err := deliverable.Run(context.Background(), reg, newTestWorkstream(t, "ws-revise", "run-2", ContentSpec{Title: "Release Post"}), nil)
		if err != nil {
			t.Fatalf("approved revised run failed: %v", err)
		}
		gotBytes, err := os.ReadFile(filepath.Join(out2.Ship.Metadata["bundle_dir"], "draft.md"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, revisedBytes) {
			t.Fatalf("bundle draft.md = %q, want revised bytes %q", gotBytes, revisedBytes)
		}
	})

	t.Run("editorial_review_failure_stops_at_gate", func(t *testing.T) {
		notifier := &stubNotifier{}
		publisher := &stubPublisher{}
		adapter := &Adapter{
			Config:     Config{WorkspaceRoot: t.TempDir()},
			Researcher: &stubResearcher{},
			Drafter:    &stubDrafter{},
			Reviewer: &stubReviewer{
				fn: func(_ context.Context, _ deliverable.WorkstreamContext, _ ContentSpec, _ deliverable.Workspace, _ ResearchOutput, _ DraftOutput) (ReviewOutput, error) {
					return ReviewOutput{
						Approved: false,
						Summary:  "Unsupported claims lack citations",
					}, nil
				},
			},
			Approvals: NewMemoryApprovalStore(),
			Notifier:  notifier,
			Publisher: publisher,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := newTestWorkstream(t, "ws-review-fail", "run-1", ContentSpec{Title: "Unverified Post"})
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("review failure err = %v, want ErrGateFailed", err)
		}
		if out.Gate.GateName != GateEditorialReview || out.Gate.NeedsHuman {
			t.Fatalf("unexpected gate result: %+v", out.Gate)
		}
		if len(notifier.snapshot()) != 0 || len(publisher.snapshot()) != 0 {
			t.Fatalf("review failure must not notify human approver or publish")
		}
	})

	t.Run("quota_stop_halts_pipeline", func(t *testing.T) {
		for _, stage := range []string{StageResearch, StageDraft, StageReview} {
			t.Run(stage, func(t *testing.T) {
				adapter := &Adapter{
					Config:     Config{WorkspaceRoot: t.TempDir()},
					Researcher: &stubResearcher{},
					Drafter:    &stubDrafter{},
					Reviewer:   &stubReviewer{},
					Approvals:  NewMemoryApprovalStore(),
					Publisher:  &stubPublisher{},
				}
				switch stage {
				case StageResearch:
					adapter.Researcher = &stubResearcher{fn: func(context.Context, deliverable.WorkstreamContext, ContentSpec, deliverable.Workspace) (ResearchOutput, error) {
						return ResearchOutput{StopReason: "quota_exceeded"}, nil
					}}
				case StageDraft:
					adapter.Drafter = &stubDrafter{fn: func(context.Context, deliverable.WorkstreamContext, ContentSpec, deliverable.Workspace, ResearchOutput) (DraftOutput, error) {
						return DraftOutput{StopReason: "runaway_loop"}, nil
					}}
				case StageReview:
					adapter.Reviewer = &stubReviewer{fn: func(context.Context, deliverable.WorkstreamContext, ContentSpec, deliverable.Workspace, ResearchOutput, DraftOutput) (ReviewOutput, error) {
						return ReviewOutput{StopReason: "quota_exceeded"}, nil
					}}
				}
				reg := deliverable.NewRegistry()
				_ = reg.Register(adapter)
				_, err := deliverable.Run(context.Background(), reg, newTestWorkstream(t, "ws-quota-"+stage, "run-1", ContentSpec{Title: "Quota Test"}), nil)
				if !errors.Is(err, deliverable.ErrQuotaStopped) {
					t.Fatalf("stage %s quota stop err = %v, want ErrQuotaStopped", stage, err)
				}
				if kind := hatchet.Classify(err); kind != hatchet.ErrorKindQuota || !hatchet.ShouldNotRetry(kind) {
					t.Fatalf("hatchet classification = %q, want quota_stopped", kind)
				}
			})
		}
	})
}

func TestMultiFileArtifactBundleAndCorruptionDetection(t *testing.T) {
	approvals := NewMemoryApprovalStore()
	publisher := &stubPublisher{}
	bundleRoot := t.TempDir()
	files := []DraftFile{
		{Path: "draft.md", ContentType: "text/markdown", Content: []byte("# Launch Post\n\nMain article body.\n")},
		{Path: "social/thread.md", ContentType: "text/markdown", Content: []byte("1/ We shipped content deliverables!\n")},
		{Path: "metadata/seo.json", ContentType: "application/json", Content: []byte(`{"slug":"launch-post"}`)},
	}

	adapter := &Adapter{
		Config: Config{
			WorkspaceRoot: t.TempDir(),
			BundleRoot:    bundleRoot,
		},
		Researcher: &stubResearcher{},
		Drafter: &stubDrafter{
			fn: func(_ context.Context, _ deliverable.WorkstreamContext, _ ContentSpec, _ deliverable.Workspace, _ ResearchOutput) (DraftOutput, error) {
				return DraftOutput{Files: files}, nil
			},
		},
		Reviewer:  &stubReviewer{},
		Approvals: approvals,
		Publisher: publisher,
	}

	wantSHA, err := ComputeDraftSHA256(files)
	if err != nil {
		t.Fatal(err)
	}
	if err := approvals.Record(HumanApproval{
		ApprovalID:   "appr-multi-1",
		WorkstreamID: "ws-multi",
		DraftSHA256:  wantSHA,
		Status:       ApprovalApproved,
		ApprovedBy:   "editor-dan",
	}); err != nil {
		t.Fatal(err)
	}

	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)
	out, err := deliverable.Run(context.Background(), reg, newTestWorkstream(t, "ws-multi", "run-1", ContentSpec{
		ContentID: "multi-launch",
		Title:     "Multi-File Launch",
		Channel:   "newsletter",
	}), nil)
	if err != nil {
		t.Fatalf("multi-file run failed: %v", err)
	}

	bundleDir := out.Ship.Metadata["bundle_dir"]
	if rel, err := filepath.Rel(bundleRoot, bundleDir); err != nil || rel == ".." {
		t.Fatalf("bundleDir %q not inside BundleRoot %q", bundleDir, bundleRoot)
	}
	manifest, err := VerifyArtifactBundle(bundleDir)
	if err != nil {
		t.Fatalf("VerifyArtifactBundle: %v", err)
	}
	if len(manifest.Files) != 3 || manifest.DraftSHA256 != wantSHA {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}

	// Mutating any bundle file must be caught by VerifyArtifactBundle.
	if err := os.WriteFile(filepath.Join(bundleDir, "social", "thread.md"), []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyArtifactBundle(bundleDir); !errors.Is(err, ErrBundleCorrupt) {
		t.Fatalf("corrupted bundle file err = %v, want ErrBundleCorrupt", err)
	}

	// Restoring file and injecting an extra untracked file must also be caught.
	if err := os.WriteFile(filepath.Join(bundleDir, "social", "thread.md"), files[1].Content, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, "extra.txt"), []byte("untracked"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyArtifactBundle(bundleDir); !errors.Is(err, ErrBundleCorrupt) {
		t.Fatalf("extra bundle file err = %v, want ErrBundleCorrupt", err)
	}

	// Duplicate entries in manifest.json must not mask an extra untracked file.
	dupManifest := manifest
	dupManifest.Files = append(slices.Clone(manifest.Files), manifest.Files[0])
	dupManifest.DraftSHA256 = computeDigestFromEntries(dupManifest.Files)
	dupManifest.Approval.DraftSHA256 = dupManifest.DraftSHA256
	dupBytes, err := json.MarshalIndent(dupManifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, manifestFileName), dupBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyArtifactBundle(bundleDir); !errors.Is(err, ErrBundleCorrupt) {
		t.Fatalf("duplicate manifest entry err = %v, want ErrBundleCorrupt", err)
	}
}

func TestSpecValidationAndPathContainment(t *testing.T) {
	adapter := &Adapter{
		Config:     Config{WorkspaceRoot: t.TempDir()},
		Researcher: &stubResearcher{},
		Drafter:    &stubDrafter{},
		Reviewer:   &stubReviewer{},
		Approvals:  NewMemoryApprovalStore(),
		Publisher:  &stubPublisher{},
	}

	badSpecs := []ContentSpec{
		{Title: ""},
		{Title: "Traversal", TargetPath: "../escape.md"},
		{Title: "Absolute", TargetPath: "/etc/passwd"},
		{Title: "Reserved", TargetPath: "manifest.json"},
		{Title: "Backslash", TargetPath: `sub\draft.md`},
		{Title: "BadID", ContentID: "../bad"},
	}
	for i, sp := range badSpecs {
		ws := newTestWorkstream(t, fmt.Sprintf("ws-bad-%d", i), "run-1", sp)
		if _, err := adapter.PrepareWorkspace(context.Background(), ws); err == nil {
			t.Fatalf("case %d (%+v): expected PrepareWorkspace validation error", i, sp)
		}
	}

	// Workspace escaping configured WorkspaceRoot must be rejected in ExecuteSession/VerifyGate/ShipDeliverable.
	ws := newTestWorkstream(t, "ws-escape", "run-1", ContentSpec{Title: "Containment Test"})
	outsideSpace := deliverable.Workspace{RootDir: t.TempDir()}
	if _, err := adapter.ExecuteSession(context.Background(), ws, outsideSpace); err == nil {
		t.Fatalf("ExecuteSession must reject workspace escaping WorkspaceRoot")
	}
	if _, err := adapter.VerifyGate(context.Background(), ws, outsideSpace, deliverable.SessionResult{}); err == nil {
		t.Fatalf("VerifyGate must reject workspace escaping WorkspaceRoot")
	}
	if _, err := adapter.ShipDeliverable(context.Background(), ws, outsideSpace, deliverable.SessionResult{}, deliverable.GateResult{Passed: true}); err == nil {
		t.Fatalf("ShipDeliverable must reject workspace escaping WorkspaceRoot")
	}
}

func TestHatchetWorkflowRegistrationAndStepExecution(t *testing.T) {
	// 1. Verify Hatchet v1 workflow definition and AdminService registration.
	if err := RegisterWorkflow(context.Background(), nil); err == nil {
		t.Fatalf("RegisterWorkflow(nil) must fail")
	}
	if _, err := Steps(nil); err == nil {
		t.Fatalf("Steps(nil) must fail")
	}
	if _, err := Steps(deliverable.NewRegistry()); !errors.Is(err, deliverable.ErrUnknownAdapter) {
		t.Fatalf("Steps(emptyRegistry) err = %v, want ErrUnknownAdapter", err)
	}
	admin := &mockAdminService{}
	if err := RegisterWorkflow(context.Background(), admin); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}
	if len(admin.workflows) != 1 {
		t.Fatalf("registered workflows = %d, want 1", len(admin.workflows))
	}
	wf := admin.workflows[0]
	if wf.GetName() != WorkflowName {
		t.Fatalf("workflow name = %q, want %q", wf.GetName(), WorkflowName)
	}
	if !slices.Equal(wf.GetEventTriggers(), []string{EventContentRequested}) {
		t.Fatalf("event triggers = %v, want [%s]", wf.GetEventTriggers(), EventContentRequested)
	}
	if len(wf.GetConcurrencyArr()) != 1 || wf.GetConcurrencyArr()[0].GetExpression() != "input.content_id" {
		t.Fatalf("unexpected concurrency config: %+v", wf.GetConcurrencyArr())
	}
	if len(wf.GetTasks()) != 4 {
		t.Fatalf("tasks count = %d, want 4", len(wf.GetTasks()))
	}
	wantActions := []string{
		"content:prepare_workspace",
		"content:execute_session",
		"content:verify_gate",
		"content:ship_deliverable",
	}
	for i, want := range wantActions {
		if got := wf.GetTasks()[i].GetAction(); got != want {
			t.Fatalf("task[%d].Action = %q, want %q", i, got, want)
		}
	}
	if !wf.GetTasks()[2].GetIsDurable() {
		t.Fatalf("content:verify_gate task must be durable for HITL wait")
	}
	if !slices.Equal(wf.GetTasks()[2].GetParents(), []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession}) {
		t.Fatalf("verify_gate parents = %v", wf.GetTasks()[2].GetParents())
	}
	if !slices.Equal(wf.GetTasks()[3].GetParents(), []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate}) {
		t.Fatalf("ship_deliverable parents = %v", wf.GetTasks()[3].GetParents())
	}

	// 2. Register content:* steps alongside engineering:* and ops:* with zero collisions.
	approvals := NewMemoryApprovalStore()
	publisher := &stubPublisher{}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(&engineering.Adapter{}); err != nil {
		t.Fatal(err)
	}
	if err := deliverables.Register(&ops.Adapter{}); err != nil {
		t.Fatal(err)
	}
	if err := deliverables.Register(&Adapter{
		Config:     Config{WorkspaceRoot: t.TempDir()},
		Researcher: &stubResearcher{},
		Drafter:    &stubDrafter{},
		Reviewer:   &stubReviewer{},
		Approvals:  approvals,
		Publisher:  publisher,
	}); err != nil {
		t.Fatal(err)
	}

	engSteps, err := hatchet.EngineerSteps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	opsSteps, err := ops.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	contentSteps, err := Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}

	stepReg := hatchet.NewRegistry()
	if err := stepReg.Register(engSteps...); err != nil {
		t.Fatalf("register engineering steps: %v", err)
	}
	if err := stepReg.Register(opsSteps...); err != nil {
		t.Fatalf("register ops steps: %v", err)
	}
	if err := stepReg.Register(contentSteps...); err != nil {
		t.Fatalf("register content steps alongside engineering and ops: %v", err)
	}

	// 3. Execute content:* steps end-to-end through hatchet.Registry.
	ctx := context.Background()
	stepIn := hatchet.StepInput{
		WorkerID:      "worker-gpu-1-dev",
		WorkflowRunID: "wf-content-run-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-hatchet-content", DeployEnv: "dev"},
		Payload: map[string]any{
			"input": map[string]any{
				"content_id": "hatchet-guide",
				"title":      "Content Workflow Guide",
				"channel":    "docs",
			},
		},
		Parents: map[string]any{},
	}

	runStep := func(action string, in hatchet.StepInput) any {
		t.Helper()
		st, ok := stepReg.Get(action)
		if !ok {
			t.Fatalf("missing step %q", action)
		}
		out, serr := st.Run(ctx, in)
		if serr != nil {
			t.Fatalf("step %s failed: %v", action, serr)
		}
		return out
	}

	wsOut := runStep(hatchet.Action(Kind, deliverable.StepPrepareWorkspace), stepIn)
	stepIn.Parents[deliverable.StepPrepareWorkspace] = toGenericMap(t, wsOut)

	sessOut := runStep(hatchet.Action(Kind, deliverable.StepExecuteSession), stepIn)
	sessMap := toGenericMap(t, sessOut)
	stepIn.Parents[deliverable.StepExecuteSession] = sessMap

	// Before approval: content:verify_gate returns NeedsHuman=true.
	gatePausedOut := runStep(hatchet.Action(Kind, deliverable.StepVerifyGate), stepIn)
	gatePausedMap := toGenericMap(t, gatePausedOut)
	if gatePausedMap["needs_human"] != true || gatePausedMap["passed"] == true {
		t.Fatalf("content:verify_gate without approval = %+v, want needs_human=true passed=false", gatePausedMap)
	}

	// Invoking content:ship_deliverable with the paused gate must fail closed with ErrHumanWait.
	stepIn.Parents[deliverable.StepVerifyGate] = gatePausedMap
	shipStep, ok := stepReg.Get(hatchet.Action(Kind, deliverable.StepShipDeliverable))
	if !ok {
		t.Fatal("missing content:ship_deliverable step")
	}
	if _, serr := shipStep.Run(ctx, stepIn); !errors.Is(serr, deliverable.ErrHumanWait) {
		t.Fatalf("content:ship_deliverable with paused gate err = %v, want ErrHumanWait", serr)
	}
	if len(publisher.snapshot()) != 0 {
		t.Fatalf("publisher must not be invoked while HITL gate is paused")
	}

	// Record exact-SHA human approval, re-run content:verify_gate, then run content:ship_deliverable.
	sessMeta, _ := sessMap["metadata"].(map[string]any)
	draftSHA, _ := sessMeta["draft_sha256"].(string)
	if draftSHA == "" {
		t.Fatalf("missing draft_sha256 in session metadata: %+v", sessMap)
	}
	if err := approvals.Record(HumanApproval{
		ApprovalID:   "appr-hatchet-1",
		WorkstreamID: "ws-hatchet-content",
		DraftSHA256:  draftSHA,
		Status:       ApprovalApproved,
		ApprovedBy:   "editor-erin",
	}); err != nil {
		t.Fatal(err)
	}

	gateApprovedOut := runStep(hatchet.Action(Kind, deliverable.StepVerifyGate), stepIn)
	gateApprovedMap := toGenericMap(t, gateApprovedOut)
	if gateApprovedMap["passed"] != true || gateApprovedMap["needs_human"] == true {
		t.Fatalf("content:verify_gate after approval = %+v, want passed=true needs_human=false", gateApprovedMap)
	}
	stepIn.Parents[deliverable.StepVerifyGate] = gateApprovedMap

	shipOut := runStep(hatchet.Action(Kind, deliverable.StepShipDeliverable), stepIn)
	shipMap := toGenericMap(t, shipOut)
	if shipMap["shipped"] != true {
		t.Fatalf("content:ship_deliverable output = %+v, want shipped=true", shipMap)
	}
	pubs := publisher.snapshot()
	if len(pubs) != 1 || pubs[0].DraftSHA256 != draftSHA {
		t.Fatalf("expected 1 publish call matching %s, got %+v", draftSHA, pubs)
	}
	if _, err := VerifyArtifactBundle(pubs[0].BundleDir); err != nil {
		t.Fatalf("VerifyArtifactBundle after Hatchet flow: %v", err)
	}
}

func TestConcurrentWorkstreamsRaceSafe(t *testing.T) {
	approvals := NewMemoryApprovalStore()
	publisher := &stubPublisher{}
	notifier := &stubNotifier{}
	adapter := &Adapter{
		Config: Config{
			WorkspaceRoot: t.TempDir(),
			BundleRoot:    t.TempDir(),
		},
		Researcher: &stubResearcher{},
		Drafter:    &stubDrafter{},
		Reviewer:   &stubReviewer{},
		Approvals:  approvals,
		Notifier:   notifier,
		Publisher:  publisher,
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	const workers = 12
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := range workers {
		wg.Go(func() {
			wsID := fmt.Sprintf("ws-concurrent-%d", i)
			spec := ContentSpec{
				ContentID: fmt.Sprintf("article-%d", i),
				Title:     fmt.Sprintf("Concurrent Article %d", i),
				Channel:   "blog",
			}
			out1, err := deliverable.Run(context.Background(), reg, newTestWorkstream(t, wsID, "run-1", spec), nil)
			if !errors.Is(err, deliverable.ErrHumanWait) {
				errs <- fmt.Errorf("worker %d attempt 1: got err=%v, want ErrHumanWait", i, err)
				return
			}
			draftSHA := out1.Session.Metadata["draft_sha256"]
			if err := approvals.Record(HumanApproval{
				ApprovalID:   fmt.Sprintf("appr-%d", i),
				WorkstreamID: wsID,
				DraftSHA256:  draftSHA,
				Status:       ApprovalApproved,
				ApprovedBy:   "editor-concurrent",
			}); err != nil {
				errs <- fmt.Errorf("worker %d record approval: %w", i, err)
				return
			}
			out2, err := deliverable.Run(context.Background(), reg, newTestWorkstream(t, wsID, "run-2", spec), nil)
			if err != nil {
				errs <- fmt.Errorf("worker %d attempt 2: %w", i, err)
				return
			}
			if _, err := VerifyArtifactBundle(out2.Ship.Metadata["bundle_dir"]); err != nil {
				errs <- fmt.Errorf("worker %d verify bundle: %w", i, err)
				return
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := len(publisher.snapshot()); got != workers {
		t.Fatalf("published count = %d, want %d", got, workers)
	}
}

func toGenericMap(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}
