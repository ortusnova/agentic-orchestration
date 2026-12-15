package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

type fakeDiffInspector struct {
	diff  PRDiff
	err   error
	calls int
}

func (f *fakeDiffInspector) InspectPRDiff(_ context.Context, _ StorySpec, _ PullRequest, _ string) (PRDiff, error) {
	f.calls++
	if f.err != nil {
		return PRDiff{}, f.err
	}
	return f.diff, nil
}

type fakeAdversarialReviewer struct {
	res      AdversarialReviewResult
	err      error
	calls    int
	lastReqs []AdversarialReviewRequest
}

func (f *fakeAdversarialReviewer) Review(_ context.Context, req AdversarialReviewRequest) (AdversarialReviewResult, error) {
	f.calls++
	f.lastReqs = append(f.lastReqs, req)
	if f.err != nil {
		return AdversarialReviewResult{}, f.err
	}
	return f.res, nil
}

type mapWorkClassResolver struct {
	classes map[string]workclass.WorkClass
}

func (m mapWorkClassResolver) ResolveWorkClass(_ context.Context, id string) (workclass.WorkClass, bool, error) {
	wc, ok := m.classes[id]
	return wc, ok, nil
}

func autonomousFeatureWorkClass() *workclass.WorkClass {
	return &workclass.WorkClass{
		ID:                 workclass.PresetAutonomousFeature,
		DeliverableAdapter: workclass.AdapterEngineering,
		Gates: workclass.Gates{
			PreExecute: workclass.GateAuto,
			Ship:       workclass.GateAutoMergeMain,
		},
		VerificationBar: workclass.VerificationBar{
			RequireTests:             true,
			RequireLint:              true,
			RequireCI:                true,
			RequireCriteriaReview:    true,
			RequireAdversarialReview: true,
			RequireDevVMProof:        true,
			RequiredChecks:           []string{"adversarial_review", "dev_proof"},
		},
		Scope: workclass.Scope{
			Repos:          []string{"ortusnova/agentic-orchestration"},
			ProtectedPaths: append(workclass.MandatoryProtectedPaths(), "deploy/prod/**"),
		},
		Escalation: workclass.Escalation{
			OnFailure:      workclass.EscalationHumanReview,
			OnPolicyDenial: workclass.EscalationHumanReview,
		},
	}
}

func archBoundaryWorkClass() *workclass.WorkClass {
	return &workclass.WorkClass{
		ID:                 workclass.PresetArchBoundary,
		DeliverableAdapter: workclass.AdapterEngineering,
		Gates: workclass.Gates{
			PreExecute: workclass.GateSignedApproval,
			Ship:       workclass.GateSignedApproval,
		},
		VerificationBar: workclass.VerificationBar{
			RequireTests:             true,
			RequireLint:              true,
			RequireCI:                true,
			RequireCriteriaReview:    true,
			RequireAdversarialReview: true,
		},
		Scope: workclass.Scope{
			ProtectedPaths: workclass.MandatoryProtectedPaths(),
		},
		Escalation: workclass.Escalation{
			OnFailure:      workclass.EscalationHumanReview,
			OnPolicyDenial: workclass.EscalationHalt,
		},
	}
}

func greenWorkClassEvidence() GateEvidence {
	return GateEvidence{
		CIStatus:           "passed",
		TestsPassed:        true,
		LintPassed:         true,
		CriteriaPassed:     true,
		LiveProofPassed:    true,
		LiveProofRef:       "dev-vm://proof/run-123",
		PullRequestNumber:  42,
		PullRequestURL:     "https://github.com/ortusnova/agentic-orchestration/pull/42",
		VerificationOutput: "go test -race ./...: ok\ngolangci-lint: 0 issues\ndev-vm proof: passed",
		Checks: map[string]string{
			"dev_proof": "passed",
		},
	}
}

// TestWorkClassAutonomousFeatureAutoMergeHappyPath verifies scenario (1):
// happy-path autonomous-feature (and ops-repair) auto-merge to main after CI,
// cross-model adversarial review via the control-plane LLM gateway "review"
// alias, and dev/VM proof, with structured proof metadata recorded and metal
// prod Flux pins left untouched.
func TestWorkClassAutonomousFeatureAutoMergeHappyPath(t *testing.T) {
	var (
		mu             sync.Mutex
		gotModel       string
		gotAuth        string
		gotUserContent string
		gatewayCalls   int
	)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != DefaultGatewayChatPath || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Model    string `json:"model"`
			Stream   bool   `json:"stream"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gatewayCalls++
		gotModel = req.Model
		gotAuth = r.Header.Get("Authorization")
		if len(req.Messages) >= 2 {
			gotUserContent = req.Messages[1].Content
		}
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "rev-gw-001",
			"model": "review",
			"choices": [{
				"message": {
					"role": "assistant",
					"content": "{\"passed\": true, \"summary\": \"clean diff, tests and dev proof verified\", \"findings\": [{\"severity\": \"info\", \"file\": \"worker-daemon/internal/deliverable/engineering/feature.go\", \"line\": 12, \"rule\": \"style\", \"message\": \"good test coverage\"}]}"
				}
			}]
		}`))
	}))
	defer gateway.Close()

	tokenFile := filepath.Join(t.TempDir(), "gateway-token")
	writeFile(t, tokenFile, "gw-secret-token\n")

	scm := &fakeSCM{}
	diffs := &fakeDiffInspector{
		diff: PRDiff{
			HeadSHA: "head-auto-1",
			Files: []workclass.DiffEntry{
				{Operation: workclass.DiffAdd, Path: "worker-daemon/internal/deliverable/engineering/feature.go"},
				{Operation: workclass.DiffAdd, Path: "worker-daemon/internal/deliverable/engineering/feature_test.go"},
			},
			Patch: "+func Feature() bool { return true }\n",
		},
	}
	adapter := &Adapter{
		Workspaces: &fakeWorkspaces{},
		Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-auto-1", HeadSHA: "head-auto-1", Branch: "feat/auto-1", Summary: "implemented feature"}},
		Gates:      &fakeGates{ev: greenWorkClassEvidence()},
		SCM:        scm,
		Diffs:      diffs,
		Reviewer: &GatewayAdversarialReviewer{
			BaseURL:   gateway.URL,
			TokenFile: tokenFile,
			HTTP:      gateway.Client(),
		},
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-auto-1",
		RunID:        "run-auto-1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
		WorkerID:     "worker-dev-1",
		Attempt:      1,
		Input: mustJSON(t, StorySpec{
			StoryID:            "ONS-901",
			Repository:         "ortusnova/agentic-orchestration",
			BaseBranch:         "main",
			Branch:             "feat/auto-1",
			Title:              "Autonomous feature",
			AcceptanceCriteria: "Implement Feature() returning true with unit tests.",
			WorkClass:          autonomousFeatureWorkClass(),
		}),
	}

	out, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil {
		t.Fatalf("autonomous-feature Run failed: %v", err)
	}
	if scm.opened != 1 || scm.merged != 1 {
		t.Fatalf("expected 1 PR open and 1 auto-merge, got opened=%d merged=%d", scm.opened, scm.merged)
	}
	if diffs.calls < 2 {
		t.Fatalf("expected PR diff inspection in both verify_gate and ship_deliverable, got %d calls", diffs.calls)
	}
	if out.Ship.CommitSHA != "merge-sha-999" || out.Ship.Metadata["merged"] != "true" {
		t.Fatalf("unexpected ship result: %+v", out.Ship)
	}
	for k, want := range map[string]string{
		"work_class":                workclass.PresetAutonomousFeature,
		"ship_gate":                 string(workclass.GateAutoMergeMain),
		"target_branch":             "main",
		"ci_status":                 "passed",
		"adversarial_review_status": "passed",
		"adversarial_review_model":  DefaultAdversarialReviewModel,
		"adversarial_review_id":     "rev-gw-001",
		"live_proof_passed":         "true",
		"live_proof_ref":            "dev-vm://proof/run-123",
		"protected_paths_checked":   "true",
		"protected_paths_clean":     "true",
		"prod_flux_pins_untouched":  "true",
	} {
		if got := out.Ship.Metadata[k]; got != want {
			t.Errorf("ship.Metadata[%q] = %q, want %q", k, got, want)
		}
	}
	var proof map[string]any
	if err := json.Unmarshal([]byte(out.Ship.Metadata["proof_bundle"]), &proof); err != nil {
		t.Fatalf("proof_bundle is not valid JSON: %v (%q)", err, out.Ship.Metadata["proof_bundle"])
	}
	if proof["merge_sha"] != "merge-sha-999" || proof["prod_flux_pins_untouched"] != true {
		t.Fatalf("unexpected proof_bundle contents: %+v", proof)
	}

	mu.Lock()
	defer mu.Unlock()
	if gatewayCalls != 1 {
		t.Fatalf("gateway calls = %d, want 1", gatewayCalls)
	}
	if gotModel != DefaultAdversarialReviewModel {
		t.Fatalf("gateway model alias = %q, want %q", gotModel, DefaultAdversarialReviewModel)
	}
	if gotAuth != "Bearer gw-secret-token" {
		t.Fatalf("gateway Authorization = %q, want Bearer token", gotAuth)
	}
	for _, needle := range []string{"Implement Feature()", "+func Feature()", "dev-vm proof: passed"} {
		if !strings.Contains(gotUserContent, needle) {
			t.Errorf("adversarial review prompt missing %q", needle)
		}
	}
}

func TestWorkClassOpsRepairAutoMergeAndResolverAndBranchGuard(t *testing.T) {
	opsAuto := workclass.WorkClass{
		ID:                 workclass.PresetOpsRepair,
		DeliverableAdapter: workclass.AdapterEngineering,
		Gates: workclass.Gates{
			PreExecute: workclass.GateAuto,
			Ship:       workclass.GateAutoMergeMain,
		},
		VerificationBar: workclass.VerificationBar{
			RequireCI:                true,
			RequireAdversarialReview: true,
			RequireDevVMProof:        true,
		},
		Scope: workclass.Scope{ProtectedPaths: workclass.MandatoryProtectedPaths()},
	}
	scm := &fakeSCM{}
	adapter := &Adapter{
		Workspaces:  &fakeWorkspaces{},
		Sessions:    &fakeSessions{out: ExecutionOutput{SessionID: "s-ops", HeadSHA: "head-ops", Branch: "fix/ops-1"}},
		Gates:       &fakeGates{ev: greenWorkClassEvidence()},
		SCM:         scm,
		Diffs:       &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-ops", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/internal/hostinfo/probe.go"}}}},
		Reviewer:    &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review", ReviewID: "rev-ops"}},
		WorkClasses: mapWorkClassResolver{classes: map[string]workclass.WorkClass{workclass.PresetOpsRepair: opsAuto}},
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)

	// Resolve WorkClass via WorkstreamContext label.
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-ops-1",
		RunID:        "run-ops-1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
		Labels:       map[string]string{"work_class": workclass.PresetOpsRepair},
		Input: mustJSON(t, StorySpec{
			StoryID:    "ONS-902",
			Repository: "ortusnova/agentic-orchestration",
			BaseBranch: "main",
			Branch:     "fix/ops-1",
			Title:      "Ops repair",
		}),
	}
	out, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil || out.Ship.Metadata["merged"] != "true" || scm.merged != 1 {
		t.Fatalf("ops-repair auto-merge failed: out=%+v err=%v merged=%d", out, err, scm.merged)
	}

	// auto_merge_main must refuse merging to a non-main target branch.
	scm.merged = 0
	wsNonMain := ws
	wsNonMain.Input = mustJSON(t, StorySpec{
		StoryID:    "ONS-902",
		Repository: "ortusnova/agentic-orchestration",
		BaseBranch: "release/v1",
		Branch:     "fix/ops-1",
		Title:      "Ops repair non-main",
	})
	if _, err := deliverable.Run(context.Background(), reg, wsNonMain, nil); !errors.Is(err, deliverable.ErrGateFailed) {
		t.Fatalf("auto_merge_main targeting non-main branch must fail closed, got %v", err)
	}
	if scm.merged != 0 {
		t.Fatal("MergePullRequest must not run when base_branch != main for auto_merge_main")
	}

	// Missing dev/VM proof must block auto-merge.
	noProofEv := greenWorkClassEvidence()
	noProofEv.LiveProofPassed = false
	noProofEv.Checks = nil
	adapter.Gates = &fakeGates{ev: noProofEv}
	if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrGateFailed) {
		t.Fatalf("missing dev/VM proof must block shipping with ErrGateFailed, got %v", err)
	}
	if scm.merged != 0 {
		t.Fatal("MergePullRequest must not run when dev/VM proof is missing")
	}
}

// TestWorkClassBlockingAdversarialReviewPreventsMerge verifies scenario (2):
// blocking adversarial-review findings prevent shipping/merge, fail closed on
// contradictory or malformed gateway output, and support bounded rework / human escalation.
func TestWorkClassBlockingAdversarialReviewPreventsMerge(t *testing.T) {
	t.Run("gateway_blocking_finding_blocks_merge", func(t *testing.T) {
		gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id": "rev-block-1",
				"model": "review",
				"choices": [{
					"message": {
						"role": "assistant",
						"content": "` + "```json\\n{\\\"passed\\\": false, \\\"summary\\\": \\\"race condition in handler\\\", \\\"findings\\\": [{\\\"severity\\\": \\\"blocking\\\", \\\"file\\\": \\\"worker-daemon/internal/deliverable/engineering/feature.go\\\", \\\"line\\\": 44, \\\"rule\\\": \\\"concurrency\\\", \\\"message\\\": \\\"unsynchronized map write\\\"}]}\\n```" + `"
					}
				}]
			}`))
		}))
		defer gateway.Close()

		scm := &fakeSCM{}
		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-blk", HeadSHA: "head-blk", Branch: "feat/blk"}},
			Gates:      &fakeGates{ev: greenWorkClassEvidence()},
			SCM:        scm,
			Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-blk", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/internal/deliverable/engineering/feature.go"}}}},
			Reviewer:   &GatewayAdversarialReviewer{BaseURL: gateway.URL + "/v1/llm", HTTP: gateway.Client()},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-blk",
			RunID:        "run-blk",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Attempt:      1,
			Input: mustJSON(t, StorySpec{
				StoryID:    "ONS-910",
				Repository: "ortusnova/agentic-orchestration",
				Branch:     "feat/blk",
				WorkClass:  autonomousFeatureWorkClass(),
			}),
		}
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("blocking finding must fail with ErrGateFailed, got %v", err)
		}
		if scm.opened != 0 || scm.merged != 0 {
			t.Fatalf("blocking finding must prevent shipping/merge: opened=%d merged=%d", scm.opened, scm.merged)
		}
		if out.Gate.Evidence["adversarial_review_status"] != "failed" || out.Gate.Evidence["adversarial_review_blocking_count"] != "1" {
			t.Fatalf("unexpected gate evidence: %+v", out.Gate.Evidence)
		}
	})

	t.Run("contradictory_passed_true_with_blocking_finding_fails_closed", func(t *testing.T) {
		res, err := ParseAdversarialReviewResponse(
			`{"passed": true, "summary": "looks ok", "findings": [{"severity": "blocking", "message": "SQL injection"}]}`,
			"review", "rev-contradict",
		)
		if err != nil {
			t.Fatalf("unexpected parse error: %v", err)
		}
		if res.EffectivePassed() || res.Passed {
			t.Fatalf("contradictory passed=true with blocking finding must fail closed: %+v", res)
		}
	})

	t.Run("malformed_gateway_output_and_error_redaction_fail_closed", func(t *testing.T) {
		if _, err := ParseAdversarialReviewResponse(`not json at all`, "review", "rev-bad"); err == nil {
			t.Fatal("malformed review JSON must fail closed")
		}
		if _, err := ParseAdversarialReviewResponse(`{"summary":"missing passed"}`, "review", "rev-bad"); err == nil {
			t.Fatal("review JSON missing passed field must fail closed")
		}
		errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "denied for secret-review-token-xyz", http.StatusUnauthorized)
		}))
		defer errSrv.Close()
		rev := &GatewayAdversarialReviewer{BaseURL: errSrv.URL, BearerToken: "secret-review-token-xyz", HTTP: errSrv.Client()}
		_, err := rev.Review(context.Background(), AdversarialReviewRequest{StoryID: "ONS-911", ModelAlias: "review"})
		if err == nil {
			t.Fatal("expected error on HTTP 401")
		}
		if strings.Contains(err.Error(), "secret-review-token-xyz") {
			t.Fatalf("gateway error leaked bearer token: %v", err)
		}
	})

	t.Run("bounded_rework_then_human_escalation", func(t *testing.T) {
		wc := autonomousFeatureWorkClass()
		wc.VerificationBar.MaxReworkAttempts = 2
		wc.Escalation.OnFailure = workclass.EscalationHumanReview

		scm := &fakeSCM{}
		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-rw", HeadSHA: "head-rw", Branch: "feat/rw"}},
			Gates:      &fakeGates{ev: greenWorkClassEvidence()},
			SCM:        scm,
			Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-rw", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/internal/deliverable/engineering/feature.go"}}}},
			Reviewer: &fakeAdversarialReviewer{res: AdversarialReviewResult{
				Passed:     false,
				ModelAlias: "review",
				Summary:    "missing edge case check",
				Findings:   []ReviewFinding{{Severity: SeverityBlocking, Message: "nil pointer dereference"}},
			}},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-rw",
			RunID:        "run-rw",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Attempt:      1,
			Input: mustJSON(t, StorySpec{
				StoryID:    "ONS-912",
				Repository: "ortusnova/agentic-orchestration",
				Branch:     "feat/rw",
				WorkClass:  wc,
			}),
		}
		out1, err1 := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err1, deliverable.ErrGateFailed) || out1.Gate.Evidence["rework_eligible"] != "true" {
			t.Fatalf("attempt 1 should fail gate as rework-eligible: err=%v ev=%+v", err1, out1.Gate.Evidence)
		}

		ws.Attempt = 2
		out2, err2 := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err2, deliverable.ErrHumanWait) || !out2.Gate.NeedsHuman || out2.Gate.Evidence["rework_exhausted"] != "true" {
			t.Fatalf("attempt 2 exhausting rework bound must escalate to ErrHumanWait: err=%v gate=%+v", err2, out2.Gate)
		}
		if scm.merged != 0 {
			t.Fatal("MergePullRequest must not run after rework exhaustion")
		}
	})

	t.Run("missing_reviewer_fails_closed", func(t *testing.T) {
		scm := &fakeSCM{}
		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-nr", HeadSHA: "head-nr", Branch: "feat/nr"}},
			Gates:      &fakeGates{ev: greenWorkClassEvidence()},
			SCM:        scm,
			Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-nr", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/internal/deliverable/engineering/feature.go"}}}},
			Reviewer:   nil,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-nr", RunID: "run-nr", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-913", Repository: "ortusnova/agentic-orchestration", Branch: "feat/nr",
				WorkClass: autonomousFeatureWorkClass(),
			}),
		}
		if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("missing reviewer must fail closed with ErrGateFailed, got %v", err)
		}
		if scm.merged != 0 {
			t.Fatal("MergePullRequest must not run without reviewer")
		}
	})
}

// TestWorkClassProtectedPathsEscalateFailClosed verifies scenario (3):
// any protected_paths touch — including rename bypass attempts, cp-egress,
// nono, WorkClass policies, BOUNDARIES.md, auth/signing config, metal prod
// Flux pins, path traversal, or diff inspection failure — escalates fail-closed
// with typed ArchBoundaryEscalationError (wrapping deliverable.ErrHumanWait)
// despite green CI and passing adversarial review, in both verify_gate and
// ship_deliverable.
func TestWorkClassProtectedPathsEscalateFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		entries []workclass.DiffEntry
		diffErr error
		wantRsn workclass.DenialReason
	}{
		{
			name:    "cp_egress_quota_rules",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "control-plane/internal/egress/quota.go"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "nono_config",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "control-plane/nono/policy.json"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "egress_allowlist",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "control-plane/egress/allowlist.yaml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "repo_sortie_egress_allowlist",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: ".sortie/egress.yaml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "repo_sortie_forge_auth",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: ".sortie/forge.yaml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "nono_rollout_script",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "deploy/nono-rollout.sh"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "workclass_policy_file",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "deploy/workclass-overlay.json"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "boundaries_md",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "BOUNDARIES.md"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "auth_signing_config",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "config/allowed_signers"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "metal_prod_flux_pin",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "clusters/prod/flux-system/gotk-sync.yaml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "metal_env_manifest",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "deploy/environments/metal.yml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "overlay_protected_path",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "deploy/prod/kustomization.yaml"}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name: "rename_bypass_protected_old_path_to_harmless_new_path",
			entries: []workclass.DiffEntry{{
				Operation: workclass.DiffRename,
				OldPath:   "control-plane/internal/egress/egress.go",
				NewPath:   "worker-daemon/internal/deliverable/engineering/renamed.go",
			}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name: "rename_bypass_harmless_old_path_to_protected_new_path",
			entries: []workclass.DiffEntry{{
				Operation: workclass.DiffRename,
				OldPath:   "worker-daemon/internal/deliverable/engineering/harmless.go",
				NewPath:   "control-plane/nono/injected.json",
			}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name: "copy_bypass_from_protected_path",
			entries: []workclass.DiffEntry{{
				Operation: workclass.DiffCopy,
				OldPath:   "openspec/decisions/ONS-1/decision.json",
				NewPath:   "worker-daemon/copied.json",
			}},
			wantRsn: workclass.ReasonProtectedPath,
		},
		{
			name:    "path_traversal_attempt",
			entries: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/../../control-plane/nono/policy.json"}},
			wantRsn: workclass.ReasonPathTraversal,
		},
		{
			name:    "diff_inspection_failure",
			diffErr: errors.New("github API 503"),
			wantRsn: ReasonDiffInspectionError,
		},
	}

	for _, tc := range cases {
		t.Run("verify_gate/"+tc.name, func(t *testing.T) {
			scm := &fakeSCM{}
			adapter := &Adapter{
				Workspaces: &fakeWorkspaces{},
				Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-prot", HeadSHA: "head-prot", Branch: "feat/prot"}},
				Gates:      &fakeGates{ev: greenWorkClassEvidence()},
				SCM:        scm,
				Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-prot", Files: tc.entries}, err: tc.diffErr},
				Reviewer:   &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
			}
			reg := deliverable.NewRegistry()
			_ = reg.Register(adapter)

			ws := deliverable.WorkstreamContext{
				WorkstreamID: "ws-prot",
				RunID:        "run-prot",
				Deliverable:  Kind,
				DeployEnv:    "dev",
				Input: mustJSON(t, StorySpec{
					StoryID:    "ONS-920",
					Repository: "ortusnova/agentic-orchestration",
					Branch:     "feat/prot",
					WorkClass:  autonomousFeatureWorkClass(),
				}),
			}
			out, err := deliverable.Run(context.Background(), reg, ws, nil)
			if !errors.Is(err, deliverable.ErrHumanWait) {
				t.Fatalf("expected ErrHumanWait escalation, got %v", err)
			}
			var esc *ArchBoundaryEscalationError
			if !errors.As(err, &esc) {
				t.Fatalf("expected *ArchBoundaryEscalationError, got %T: %v", err, err)
			}
			if esc.TargetWorkClass != workclass.PresetArchBoundary || esc.Reason != tc.wantRsn {
				t.Fatalf("unexpected escalation: %+v (want target=%s reason=%s)", esc, workclass.PresetArchBoundary, tc.wantRsn)
			}
			if !out.Gate.NeedsHuman || out.Gate.GateName != workclass.PresetArchBoundary {
				t.Fatalf("expected arch-boundary human gate, got %+v", out.Gate)
			}
			if scm.opened != 0 || scm.merged != 0 {
				t.Fatalf("protected path must block shipping/merge: opened=%d merged=%d", scm.opened, scm.merged)
			}
		})

		t.Run("ship_deliverable_toctou/"+tc.name, func(t *testing.T) {
			// Simulate a direct ShipDeliverable call with green GateResult where
			// the live PR diff now touches a protected path (or diff inspection fails).
			scm := &fakeSCM{}
			adapter := &Adapter{
				Workspaces: &fakeWorkspaces{},
				SCM:        scm,
				Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-prot", Files: tc.entries}, err: tc.diffErr},
			}
			ws := deliverable.WorkstreamContext{
				WorkstreamID: "ws-prot-ship",
				RunID:        "run-prot-ship",
				Deliverable:  Kind,
				DeployEnv:    "dev",
				Input: mustJSON(t, StorySpec{
					StoryID:    "ONS-921",
					Repository: "ortusnova/agentic-orchestration",
					BaseBranch: "main",
					Branch:     "feat/prot",
					WorkClass:  autonomousFeatureWorkClass(),
				}),
			}
			greenGate := deliverable.GateResult{
				Passed:   true,
				GateName: "engineering-workclass-gates",
				Evidence: map[string]string{
					"work_class":                workclass.PresetAutonomousFeature,
					"head_sha":                  "head-prot",
					"ci_status":                 "passed",
					"tests_passed":              "true",
					"lint_passed":               "true",
					"criteria_passed":           "true",
					"live_proof_passed":         "true",
					"adversarial_review_status": "passed",
					"verification_bar_passed":   "true",
				},
			}
			shipRes, err := adapter.ShipDeliverable(
				context.Background(),
				ws,
				deliverable.Workspace{},
				deliverable.SessionResult{Metadata: map[string]string{"head_sha": "head-prot"}},
				greenGate,
			)
			if !errors.Is(err, deliverable.ErrHumanWait) {
				t.Fatalf("ShipDeliverable must fail closed with ErrHumanWait, got %v", err)
			}
			var esc *ArchBoundaryEscalationError
			if !errors.As(err, &esc) || esc.TargetWorkClass != workclass.PresetArchBoundary || esc.Reason != tc.wantRsn {
				t.Fatalf("expected *ArchBoundaryEscalationError(reason=%s), got %+v (%v)", tc.wantRsn, esc, err)
			}
			if shipRes.Shipped || shipRes.Metadata["merged"] != "false" || shipRes.Metadata["escalated_workclass"] != workclass.PresetArchBoundary {
				t.Fatalf("unexpected shipRes on fail-closed escalation: %+v", shipRes)
			}
			if scm.merged != 0 {
				t.Fatalf("MergePullRequest MUST NEVER be called on protected path or diff failure (merged=%d)", scm.merged)
			}
		})
	}
}

// TestWorkClassArchBoundaryRefusesUnsignedExecution verifies scenario (4):
// arch-boundary class refuses unapproved, draft, withdrawn, rejected, or
// non-approver execution fail-closed, and never auto-merges even when
// RBAC-approved.
func TestWorkClassArchBoundaryRefusesUnsignedExecution(t *testing.T) {
	for name, att := range map[string]*ApprovalAttestation{
		"missing":      nil,
		"no_principal": {ApprovedBy: "", Roles: []string{"approver"}, AuthMethod: "oidc", AuditID: "ab-1", Status: "approved"},
		"no_approver":  {ApprovedBy: "operator@example.com", Roles: []string{"operator"}, AuthMethod: "oidc", AuditID: "ab-2", Status: "approved"},
		"draft":        {ApprovedBy: "operator@example.com", Roles: []string{"approver"}, AuthMethod: "oidc", AuditID: "ab-3", Status: "draft"},
		"withdrawn":    {ApprovedBy: "operator@example.com", Roles: []string{"approver"}, AuthMethod: "oidc", AuditID: "ab-4", Status: "withdrawn"},
		"rejected":     {ApprovedBy: "operator@example.com", Roles: []string{"approver"}, AuthMethod: "oidc", AuditID: "ab-5", Status: "rejected"},
	} {
		t.Run("refuses_"+name, func(t *testing.T) {
			wsMgr := &fakeWorkspaces{}
			scm := &fakeSCM{}
			adapter := &Adapter{
				Workspaces: wsMgr,
				Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-ab", HeadSHA: "head-ab"}},
				Gates:      &fakeGates{ev: greenWorkClassEvidence()},
				SCM:        scm,
				Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-ab", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "control-plane/internal/egress/egress.go"}}}},
				Reviewer:   &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
			}
			reg := deliverable.NewRegistry()
			_ = reg.Register(adapter)
			ws := deliverable.WorkstreamContext{
				WorkstreamID: "ws-ab",
				RunID:        "run-ab",
				Deliverable:  Kind,
				DeployEnv:    "prod",
				Input: mustJSON(t, StorySpec{
					StoryID:    "ONS-930",
					Repository: "ortusnova/agentic-orchestration",
					Branch:     "feat/ab",
					WorkClass:  archBoundaryWorkClass(),
					Approval:   att,
				}),
			}
			if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrNotAuthorized) {
				t.Fatalf("arch-boundary (%s) must refuse with ErrNotAuthorized, got %v", name, err)
			}
			if wsMgr.seeded != 0 || scm.opened != 0 || scm.merged != 0 {
				t.Fatalf("unapproved arch-boundary must not seed workspace or touch SCM: seeded=%d opened=%d merged=%d", wsMgr.seeded, scm.opened, scm.merged)
			}
		})
	}

	t.Run("refuses_missing_attestation_even_with_human_approved_flag", func(t *testing.T) {
		adapter := &Adapter{Workspaces: &fakeWorkspaces{}}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-ab-nil", RunID: "run-ab-nil", Deliverable: Kind, DeployEnv: "prod",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-931", Repository: "ortusnova/agentic-orchestration", Branch: "feat/ab",
				WorkClass:     archBoundaryWorkClass(),
				HumanApproved: true,
			}),
		}
		if _, err := adapter.PrepareWorkspace(context.Background(), ws); !errors.Is(err, deliverable.ErrNotAuthorized) {
			t.Fatalf("arch-boundary without RBAC approval attestation must fail with ErrNotAuthorized, got %v", err)
		}
	})

	t.Run("refuses_weakened_arch_boundary_gates", func(t *testing.T) {
		weak := archBoundaryWorkClass()
		weak.Gates.PreExecute = workclass.GateAuto
		weak.Gates.Ship = workclass.GateAutoMergeMain
		adapter := &Adapter{Workspaces: &fakeWorkspaces{}}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-ab-weak", RunID: "run-ab-weak", Deliverable: Kind, DeployEnv: "prod",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-932", Repository: "ortusnova/agentic-orchestration", Branch: "feat/ab",
				WorkClass: weak,
			}),
		}
		if _, err := adapter.PrepareWorkspace(context.Background(), ws); !errors.Is(err, deliverable.ErrNotAuthorized) {
			t.Fatalf("weakened arch-boundary gates must fail closed with ErrNotAuthorized, got %v", err)
		}
	})

	t.Run("rbac_approved_arch_boundary_opens_pr_without_automerge", func(t *testing.T) {
		scm := &fakeSCM{}
		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-ab-ok", HeadSHA: "head-ab-ok", Branch: "feat/ab-ok"}},
			Gates:      &fakeGates{ev: greenWorkClassEvidence()},
			SCM:        scm,
			Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-ab-ok", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "control-plane/internal/egress/egress.go"}}}},
			Reviewer:   &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-ab-ok", RunID: "run-ab-ok", Deliverable: Kind, DeployEnv: "prod",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-933", Repository: "ortusnova/agentic-orchestration", Branch: "feat/ab-ok",
				AutoMerge: true, // even with AutoMerge requested, arch-boundary never auto-merges
				WorkClass: archBoundaryWorkClass(),
				Approval:  approvedAttestation("audit-ab-933"),
			}),
		}
		out, err := deliverable.Run(context.Background(), reg, ws, nil)
		if err != nil {
			t.Fatalf("RBAC-approved arch-boundary run failed: %v", err)
		}
		if scm.opened != 1 || scm.merged != 0 || out.Ship.Metadata["merged"] != "false" {
			t.Fatalf("RBAC-approved arch-boundary must open PR without auto-merge: opened=%d merged=%d ship=%+v", scm.opened, scm.merged, out.Ship)
		}
	})
}

// TestWorkClassDefaultBehaviorUnchangedWithoutWorkClass verifies scenario (5):
// when no WorkClass is attached, the adapter preserves RBAC-attested
// human-gated behavior without requiring Reviewer or Diffs.
func TestWorkClassDefaultBehaviorUnchangedWithoutWorkClass(t *testing.T) {
	scm := &fakeSCM{}
	adapter := &Adapter{
		Workspaces: &fakeWorkspaces{},
		Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-def", HeadSHA: "head-def", Branch: "feat/def"}},
		Gates:      &fakeGates{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true, HumanApproved: false}},
		SCM:        scm,
		// Explicitly leave Policy, WorkClasses, Reviewer, and Diffs nil.
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)

	// 1. Unattested story is refused fail-closed.
	wsUnsigned := deliverable.WorkstreamContext{
		WorkstreamID: "ws-def-1", RunID: "run-def-1", Deliverable: Kind, DeployEnv: "prod",
		Input: mustJSON(t, StorySpec{
			StoryID: "ONS-941", Repository: "ortusnova/agentic-orchestration", Branch: "feat/def",
			Approval: &ApprovalAttestation{Status: "approved", ApprovedBy: ""},
		}),
	}
	if _, err := deliverable.Run(context.Background(), reg, wsUnsigned, nil); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("default mode unattested story must fail with ErrNotAuthorized, got %v", err)
	}

	// 2. Human-gated story still parks on ErrHumanWait without shipping.
	wsHuman := deliverable.WorkstreamContext{
		WorkstreamID: "ws-def-2", RunID: "run-def-2", Deliverable: Kind, DeployEnv: "prod",
		Input: mustJSON(t, StorySpec{
			StoryID: "ONS-940", Repository: "ortusnova/agentic-orchestration", Branch: "feat/def",
			ReviewMode: "human", RequireCI: true,
			Approval: approvedAttestation("audit-940"),
		}),
	}
	if _, err := deliverable.Run(context.Background(), reg, wsHuman, nil); !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("default mode human gate must return ErrHumanWait, got %v", err)
	}
	if scm.opened != 0 || scm.merged != 0 {
		t.Fatalf("human-gated default run must not touch SCM")
	}

	// 3. Approved criteria story with AutoMerge runs cleanly with nil Reviewer and nil Diffs.
	wsAuto := deliverable.WorkstreamContext{
		WorkstreamID: "ws-def-3", RunID: "run-def-3", Deliverable: Kind, DeployEnv: "dev",
		Input: mustJSON(t, StorySpec{
			StoryID: "ONS-940", Repository: "ortusnova/agentic-orchestration", Branch: "feat/def",
			ReviewMode: "criteria", RequireCI: true, AutoMerge: true,
			Approval: approvedAttestation("audit-940"),
		}),
	}
	out, err := deliverable.Run(context.Background(), reg, wsAuto, nil)
	if err != nil {
		t.Fatalf("default mode approved criteria run failed: %v", err)
	}
	if scm.opened != 1 || scm.merged != 1 || out.Ship.Metadata["merged"] != "true" {
		t.Fatalf("unexpected default mode ship result: opened=%d merged=%d ship=%+v", scm.opened, scm.merged, out.Ship)
	}
	if _, hasWC := out.Ship.Metadata["work_class"]; hasWC {
		t.Fatalf("default mode must not attach work_class metadata: %+v", out.Ship.Metadata)
	}
}

// TestGitHubSCMInspectPRDiffAndLocalGitRenameIntegration exercises the real
// GitHubSCM.InspectPRDiff REST pagination + rename handling and real git mv
// rename detection via InspectLocalGitDiff end-to-end through the Adapter.
func TestGitHubSCMInspectPRDiffAndLocalGitRenameIntegration(t *testing.T) {
	t.Run("github_scm_pr_files_rename_blocks_automerge", func(t *testing.T) {
		head := "0123456789abcdef0123456789abcdef01234567"
		merged := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/repos/ortusnova/agentic-orchestration/pulls":
				_, _ = w.Write([]byte(`[{"number":77,"html_url":"https://github.com/ortusnova/agentic-orchestration/pull/77","head":{"sha":"` + head + `"}}]`))
			case r.Method == http.MethodGet && r.URL.Path == "/repos/ortusnova/agentic-orchestration/pulls/77/files":
				_, _ = w.Write([]byte(`[
					{"filename":"worker-daemon/internal/deliverable/engineering/ok.go","status":"modified","patch":"@@ -1 +1 @@\n-a\n+b"},
					{"filename":"docs/moved.txt","previous_filename":"control-plane/nono/profile.json","status":"renamed","patch":"@@ -1 +1 @@"}
				]`))
			case r.Method == http.MethodPut && r.URL.Path == "/repos/ortusnova/agentic-orchestration/pulls/77/merge":
				merged = true
				_, _ = w.Write([]byte(`{"sha":"should-never-merge","merged":true}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tokFile := filepath.Join(t.TempDir(), "gh-token")
		writeFile(t, tokFile, "gh-test-token\n")
		scm := NewGitHubSCM(tokFile, srv.Client())
		scm.API = srv.URL

		ev := greenWorkClassEvidence()
		ev.PullRequestNumber = 77
		ev.PullRequestURL = "https://github.com/ortusnova/agentic-orchestration/pull/77"

		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			Sessions:   &fakeSessions{out: ExecutionOutput{SessionID: "s-gh", HeadSHA: head, Branch: "feat/gh-rename"}},
			Gates:      &fakeGates{ev: ev},
			SCM:        scm, // implements PRDiffInspector directly
			Reviewer:   &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-gh-ren", RunID: "run-gh-ren", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-950", Repository: "ortusnova/agentic-orchestration", BaseBranch: "main", Branch: "feat/gh-rename",
				WorkClass: autonomousFeatureWorkClass(),
			}),
		}
		_, err := deliverable.Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("GitHub PR renamed protected file must escalate with ErrHumanWait, got %v", err)
		}
		var esc *ArchBoundaryEscalationError
		if !errors.As(err, &esc) || esc.TargetWorkClass != workclass.PresetArchBoundary {
			t.Fatalf("expected ArchBoundaryEscalationError, got %v", err)
		}
		if merged {
			t.Fatal("GitHubSCM must never merge a PR that renames a protected file")
		}
	})

	t.Run("github_scm_pr_files_truncation_fails_closed", func(t *testing.T) {
		head := "0123456789abcdef0123456789abcdef01234567"
		pageBody := make([]map[string]string, githubPRFilesPerPage)
		for i := range pageBody {
			pageBody[i] = map[string]string{
				"filename": fmt.Sprintf("worker-daemon/f%d.go", i),
				"status":   "added",
			}
		}
		rawPage, _ := json.Marshal(pageBody)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(rawPage)
		}))
		defer srv.Close()

		tokFile := filepath.Join(t.TempDir(), "gh-token")
		writeFile(t, tokFile, "gh-test-token\n")
		scm := NewGitHubSCM(tokFile, srv.Client())
		scm.API = srv.URL

		_, err := scm.InspectPRDiff(context.Background(), StorySpec{Repository: "o/r", Branch: "feat/big"}, PullRequest{Number: 9, HeadSHA: head}, head)
		if err == nil || !strings.Contains(err.Error(), "API cap") {
			t.Fatalf("3000-file truncation must fail closed, got %v", err)
		}
	})

	t.Run("real_git_mv_rename_protected_file_escalates_fail_closed", func(t *testing.T) {
		repoDir := t.TempDir()
		git(t, repoDir, "init", "--quiet", "-b", "main")
		writeFile(t, filepath.Join(repoDir, "control-plane", "internal", "egress", "rules.go"), "package egress\n")
		git(t, repoDir, "add", "-A")
		git(t, repoDir, "commit", "--quiet", "-m", "initial")
		baseSHA := strings.TrimSpace(git(t, repoDir, "rev-parse", "HEAD"))

		git(t, repoDir, "checkout", "--quiet", "-b", "feat/rename-bypass")
		writeFile(t, filepath.Join(repoDir, "worker-daemon", "safe.go"), "package safe\n")
		git(t, repoDir, "mv", "control-plane/internal/egress/rules.go", "worker-daemon/moved_rules.go")
		git(t, repoDir, "add", "-A")
		git(t, repoDir, "commit", "--quiet", "-m", "rename egress rules")
		headSHA := strings.TrimSpace(git(t, repoDir, "rev-parse", "HEAD"))

		diff, err := InspectLocalGitDiff(context.Background(), "", repoDir, baseSHA, headSHA, 0)
		if err != nil {
			t.Fatalf("InspectLocalGitDiff failed: %v", err)
		}
		foundRename := false
		for _, e := range diff.Files {
			if e.Operation == workclass.DiffRename && e.OldPath == "control-plane/internal/egress/rules.go" && e.NewPath == "worker-daemon/moved_rules.go" {
				foundRename = true
			}
		}
		if !foundRename {
			t.Fatalf("InspectLocalGitDiff did not capture rename old+new paths: %+v", diff.Files)
		}

		// Drive VerifyGate directly against the real git workspace without an
		// explicit Diffs inspector so it exercises the local git fallback path.
		adapter := &Adapter{
			Gates:    &fakeGates{ev: greenWorkClassEvidence()},
			Reviewer: &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
		}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-git-ren", RunID: "run-git-ren", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-951", Repository: "ortusnova/agentic-orchestration", BaseBranch: "main", Branch: "feat/rename-bypass",
				WorkClass: autonomousFeatureWorkClass(),
			}),
		}
		space := deliverable.Workspace{RootDir: repoDir, Metadata: map[string]string{"base_sha": baseSHA}}
		session := deliverable.SessionResult{Metadata: map[string]string{"head_sha": headSHA}}

		gateRes, err := adapter.VerifyGate(context.Background(), ws, space, session)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("real git rename of protected path must escalate with ErrHumanWait, got %v", err)
		}
		var esc *ArchBoundaryEscalationError
		if !errors.As(err, &esc) || esc.Reason != workclass.ReasonProtectedPath {
			t.Fatalf("expected ArchBoundaryEscalationError(protected_path_violation), got %+v (%v)", esc, err)
		}
		if !gateRes.NeedsHuman || gateRes.GateName != workclass.PresetArchBoundary {
			t.Fatalf("unexpected gateRes: %+v", gateRes)
		}
	})
}

func TestWorkClassHardeningEdgeCases(t *testing.T) {
	t.Run("ship_rejects_missing_head_sha_workclass_or_custom_required_check", func(t *testing.T) {
		wc := autonomousFeatureWorkClass()
		wc.VerificationBar.RequiredChecks = append(wc.VerificationBar.RequiredChecks, "security_scan")

		scm := &fakeSCM{}
		adapter := &Adapter{
			Workspaces: &fakeWorkspaces{},
			SCM:        scm,
			Diffs:      &fakeDiffInspector{diff: PRDiff{HeadSHA: "head-hard", Files: []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: "worker-daemon/internal/deliverable/engineering/ok.go"}}}},
		}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-hard", RunID: "run-hard", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-960", Repository: "ortusnova/agentic-orchestration", BaseBranch: "main", Branch: "feat/hard",
				WorkClass: wc,
			}),
		}
		session := deliverable.SessionResult{Metadata: map[string]string{"head_sha": "head-hard"}}

		// Missing head_sha in GateResult.Evidence must fail closed.
		missingHead := deliverable.GateResult{
			Passed: true,
			Evidence: map[string]string{
				"work_class": workclass.PresetAutonomousFeature,
			},
		}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, session, missingHead); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("missing gate head_sha must fail with ErrGateFailed, got %v", err)
		}

		// Missing work_class in GateResult.Evidence must fail closed.
		missingWC := deliverable.GateResult{
			Passed: true,
			Evidence: map[string]string{
				"head_sha": "head-hard",
			},
		}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, session, missingWC); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("missing gate work_class must fail with ErrGateFailed, got %v", err)
		}

		// Missing custom required check proof must block auto-merge.
		missingCheck := deliverable.GateResult{
			Passed: true,
			Evidence: map[string]string{
				"work_class":                workclass.PresetAutonomousFeature,
				"head_sha":                  "head-hard",
				"ci_status":                 "passed",
				"tests_passed":              "true",
				"lint_passed":               "true",
				"criteria_passed":           "true",
				"live_proof_passed":         "true",
				"adversarial_review_status": "passed",
				"verification_bar_passed":   "true",
			},
		}
		if _, err := adapter.ShipDeliverable(context.Background(), ws, deliverable.Workspace{}, session, missingCheck); !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("missing custom required check must fail with ErrGateFailed, got %v", err)
		}
		if scm.merged != 0 {
			t.Fatalf("MergePullRequest must not run on missing gate evidence, merged=%d", scm.merged)
		}
	})

	t.Run("github_scm_inspect_diff_detects_live_head_drift_when_pr_head_unset", func(t *testing.T) {
		expectedHead := "0123456789abcdef0123456789abcdef01234567"
		driftedHead := "fedcba9876543210fedcba9876543210fedcba98"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/repos/ortusnova/agentic-orchestration/pulls":
				_, _ = w.Write([]byte(`[{"number":88,"html_url":"https://github.com/ortusnova/agentic-orchestration/pull/88","head":{"sha":"` + driftedHead + `"}}]`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tokFile := filepath.Join(t.TempDir(), "gh-token")
		writeFile(t, tokFile, "gh-test-token\n")
		scm := NewGitHubSCM(tokFile, srv.Client())
		scm.API = srv.URL

		ev := greenWorkClassEvidence()
		ev.PullRequestNumber = 88
		adapter := &Adapter{
			Gates:    &fakeGates{ev: ev},
			SCM:      scm,
			Reviewer: &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
		}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-drift", RunID: "run-drift", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-961", Repository: "ortusnova/agentic-orchestration", BaseBranch: "main", Branch: "feat/drift",
				WorkClass: autonomousFeatureWorkClass(),
			}),
		}
		_, err := adapter.VerifyGate(context.Background(), ws, deliverable.Workspace{}, deliverable.SessionResult{
			Metadata: map[string]string{"head_sha": expectedHead},
		})
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("live PR head drift must fail closed with ErrHumanWait, got %v", err)
		}
		var esc *ArchBoundaryEscalationError
		if !errors.As(err, &esc) || esc.Reason != ReasonDiffInspectionError {
			t.Fatalf("expected ArchBoundaryEscalationError(diff_inspection_failed), got %+v (%v)", esc, err)
		}
	})

	t.Run("local_git_diff_uses_merge_base_when_main_advances", func(t *testing.T) {
		repoDir := t.TempDir()
		git(t, repoDir, "init", "--quiet", "-b", "main")
		writeFile(t, filepath.Join(repoDir, "worker-daemon", "a.go"), "package a\n")
		git(t, repoDir, "add", "-A")
		git(t, repoDir, "commit", "--quiet", "-m", "initial")

		git(t, repoDir, "checkout", "--quiet", "-b", "feat/clean")
		writeFile(t, filepath.Join(repoDir, "worker-daemon", "b.go"), "package b\n")
		git(t, repoDir, "add", "-A")
		git(t, repoDir, "commit", "--quiet", "-m", "feature commit")
		headSHA := strings.TrimSpace(git(t, repoDir, "rev-parse", "HEAD"))

		// Advance main with an unrelated protected-path commit.
		git(t, repoDir, "checkout", "--quiet", "main")
		writeFile(t, filepath.Join(repoDir, ".sortie", "egress.yaml"), "version: 1\n")
		git(t, repoDir, "add", "-A")
		git(t, repoDir, "commit", "--quiet", "-m", "main egress update")
		git(t, repoDir, "checkout", "--quiet", "feat/clean")

		diff, err := InspectLocalGitDiff(context.Background(), "", repoDir, "main", headSHA, 0)
		if err != nil {
			t.Fatalf("InspectLocalGitDiff failed: %v", err)
		}
		if len(diff.Files) != 1 || diff.Files[0].Path != "worker-daemon/b.go" {
			t.Fatalf("merge-base diff should only include PR changes, got %+v", diff.Files)
		}
	})

	t.Run("local_git_fallback_refuses_symlink_dot_git", func(t *testing.T) {
		root := t.TempDir()
		fakeGit := t.TempDir()
		if err := os.Symlink(fakeGit, filepath.Join(root, ".git")); err != nil {
			t.Fatalf("symlink .git: %v", err)
		}
		adapter := &Adapter{
			Gates:    &fakeGates{ev: greenWorkClassEvidence()},
			Reviewer: &fakeAdversarialReviewer{res: AdversarialReviewResult{Passed: true, ModelAlias: "review"}},
		}
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-sym", RunID: "run-sym", Deliverable: Kind, DeployEnv: "dev",
			Input: mustJSON(t, StorySpec{
				StoryID: "ONS-962", Repository: "ortusnova/agentic-orchestration", BaseBranch: "main", Branch: "feat/sym",
				WorkClass: autonomousFeatureWorkClass(),
			}),
		}
		_, err := adapter.VerifyGate(
			context.Background(),
			ws,
			deliverable.Workspace{RootDir: root, Metadata: map[string]string{"base_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}},
			deliverable.SessionResult{Metadata: map[string]string{"head_sha": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}},
		)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("symlink .git must fail closed with ErrHumanWait, got %v", err)
		}
		var esc *ArchBoundaryEscalationError
		if !errors.As(err, &esc) || esc.Reason != ReasonDiffInspectionError {
			t.Fatalf("expected ArchBoundaryEscalationError(diff_inspection_failed), got %+v (%v)", esc, err)
		}
	})
}

func TestValidateEngineeringWorkClassAllowsResearchAndPlanningRefusesOps(t *testing.T) {
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	rs, ok := cat.Get(workclass.PresetResearchSpike)
	if !ok {
		t.Fatal("missing research-spike preset")
	}
	if err := validateEngineeringWorkClass(rs); err != nil {
		t.Fatalf("validateEngineeringWorkClass(research-spike) failed: %v", err)
	}
	opsWC, ok := cat.Get(workclass.PresetOpsTriage)
	if !ok {
		t.Fatal("missing ops-triage preset")
	}
	if err := validateEngineeringWorkClass(opsWC); err == nil {
		t.Fatal("expected ops-triage deliverable_adapter=ops to be rejected by engineering adapter")
	}
}
