// Package engineering implements the engineering Deliverable Adapter over
// Hatchet steps (openspec hatchet-durable-deliverable-layer, design D3).
//
// It isolates Git bundles, authenticated control-plane RBAC approval
// attestations, WorkClass policy enforcement, cross-model adversarial review,
// PR diff protected-path inspection, CI checks, criteria review, UI
// click-proofs, and human/auto merge rules so zero Git/PR semantics leak into
// Hatchet core.
package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Kind is the registered deliverable kind for software engineering stories.
const Kind = "engineering"

// ApprovalAttestation carries the authenticated control-plane RBAC approval
// verdict inside a Hatchet workflow step payload dispatched by ao-control.
// Workers never clone a spec store or verify SSH commit signatures locally.
type ApprovalAttestation struct {
	ApprovedBy string   `json:"approved_by,omitempty"`
	Roles      []string `json:"roles,omitempty"`
	AuthMethod string   `json:"auth_method,omitempty"`
	AuditID    string   `json:"audit_id,omitempty"`
	Status     string   `json:"status"` // "approved", "draft", "rejected", "withdrawn", "canceled"
}

// HasRole reports whether the attestation records role (case-insensitive).
func (a ApprovalAttestation) HasRole(role string) bool {
	for _, r := range a.Roles {
		if strings.EqualFold(strings.TrimSpace(r), role) {
			return true
		}
	}
	return false
}

// IsRevoked reports whether the attestation explicitly revokes or rejects execution.
func (a ApprovalAttestation) IsRevoked() bool {
	switch strings.ToLower(strings.TrimSpace(a.Status)) {
	case "rejected", "withdrawn", "canceled", "cancelled":
		return true
	default:
		return false
	}
}

// ValidateApproved verifies fail-closed that the attestation records an
// authenticated RBAC approver decision backed by an approval_audit record.
func (a ApprovalAttestation) ValidateApproved(storyID string) error {
	status := strings.ToLower(strings.TrimSpace(a.Status))
	if status != "approved" {
		return fmt.Errorf("%w: story %s approval status is %q (authenticated RBAC approval required)", deliverable.ErrNotAuthorized, storyID, a.Status)
	}
	if strings.TrimSpace(a.ApprovedBy) == "" {
		return fmt.Errorf("%w: story %s approval lacks authenticated approved_by principal", deliverable.ErrNotAuthorized, storyID)
	}
	if !a.HasRole("approver") {
		return fmt.Errorf("%w: story %s approval principal %q lacks required RBAC approver role", deliverable.ErrNotAuthorized, storyID, a.ApprovedBy)
	}
	if strings.TrimSpace(a.AuthMethod) == "" {
		return fmt.Errorf("%w: story %s approval lacks auth_method", deliverable.ErrNotAuthorized, storyID)
	}
	if strings.TrimSpace(a.AuditID) == "" {
		return fmt.Errorf("%w: story %s approval lacks approval_audit audit_id", deliverable.ErrNotAuthorized, storyID)
	}
	return nil
}

// IsApproved reports whether the attestation passes fail-closed RBAC approval checks.
func (a ApprovalAttestation) IsApproved() bool {
	return a.ValidateApproved("") == nil
}

// StorySpec is the JSON input payload carried in WorkstreamContext.Input for
// an engineering deliverable.
type StorySpec struct {
	StoryID            string `json:"story_id"`
	Repository         string `json:"repository"`
	BaseBranch         string `json:"base_branch"`
	Branch             string `json:"branch"`
	Title              string `json:"title"`
	Prompt             string `json:"prompt,omitempty"`
	AcceptanceCriteria string `json:"acceptance_criteria,omitempty"`
	// Provider, Model, and ACPPolicy allow delegated subagent tasks to target
	// any provider/model exposed by acp-gateway (acp-sub or pi-http).
	Provider           string   `json:"provider,omitempty"`
	Model              string   `json:"model,omitempty"`
	ACPPolicy          string   `json:"acp_policy,omitempty"`
	Principal          string   `json:"principal,omitempty"`
	DelegatedBy        string   `json:"delegated_by,omitempty"`
	PrincipalGroups    []string `json:"principal_groups,omitempty"`
	ReviewMode         string   `json:"review_mode,omitempty"` // "", "criteria", "ui", "human"
	RequireCI          bool     `json:"require_ci,omitempty"`
	AutoMerge          bool     `json:"auto_merge,omitempty"`
	MergeStrategy      string   `json:"merge_strategy,omitempty"`
	ResumeSnapshotRef  string   `json:"resume_snapshot_ref,omitempty"`
	ResumeFromWorkerID string   `json:"resume_from_worker_id,omitempty"`
	// RemoteDir, when set, is the worker's checkout the branch is pushed
	// from, and through which a review note is read.
	RemoteDir string `json:"remote_dir,omitempty"`
	// WorkClass carries the resolved WorkClass policy for this workstream.
	// When nil and neither WorkClassID nor WorkstreamContext.Labels["work_class"]
	// is set, the adapter requires an authenticated RBAC Approval attestation.
	WorkClass   *workclass.WorkClass `json:"work_class,omitempty"`
	WorkClassID string               `json:"work_class_id,omitempty"`
	// Approval carries the authenticated RBAC approval attestation supplied by
	// ao-control in the Hatchet step payload.
	Approval *ApprovalAttestation `json:"approval,omitempty"`
	// HumanApproved optionally signals that a human pre_execute approval gate
	// was granted for a WorkClass whose pre_execute gate is human_approval.
	HumanApproved bool `json:"human_approved,omitempty"`
	// Repositories optionally declares multi-repo sandbox checkouts (primary +
	// read/write siblings and optional env binding hints such as HOMELAB_DIR).
	// Omitted on single-repo stories for 100% backward compatibility.
	Repositories []protocol.RunRepository `json:"repositories,omitempty"`
}

// WorkspaceManager prepares or restores the Git bundle workspace for a story.
type WorkspaceManager interface {
	SeedBundle(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (rootDir string, baseSHA string, err error)
	RestoreSnapshot(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, snapshotRef string) (rootDir string, err error)
}

// ExecutionOutput summarizes the sandboxed agent session result.
type ExecutionOutput struct {
	SessionID   string
	HeadSHA     string
	Branch      string
	Transcript  string
	SnapshotRef string
	Summary     string
	StopReason  string // "", "quota_exceeded", "runaway_loop"
}

// SessionExecutor runs the agent inside the sandboxed worker-daemon + smolvm
// + cp-egress -> nono + acp-broker execution plane.
type SessionExecutor interface {
	RunSession(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (ExecutionOutput, error)
}

// GateEvidence captures CI, criteria review, UI click-proofs, and structured
// WorkClass verification evidence for a PR head.
type GateEvidence struct {
	CIStatus          string // "passed", "failed", "pending"
	CriteriaPassed    bool
	CriteriaSummary   string
	ClickProofsHead   string // commit SHA recorded by ao/click-proofs check run or `ao:click-proofs passed <sha>`
	HumanApproved     bool
	PullRequestURL    string
	PullRequestNumber int
	// Structured verification evidence evaluated when a WorkClass is attached.
	TestsPassed        bool
	LintPassed         bool
	LiveProofPassed    bool
	LiveProofRef       string
	Checks             map[string]string
	VerificationOutput string
	ChangedFiles       []workclass.DiffEntry
	DiffPatch          string
	// Generic boundary-review evidence populated from structured Check Run or
	// sandbox verification outputs (tool-agnostic across any boundary linter).
	BoundaryDiffSummary  string
	BreakingChange       bool
	TouchedProposalPaths []string
}

// GateEvaluator inspects CI, criteria review, and click-proof verdicts.
type GateEvaluator interface {
	Evaluate(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, headSHA string) (GateEvidence, error)
}

// PullRequest describes the opened or updated PR for an engineering story.
type PullRequest struct {
	Number  int
	URL     string
	HeadSHA string
}

// SCMClient pushes branches, opens/updates pull requests, and merges verified PRs.
type SCMClient interface {
	EnsurePullRequest(ctx context.Context, spec StorySpec, headSHA, summary string) (PullRequest, error)
	MergePullRequest(ctx context.Context, spec StorySpec, pr PullRequest, strategy string) (mergeSHA string, err error)
}

// Adapter implements deliverable.Adapter for Kind == "engineering".
type Adapter struct {
	Workspaces  WorkspaceManager
	Sessions    SessionExecutor
	Gates       GateEvaluator
	SCM         SCMClient
	Policy      PolicyEvaluator
	WorkClasses WorkClassResolver
	Reviewer    AdversarialReviewer
	Diffs       PRDiffInspector
	Telemetry   cp.SpanRecorder
}

// Kind implements deliverable.Adapter.
func (*Adapter) Kind() string { return Kind }

func (a *Adapter) policyEvaluator() PolicyEvaluator {
	if a.Policy != nil {
		return a.Policy
	}
	return NewPolicyEvaluator()
}

func parseSpec(raw json.RawMessage) (StorySpec, error) {
	if len(raw) == 0 {
		return StorySpec{}, errors.New("engineering: story input payload is required")
	}
	var spec StorySpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return StorySpec{}, fmt.Errorf("engineering: decode story spec: %w", err)
	}
	if !validStoryID(spec.StoryID) {
		return StorySpec{}, fmt.Errorf("engineering: invalid story_id %q", spec.StoryID)
	}
	if !validRepository(spec.Repository) {
		return StorySpec{}, fmt.Errorf("engineering: invalid repository %q", spec.Repository)
	}
	if !validBranchName(spec.Branch) {
		return StorySpec{}, fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if spec.BaseBranch == "" {
		spec.BaseBranch = "main"
	} else if !validBranchName(spec.BaseBranch) {
		return StorySpec{}, fmt.Errorf("engineering: invalid base_branch %q", spec.BaseBranch)
	}
	if spec.MergeStrategy == "" {
		spec.MergeStrategy = "squash"
	}
	switch spec.MergeStrategy {
	case "merge", "squash", "rebase":
	default:
		return StorySpec{}, fmt.Errorf("engineering: unknown merge strategy %q", spec.MergeStrategy)
	}
	if err := protocol.ValidateRepositories(spec.Repositories); err != nil {
		return StorySpec{}, fmt.Errorf("engineering: invalid repositories: %w", err)
	}
	return spec, nil
}

func (a *Adapter) resolveWorkClass(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (*workclass.WorkClass, error) {
	labelID := ""
	if ws.Labels != nil {
		labelID = strings.TrimSpace(ws.Labels["work_class"])
	}
	specID := strings.TrimSpace(spec.WorkClassID)
	if spec.WorkClass == nil && specID == "" && labelID == "" {
		return nil, nil
	}
	if specID != "" && labelID != "" && specID != labelID {
		return nil, fmt.Errorf("%w: conflicting work_class_id %q and label %q", deliverable.ErrNotAuthorized, specID, labelID)
	}
	if spec.WorkClass != nil {
		wc := spec.WorkClass.Clone()
		if err := validateEngineeringWorkClass(wc); err != nil {
			return nil, fmt.Errorf("%w: %w", deliverable.ErrNotAuthorized, err)
		}
		if specID != "" && specID != wc.ID {
			return nil, fmt.Errorf("%w: work_class_id %q does not match work_class.id %q", deliverable.ErrNotAuthorized, specID, wc.ID)
		}
		if labelID != "" && labelID != wc.ID {
			return nil, fmt.Errorf("%w: work_class label %q does not match work_class.id %q", deliverable.ErrNotAuthorized, labelID, wc.ID)
		}
		return &wc, nil
	}
	id := firstNonEmpty(specID, labelID)
	if a.WorkClasses == nil {
		return nil, fmt.Errorf("%w: work_class %q requested but no WorkClass resolver is configured", deliverable.ErrNotAuthorized, id)
	}
	wc, ok, err := a.WorkClasses.ResolveWorkClass(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve work_class %q: %w", deliverable.ErrNotAuthorized, id, err)
	}
	if !ok {
		return nil, fmt.Errorf("%w: unknown work_class %q", deliverable.ErrNotAuthorized, id)
	}
	if wc.ID != id {
		return nil, fmt.Errorf("%w: resolved work_class id %q does not match requested %q", deliverable.ErrNotAuthorized, wc.ID, id)
	}
	if err := validateEngineeringWorkClass(wc); err != nil {
		return nil, fmt.Errorf("%w: %w", deliverable.ErrNotAuthorized, err)
	}
	cloned := wc.Clone()
	return &cloned, nil
}

func (a *Adapter) requireApproved(spec StorySpec) (ApprovalAttestation, error) {
	if spec.Approval == nil {
		return ApprovalAttestation{}, fmt.Errorf("%w: story %s missing authenticated RBAC approval attestation", deliverable.ErrNotAuthorized, spec.StoryID)
	}
	if err := spec.Approval.ValidateApproved(spec.StoryID); err != nil {
		return *spec.Approval, err
	}
	return *spec.Approval, nil
}

// PrepareWorkspace verifies the authenticated RBAC approval attestation
// (or evaluates the attached WorkClass pre_execute gate) and either restores a
// cross-host workspace snapshot or seeds a fresh Git bundle.
func (a *Adapter) PrepareWorkspace(ctx context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	if tid := strings.TrimSpace(ws.TenantID); tid != "" {
		ctx = cp.WithTenantID(ctx, tid)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	wc, err := a.resolveWorkClass(ctx, ws, spec)
	if err != nil {
		return deliverable.Workspace{}, err
	}

	var att ApprovalAttestation
	if wc == nil {
		att, err = a.requireApproved(spec)
		if err != nil {
			return deliverable.Workspace{}, err
		}
	} else {
		att, err = a.authorizePreExecute(*wc, spec)
		if err != nil {
			return deliverable.Workspace{}, err
		}
	}

	if a.Workspaces == nil {
		return deliverable.Workspace{}, errors.New("engineering: workspace manager is not configured")
	}
	if spec.ResumeSnapshotRef != "" {
		root, err := a.Workspaces.RestoreSnapshot(ctx, ws, spec, spec.ResumeSnapshotRef)
		if err != nil {
			return deliverable.Workspace{}, err
		}
		meta := map[string]string{
			"story_id":   spec.StoryID,
			"repository": spec.Repository,
			"branch":     spec.Branch,
		}
		if wc != nil {
			meta["work_class"] = wc.ID
		}
		attachApprovalMetadata(meta, att)
		attachRepoMetadata(meta, spec.Repositories)
		return deliverable.Workspace{
			RootDir:     root,
			SnapshotRef: spec.ResumeSnapshotRef,
			ResumedFrom: spec.ResumeFromWorkerID,
			Metadata:    meta,
		}, nil
	}
	root, baseSHA, err := a.Workspaces.SeedBundle(ctx, ws, spec)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	meta := map[string]string{
		"story_id":   spec.StoryID,
		"repository": spec.Repository,
		"branch":     spec.Branch,
		"base_sha":   baseSHA,
	}
	if wc != nil {
		meta["work_class"] = wc.ID
	}
	attachApprovalMetadata(meta, att)
	attachRepoMetadata(meta, spec.Repositories)
	return deliverable.Workspace{
		RootDir:  root,
		Metadata: meta,
	}, nil
}

func attachApprovalMetadata(meta map[string]string, att ApprovalAttestation) {
	if att.AuditID != "" {
		meta["approval_audit_id"] = att.AuditID
	}
	if att.ApprovedBy != "" {
		meta["approved_by"] = att.ApprovedBy
	}
	if att.AuthMethod != "" {
		meta["approval_auth_method"] = att.AuthMethod
	}
}

func attachRepoMetadata(meta map[string]string, repos []protocol.RunRepository) {
	resolved, err := protocol.ResolveRepositories(repos)
	if err != nil || len(resolved) == 0 {
		return
	}
	if b, err := json.Marshal(repos); err == nil {
		meta["repositories"] = string(b)
	}
	for _, r := range resolved {
		for k, v := range r.ResolvedEnv {
			meta["env:"+k] = v
		}
	}
}

func (a *Adapter) authorizePreExecute(wc workclass.WorkClass, spec StorySpec) (ApprovalAttestation, error) {
	if len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(spec.Repository, wc.Scope.Repos) {
		return ApprovalAttestation{}, fmt.Errorf("%w: workclass %q: repository %q is outside scope.repos",
			deliverable.ErrNotAuthorized, wc.ID, spec.Repository)
	}
	var (
		att           ApprovalAttestation
		rbacApproved  bool
		humanApproved = spec.HumanApproved
		archApproved  bool
	)
	if spec.Approval != nil {
		att = *spec.Approval
		if att.IsRevoked() {
			return att, fmt.Errorf("%w: story %s approval status is %q", deliverable.ErrNotAuthorized, spec.StoryID, att.Status)
		}
		if att.IsApproved() {
			rbacApproved = true
			humanApproved = true
			if wc.ID == workclass.PresetArchBoundary {
				archApproved = true
			}
		}
	}

	gateDec := a.policyEvaluator().CheckGate(wc, workclass.GateRequest{
		Phase:                      workclass.GatePhasePreExecute,
		HumanApproved:              humanApproved,
		SignedApproved:             rbacApproved,
		ArchBoundarySignedApproval: archApproved,
	})
	if !gateDec.Allowed {
		if gateDec.GateAction == workclass.GateActionWaitHuman {
			return att, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, gateDec.Message)
		}
		return att, fmt.Errorf("%w: %s", deliverable.ErrNotAuthorized, gateDec.Message)
	}
	return att, nil
}

// ExecuteSession invokes the sandboxed agent session and translates egress
// quota/runaway cutoffs into deliverable.ErrQuotaStopped so Hatchet parks
// immediately without retrying blindly.
func (a *Adapter) ExecuteSession(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (deliverable.SessionResult, error) {
	started := time.Now().UTC()
	if tid := strings.TrimSpace(ws.TenantID); tid != "" {
		ctx = cp.WithTenantID(ctx, tid)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	if a.Sessions == nil {
		return deliverable.SessionResult{}, errors.New("engineering: session executor is not configured")
	}
	// When Hatchet schedules execute_session onto a different worker host/pod
	// than prepare_workspace, space.RootDir will not exist locally. Rehydrate
	// the workspace via GitWorkspaces from the snapshot or seed bundle on this
	// worker so multi-worker DAG execution survives cross-worker step placement.
	if gw, ok := a.Workspaces.(*GitWorkspaces); ok && gw != nil && strings.TrimSpace(space.RootDir) != "" {
		if _, statErr := os.Stat(space.RootDir); errors.Is(statErr, os.ErrNotExist) {
			var (
				rehydratedRoot string
				rehydrateErr   error
			)
			if snapRef := firstNonEmpty(space.SnapshotRef, spec.ResumeSnapshotRef); snapRef != "" {
				rehydratedRoot, rehydrateErr = gw.RestoreSnapshot(ctx, ws, spec, snapRef)
			} else {
				var baseSHA string
				rehydratedRoot, baseSHA, rehydrateErr = gw.SeedBundle(ctx, ws, spec)
				if rehydrateErr == nil && baseSHA != "" {
					if space.Metadata == nil {
						space.Metadata = map[string]string{}
					}
					if space.Metadata["base_sha"] == "" {
						space.Metadata["base_sha"] = baseSHA
					}
				}
			}
			if rehydrateErr != nil {
				return deliverable.SessionResult{}, fmt.Errorf("engineering: rehydrate workspace on worker failover: %w", rehydrateErr)
			}
			space.RootDir = rehydratedRoot
		}
	}
	out, err := a.Sessions.RunSession(ctx, ws, spec, space)
	if a.Telemetry != nil {
		sp := cp.OTLPSpan{
			ServiceName:  "worker-daemon",
			ScopeName:    "worker-daemon/deliverable/engineering",
			Name:         "engineering.execute_session",
			TenantID:     ws.TenantID,
			WorkstreamID: ws.WorkstreamID,
			JobID:        firstNonEmpty(spec.StoryID, ws.RunID),
			Attempt:      max(1, ws.Attempt),
			DeployEnv:    ws.DeployEnv,
			StartTime:    started,
			EndTime:      time.Now().UTC(),
			Status:       "ok",
			Attributes: []cp.OTLPAttribute{
				cp.StrAttr(cp.AttrDeliverableStep, deliverable.StepExecuteSession),
				cp.StrAttr(cp.AttrSessionID, out.SessionID),
			},
		}
		if err != nil {
			sp.Status = "error"
			sp.ErrorMessage = err.Error()
		}
		a.Telemetry.RecordSpan(ctx, sp)
	}
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	res := deliverable.SessionResult{
		SessionID:   out.SessionID,
		Transcript:  out.Transcript,
		SnapshotRef: out.SnapshotRef,
		Summary:     out.Summary,
		StopReason:  out.StopReason,
		Metadata: map[string]string{
			"head_sha": out.HeadSHA,
			"branch":   out.Branch,
		},
	}
	if out.StopReason == "quota_exceeded" || out.StopReason == "runaway_loop" {
		return res, fmt.Errorf("%w: %s", deliverable.ErrQuotaStopped, out.StopReason)
	}
	if out.HeadSHA == "" {
		return res, errors.New("engineering: session produced no head commit SHA")
	}
	return res, nil
}

// VerifyGate enforces CI checks, criteria review, UI click-proofs (exact head
// SHA parity with the control plane), and explicit human review waits before shipping.
// When a WorkClass is attached, it also enforces PolicyEvaluator.CheckPaths,
// the WorkClass verification_bar (CI, tests, lint, dev/VM proofs, required
// checks), and the cross-model AdversarialReviewer stage.
func (a *Adapter) VerifyGate(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	if tid := strings.TrimSpace(ws.TenantID); tid != "" {
		ctx = cp.WithTenantID(ctx, tid)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	wc, err := a.resolveWorkClass(ctx, ws, spec)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	if a.Gates == nil {
		return deliverable.GateResult{}, errors.New("engineering: gate evaluator is not configured")
	}
	headSHA := session.Metadata["head_sha"]
	ctx = WithEgressScope(ctx, EgressScope{
		TenantID:     ws.TenantID,
		Job:          spec.StoryID,
		Attempt:      uint64(max(1, ws.Attempt)), // #nosec G115 -- max(1, ws.Attempt) is always positive
		WorkstreamID: ws.WorkstreamID,
		Repository:   spec.Repository,
		Write:        false,
	})
	if wc == nil {
		return a.verifyGateDefault(ctx, ws, spec, headSHA)
	}
	return a.verifyGateWorkClass(ctx, ws, spec, *wc, space, headSHA)
}

// verifyGateDefault preserves 100% unchanged default plan-decisions-in-git
// behavior when no WorkClass is attached.
func (a *Adapter) verifyGateDefault(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, headSHA string) (deliverable.GateResult, error) {
	ev, err := a.Gates.Evaluate(ctx, ws, spec, headSHA)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	evidence := map[string]string{
		"head_sha":  headSHA,
		"ci_status": ev.CIStatus,
	}
	if ev.PullRequestURL != "" {
		evidence["pr_url"] = ev.PullRequestURL
	}

	if spec.RequireCI && ev.CIStatus != "passed" {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "ci",
			VerdictReason: fmt.Sprintf("CI status is %q for %s", ev.CIStatus, headSHA),
			Evidence:      evidence,
		}, nil
	}
	if (spec.ReviewMode == "" || spec.ReviewMode == "criteria" || spec.ReviewMode == "ui") && !ev.CriteriaPassed {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "criteria",
			VerdictReason: fmt.Sprintf("criteria review did not pass: %s", ev.CriteriaSummary),
			Evidence:      evidence,
		}, nil
	}
	if spec.ReviewMode == "ui" && ev.ClickProofsHead != headSHA {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "ui-click-proofs",
			VerdictReason: fmt.Sprintf("click-proofs head %q does not match PR head %q", ev.ClickProofsHead, headSHA),
			Evidence:      evidence,
		}, nil
	}
	if spec.ReviewMode == "human" && !ev.HumanApproved {
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "human-review",
			VerdictReason: "waiting for operator review approval",
			Evidence:      evidence,
		}, nil
	}
	return deliverable.GateResult{
		Passed:        true,
		GateName:      "engineering-gates",
		VerdictReason: "all required engineering gates passed",
		Evidence:      evidence,
	}, nil
}

func (a *Adapter) verifyGateWorkClass(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, wc workclass.WorkClass, space deliverable.Workspace, headSHA string) (deliverable.GateResult, error) {
	if len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(spec.Repository, wc.Scope.Repos) {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "scope",
			VerdictReason: fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, spec.Repository),
			Evidence:      map[string]string{"work_class": wc.ID, "head_sha": headSHA},
		}, fmt.Errorf("%w: workclass %q: repository %q is outside scope.repos", deliverable.ErrNotAuthorized, wc.ID, spec.Repository)
	}

	var ev GateEvidence
	reportOnly := wc.Gates.Ship == workclass.GateReportOnly
	_, isRemoteCIGate := a.Gates.(*CIGate)
	if reportOnly && isRemoteCIGate && !requiresRemoteGateEvidence(spec, wc) {
		ev = GateEvidence{CIStatus: "not_required"}
	} else {
		var err error
		ev, err = a.Gates.Evaluate(ctx, ws, spec, headSHA)
		if err != nil {
			return deliverable.GateResult{}, err
		}
	}

	evidence := map[string]string{
		"work_class":        wc.ID,
		"head_sha":          headSHA,
		"ci_status":         ev.CIStatus,
		"tests_passed":      strconv.FormatBool(checkPassed(ev, "tests")),
		"lint_passed":       strconv.FormatBool(checkPassed(ev, "lint")),
		"criteria_passed":   strconv.FormatBool(ev.CriteriaPassed),
		"live_proof_passed": strconv.FormatBool(devVMProofPassed(ev)),
		"human_approved":    strconv.FormatBool(ev.HumanApproved),
	}
	if ev.PullRequestURL != "" {
		evidence["pr_url"] = ev.PullRequestURL
	}
	if ev.PullRequestNumber > 0 {
		evidence["pr_number"] = strconv.Itoa(ev.PullRequestNumber)
	}
	if ev.LiveProofRef != "" {
		evidence["live_proof_ref"] = ev.LiveProofRef
	}

	// 1. Inspect PR diff and enforce PolicyEvaluator.CheckPaths fail-closed.
	// Protected-path modifications ALWAYS escalate to arch-boundary regardless
	// of green CI or review.
	archApproved := hasArchBoundaryApproval(wc, spec)
	pr := PullRequest{Number: ev.PullRequestNumber, URL: ev.PullRequestURL}
	diff, diffErr := a.inspectDiffForWorkClass(ctx, spec, wc, pr, space, headSHA, &ev)
	if diffErr != nil {
		evidence["protected_paths_checked"] = "false"
		evidence["protected_paths_clean"] = "false"
		evidence["escalated_workclass"] = workclass.PresetArchBoundary
		evidence["policy_reason"] = string(ReasonDiffInspectionError)
		esc := &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          ReasonDiffInspectionError,
			Message:         fmt.Sprintf("PR diff inspection failed: %v", diffErr),
			Cause:           diffErr,
		}
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      workclass.PresetArchBoundary,
			VerdictReason: esc.Message,
			Evidence:      evidence,
		}, esc
	}
	if diff.HeadSHA != "" && headSHA != "" && diff.HeadSHA != headSHA {
		evidence["protected_paths_checked"] = "false"
		evidence["protected_paths_clean"] = "false"
		evidence["escalated_workclass"] = workclass.PresetArchBoundary
		evidence["policy_reason"] = string(ReasonDiffInspectionError)
		esc := &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          ReasonDiffInspectionError,
			Message:         fmt.Sprintf("PR diff head %s does not match verified head %s", diff.HeadSHA, headSHA),
		}
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      workclass.PresetArchBoundary,
			VerdictReason: esc.Message,
			Evidence:      evidence,
		}, esc
	}

	pathDec := a.policyEvaluator().CheckPaths(wc, workclass.PathCheckRequest{
		Repo:                       spec.Repository,
		Entries:                    diff.Files,
		ArchBoundarySignedApproval: archApproved,
	})
	evidence["protected_paths_checked"] = "true"
	evidence["changed_files_count"] = strconv.Itoa(len(diff.Files))
	if !pathDec.Allowed {
		evidence["protected_paths_clean"] = "false"
		evidence["escalated_workclass"] = workclass.PresetArchBoundary
		evidence["policy_reason"] = string(pathDec.Reason)
		if len(pathDec.Violations) > 0 {
			evidence["protected_path_violations"] = marshalCompactJSON(pathDec.Violations)
		}
		esc := &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          pathDec.Reason,
			Message:         pathDec.Message,
			Violations:      pathDec.Violations,
		}
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      workclass.PresetArchBoundary,
			VerdictReason: pathDec.Message,
			Evidence:      evidence,
		}, esc
	}
	evidence["protected_paths_clean"] = "true"
	attachBoundaryProposalEvidence(evidence, wc, diff.Files, ev)

	// 2. Enforce WorkClass verification_bar requirements.
	if (wc.VerificationBar.RequireCI || spec.RequireCI) && ev.CIStatus != "passed" {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "ci",
			VerdictReason: fmt.Sprintf("CI status is %q for %s", ev.CIStatus, headSHA),
			Evidence:      evidence,
		}, nil
	}
	if wc.VerificationBar.RequireTests && !checkPassed(ev, "tests") {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "tests",
			VerdictReason: fmt.Sprintf("workclass %q requires passing tests", wc.ID),
			Evidence:      evidence,
		}, nil
	}
	if wc.VerificationBar.RequireLint && !checkPassed(ev, "lint") {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "lint",
			VerdictReason: fmt.Sprintf("workclass %q requires passing lint", wc.ID),
			Evidence:      evidence,
		}, nil
	}
	if wc.VerificationBar.RequireCriteriaReview && !ev.CriteriaPassed {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "criteria",
			VerdictReason: fmt.Sprintf("criteria review did not pass: %s", ev.CriteriaSummary),
			Evidence:      evidence,
		}, nil
	}
	if wc.RequiresDevVMProof() && !devVMProofPassed(ev) {
		return deliverable.GateResult{
			Passed:        false,
			GateName:      "dev-vm-proof",
			VerdictReason: fmt.Sprintf("workclass %q requires passing dev/VM proof", wc.ID),
			Evidence:      evidence,
		}, nil
	}
	for _, ch := range wc.VerificationBar.RequiredChecks {
		switch ch {
		case "adversarial_review", "live_proof", "dev_proof", "vm_proof", "dev_vm_proof":
			continue
		}
		if !checkPassed(ev, ch) {
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "check:" + ch,
				VerdictReason: fmt.Sprintf("workclass %q required check %q did not pass", wc.ID, ch),
				Evidence:      evidence,
			}, nil
		}
		evidence["check:"+ch] = "passed"
	}
	if spec.ReviewMode == "ui" {
		if ev.ClickProofsHead != headSHA {
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "ui-click-proofs",
				VerdictReason: fmt.Sprintf("click-proofs head %q does not match PR head %q", ev.ClickProofsHead, headSHA),
				Evidence:      evidence,
			}, nil
		}
		evidence["click_proofs_head"] = ev.ClickProofsHead
	}

	// 3. Cross-model AdversarialReviewer stage.
	var reviewRes *AdversarialReviewResult
	if wc.RequiresAdversarialReview() {
		alias := wc.AdversarialReviewModelAlias()
		evidence["adversarial_review_model"] = alias
		if a.Reviewer == nil {
			evidence["adversarial_review_status"] = "missing"
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "adversarial-review",
				VerdictReason: fmt.Sprintf("workclass %q requires adversarial review on alias %q but no reviewer is configured", wc.ID, alias),
				Evidence:      evidence,
			}, nil
		}
		revReq := AdversarialReviewRequest{
			TenantID:           ws.TenantID,
			WorkstreamID:       ws.WorkstreamID,
			RunID:              ws.RunID,
			Attempt:            ws.Attempt,
			WorkClassID:        wc.ID,
			StoryID:            spec.StoryID,
			Repository:         spec.Repository,
			Branch:             spec.Branch,
			BaseBranch:         spec.BaseBranch,
			HeadSHA:            headSHA,
			ModelAlias:         alias,
			AcceptanceCriteria: spec.AcceptanceCriteria,
			DiffPatch:          firstNonEmpty(diff.Patch, ev.DiffPatch),
			ChangedFiles:       diff.Files,
			VerificationOutput: ev.VerificationOutput,
		}
		rev, err := a.Reviewer.Review(ctx, revReq)
		if err != nil {
			evidence["adversarial_review_status"] = "error"
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "adversarial-review",
				VerdictReason: fmt.Sprintf("adversarial review error on alias %q: %v", alias, err),
				Evidence:      evidence,
			}, fmt.Errorf("%w: adversarial review: %w", deliverable.ErrGateFailed, err)
		}
		reviewRes = &rev
		evidence["adversarial_review_model"] = firstNonEmpty(rev.ModelAlias, alias)
		if rev.ReviewID != "" {
			evidence["adversarial_review_id"] = rev.ReviewID
		}
		if rev.Summary != "" {
			evidence["adversarial_review_summary"] = rev.Summary
		}
		blocking := rev.BlockingFindings()
		evidence["adversarial_review_blocking_count"] = strconv.Itoa(len(blocking))
		if len(rev.Findings) > 0 {
			evidence["adversarial_review_findings"] = marshalCompactJSON(rev.Findings)
		}
		if !rev.EffectivePassed() {
			evidence["adversarial_review_status"] = "failed"
			reason := fmt.Sprintf("adversarial review failed with %d blocking finding(s)", len(blocking))
			if len(blocking) > 0 {
				reason = fmt.Sprintf("%s: %s", reason, blocking[0].Message)
			} else if rev.Summary != "" {
				reason = fmt.Sprintf("adversarial review failed: %s", rev.Summary)
			}
			maxRework := wc.VerificationBar.MaxReworkAttempts
			if maxRework > 0 && ws.Attempt >= maxRework {
				evidence["rework_exhausted"] = "true"
				evidence["rework_max_attempts"] = strconv.Itoa(maxRework)
				if wc.Escalation.OnFailure == workclass.EscalationHumanReview {
					evidence["escalation_action"] = string(workclass.EscalationHumanReview)
					return deliverable.GateResult{
						Passed:        false,
						NeedsHuman:    true,
						GateName:      "adversarial-review",
						VerdictReason: reason + " (rework bound exhausted; escalating to human review)",
						Evidence:      evidence,
					}, nil
				}
			} else if maxRework > 0 {
				evidence["rework_eligible"] = "true"
				evidence["rework_attempt"] = strconv.Itoa(ws.Attempt)
				evidence["rework_max_attempts"] = strconv.Itoa(maxRework)
			}
			return deliverable.GateResult{
				Passed:        false,
				GateName:      "adversarial-review",
				VerdictReason: reason,
				Evidence:      evidence,
			}, nil
		}
		evidence["adversarial_review_status"] = "passed"
	}

	// 4. Explicit human-review gate when required.
	if (spec.ReviewMode == "human" || wc.Gates.Ship == workclass.GateHumanApproval) && !ev.HumanApproved {
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      "human-review",
			VerdictReason: "waiting for operator review approval",
			Evidence:      evidence,
		}, nil
	}

	evidence["verification_bar_passed"] = "true"
	proofBundle := map[string]any{
		"work_class":              wc.ID,
		"head_sha":                headSHA,
		"ci_status":               ev.CIStatus,
		"tests_passed":            checkPassed(ev, "tests"),
		"lint_passed":             checkPassed(ev, "lint"),
		"criteria_passed":         ev.CriteriaPassed,
		"live_proof_passed":       devVMProofPassed(ev),
		"live_proof_ref":          ev.LiveProofRef,
		"protected_paths_checked": true,
		"protected_paths_clean":   true,
		"changed_files_count":     len(diff.Files),
	}
	if reviewRes != nil {
		proofBundle["adversarial_review"] = map[string]any{
			"status":         "passed",
			"model_alias":    evidence["adversarial_review_model"],
			"review_id":      reviewRes.ReviewID,
			"summary":        reviewRes.Summary,
			"blocking_count": 0,
			"findings_count": len(reviewRes.Findings),
		}
	}
	evidence["proof_bundle"] = marshalCompactJSON(proofBundle)

	return deliverable.GateResult{
		Passed:        true,
		GateName:      "engineering-workclass-gates",
		VerdictReason: "all required WorkClass engineering gates passed",
		Evidence:      evidence,
	}, nil
}

// ShipDeliverable re-checks the authenticated RBAC approval attestation, opens
// or updates the pull request, and merges only when allowed. When a WorkClass
// is attached, it enforces PolicyEvaluator.CheckPaths against the PR's full
// changed-file list fail-closed before any merge, auto-merging to main only
// when Gates.Ship permits auto-merge, every proof passes, and zero
// protected_paths are touched.
func (a *Adapter) ShipDeliverable(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	if tid := strings.TrimSpace(ws.TenantID); tid != "" {
		ctx = cp.WithTenantID(ctx, tid)
	}
	if gate.NeedsHuman {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship gate %s awaiting human approval", deliverable.ErrHumanWait, gate.GateName)
	}
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship unverified gate %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	wc, err := a.resolveWorkClass(ctx, ws, spec)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	ctx = WithEgressScope(ctx, EgressScope{
		TenantID:     ws.TenantID,
		Job:          spec.StoryID,
		Attempt:      uint64(max(1, ws.Attempt)), // #nosec G115 -- max(1, ws.Attempt) is always positive
		WorkstreamID: ws.WorkstreamID,
		Repository:   spec.Repository,
		Write:        true,
	})
	if wc == nil {
		return a.shipDeliverableDefault(ctx, spec, space, session)
	}
	return a.shipDeliverableWorkClass(ctx, spec, *wc, space, session, gate)
}

// shipDeliverableDefault enforces authenticated RBAC approval attestation when
// no WorkClass is attached.
func (a *Adapter) shipDeliverableDefault(ctx context.Context, spec StorySpec, space deliverable.Workspace, session deliverable.SessionResult) (deliverable.ShipResult, error) {
	// Re-verify authenticated RBAC approval before mutating the target repository
	// so a missing/revoked attestation cannot ship.
	if _, err := a.requireApproved(spec); err != nil {
		return deliverable.ShipResult{}, err
	}
	if a.SCM == nil {
		return deliverable.ShipResult{}, errors.New("engineering: SCM client is not configured")
	}
	headSHA := session.Metadata["head_sha"]
	if headSHA == "" {
		return deliverable.ShipResult{}, errors.New("engineering: session produced no head commit SHA")
	}
	spec, err := a.resolveRemoteDir(spec, space)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	pr, err := a.SCM.EnsurePullRequest(ctx, spec, headSHA, session.Summary)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	if pr.HeadSHA != "" && pr.HeadSHA != headSHA {
		return deliverable.ShipResult{}, fmt.Errorf("engineering: PR #%d head %s does not match gate-verified head %s", pr.Number, pr.HeadSHA, headSHA)
	}
	if pr.HeadSHA == "" {
		pr.HeadSHA = headSHA
	}
	res := deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: pr.URL,
		CommitSHA:   headSHA,
		Metadata: map[string]string{
			"pr_number": strconv.Itoa(pr.Number),
			"merged":    "false",
		},
	}
	if spec.AutoMerge {
		mergeSHA, err := a.SCM.MergePullRequest(ctx, spec, pr, spec.MergeStrategy)
		if err != nil {
			return deliverable.ShipResult{}, err
		}
		res.CommitSHA = mergeSHA
		res.Metadata["merged"] = "true"
		res.Metadata["merge_strategy"] = spec.MergeStrategy
	}
	return res, nil
}

func (a *Adapter) shipDeliverableWorkClass(ctx context.Context, spec StorySpec, wc workclass.WorkClass, space deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	if len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(spec.Repository, wc.Scope.Repos) {
		return deliverable.ShipResult{}, fmt.Errorf("%w: workclass %q: repository %q is outside scope.repos",
			deliverable.ErrNotAuthorized, wc.ID, spec.Repository)
	}
	headSHA := session.Metadata["head_sha"]
	if headSHA == "" {
		return deliverable.ShipResult{}, errors.New("engineering: session produced no head commit SHA")
	}
	if gateHead := gate.Evidence["head_sha"]; gateHead != headSHA {
		return deliverable.ShipResult{}, fmt.Errorf("%w: gate-verified head %q does not match session head %q", deliverable.ErrGateFailed, gateHead, headSHA)
	}
	if gateWC := gate.Evidence["work_class"]; gateWC != wc.ID {
		return deliverable.ShipResult{}, fmt.Errorf("%w: gate work_class %q does not match active work_class %q", deliverable.ErrGateFailed, gateWC, wc.ID)
	}

	// Refuse deny / report_only before mutating SCM.
	if wc.Gates.Ship == workclass.GateDeny {
		return deliverable.ShipResult{}, fmt.Errorf("%w: workclass %q ship gate is set to deny", deliverable.ErrNotAuthorized, wc.ID)
	}
	if wc.Gates.Ship == workclass.GateReportOnly {
		return deliverable.ShipResult{
			Shipped:   false,
			CommitSHA: headSHA,
			Metadata: map[string]string{
				"work_class": wc.ID,
				"ship_gate":  string(workclass.GateReportOnly),
				"merged":     "false",
			},
		}, nil
	}

	// Re-verify authenticated RBAC approval attestation before mutating the
	// target repository.
	var signedApproved, archApproved bool
	if wc.Gates.PreExecute == workclass.GateSignedApproval || wc.Gates.Ship == workclass.GateSignedApproval || wc.ID == workclass.PresetArchBoundary {
		if _, err := a.requireApproved(spec); err != nil {
			return deliverable.ShipResult{}, err
		}
		signedApproved = true
		if wc.ID == workclass.PresetArchBoundary {
			archApproved = true
		}
	} else if spec.Approval != nil {
		if spec.Approval.IsRevoked() {
			return deliverable.ShipResult{}, fmt.Errorf("%w: story %s approval status is %q", deliverable.ErrNotAuthorized, spec.StoryID, spec.Approval.Status)
		}
		if spec.Approval.IsApproved() {
			signedApproved = true
		}
	}

	if a.SCM == nil {
		return deliverable.ShipResult{}, errors.New("engineering: SCM client is not configured")
	}
	spec, err := a.resolveRemoteDir(spec, space)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	pr, err := a.SCM.EnsurePullRequest(ctx, spec, headSHA, session.Summary)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	if pr.HeadSHA != "" && pr.HeadSHA != headSHA {
		return deliverable.ShipResult{}, fmt.Errorf("engineering: PR #%d head %s does not match gate-verified head %s", pr.Number, pr.HeadSHA, headSHA)
	}
	if pr.HeadSHA == "" {
		pr.HeadSHA = headSHA
	}

	res := deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: pr.URL,
		CommitSHA:   headSHA,
		Metadata: map[string]string{
			"work_class":               wc.ID,
			"ship_gate":                string(wc.Gates.Ship),
			"pr_number":                strconv.Itoa(pr.Number),
			"target_branch":            spec.BaseBranch,
			"merged":                   "false",
			"prod_flux_pins_untouched": "true",
		},
	}
	copyProofEvidence(res.Metadata, gate.Evidence)

	// Mandatory fail-closed PR diff inspection + PolicyEvaluator.CheckPaths
	// immediately before any merge (closes any TOCTOU gap after verify_gate).
	diff, diffErr := a.inspectDiff(ctx, spec, pr, space, headSHA, nil)
	if diffErr != nil {
		res.Shipped = false
		res.Metadata["protected_paths_checked"] = "false"
		res.Metadata["protected_paths_clean"] = "false"
		res.Metadata["escalated_workclass"] = workclass.PresetArchBoundary
		res.Metadata["policy_reason"] = string(ReasonDiffInspectionError)
		return res, &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          ReasonDiffInspectionError,
			Message:         fmt.Sprintf("PR diff inspection failed before merge: %v", diffErr),
			Cause:           diffErr,
		}
	}
	if diff.HeadSHA != "" && diff.HeadSHA != headSHA {
		res.Shipped = false
		res.Metadata["protected_paths_checked"] = "false"
		res.Metadata["protected_paths_clean"] = "false"
		res.Metadata["escalated_workclass"] = workclass.PresetArchBoundary
		res.Metadata["policy_reason"] = string(ReasonDiffInspectionError)
		return res, &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          ReasonDiffInspectionError,
			Message:         fmt.Sprintf("PR diff head %s does not match verified head %s", diff.HeadSHA, headSHA),
		}
	}

	pathDec := a.policyEvaluator().CheckPaths(wc, workclass.PathCheckRequest{
		Repo:                       spec.Repository,
		Entries:                    diff.Files,
		ArchBoundarySignedApproval: archApproved,
	})
	res.Metadata["protected_paths_checked"] = "true"
	res.Metadata["changed_files_count"] = strconv.Itoa(len(diff.Files))
	if !pathDec.Allowed {
		res.Shipped = false
		res.Metadata["protected_paths_clean"] = "false"
		res.Metadata["escalated_workclass"] = workclass.PresetArchBoundary
		res.Metadata["policy_reason"] = string(pathDec.Reason)
		if len(pathDec.Violations) > 0 {
			res.Metadata["protected_path_violations"] = marshalCompactJSON(pathDec.Violations)
		}
		return res, &ArchBoundaryEscalationError{
			WorkClassID:     wc.ID,
			TargetWorkClass: workclass.PresetArchBoundary,
			Reason:          pathDec.Reason,
			Message:         pathDec.Message,
			Violations:      pathDec.Violations,
		}
	}
	res.Metadata["protected_paths_clean"] = "true"
	attachBoundaryProposalMetadata(res.Metadata, wc, diff.Files)

	verificationPassed := verifyShipProofEvidence(spec, wc, headSHA, gate.Evidence)

	switch wc.Gates.Ship {
	case workclass.GateAutoMergeMain, workclass.GateAutoMerge:
		if wc.Gates.Ship == workclass.GateAutoMergeMain && spec.BaseBranch != "main" {
			res.Shipped = false
			return res, fmt.Errorf("%w: workclass %q ship gate %q only permits merging to main (got %q)",
				deliverable.ErrGateFailed, wc.ID, wc.Gates.Ship, spec.BaseBranch)
		}
		shipDec := a.policyEvaluator().CheckGate(wc, workclass.GateRequest{
			Phase:                      workclass.GatePhaseShip,
			ShipAction:                 wc.Gates.Ship,
			VerificationPassed:         verificationPassed,
			TouchesProtectedPaths:      false,
			SignedApproved:             signedApproved,
			ArchBoundarySignedApproval: archApproved,
		})
		if !shipDec.Allowed {
			res.Shipped = false
			return res, fmt.Errorf("%w: %s", deliverable.ErrGateFailed, shipDec.Message)
		}
		mergeSHA, err := a.SCM.MergePullRequest(ctx, spec, pr, spec.MergeStrategy)
		if err != nil {
			res.Shipped = false
			return res, err
		}
		res.CommitSHA = mergeSHA
		res.Metadata["merged"] = "true"
		res.Metadata["merge_strategy"] = spec.MergeStrategy
		res.Metadata["merge_sha"] = mergeSHA
		res.Metadata["proof_bundle"] = marshalCompactJSON(map[string]any{
			"work_class":               wc.ID,
			"head_sha":                 headSHA,
			"merge_sha":                mergeSHA,
			"pr_number":                pr.Number,
			"target_branch":            spec.BaseBranch,
			"ci_status":                res.Metadata["ci_status"],
			"adversarial_review":       res.Metadata["adversarial_review_status"],
			"adversarial_review_model": res.Metadata["adversarial_review_model"],
			"adversarial_review_id":    res.Metadata["adversarial_review_id"],
			"live_proof_passed":        res.Metadata["live_proof_passed"] == "true",
			"live_proof_ref":           res.Metadata["live_proof_ref"],
			"protected_paths_checked":  true,
			"protected_paths_clean":    true,
			"changed_files_count":      len(diff.Files),
			"prod_flux_pins_untouched": true,
		})
		return res, nil

	case workclass.GatePRReview:
		// Open/update PR for review; never auto-merge.
		return res, nil

	case workclass.GateHumanApproval:
		if gate.Evidence["human_approved"] != "true" && !spec.HumanApproved {
			res.Shipped = false
			return res, fmt.Errorf("%w: workclass %q ship gate requires human approval", deliverable.ErrHumanWait, wc.ID)
		}
		return res, nil

	case workclass.GateSignedApproval:
		shipDec := a.policyEvaluator().CheckGate(wc, workclass.GateRequest{
			Phase:                      workclass.GatePhaseShip,
			ShipAction:                 workclass.GateSignedApproval,
			VerificationPassed:         verificationPassed,
			SignedApproved:             signedApproved,
			ArchBoundarySignedApproval: archApproved,
		})
		if !shipDec.Allowed {
			res.Shipped = false
			return res, fmt.Errorf("%w: %s", deliverable.ErrNotAuthorized, shipDec.Message)
		}
		// Signed approval workclasses (such as arch-boundary) open/update the PR
		// without autonomous merge.
		return res, nil

	default:
		res.Shipped = false
		return res, fmt.Errorf("%w: workclass %q unsupported ship gate %q", deliverable.ErrNotAuthorized, wc.ID, wc.Gates.Ship)
	}
}

func (a *Adapter) resolveRemoteDir(spec StorySpec, space deliverable.Workspace) (StorySpec, error) {
	if gw, ok := a.Workspaces.(*GitWorkspaces); ok && gw != nil && gw.Root != "" {
		if spec.RemoteDir != "" {
			cleanDir, err := confineDir(gw.Root, spec.RemoteDir)
			if err != nil {
				return spec, fmt.Errorf("engineering: invalid remote_dir: %w", err)
			}
			spec.RemoteDir = cleanDir
		} else if scm, ok := a.SCM.(*GitHubSCM); ok && scm != nil && scm.WorkspaceRoot != "" && space.RootDir != "" {
			if cleanDir, err := confineDir(gw.Root, space.RootDir); err == nil {
				if _, serr := os.Lstat(filepath.Join(cleanDir, ".git")); serr == nil {
					spec.RemoteDir = cleanDir
				}
			}
		}
	}
	return spec, nil
}

func hasArchBoundaryApproval(wc workclass.WorkClass, spec StorySpec) bool {
	return wc.ID == workclass.PresetArchBoundary && spec.Approval != nil && spec.Approval.IsApproved()
}

func requiresRemoteGateEvidence(spec StorySpec, wc workclass.WorkClass) bool {
	if wc.VerificationBar.RequireCI || spec.RequireCI ||
		wc.VerificationBar.RequireTests || wc.VerificationBar.RequireLint ||
		wc.VerificationBar.RequireCriteriaReview || wc.RequiresDevVMProof() {
		return true
	}
	if spec.ReviewMode == "ui" || spec.ReviewMode == "human" || wc.Gates.Ship == workclass.GateHumanApproval {
		return true
	}
	for _, ch := range wc.VerificationBar.RequiredChecks {
		if ch != "adversarial_review" {
			return true
		}
	}
	return false
}

func (a *Adapter) inspectDiffForWorkClass(ctx context.Context, spec StorySpec, wc workclass.WorkClass, pr PullRequest, space deliverable.Workspace, headSHA string, ev *GateEvidence) (PRDiff, error) {
	if wc.Gates.Ship == workclass.GateReportOnly && pr.Number <= 0 {
		if diff, ok, err := a.inspectLocalWorkspaceDiff(ctx, spec, space, headSHA); ok || err != nil {
			return diff, err
		}
		if ev != nil && len(ev.ChangedFiles) > 0 {
			return PRDiff{
				HeadSHA: headSHA,
				Files:   ev.ChangedFiles,
				Patch:   ev.DiffPatch,
			}, nil
		}
		// Read-only / report_only workclasses (such as research-spike) do not
		// open a GitHub PR. When no commits were produced relative to base_sha
		// (for example when verify_gate runs on a different worker pod without
		// the local checkout), treat the diff as cleanly empty rather than
		// escalating on a nonexistent GitHub PR.
		baseSHA := strings.TrimSpace(space.Metadata["base_sha"])
		if baseSHA != "" && headSHA != "" && baseSHA == headSHA {
			return PRDiff{HeadSHA: headSHA}, nil
		}
		// Avoid querying GitHub for a nonexistent PR on report_only workclasses
		// when Diffs is the real GitHubSCM; custom test fakes still run.
		if _, isGitHubSCM := a.Diffs.(*GitHubSCM); isGitHubSCM {
			return PRDiff{}, errors.New("engineering: report_only workclass produced commits without a local workspace checkout for diff inspection")
		}
	}
	return a.inspectDiff(ctx, spec, pr, space, headSHA, ev)
}

func (a *Adapter) inspectLocalWorkspaceDiff(ctx context.Context, spec StorySpec, space deliverable.Workspace, headSHA string) (PRDiff, bool, error) {
	if space.RootDir == "" {
		return PRDiff{}, false, nil
	}
	rootDir := space.RootDir
	gitBin := ""
	if gw, ok := a.Workspaces.(*GitWorkspaces); ok && gw != nil {
		gitBin = gw.Git
		if gw.Root != "" {
			confined, err := confineDir(gw.Root, rootDir)
			if err != nil {
				// When verify_gate executes on a different worker host/pod from
				// prepare_workspace, neither gw.Root nor space.RootDir may exist
				// locally. Treat missing paths as "no local checkout" so callers
				// fall through to PR diff / cross-worker zero-commit checks, while
				// keeping path-escape and symlink errors strictly fail-closed.
				if errors.Is(err, os.ErrNotExist) {
					return PRDiff{}, false, nil
				}
				return PRDiff{}, false, fmt.Errorf("engineering: invalid workspace root for diff inspection: %w", err)
			}
			rootDir = confined
		}
	}
	if dotGitInfo, err := os.Lstat(filepath.Join(rootDir, ".git")); err == nil {
		if dotGitInfo.Mode()&os.ModeSymlink != 0 {
			return PRDiff{}, false, errors.New("engineering: refusing workspace with symlink .git")
		}
		baseRef := firstNonEmpty(space.Metadata["base_sha"], spec.BaseBranch)
		if baseRef == "" || headSHA == "" {
			return PRDiff{}, false, nil
		}
		diff, err := InspectLocalGitDiff(ctx, gitBin, rootDir, baseRef, headSHA, defaultMaxPRPatchBytes)
		return diff, err == nil, err
	}
	return PRDiff{}, false, nil
}

func (a *Adapter) inspectDiff(ctx context.Context, spec StorySpec, pr PullRequest, space deliverable.Workspace, headSHA string, ev *GateEvidence) (PRDiff, error) {
	if pr.Number > 0 {
		if a.Diffs != nil {
			return a.Diffs.InspectPRDiff(ctx, spec, pr, headSHA)
		}
		if inspector, ok := a.SCM.(PRDiffInspector); ok && inspector != nil {
			return inspector.InspectPRDiff(ctx, spec, pr, headSHA)
		}
	}
	if diff, ok, err := a.inspectLocalWorkspaceDiff(ctx, spec, space, headSHA); ok || err != nil {
		return diff, err
	}
	if ev != nil && len(ev.ChangedFiles) > 0 {
		return PRDiff{
			HeadSHA: headSHA,
			Files:   ev.ChangedFiles,
			Patch:   ev.DiffPatch,
		}, nil
	}
	if a.Diffs != nil {
		return a.Diffs.InspectPRDiff(ctx, spec, pr, headSHA)
	}
	if inspector, ok := a.SCM.(PRDiffInspector); ok && inspector != nil {
		return inspector.InspectPRDiff(ctx, spec, pr, headSHA)
	}
	return PRDiff{}, errors.New("engineering: no PR diff inspector is available")
}

func checkPassed(ev GateEvidence, name string) bool {
	if st, ok := lookupCheckStatus(ev.Checks, name); ok && st == "passed" {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "ci":
		return ev.CIStatus == "passed"
	case "tests":
		return ev.TestsPassed
	case "lint":
		return ev.LintPassed
	case "criteria", "criteria_review":
		return ev.CriteriaPassed
	case "live_proof", "dev_proof", "vm_proof", "dev_vm_proof", "warm-vm", "vm-rehearsal":
		return devVMProofPassed(ev)
	}
	return false
}

func devVMProofPassed(ev GateEvidence) bool {
	if ev.LiveProofPassed {
		return true
	}
	for _, k := range []string{"live_proof", "dev_proof", "vm_proof", "dev_vm_proof", "warm-vm", "vm-rehearsal"} {
		if st, ok := lookupCheckStatus(ev.Checks, k); ok && st == "passed" {
			return true
		}
	}
	return false
}

func verifyShipProofEvidence(spec StorySpec, wc workclass.WorkClass, headSHA string, evidence map[string]string) bool {
	if evidence["verification_bar_passed"] != "true" {
		return false
	}
	if (wc.VerificationBar.RequireCI || spec.RequireCI) && evidence["ci_status"] != "passed" {
		return false
	}
	if wc.VerificationBar.RequireTests && evidence["tests_passed"] != "true" {
		return false
	}
	if wc.VerificationBar.RequireLint && evidence["lint_passed"] != "true" {
		return false
	}
	if wc.VerificationBar.RequireCriteriaReview && evidence["criteria_passed"] != "true" {
		return false
	}
	if wc.RequiresDevVMProof() && evidence["live_proof_passed"] != "true" {
		return false
	}
	for _, ch := range wc.VerificationBar.RequiredChecks {
		switch ch {
		case "adversarial_review", "live_proof", "dev_proof", "vm_proof", "dev_vm_proof":
			continue
		}
		if evidence["check:"+ch] != "passed" {
			return false
		}
	}
	if spec.ReviewMode == "ui" && evidence["click_proofs_head"] != headSHA {
		return false
	}
	if wc.RequiresAdversarialReview() && evidence["adversarial_review_status"] != "passed" {
		return false
	}
	return true
}

func copyProofEvidence(dst, src map[string]string) {
	for _, k := range []string{
		"ci_status",
		"tests_passed",
		"lint_passed",
		"criteria_passed",
		"live_proof_passed",
		"live_proof_ref",
		"adversarial_review_status",
		"adversarial_review_model",
		"adversarial_review_id",
		"adversarial_review_summary",
		"adversarial_review_blocking_count",
		"verification_bar_passed",
		"proof_bundle",
		"proposal_pr_only",
		"touched_proposal_paths",
		"boundary_diff_summary",
		"breaking_change",
	} {
		if v, ok := src[k]; ok && v != "" {
			dst[k] = v
		}
	}
}

func attachBoundaryProposalEvidence(dst map[string]string, wc workclass.WorkClass, files []workclass.DiffEntry, ev GateEvidence) {
	isProposal := wc.ID == workclass.PresetArchProposal || len(wc.Scope.ProposalPaths) > 0
	touched := workclass.MatchProposalPaths(wc, files)
	if len(touched) == 0 && len(ev.TouchedProposalPaths) > 0 {
		touched = ev.TouchedProposalPaths
	}
	if isProposal {
		dst["proposal_pr_only"] = "true"
	}
	if len(touched) > 0 {
		dst["touched_proposal_paths"] = marshalCompactJSON(touched)
	}
	if summary := strings.TrimSpace(ev.BoundaryDiffSummary); summary != "" {
		dst["boundary_diff_summary"] = summary
	}
	if isProposal || len(touched) > 0 || strings.TrimSpace(ev.BoundaryDiffSummary) != "" || ev.BreakingChange {
		dst["breaking_change"] = strconv.FormatBool(ev.BreakingChange)
	}
}

func attachBoundaryProposalMetadata(dst map[string]string, wc workclass.WorkClass, files []workclass.DiffEntry) {
	isProposal := wc.ID == workclass.PresetArchProposal || len(wc.Scope.ProposalPaths) > 0
	if isProposal {
		dst["proposal_pr_only"] = "true"
		dst["merged"] = "false"
	}
	if touched := workclass.MatchProposalPaths(wc, files); len(touched) > 0 {
		dst["touched_proposal_paths"] = marshalCompactJSON(touched)
	}
}

func marshalCompactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

func validStoryID(id string) bool {
	return storyIDPattern.MatchString(id) && !strings.Contains(id, "..")
}

func validBranchName(b string) bool {
	if b == "" || strings.HasPrefix(b, "-") || strings.HasPrefix(b, "/") || strings.HasSuffix(b, "/") ||
		strings.HasSuffix(b, ".") || strings.HasSuffix(b, ".lock") ||
		strings.Contains(b, "..") || strings.Contains(b, "//") || strings.Contains(b, "@{") ||
		b == "@" {
		return false
	}
	for i := range len(b) {
		c := b[i]
		if c <= 0x20 || c >= 0x7f {
			return false
		}
		switch c {
		case '~', '^', ':', '?', '*', '[', '\\':
			return false
		}
	}
	return true
}
