// Package engineering implements the engineering Deliverable Adapter over
// Hatchet steps (openspec hatchet-durable-deliverable-layer, design D3).
//
// It isolates Git bundles, signed plan-decisions-in-git authorization checks,
// PR creation, CI checks, criteria review, UI click-proofs, and human/auto
// merge rules so zero Git/PR semantics leak into Hatchet core.
package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Kind is the registered deliverable kind for software engineering stories.
const Kind = "engineering"

// StoryDecision mirrors the signed plan-decisions-in-git state for a story.
type StoryDecision struct {
	StoryID   string `json:"story_id"`
	State     string `json:"state"` // "approved", "draft", "withdrawn", "canceled"
	SignedBy  string `json:"signed_by,omitempty"`
	CommitSHA string `json:"commit_sha,omitempty"`
}

// StorySpec is the JSON input payload carried in WorkstreamContext.Input for
// an engineering deliverable.
type StorySpec struct {
	StoryID            string `json:"story_id"`
	Repository         string `json:"repository"`
	BaseBranch         string `json:"base_branch"`
	Branch             string `json:"branch"`
	Title              string `json:"title"`
	ReviewMode         string `json:"review_mode,omitempty"` // "", "criteria", "ui", "human"
	RequireCI          bool   `json:"require_ci,omitempty"`
	AutoMerge          bool   `json:"auto_merge,omitempty"`
	MergeStrategy      string `json:"merge_strategy,omitempty"`
	ResumeSnapshotRef  string `json:"resume_snapshot_ref,omitempty"`
	ResumeFromWorkerID string `json:"resume_from_worker_id,omitempty"`
	// RemoteDir, when set, is the worker's checkout the branch is pushed
	// from, and through which a review note is read.
	RemoteDir string `json:"remote_dir,omitempty"`
}

// DecisionChecker verifies signed story approval state from plan-decisions-in-git.
type DecisionChecker interface {
	CheckStory(ctx context.Context, storyID string) (StoryDecision, error)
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

// GateEvidence captures CI, criteria review, and UI click-proof results for a PR head.
type GateEvidence struct {
	CIStatus          string // "passed", "failed", "pending"
	CriteriaPassed    bool
	CriteriaSummary   string
	ClickProofsHead   string // commit SHA recorded in `sortie:click-proofs passed <sha>`
	HumanApproved     bool
	PullRequestURL    string
	PullRequestNumber int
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
	Decisions  DecisionChecker
	Workspaces WorkspaceManager
	Sessions   SessionExecutor
	Gates      GateEvaluator
	SCM        SCMClient
}

// Kind implements deliverable.Adapter.
func (*Adapter) Kind() string { return Kind }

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
	return spec, nil
}

func (a *Adapter) requireApproved(ctx context.Context, storyID string) (StoryDecision, error) {
	if a.Decisions == nil {
		return StoryDecision{}, errors.New("engineering: decision checker is not configured")
	}
	dec, err := a.Decisions.CheckStory(ctx, storyID)
	if err != nil {
		return StoryDecision{}, fmt.Errorf("engineering: check decision for %s: %w", storyID, err)
	}
	if dec.State != "approved" {
		return dec, fmt.Errorf("%w: story %s decision state is %q (signed git approval required)", deliverable.ErrNotAuthorized, storyID, dec.State)
	}
	if dec.SignedBy == "" {
		return dec, fmt.Errorf("%w: story %s approval lacks hardware-signed author", deliverable.ErrNotAuthorized, storyID)
	}
	return dec, nil
}

// PrepareWorkspace verifies signed story authorization in plan-decisions-in-git
// and either restores a cross-host workspace snapshot or seeds a fresh Git bundle.
func (a *Adapter) PrepareWorkspace(ctx context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	dec, err := a.requireApproved(ctx, spec.StoryID)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	if a.Workspaces == nil {
		return deliverable.Workspace{}, errors.New("engineering: workspace manager is not configured")
	}
	if spec.ResumeSnapshotRef != "" {
		root, err := a.Workspaces.RestoreSnapshot(ctx, ws, spec, spec.ResumeSnapshotRef)
		if err != nil {
			return deliverable.Workspace{}, err
		}
		return deliverable.Workspace{
			RootDir:     root,
			SnapshotRef: spec.ResumeSnapshotRef,
			ResumedFrom: spec.ResumeFromWorkerID,
			Metadata: map[string]string{
				"story_id":        spec.StoryID,
				"decision_commit": dec.CommitSHA,
				"repository":      spec.Repository,
				"branch":          spec.Branch,
			},
		}, nil
	}
	root, baseSHA, err := a.Workspaces.SeedBundle(ctx, ws, spec)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	return deliverable.Workspace{
		RootDir: root,
		Metadata: map[string]string{
			"story_id":        spec.StoryID,
			"decision_commit": dec.CommitSHA,
			"repository":      spec.Repository,
			"branch":          spec.Branch,
			"base_sha":        baseSHA,
		},
	}, nil
}

// ExecuteSession invokes the sandboxed agent session and translates egress
// quota/runaway cutoffs into deliverable.ErrQuotaStopped so Hatchet parks
// immediately without retrying blindly.
func (a *Adapter) ExecuteSession(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (deliverable.SessionResult, error) {
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	if a.Sessions == nil {
		return deliverable.SessionResult{}, errors.New("engineering: session executor is not configured")
	}
	out, err := a.Sessions.RunSession(ctx, ws, spec, space)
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
// SHA parity with sortie), and explicit human review waits before shipping.
func (a *Adapter) VerifyGate(ctx context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	if a.Gates == nil {
		return deliverable.GateResult{}, errors.New("engineering: gate evaluator is not configured")
	}
	headSHA := session.Metadata["head_sha"]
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

// ShipDeliverable re-checks signed plan-decisions-in-git custody, opens or
// updates the pull request, and merges only when AutoMerge is enabled.
func (a *Adapter) ShipDeliverable(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship unverified gate %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	// Re-verify signed Git approval before mutating the target repository so a
	// withdrawn/canceled story cannot merge after execution started.
	if _, err := a.requireApproved(ctx, spec.StoryID); err != nil {
		return deliverable.ShipResult{}, err
	}
	if a.SCM == nil {
		return deliverable.ShipResult{}, errors.New("engineering: SCM client is not configured")
	}
	headSHA := session.Metadata["head_sha"]
	if headSHA == "" {
		return deliverable.ShipResult{}, errors.New("engineering: session produced no head commit SHA")
	}
	if gw, ok := a.Workspaces.(*GitWorkspaces); ok && gw != nil && gw.Root != "" {
		if spec.RemoteDir != "" {
			cleanDir, err := confineDir(gw.Root, spec.RemoteDir)
			if err != nil {
				return deliverable.ShipResult{}, fmt.Errorf("engineering: invalid remote_dir: %w", err)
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
			"pr_number": fmt.Sprintf("%d", pr.Number),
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
