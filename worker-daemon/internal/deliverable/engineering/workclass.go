package engineering

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Canonical WorkClass IDs aligned with control-plane/internal/workclass.
const (
	WorkClassArchBoundary         = "arch-boundary"
	WorkClassAutonomousFeature    = "autonomous-feature"
	WorkClassOpsTriage            = "ops-triage"
	WorkClassOpsRepair            = "ops-repair"
	WorkClassReleaseSteward       = "release-steward"
	WorkClassSpecSteward          = "spec-steward"
	WorkClassPlannerSteward       = "planner-steward"
	WorkClassResearchSpike        = "research-spike"
	WorkClassUpstreamContribution = "upstream-contribution"
)

// GatePhase identifies which execution boundary a WorkClass gate governs.
type GatePhase string

const (
	GatePhasePreExecute GatePhase = "pre_execute"
	GatePhaseShip       GatePhase = "ship"
)

// GatePolicy defines the admission or shipping rule enforced at a WorkClass gate.
type GatePolicy string

const (
	GateAuto           GatePolicy = "auto"
	GateAutoMerge      GatePolicy = "auto_merge"
	GateAutoMergeMain  GatePolicy = "auto_merge_main"
	GateDeny           GatePolicy = "deny"
	GateHumanApproval  GatePolicy = "human_approval"
	GatePRReview       GatePolicy = "pr_review"
	GateReportOnly     GatePolicy = "report_only"
	GateSignedApproval GatePolicy = "signed_approval"
)

// EscalationAction defines what happens on failure, budget exceed, or policy denial.
type EscalationAction string

const (
	EscalationFallbackClass EscalationAction = "fallback_workclass"
	EscalationHalt          EscalationAction = "halt"
	EscalationHumanReview   EscalationAction = "human_review"
	EscalationNotify        EscalationAction = "notify"
)

// PolicyDenialReason is a stable, machine-readable reason a WorkClass policy check denied an action.
type PolicyDenialReason string

const (
	ReasonNone                PolicyDenialReason = ""
	ReasonUnknownWorkClass    PolicyDenialReason = "unknown_workclass"
	ReasonInvalidWorkClass    PolicyDenialReason = "invalid_workclass"
	ReasonUnknownGatePhase    PolicyDenialReason = "unknown_gate_phase"
	ReasonGateDenied          PolicyDenialReason = "gate_denied"
	ReasonApprovalRequired    PolicyDenialReason = "approval_required"
	ReasonSignedApprovalReq   PolicyDenialReason = "signed_approval_required"
	ReasonReviewRequired      PolicyDenialReason = "review_required"
	ReasonReportOnly          PolicyDenialReason = "report_only"
	ReasonVerificationFailed  PolicyDenialReason = "verification_bar_unmet"
	ReasonProtectedPath       PolicyDenialReason = "protected_path_violation"
	ReasonMalformedPath       PolicyDenialReason = "malformed_path"
	ReasonPathTraversal       PolicyDenialReason = "path_traversal"
	ReasonRepoOutOfScope      PolicyDenialReason = "repo_out_of_scope"
	ReasonDiffInspectionError PolicyDenialReason = "diff_inspection_failed"
)

// GateAction communicates the required action after a gate check.
type GateAction string

const (
	GateActionAllow      GateAction = "allow"
	GateActionWaitHuman  GateAction = "wait_human"
	GateActionWaitSigned GateAction = "wait_signed_approval"
	GateActionOpenPR     GateAction = "open_pr_for_review"
	GateActionReportOnly GateAction = "report_only"
	GateActionDeny       GateAction = "deny"
)

// DiffOperation describes how a file changed in a PR diff.
type DiffOperation string

const (
	DiffAdd    DiffOperation = "add"
	DiffModify DiffOperation = "modify"
	DiffDelete DiffOperation = "delete"
	DiffRename DiffOperation = "rename"
	DiffCopy   DiffOperation = "copy"
)

// DiffEntry is one changed file in a PR diff inspected by PolicyEvaluator.CheckPaths.
// On renames and copies, both OldPath and NewPath are canonicalized and inspected.
type DiffEntry struct {
	Operation DiffOperation `json:"operation,omitempty"`
	OldPath   string        `json:"old_path,omitempty"`
	NewPath   string        `json:"new_path,omitempty"`
	Path      string        `json:"path,omitempty"`
}

// PathViolation describes one protected-path match or malformed/traversal path.
type PathViolation struct {
	RawPath       string             `json:"raw_path"`
	CanonicalPath string             `json:"canonical_path,omitempty"`
	Pattern       string             `json:"pattern,omitempty"`
	Reason        PolicyDenialReason `json:"reason"`
	Message       string             `json:"message"`
}

// Sentinel errors returned by path canonicalization and WorkClass policy checks.
var (
	ErrMalformedPath = errors.New("engineering: malformed path")
	ErrPathTraversal = errors.New("engineering: path traversal")
)

// ArchBoundaryEscalationError is a typed escalation error returned fail-closed
// when a diff touches any protected_paths entry or when diff inspection fails.
// It wraps deliverable.ErrHumanWait so Hatchet parks the workstream durably
// for human arch-boundary approval without retrying or auto-merging.
type ArchBoundaryEscalationError struct {
	WorkClassID     string
	TargetWorkClass string
	Reason          PolicyDenialReason
	Message         string
	Violations      []PathViolation
	Cause           error
}

// Error implements error.
func (e *ArchBoundaryEscalationError) Error() string {
	target := e.TargetWorkClass
	if target == "" {
		target = WorkClassArchBoundary
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: escalate %q to %s (%s): %s", deliverable.ErrHumanWait.Error(), e.WorkClassID, target, e.Reason, e.Message)
	}
	return fmt.Sprintf("%s: escalate %q to %s (%s)", deliverable.ErrHumanWait.Error(), e.WorkClassID, target, e.Reason)
}

// Unwrap exposes deliverable.ErrHumanWait (and any underlying cause) to errors.Is / errors.As.
func (e *ArchBoundaryEscalationError) Unwrap() []error {
	if e.Cause != nil {
		return []error{deliverable.ErrHumanWait, e.Cause}
	}
	return []error{deliverable.ErrHumanWait}
}

// WorkClassGates configures admission (pre_execute) and delivery (ship) gates.
type WorkClassGates struct {
	PreExecute GatePolicy `json:"pre_execute"`
	Ship       GatePolicy `json:"ship"`
}

// WorkClassVerificationBar declares the verification checks required before shipping.
type WorkClassVerificationBar struct {
	RequireTests             bool     `json:"require_tests,omitempty"`
	RequireLint              bool     `json:"require_lint,omitempty"`
	RequireCI                bool     `json:"require_ci,omitempty"`
	RequireCriteriaReview    bool     `json:"require_criteria_review,omitempty"`
	RequireAdversarialReview bool     `json:"require_adversarial_review,omitempty"`
	AdversarialReviewAlias   string   `json:"adversarial_review_alias,omitempty"`
	RequireLiveProof         bool     `json:"require_live_proof,omitempty"`
	RequireDevVMProof        bool     `json:"require_dev_vm_proof,omitempty"`
	RequiredChecks           []string `json:"required_checks,omitempty"`
	MaxReworkAttempts        int      `json:"max_rework_attempts,omitempty"`
}

// HasRequirements reports whether at least one verification requirement is enabled.
func (v WorkClassVerificationBar) HasRequirements() bool {
	return v.RequireTests || v.RequireLint || v.RequireCI ||
		v.RequireCriteriaReview || v.RequireAdversarialReview ||
		v.RequireLiveProof || v.RequireDevVMProof || len(v.RequiredChecks) > 0
}

// WorkClassScope constrains which repositories and paths a WorkClass may affect.
type WorkClassScope struct {
	Repos          []string `json:"repos,omitempty"`
	ProtectedPaths []string `json:"protected_paths,omitempty"`
}

// WorkClassBudget carries optional WorkClass execution bounds.
type WorkClassBudget struct {
	MaxUSD        float64 `json:"max_usd,omitempty"`
	MaxWallClock  string  `json:"max_wall_clock,omitempty"`
	MaxRetries    int     `json:"max_retries,omitempty"`
	MaxOpenPRs    int     `json:"max_open_prs,omitempty"`
	MaxSpawnDepth int     `json:"max_spawn_depth,omitempty"`
	Concurrency   int     `json:"concurrency,omitempty"`
}

// WorkClassEscalation configures operator escalation behavior on errors and policy stops.
type WorkClassEscalation struct {
	OnFailure       EscalationAction `json:"on_failure,omitempty"`
	OnBudgetExceed  EscalationAction `json:"on_budget_exceed,omitempty"`
	OnPolicyDenial  EscalationAction `json:"on_policy_denial,omitempty"`
	Channel         string           `json:"channel,omitempty"`
	TargetWorkClass string           `json:"target_workclass,omitempty"`
}

// WorkClass is the resolved declarative policy attached to a workstream.
// Its JSON shape is wire-compatible with control-plane/internal/workclass.WorkClass
// and supports engineering-specific adversarial review and auto_merge_main fields.
type WorkClass struct {
	ID                 string                   `json:"id"`
	Description        string                   `json:"description,omitempty"`
	DeliverableAdapter string                   `json:"deliverable_adapter,omitempty"`
	Triggers           []string                 `json:"triggers,omitempty"`
	Lifecycle          []string                 `json:"lifecycle,omitempty"`
	Gates              WorkClassGates           `json:"gates"`
	VerificationBar    WorkClassVerificationBar `json:"verification_bar"`
	Scope              WorkClassScope           `json:"scope"`
	Budget             WorkClassBudget          `json:"budget,omitempty"`
	Escalation         WorkClassEscalation      `json:"escalation,omitempty"`
}

// Clone returns a deep copy of w.
func (w WorkClass) Clone() WorkClass {
	w.Triggers = slices.Clone(w.Triggers)
	w.Lifecycle = slices.Clone(w.Lifecycle)
	w.VerificationBar.RequiredChecks = slices.Clone(w.VerificationBar.RequiredChecks)
	w.Scope.Repos = slices.Clone(w.Scope.Repos)
	w.Scope.ProtectedPaths = slices.Clone(w.Scope.ProtectedPaths)
	return w
}

// RequiresAdversarialReview reports whether w requires the cross-model
// adversarial_review stage in verify_gate. Auto-merge ship policies always
// require adversarial review fail-closed.
func (w WorkClass) RequiresAdversarialReview() bool {
	if w.VerificationBar.RequireAdversarialReview || isAutoMergeShipGate(w.Gates.Ship) {
		return true
	}
	return slices.Contains(w.VerificationBar.RequiredChecks, "adversarial_review")
}

// RequiresDevVMProof reports whether w requires a dev/VM live proof.
func (w WorkClass) RequiresDevVMProof() bool {
	if w.VerificationBar.RequireLiveProof || w.VerificationBar.RequireDevVMProof {
		return true
	}
	for _, ch := range w.VerificationBar.RequiredChecks {
		switch ch {
		case "live_proof", "dev_proof", "vm_proof", "dev_vm_proof":
			return true
		}
	}
	return false
}

// AdversarialReviewModelAlias returns the configured logical model alias for
// adversarial review, defaulting to DefaultAdversarialReviewModel ("review").
func (w WorkClass) AdversarialReviewModelAlias() string {
	alias := strings.TrimSpace(w.VerificationBar.AdversarialReviewAlias)
	if alias == "" {
		return DefaultAdversarialReviewModel
	}
	return alias
}

var workClassIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// mandatoryProtectedPaths are hard-invariant security-boundary, policy, signing,
// CI workflow, and metal prod Flux paths enforced fail-closed on every WorkClass.
var mandatoryProtectedPaths = []string{
	"**/workclass*.json",
	"**/workclass*.yaml",
	"**/workclass*.yml",
	"control-plane/internal/workclass/**",
	"control-plane/internal/egress/**",
	"control-plane/cmd/cp-egress/**",
	"control-plane/egress/**",
	".sortie/egress.yaml",
	".sortie/egress.yml",
	".sortie/forge.yaml",
	".sortie/forge.yml",
	".github/workflows/**",
	".forgejo/workflows/**",
	"**/nono/**",
	"**/nono-*",
	"**/run-nono*",
	"**/BOUNDARIES.md",
	"**/allowed_signers",
	"**/keys.yaml",
	"**/keys.yml",
	"openspec/decisions/**",
	"decisions/**/decision.json",
	"**/flux-system/**",
	"**/environments/metal.yml",
	"**/environments/metal.yaml",
}

// MandatoryProtectedPaths returns a copy of the hard-invariant protected path
// globs enforced fail-closed across every WorkClass.
func MandatoryProtectedPaths() []string {
	return slices.Clone(mandatoryProtectedPaths)
}

func isAutoMergeShipGate(g GatePolicy) bool {
	return g == GateAutoMergeMain || g == GateAutoMerge
}

func validPreExecuteGate(g GatePolicy) bool {
	switch g {
	case GateAuto, GateDeny, GateHumanApproval, GateSignedApproval:
		return true
	}
	return false
}

func validShipGate(g GatePolicy) bool {
	switch g {
	case GateAutoMerge, GateAutoMergeMain, GateDeny, GateHumanApproval, GatePRReview, GateReportOnly, GateSignedApproval:
		return true
	}
	return false
}

// Validate checks schema, gate enums, protected_paths globs, and hard invariants
// on w, failing closed on any violation.
func (w WorkClass) Validate() error {
	if !workClassIDPattern.MatchString(w.ID) {
		return fmt.Errorf("engineering: invalid work_class id %q", w.ID)
	}
	if w.DeliverableAdapter != "" && w.DeliverableAdapter != Kind {
		return fmt.Errorf("engineering: work_class %q targets deliverable_adapter %q, want %q", w.ID, w.DeliverableAdapter, Kind)
	}
	if !validPreExecuteGate(w.Gates.PreExecute) {
		return fmt.Errorf("engineering: work_class %q has unknown pre_execute gate %q", w.ID, w.Gates.PreExecute)
	}
	if !validShipGate(w.Gates.Ship) {
		return fmt.Errorf("engineering: work_class %q has unknown ship gate %q", w.ID, w.Gates.Ship)
	}
	if w.ID == WorkClassArchBoundary {
		if w.Gates.PreExecute != GateSignedApproval && w.Gates.PreExecute != GateDeny {
			return fmt.Errorf("engineering: work_class %q hard invariant violation: pre_execute gate %q weakens mandatory signed_approval", w.ID, w.Gates.PreExecute)
		}
		if w.Gates.Ship != GateSignedApproval && w.Gates.Ship != GateDeny {
			return fmt.Errorf("engineering: work_class %q hard invariant violation: ship gate %q weakens mandatory signed_approval", w.ID, w.Gates.Ship)
		}
	}
	if w.VerificationBar.MaxReworkAttempts < 0 {
		return fmt.Errorf("engineering: work_class %q has negative max_rework_attempts %d", w.ID, w.VerificationBar.MaxReworkAttempts)
	}
	if alias := w.VerificationBar.AdversarialReviewAlias; alias != "" && (strings.TrimSpace(alias) != alias || hasControlChars(alias)) {
		return fmt.Errorf("engineering: work_class %q has invalid adversarial_review_alias %q", w.ID, alias)
	}
	for _, ch := range w.VerificationBar.RequiredChecks {
		if strings.TrimSpace(ch) == "" || strings.TrimSpace(ch) != ch || hasControlChars(ch) {
			return fmt.Errorf("engineering: work_class %q has invalid required check %q", w.ID, ch)
		}
	}
	for _, repo := range w.Scope.Repos {
		if err := validateRepoBinding(repo); err != nil {
			return fmt.Errorf("engineering: work_class %q: %w", w.ID, err)
		}
	}
	for _, pat := range w.Scope.ProtectedPaths {
		if err := ValidateGlob(pat); err != nil {
			return fmt.Errorf("engineering: work_class %q: invalid protected_paths glob %q: %w", w.ID, pat, err)
		}
	}
	return nil
}

// PolicyDecision is the deterministic outcome of a PolicyEvaluator check.
type PolicyDecision struct {
	Allowed     bool               `json:"allowed"`
	WorkClassID string             `json:"workclass_id"`
	Reason      PolicyDenialReason `json:"reason,omitempty"`
	Message     string             `json:"message,omitempty"`
	GatePolicy  GatePolicy         `json:"gate_policy,omitempty"`
	GateAction  GateAction         `json:"gate_action,omitempty"`
	Violations  []PathViolation    `json:"violations,omitempty"`
	Escalation  EscalationAction   `json:"escalation,omitempty"`
}

// GateCheckRequest asks whether a WorkClass may pass its pre_execute or ship gate.
type GateCheckRequest struct {
	Phase                      GatePhase
	HumanApproved              bool
	SignedApproved             bool
	PRReviewed                 bool
	ArchBoundarySignedApproval bool
	TouchesProtectedPaths      bool
	VerificationPassed         bool
	ShipAction                 GatePolicy
}

// PathCheckRequest asks whether a PR diff's changed files comply with scope.repos
// and scope.protected_paths for a WorkClass.
type PathCheckRequest struct {
	Repo                       string
	Entries                    []DiffEntry
	ArchBoundarySignedApproval bool
}

// PolicyEvaluator enforces WorkClass gate and path policies deterministically.
type PolicyEvaluator interface {
	CheckGate(wc WorkClass, req GateCheckRequest) PolicyDecision
	CheckPaths(wc WorkClass, req PathCheckRequest) PolicyDecision
}

// WorkClassResolver optionally resolves a WorkClass by ID when a workstream
// provides only work_class_id or a work_class label instead of an inline WorkClass.
type WorkClassResolver interface {
	ResolveWorkClass(ctx context.Context, id string) (WorkClass, bool, error)
}

// LocalPolicyEvaluator is the default deterministic fail-closed PolicyEvaluator.
type LocalPolicyEvaluator struct{}

// NewPolicyEvaluator returns the default fail-closed PolicyEvaluator.
func NewPolicyEvaluator() *LocalPolicyEvaluator {
	return &LocalPolicyEvaluator{}
}

// CheckGate enforces pre_execute or ship gate rules for wc.
func (*LocalPolicyEvaluator) CheckGate(wc WorkClass, req GateCheckRequest) PolicyDecision {
	if err := wc.Validate(); err != nil {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  GateActionDeny,
			Escalation:  EscalationHalt,
		}
	}
	switch req.Phase {
	case GatePhasePreExecute:
		return checkPreExecuteGate(wc, req)
	case GatePhaseShip:
		return checkShipGate(wc, req)
	default:
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonUnknownGatePhase,
			Message:     fmt.Sprintf("workclass %q: unknown gate phase %q", wc.ID, req.Phase),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
}

func checkPreExecuteGate(wc WorkClass, req GateCheckRequest) PolicyDecision {
	policy := wc.Gates.PreExecute
	if req.TouchesProtectedPaths && !req.ArchBoundarySignedApproval {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonProtectedPath,
			Message:     fmt.Sprintf("workclass %q: execution touches protected_paths without %s signed approval", wc.ID, WorkClassArchBoundary),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	switch policy {
	case GateAuto:
		return PolicyDecision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionAllow,
		}
	case GateHumanApproval:
		if req.HumanApproved || req.SignedApproved {
			return PolicyDecision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonApprovalRequired,
			Message:     fmt.Sprintf("workclass %q: pre_execute gate requires human approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitHuman,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateSignedApproval:
		if req.SignedApproved || req.ArchBoundarySignedApproval {
			return PolicyDecision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonSignedApprovalReq,
			Message:     fmt.Sprintf("workclass %q: pre_execute gate requires signed approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitSigned,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateDeny:
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: pre_execute gate is set to deny", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	default:
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: unrecognized pre_execute gate %q", wc.ID, policy),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
}

func checkShipGate(wc WorkClass, req GateCheckRequest) PolicyDecision {
	policy := wc.Gates.Ship
	if req.ShipAction != "" && (!validShipGate(req.ShipAction) || req.ShipAction == GateDeny) {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: invalid ship action %q", wc.ID, req.ShipAction),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.TouchesProtectedPaths && !req.ArchBoundarySignedApproval {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonProtectedPath,
			Message:     fmt.Sprintf("workclass %q: shipping touches protected_paths without %s signed approval", wc.ID, WorkClassArchBoundary),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if (wc.VerificationBar.HasRequirements() || isAutoMergeShipGate(policy)) && !req.VerificationPassed {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonVerificationFailed,
			Message:     fmt.Sprintf("workclass %q: ship gate blocked because verification_bar requirements did not pass", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnFailure,
		}
	}
	switch policy {
	case GateAutoMerge, GateAutoMergeMain:
		if req.ShipAction != "" && !isAutoMergeShipGate(req.ShipAction) && req.ShipAction != GatePRReview {
			return PolicyDecision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonGateDenied,
				Message:     fmt.Sprintf("workclass %q: ship action %q is incompatible with ship gate %q", wc.ID, req.ShipAction, policy),
				GatePolicy:  policy,
				GateAction:  GateActionDeny,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		return PolicyDecision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionAllow,
		}
	case GatePRReview:
		if isAutoMergeShipGate(req.ShipAction) {
			return PolicyDecision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonReviewRequired,
				Message:     fmt.Sprintf("workclass %q: ship gate %q forbids auto-merge", wc.ID, policy),
				GatePolicy:  policy,
				GateAction:  GateActionOpenPR,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		if req.PRReviewed || req.HumanApproved || req.SignedApproved {
			return PolicyDecision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonReviewRequired,
			Message:     fmt.Sprintf("workclass %q: ship gate requires pull-request review before merge", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionOpenPR,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateHumanApproval:
		if isAutoMergeShipGate(req.ShipAction) {
			return PolicyDecision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonApprovalRequired,
				Message:     fmt.Sprintf("workclass %q: ship gate %q forbids auto-merge", wc.ID, policy),
				GatePolicy:  policy,
				GateAction:  GateActionWaitHuman,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		if req.HumanApproved || req.SignedApproved {
			return PolicyDecision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonApprovalRequired,
			Message:     fmt.Sprintf("workclass %q: ship gate requires human approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitHuman,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateSignedApproval:
		if isAutoMergeShipGate(req.ShipAction) {
			return PolicyDecision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonSignedApprovalReq,
				Message:     fmt.Sprintf("workclass %q: ship gate %q forbids auto-merge", wc.ID, policy),
				GatePolicy:  policy,
				GateAction:  GateActionWaitSigned,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		if req.SignedApproved || req.ArchBoundarySignedApproval {
			return PolicyDecision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonSignedApprovalReq,
			Message:     fmt.Sprintf("workclass %q: ship gate requires signed approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitSigned,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateReportOnly:
		if req.ShipAction != "" && req.ShipAction != GateReportOnly {
			return PolicyDecision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonReportOnly,
				Message:     fmt.Sprintf("workclass %q: ship gate is report_only; %q is forbidden", wc.ID, req.ShipAction),
				GatePolicy:  policy,
				GateAction:  GateActionReportOnly,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		return PolicyDecision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionReportOnly,
		}
	case GateDeny:
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: ship gate is set to deny", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	default:
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: unrecognized ship gate %q", wc.ID, policy),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
}

// CheckPaths canonicalizes and inspects every path in req.Entries against
// wc.Scope.Repos and the union of wc.Scope.ProtectedPaths and mandatoryProtectedPaths.
// Renames and copies inspect both OldPath and NewPath; malformed or traversal
// paths always fail closed.
func (*LocalPolicyEvaluator) CheckPaths(wc WorkClass, req PathCheckRequest) PolicyDecision {
	if err := wc.Validate(); err != nil {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  GateActionDeny,
			Escalation:  EscalationHalt,
		}
	}
	if req.Repo != "" && len(wc.Scope.Repos) > 0 && !repoAllowed(req.Repo, wc.Scope.Repos) {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonRepoOutOfScope,
			Message:     fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, req.Repo),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}

	patterns := appendUniqueStrings(wc.Scope.ProtectedPaths, mandatoryProtectedPaths)
	var violations []PathViolation

	for i, entry := range req.Entries {
		rawPaths, entryErr := extractDiffPaths(entry)
		if entryErr != nil {
			violations = append(violations, PathViolation{
				RawPath: firstNonEmpty(entry.Path, entry.NewPath, entry.OldPath),
				Reason:  ReasonMalformedPath,
				Message: fmt.Sprintf("diff entry %d: %s", i, entryErr.Error()),
			})
			continue
		}
		for _, raw := range rawPaths {
			canon, err := CanonicalizePath(raw)
			if err != nil {
				reason := ReasonMalformedPath
				if errors.Is(err, ErrPathTraversal) {
					reason = ReasonPathTraversal
				}
				violations = append(violations, PathViolation{
					RawPath: raw,
					Reason:  reason,
					Message: err.Error(),
				})
				continue
			}
			if req.ArchBoundarySignedApproval {
				continue
			}
			if pat, matched := firstMatchingProtectedPath(patterns, canon); matched {
				violations = append(violations, PathViolation{
					RawPath:       raw,
					CanonicalPath: canon,
					Pattern:       pat,
					Reason:        ReasonProtectedPath,
					Message:       fmt.Sprintf("path %q matches protected_paths pattern %q without %s signed approval", canon, pat, WorkClassArchBoundary),
				})
			}
		}
	}

	if len(violations) > 0 {
		return PolicyDecision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      prioritizePathReason(violations),
			Message:     fmt.Sprintf("workclass %q: %d path policy violation(s): %s", wc.ID, len(violations), violations[0].Message),
			Violations:  violations,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	return PolicyDecision{
		Allowed:     true,
		WorkClassID: wc.ID,
	}
}

func extractDiffPaths(entry DiffEntry) ([]string, error) {
	switch entry.Operation {
	case "", DiffAdd, DiffModify, DiffDelete:
		var out []string
		for _, p := range []string{entry.OldPath, entry.NewPath, entry.Path} {
			if p != "" && !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
		if len(out) == 0 {
			return nil, errors.New("diff entry carries no path")
		}
		return out, nil
	case DiffRename, DiffCopy:
		if entry.OldPath == "" || entry.NewPath == "" {
			return nil, fmt.Errorf("%s diff entry requires both old_path and new_path", entry.Operation)
		}
		out := []string{entry.OldPath}
		for _, p := range []string{entry.NewPath, entry.Path} {
			if p != "" && !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown diff operation %q", entry.Operation)
	}
}

func firstMatchingProtectedPath(patterns []string, canonicalPath string) (string, bool) {
	for _, pat := range patterns {
		if ValidateGlob(pat) != nil {
			// Defensive fail-closed on invalid pattern.
			return pat, true
		}
		if matchCanonicalGlob(pat, canonicalPath) {
			return pat, true
		}
	}
	return "", false
}

func prioritizePathReason(violations []PathViolation) PolicyDenialReason {
	best := ReasonProtectedPath
	for _, v := range violations {
		if v.Reason == ReasonPathTraversal {
			return ReasonPathTraversal
		}
		if v.Reason == ReasonMalformedPath {
			best = ReasonMalformedPath
		}
	}
	return best
}

// CanonicalizePath validates and canonicalizes a repository-relative file path.
// It fails closed on empty strings, control characters, backslashes, absolute
// paths, drive prefixes, trailing slashes, and any ".." traversal segment.
func CanonicalizePath(raw string) (string, error) {
	if raw == "" || strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("%w: empty path", ErrMalformedPath)
	}
	if hasControlChars(raw) {
		return "", fmt.Errorf("%w: path %q contains control characters", ErrMalformedPath, raw)
	}
	if strings.ContainsRune(raw, '\\') {
		return "", fmt.Errorf("%w: path %q contains backslash separator", ErrMalformedPath, raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: absolute path %q is not allowed", ErrMalformedPath, raw)
	}
	if strings.HasSuffix(raw, "/") {
		return "", fmt.Errorf("%w: path %q must not end with '/'", ErrMalformedPath, raw)
	}
	if hasWindowsDrivePrefix(raw) {
		return "", fmt.Errorf("%w: drive-prefixed path %q is not allowed", ErrMalformedPath, raw)
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: path %q contains '..' segment", ErrPathTraversal, raw)
		}
	}
	clean := path.Clean(raw)
	if clean == "" || clean == "." || clean == ".." ||
		strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", fmt.Errorf("%w: path %q resolves to %q", ErrPathTraversal, raw, clean)
	}
	return clean, nil
}

// ValidateGlob validates a protected_paths glob pattern supporting POSIX
// path.Match wildcards and standalone "**" recursive segments.
func ValidateGlob(pattern string) error {
	if pattern == "" || strings.TrimSpace(pattern) != pattern {
		return errors.New("glob pattern must be non-empty without leading or trailing whitespace")
	}
	if hasControlChars(pattern) {
		return errors.New("glob pattern contains control characters")
	}
	if strings.ContainsRune(pattern, '\\') {
		return errors.New("glob pattern must use '/' separators, not '\\'")
	}
	if strings.HasPrefix(pattern, "/") || strings.HasSuffix(pattern, "/") {
		return errors.New("glob pattern must be relative without leading or trailing '/'")
	}
	if hasWindowsDrivePrefix(pattern) {
		return errors.New("glob pattern must not include a drive prefix")
	}
	for seg := range strings.SplitSeq(pattern, "/") {
		if seg == "" {
			return errors.New("glob pattern contains empty segment '//'")
		}
		if seg == "." || seg == ".." {
			return fmt.Errorf("glob pattern must not contain %q segment", seg)
		}
		if strings.Contains(seg, "**") {
			if seg != "**" {
				return fmt.Errorf("glob segment %q: '**' must be a standalone path segment", seg)
			}
			continue
		}
		if _, err := path.Match(seg, ""); err != nil {
			return fmt.Errorf("invalid glob segment %q: %w", seg, err)
		}
	}
	return nil
}

// MatchGlob reports whether rawPath matches pattern, failing closed on invalid
// globs or malformed/traversal paths.
func MatchGlob(pattern, rawPath string) (bool, error) {
	if err := ValidateGlob(pattern); err != nil {
		return false, err
	}
	clean, err := CanonicalizePath(rawPath)
	if err != nil {
		return false, err
	}
	return matchCanonicalGlob(pattern, clean), nil
}

// matchCanonicalGlob matches an already-validated glob pattern against an
// already-canonicalized relative path in deterministic O(P*N) time.
func matchCanonicalGlob(pattern, canonicalPath string) bool {
	patSegs := strings.Split(pattern, "/")
	pathSegs := strings.Split(canonicalPath, "/")
	pLen := len(patSegs)
	nLen := len(pathSegs)

	prev := make([]bool, nLen+1)
	curr := make([]bool, nLen+1)
	prev[0] = true

	for i := 1; i <= pLen; i++ {
		clear(curr)
		pat := patSegs[i-1]
		if pat == "**" {
			curr[0] = prev[0]
			for j := 1; j <= nLen; j++ {
				curr[j] = prev[j] || curr[j-1]
			}
		} else {
			for j := 1; j <= nLen; j++ {
				if !prev[j-1] {
					continue
				}
				matched, err := path.Match(pat, pathSegs[j-1])
				if err == nil && matched {
					curr[j] = true
				}
			}
		}
		prev, curr = curr, prev
	}
	return prev[nLen]
}

func validateRepoBinding(repo string) error {
	if repo == "" || strings.TrimSpace(repo) != repo || hasControlChars(repo) {
		return fmt.Errorf("invalid repo binding %q", repo)
	}
	if repo == "*" {
		return nil
	}
	if strings.ContainsAny(repo, " \t\\") || strings.HasPrefix(repo, "/") || strings.HasSuffix(repo, "/") {
		return fmt.Errorf("invalid repo binding %q", repo)
	}
	for seg := range strings.SplitSeq(repo, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid repo binding %q", repo)
		}
	}
	return nil
}

func repoAllowed(repo string, allowed []string) bool {
	for _, a := range allowed {
		if a == "*" || a == repo {
			return true
		}
	}
	return false
}

func appendUniqueStrings(groups ...[]string) []string {
	var out []string
	seen := map[string]bool{}
	for _, g := range groups {
		for _, s := range g {
			if s == "" || seen[s] {
				continue
			}
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func hasWindowsDrivePrefix(s string) bool {
	if len(s) < 2 || s[1] != ':' {
		return false
	}
	c := s[0]
	return ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z')
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
