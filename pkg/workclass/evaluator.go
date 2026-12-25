package workclass

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

// DenialReason is a stable, machine-readable reason a policy check denied an action.
type DenialReason string

const (
	ReasonNone                       DenialReason = ""
	ReasonUnknownWorkClass           DenialReason = "unknown_workclass"
	ReasonInvalidWorkClass           DenialReason = "invalid_workclass"
	ReasonUnknownTrigger             DenialReason = "unknown_trigger"
	ReasonTriggerNotAllowed          DenialReason = "trigger_not_allowed"
	ReasonUnknownGatePhase           DenialReason = "unknown_gate_phase"
	ReasonGateDenied                 DenialReason = "gate_denied"
	ReasonApprovalRequired           DenialReason = "approval_required"
	ReasonSignedApprovalReq          DenialReason = "signed_approval_required"
	ReasonReviewRequired             DenialReason = "review_required"
	ReasonReportOnly                 DenialReason = "report_only"
	ReasonVerificationFailed         DenialReason = "verification_bar_unmet"
	ReasonProtectedPath              DenialReason = "protected_path_violation"
	ReasonMalformedPath              DenialReason = "malformed_path"
	ReasonPathTraversal              DenialReason = "path_traversal"
	ReasonRepoOutOfScope             DenialReason = "repo_out_of_scope"
	ReasonConcurrencyExceeded        DenialReason = "concurrency_limit_exceeded"
	ReasonOpenPRsExceeded            DenialReason = "open_prs_limit_exceeded"
	ReasonSpawnDepthExceeded         DenialReason = "spawn_depth_exceeded"
	ReasonBudgetExceeded             DenialReason = "budget_usd_exceeded"
	ReasonWallClockExceeded          DenialReason = "wall_clock_exceeded"
	ReasonRetriesExceeded            DenialReason = "retries_limit_exceeded"
	ReasonInvalidRequest             DenialReason = "invalid_request"
	ReasonInvalidLifecycleTransition DenialReason = "invalid_lifecycle_transition"
)

// GateAction communicates the required control-plane action after a gate check.
type GateAction string

const (
	GateActionAllow      GateAction = "allow"
	GateActionWaitHuman  GateAction = "wait_human"
	GateActionWaitSigned GateAction = "wait_signed_approval"
	GateActionOpenPR     GateAction = "open_pr_for_review"
	GateActionReportOnly GateAction = "report_only"
	GateActionDeny       GateAction = "deny"
)

// DiffOperation describes how a file changed in a diff.
type DiffOperation string

const (
	DiffAdd    DiffOperation = "add"
	DiffModify DiffOperation = "modify"
	DiffDelete DiffOperation = "delete"
	DiffRename DiffOperation = "rename"
	DiffCopy   DiffOperation = "copy"
)

// DiffEntry is one changed file in a diff inspected by CheckPaths / EvaluatePaths.
// For renames and copies, both OldPath and NewPath are canonicalized and inspected.
type DiffEntry struct {
	Operation DiffOperation `json:"operation,omitempty"`
	OldPath   string        `json:"old_path,omitempty"`
	NewPath   string        `json:"new_path,omitempty"`
	Path      string        `json:"path,omitempty"`
}

// PathViolation describes one protected-path match or malformed/traversal path.
type PathViolation struct {
	RawPath       string       `json:"raw_path"`
	CanonicalPath string       `json:"canonical_path,omitempty"`
	Pattern       string       `json:"pattern,omitempty"`
	Reason        DenialReason `json:"reason"`
	Message       string       `json:"message"`
}

// Decision is the deterministic outcome of any PolicyEvaluator check.
type Decision struct {
	Allowed     bool             `json:"allowed"`
	WorkClassID string           `json:"workclass_id"`
	Reason      DenialReason     `json:"reason,omitempty"`
	Message     string           `json:"message,omitempty"`
	GatePolicy  GatePolicy       `json:"gate_policy,omitempty"`
	GateAction  GateAction       `json:"gate_action,omitempty"`
	Violations  []PathViolation  `json:"violations,omitempty"`
	Escalation  EscalationAction `json:"escalation,omitempty"`
}

// TriggerRequest asks whether Trigger is eligible to start WorkClassID.
type TriggerRequest struct {
	WorkClassID string
	Trigger     Trigger
	// Repo is optional; when non-empty and the WorkClass defines scope.repos,
	// Repo must match an allowed repository binding.
	Repo string
}

// GateRequest asks whether a WorkClass may pass its pre_execute or ship gate.
type GateRequest struct {
	WorkClassID                string
	Phase                      GatePhase
	HumanApproved              bool
	SignedApproved             bool
	PRReviewed                 bool
	ArchBoundarySignedApproval bool
	TouchesProtectedPaths      bool
	VerificationPassed         bool
	// ShipAction optionally declares the concrete ship action being attempted
	// (e.g. GateAutoMerge, GateAutoMergeMain, GatePRReview, GateReportOnly).
	ShipAction GatePolicy
}

// PathCheckRequest asks whether a diff's file entries comply with scope.repos
// and scope.protected_paths for WorkClassID.
type PathCheckRequest struct {
	WorkClassID                string
	Repo                       string
	Entries                    []DiffEntry
	ArchBoundarySignedApproval bool
}

// SpawnRequest asks whether starting or spawning a WorkClass run complies with
// spawn depth, concurrency, open-PR, retry, USD budget, and wall-clock caps.
type SpawnRequest struct {
	WorkClassID  string
	ActiveRuns   int
	OpenPRs      int
	SpawnDepth   int
	Retries      int
	SpentUSD     float64
	EstimatedUSD float64
	Elapsed      time.Duration
	Repo         string
}

// PolicyEvaluator is a pure, deterministic, fail-closed policy engine backed by
// an immutable validated WorkClass Catalog.
type PolicyEvaluator struct {
	catalog *Catalog
}

// NewPolicyEvaluator constructs a PolicyEvaluator over catalog. A nil catalog
// is accepted and fails closed on every check.
func NewPolicyEvaluator(catalog *Catalog) *PolicyEvaluator {
	return &PolicyEvaluator{catalog: catalog}
}

// Catalog returns the underlying WorkClass catalog, or nil if unset.
func (e *PolicyEvaluator) Catalog() *Catalog {
	if e == nil {
		return nil
	}
	return e.catalog
}

func (e *PolicyEvaluator) lookup(id string) (WorkClass, *Decision) {
	if e == nil || e.catalog == nil {
		return WorkClass{}, &Decision{
			Allowed:     false,
			WorkClassID: id,
			Reason:      ReasonUnknownWorkClass,
			Message:     fmt.Sprintf("workclass policy catalog is not loaded; refusing %q fail-closed", id),
			GateAction:  GateActionDeny,
		}
	}
	wc, ok := e.catalog.Get(id)
	if !ok {
		return WorkClass{}, &Decision{
			Allowed:     false,
			WorkClassID: id,
			Reason:      ReasonUnknownWorkClass,
			Message:     fmt.Sprintf("unknown workclass %q", id),
			GateAction:  GateActionDeny,
		}
	}
	return wc, nil
}

// CheckTrigger checks whether req.Trigger is eligible to initiate req.WorkClassID.
func (e *PolicyEvaluator) CheckTrigger(req TriggerRequest) Decision {
	wc, deny := e.lookup(req.WorkClassID)
	if deny != nil {
		return *deny
	}
	if !req.Trigger.Valid() {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonUnknownTrigger,
			Message:     fmt.Sprintf("workclass %q: unknown trigger %q", wc.ID, req.Trigger),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if !slices.Contains(wc.Triggers, req.Trigger) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonTriggerNotAllowed,
			Message:     fmt.Sprintf("workclass %q: trigger %q is not eligible (allowed: %s)", wc.ID, req.Trigger, joinKinds(wc.Triggers)),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.Repo != "" && len(wc.Scope.Repos) > 0 && !RepoAllowed(req.Repo, wc.Scope.Repos) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonRepoOutOfScope,
			Message:     fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, req.Repo),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	return Decision{
		Allowed:     true,
		WorkClassID: wc.ID,
	}
}

// CheckGate resolves pre_execute or ship gate eligibility for req.WorkClassID.
func (e *PolicyEvaluator) CheckGate(req GateRequest) Decision {
	wc, deny := e.lookup(req.WorkClassID)
	if deny != nil {
		return *deny
	}
	return evaluateGate(wc, req)
}

// EvaluateGate evaluates a pre_execute or ship gate directly against an inline
// WorkClass policy, validating wc fail-closed first.
func EvaluateGate(wc WorkClass, req GateRequest) Decision {
	if err := wc.ValidatePolicy(); err != nil {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  GateActionDeny,
			Escalation:  EscalationHalt,
		}
	}
	return evaluateGate(wc, req)
}

func evaluateGate(wc WorkClass, req GateRequest) Decision {
	switch req.Phase {
	case GatePhasePreExecute:
		return checkPreExecuteGate(wc, req)
	case GatePhaseShip:
		return checkShipGate(wc, req)
	default:
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonUnknownGatePhase,
			Message:     fmt.Sprintf("workclass %q: unknown gate phase %q", wc.ID, req.Phase),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
}

func checkPreExecuteGate(wc WorkClass, req GateRequest) Decision {
	policy := wc.Gates.PreExecute
	if req.TouchesProtectedPaths && !req.ArchBoundarySignedApproval {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonProtectedPath,
			Message:     fmt.Sprintf("workclass %q: execution touches protected_paths without %s signed approval", wc.ID, PresetArchBoundary),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	switch policy {
	case GateAuto:
		return Decision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionAllow,
		}
	case GateHumanApproval:
		if req.HumanApproved || req.SignedApproved {
			return Decision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return Decision{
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
			return Decision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonSignedApprovalReq,
			Message:     fmt.Sprintf("workclass %q: pre_execute gate requires signed approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitSigned,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateDeny:
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: pre_execute gate is set to deny", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	default:
		return Decision{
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

func checkShipGate(wc WorkClass, req GateRequest) Decision {
	policy := wc.Gates.Ship
	if req.ShipAction != "" && (!req.ShipAction.ValidForShip() || req.ShipAction == GateDeny) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: invalid ship action %q", wc.ID, req.ShipAction),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if (wc.ID == PresetArchProposal || len(wc.Scope.ProposalPaths) > 0) && req.ShipAction.IsAutoMerge() {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: ship action %q is forbidden for proposal workclasses", wc.ID, req.ShipAction),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.TouchesProtectedPaths && !req.ArchBoundarySignedApproval {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonProtectedPath,
			Message:     fmt.Sprintf("workclass %q: shipping touches protected_paths without %s signed approval", wc.ID, PresetArchBoundary),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if (wc.VerificationBar.HasRequirements() || policy.IsAutoMerge()) && !req.VerificationPassed {
		return Decision{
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
		if req.ShipAction != "" && !req.ShipAction.IsAutoMerge() && req.ShipAction != GatePRReview {
			return Decision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonGateDenied,
				Message:     fmt.Sprintf("workclass %q: ship action %q is incompatible with ship gate %q", wc.ID, req.ShipAction, policy),
				GatePolicy:  policy,
				GateAction:  GateActionDeny,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		return Decision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionAllow,
		}
	case GatePRReview:
		if req.ShipAction.IsAutoMerge() {
			return Decision{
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
			return Decision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonReviewRequired,
			Message:     fmt.Sprintf("workclass %q: ship gate requires pull-request review before merge", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionOpenPR,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateHumanApproval:
		if req.ShipAction.IsAutoMerge() {
			return Decision{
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
			return Decision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonApprovalRequired,
			Message:     fmt.Sprintf("workclass %q: ship gate requires human approval", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionWaitHuman,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	case GateSignedApproval:
		if req.ShipAction.IsAutoMerge() {
			return Decision{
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
			return Decision{
				Allowed:     true,
				WorkClassID: wc.ID,
				GatePolicy:  policy,
				GateAction:  GateActionAllow,
			}
		}
		return Decision{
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
			return Decision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonReportOnly,
				Message:     fmt.Sprintf("workclass %q: ship gate is report_only; %q is forbidden", wc.ID, req.ShipAction),
				GatePolicy:  policy,
				GateAction:  GateActionReportOnly,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		return Decision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GatePolicy:  policy,
			GateAction:  GateActionReportOnly,
		}
	case GateDeny:
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonGateDenied,
			Message:     fmt.Sprintf("workclass %q: ship gate is set to deny", wc.ID),
			GatePolicy:  policy,
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	default:
		return Decision{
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
// scope.repos and the case-insensitive union of scope.protected_paths and
// MandatoryProtectedPaths(). Renames and copies inspect both OldPath and
// NewPath; malformed or traversal paths always fail closed.
func (e *PolicyEvaluator) CheckPaths(req PathCheckRequest) Decision {
	wc, deny := e.lookup(req.WorkClassID)
	if deny != nil {
		return *deny
	}
	return evaluatePaths(wc, req)
}

// EvaluatePaths canonicalizes and inspects every path in req.Entries directly
// against an inline WorkClass policy (always unioned with
// MandatoryProtectedPaths() fail-closed).
func EvaluatePaths(wc WorkClass, req PathCheckRequest) Decision {
	if err := wc.ValidatePolicy(); err != nil {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  GateActionDeny,
			Escalation:  EscalationHalt,
		}
	}
	return evaluatePaths(wc, req)
}

func evaluatePaths(wc WorkClass, req PathCheckRequest) Decision {
	if req.Repo != "" && len(wc.Scope.Repos) > 0 && !RepoAllowed(req.Repo, wc.Scope.Repos) {
		return Decision{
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
				RawPath: firstNonEmptyPath(entry.Path, entry.NewPath, entry.OldPath),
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
			// Defense-in-depth: core non-proposable security roots are ALWAYS
			// blocked without arch-boundary signed approval, even when
			// scope.proposal_paths is configured.
			if secPat, secMatched := firstMatchingProtectedPath(nonProposableSecurityPaths, canon); secMatched {
				violations = append(violations, PathViolation{
					RawPath:       raw,
					CanonicalPath: canon,
					Pattern:       secPat,
					Reason:        ReasonProtectedPath,
					Message:       fmt.Sprintf("path %q matches non-proposable security root %q without %s signed approval", canon, secPat, PresetArchBoundary),
				})
				continue
			}
			// For valid non-auto-mergeable proposal workclasses, paths matching
			// scope.proposal_paths are permitted for human-reviewed PRs even if
			// those patterns also appear in protected_paths.
			if len(wc.Scope.ProposalPaths) > 0 && !wc.Gates.Ship.IsAutoMerge() {
				if _, propMatched := firstMatchingProtectedPath(wc.Scope.ProposalPaths, canon); propMatched {
					continue
				}
			}
			if pat, matched := firstMatchingProtectedPath(patterns, canon); matched {
				violations = append(violations, PathViolation{
					RawPath:       raw,
					CanonicalPath: canon,
					Pattern:       pat,
					Reason:        ReasonProtectedPath,
					Message:       fmt.Sprintf("path %q matches protected_paths pattern %q without %s signed approval", canon, pat, PresetArchBoundary),
				})
			}
		}
	}

	if len(violations) > 0 {
		topReason := prioritizePathReason(violations)
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      topReason,
			Message:     fmt.Sprintf("workclass %q: %d path policy violation(s): %s", wc.ID, len(violations), violations[0].Message),
			Violations:  violations,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	return Decision{
		Allowed:     true,
		WorkClassID: wc.ID,
	}
}

// MatchProposalPaths returns the sorted, deduplicated canonical diff paths from
// entries that match wc.Scope.ProposalPaths (excluding any non-proposable
// security roots). Returns nil when wc has no proposal_paths configured.
func MatchProposalPaths(wc WorkClass, entries []DiffEntry) []string {
	if len(wc.Scope.ProposalPaths) == 0 || wc.Gates.Ship.IsAutoMerge() {
		return nil
	}
	var matched []string
	for _, entry := range entries {
		rawPaths, err := extractDiffPaths(entry)
		if err != nil {
			continue
		}
		for _, raw := range rawPaths {
			canon, err := CanonicalizePath(raw)
			if err != nil {
				continue
			}
			if _, sec := firstMatchingProtectedPath(nonProposableSecurityPaths, canon); sec {
				continue
			}
			if _, ok := firstMatchingProtectedPath(wc.Scope.ProposalPaths, canon); ok {
				matched = append(matched, canon)
			}
		}
	}
	if len(matched) == 0 {
		return nil
	}
	return uniqueSortedStrings(matched)
}

func firstNonEmptyPath(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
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
			// Defensive fail-closed if a caller ever constructed an invalid pattern.
			return pat, true
		}
		if matchCanonicalGlob(pat, canonicalPath) {
			return pat, true
		}
	}
	return "", false
}

func prioritizePathReason(violations []PathViolation) DenialReason {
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

// CheckSpawn enforces spawn-depth, concurrency, open-PR, retry, USD budget,
// and wall-clock caps for req.WorkClassID.
func (e *PolicyEvaluator) CheckSpawn(req SpawnRequest) Decision {
	wc, deny := e.lookup(req.WorkClassID)
	if deny != nil {
		return *deny
	}
	if req.ActiveRuns < 0 || req.OpenPRs < 0 || req.SpawnDepth < 0 || req.Retries < 0 ||
		req.Elapsed < 0 || req.SpentUSD < 0 || req.EstimatedUSD < 0 ||
		math.IsNaN(req.SpentUSD) || math.IsInf(req.SpentUSD, 0) ||
		math.IsNaN(req.EstimatedUSD) || math.IsInf(req.EstimatedUSD, 0) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidRequest,
			Message:     fmt.Sprintf("workclass %q: spawn request carries negative or non-finite counters", wc.ID),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.Repo != "" && len(wc.Scope.Repos) > 0 && !RepoAllowed(req.Repo, wc.Scope.Repos) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonRepoOutOfScope,
			Message:     fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, req.Repo),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.SpawnDepth > wc.Budget.MaxSpawnDepth {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonSpawnDepthExceeded,
			Message:     fmt.Sprintf("workclass %q: spawn depth %d exceeds max_spawn_depth %d", wc.ID, req.SpawnDepth, wc.Budget.MaxSpawnDepth),
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if req.ActiveRuns >= wc.Budget.Concurrency {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonConcurrencyExceeded,
			Message:     fmt.Sprintf("workclass %q: active runs %d reached concurrency limit %d", wc.ID, req.ActiveRuns, wc.Budget.Concurrency),
			Escalation:  wc.Escalation.OnBudgetExceed,
		}
	}
	if req.OpenPRs >= wc.Budget.MaxOpenPRs {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonOpenPRsExceeded,
			Message:     fmt.Sprintf("workclass %q: open PRs %d reached max_open_prs limit %d", wc.ID, req.OpenPRs, wc.Budget.MaxOpenPRs),
			Escalation:  wc.Escalation.OnBudgetExceed,
		}
	}
	if req.Retries >= wc.Budget.MaxRetries {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonRetriesExceeded,
			Message:     fmt.Sprintf("workclass %q: retries %d reached max_retries limit %d", wc.ID, req.Retries, wc.Budget.MaxRetries),
			Escalation:  wc.Escalation.OnFailure,
		}
	}
	projectedUSD := req.SpentUSD + req.EstimatedUSD
	if req.SpentUSD >= wc.Budget.MaxUSD || projectedUSD > wc.Budget.MaxUSD {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonBudgetExceeded,
			Message:     fmt.Sprintf("workclass %q: projected spend $%.4f exceeds budget.max_usd $%.4f", wc.ID, projectedUSD, wc.Budget.MaxUSD),
			Escalation:  wc.Escalation.OnBudgetExceed,
		}
	}
	if req.Elapsed >= wc.Budget.MaxWallClock.Duration() {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonWallClockExceeded,
			Message:     fmt.Sprintf("workclass %q: elapsed wall clock %s reached max_wall_clock %s", wc.ID, req.Elapsed, wc.Budget.MaxWallClock.Duration()),
			Escalation:  wc.Escalation.OnBudgetExceed,
		}
	}
	return Decision{
		Allowed:     true,
		WorkClassID: wc.ID,
	}
}

// CheckLifecycle enforces monotonic, non-skipping progression through
// workClassID's declared lifecycle stages (prepare_workspace < execute_session
// < verify_gate < ship_deliverable). Pass an empty fromStage to validate
// initial entry into the first declared lifecycle stage.
func (e *PolicyEvaluator) CheckLifecycle(workClassID string, fromStage, toStage LifecycleStage) Decision {
	wc, deny := e.lookup(workClassID)
	if deny != nil {
		return *deny
	}
	return evaluateLifecycle(wc, fromStage, toStage)
}

// EvaluateLifecycle evaluates a lifecycle stage transition directly against an
// inline WorkClass policy, validating wc fail-closed first.
func EvaluateLifecycle(wc WorkClass, fromStage, toStage LifecycleStage) Decision {
	if err := wc.Validate(); err != nil {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  GateActionDeny,
			Escalation:  EscalationHalt,
		}
	}
	return evaluateLifecycle(wc, fromStage, toStage)
}

func evaluateLifecycle(wc WorkClass, fromStage, toStage LifecycleStage) Decision {
	if len(wc.Lifecycle) == 0 {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: lifecycle has no stages configured", wc.ID),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if !toStage.Valid() {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: unknown target lifecycle stage %q", wc.ID, toStage),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	toIdx := slices.Index(wc.Lifecycle, toStage)
	if toIdx < 0 {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: target lifecycle stage %q is not declared in lifecycle", wc.ID, toStage),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if fromStage == "" {
		if toIdx != 0 {
			return Decision{
				Allowed:     false,
				WorkClassID: wc.ID,
				Reason:      ReasonInvalidLifecycleTransition,
				Message:     fmt.Sprintf("workclass %q: initial lifecycle stage must be %q, not %q", wc.ID, wc.Lifecycle[0], toStage),
				GateAction:  GateActionDeny,
				Escalation:  wc.Escalation.OnPolicyDenial,
			}
		}
		return Decision{
			Allowed:     true,
			WorkClassID: wc.ID,
			GateAction:  GateActionAllow,
		}
	}
	if !fromStage.Valid() {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: unknown source lifecycle stage %q", wc.ID, fromStage),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	fromIdx := slices.Index(wc.Lifecycle, fromStage)
	if fromIdx < 0 {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: source lifecycle stage %q is not declared in lifecycle", wc.ID, fromStage),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	if toIdx != fromIdx+1 || lifecycleStageRank(toStage) <= lifecycleStageRank(fromStage) {
		return Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      ReasonInvalidLifecycleTransition,
			Message:     fmt.Sprintf("workclass %q: invalid lifecycle transition %q -> %q", wc.ID, fromStage, toStage),
			GateAction:  GateActionDeny,
			Escalation:  wc.Escalation.OnPolicyDenial,
		}
	}
	return Decision{
		Allowed:     true,
		WorkClassID: wc.ID,
		GateAction:  GateActionAllow,
	}
}
