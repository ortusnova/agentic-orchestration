package domain

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// StorySource identifies whether a story originated from a Git OpenSpec import
// or was created natively in the control-plane Postgres ledger.
type StorySource string

const (
	StorySourceOpenSpec StorySource = "openspec"
	StorySourceNative   StorySource = "native"
)

// IsValidStorySource reports whether s is a valid StorySource.
func IsValidStorySource(s StorySource) bool {
	return s == StorySourceOpenSpec || s == StorySourceNative
}

// StoryStatus is the canonical lifecycle state of a Story in the work ledger.
type StoryStatus string

const (
	StoryStatusDraft     StoryStatus = "draft"
	StoryStatusApproved  StoryStatus = "approved"
	StoryStatusQueued    StoryStatus = "queued"
	StoryStatusRunning   StoryStatus = "running"
	StoryStatusDelivered StoryStatus = "delivered"
	StoryStatusRejected  StoryStatus = "rejected"
	StoryStatusCanceled  StoryStatus = "canceled"
)

// IsValidStoryStatus reports whether s is one of the canonical StoryStatus values.
func IsValidStoryStatus(s StoryStatus) bool {
	switch s {
	case StoryStatusDraft,
		StoryStatusApproved,
		StoryStatusQueued,
		StoryStatusRunning,
		StoryStatusDelivered,
		StoryStatusRejected,
		StoryStatusCanceled:
		return true
	default:
		return false
	}
}

var allowedStoryTransitions = map[StoryStatus][]StoryStatus{
	StoryStatusDraft:     {StoryStatusApproved, StoryStatusRejected, StoryStatusCanceled},
	StoryStatusApproved:  {StoryStatusQueued, StoryStatusRunning, StoryStatusDelivered, StoryStatusRejected, StoryStatusCanceled, StoryStatusDraft},
	StoryStatusQueued:    {StoryStatusRunning, StoryStatusApproved, StoryStatusDelivered, StoryStatusRejected, StoryStatusCanceled, StoryStatusDraft},
	StoryStatusRunning:   {StoryStatusDelivered, StoryStatusQueued, StoryStatusApproved, StoryStatusRejected, StoryStatusCanceled},
	StoryStatusDelivered: {}, // terminal
	StoryStatusRejected:  {StoryStatusDraft, StoryStatusApproved, StoryStatusCanceled},
	StoryStatusCanceled:  {StoryStatusDraft},
}

// CanTransitionStoryStatus reports whether transitioning a story from `from` to
// `to` is permitted by the work-ledger state machine.
func CanTransitionStoryStatus(from, to StoryStatus) bool {
	if !IsValidStoryStatus(from) || !IsValidStoryStatus(to) {
		return false
	}
	if from == to {
		return true
	}
	return slices.Contains(allowedStoryTransitions[from], to)
}

// ValidateStoryTransition returns a typed ErrCodeInvalidTransition error when
// moving from `from` to `to` is disallowed.
func ValidateStoryTransition(from, to StoryStatus) error {
	if !IsValidStoryStatus(from) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid source story status %q", from))
	}
	if !IsValidStoryStatus(to) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid target story status %q", to))
	}
	if !CanTransitionStoryStatus(from, to) {
		return NewError(ErrCodeInvalidTransition, fmt.Sprintf("cannot transition story from %q to %q", from, to))
	}
	return nil
}

// ApprovalDecision is an authorized human RBAC decision on a story or HITL gate.
type ApprovalDecision string

const (
	DecisionApprove ApprovalDecision = "approve"
	DecisionReject  ApprovalDecision = "reject"
	DecisionCancel  ApprovalDecision = "cancel"
)

// IsValidApprovalDecision reports whether d is a canonical ApprovalDecision.
func IsValidApprovalDecision(d ApprovalDecision) bool {
	switch d {
	case DecisionApprove, DecisionReject, DecisionCancel:
		return true
	default:
		return false
	}
}

// TargetStoryStatus maps an ApprovalDecision to its resulting StoryStatus.
func TargetStoryStatus(d ApprovalDecision) (StoryStatus, error) {
	switch d {
	case DecisionApprove:
		return StoryStatusApproved, nil
	case DecisionReject:
		return StoryStatusRejected, nil
	case DecisionCancel:
		return StoryStatusCanceled, nil
	default:
		return "", NewError(ErrCodeValidation, fmt.Sprintf("invalid approval decision %q", d))
	}
}

// Epic represents a logical grouping of stories (e.g. an OpenSpec change or
// native initiative).
type Epic struct {
	ID           string
	Project      string
	ChangeName   string
	Title        string
	Body         string
	Source       StorySource
	HasSpec      bool
	Depth        int
	SourceDigest string
	Metadata     map[string]any
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// Story represents one deliverable unit of work in the control-plane ledger,
// shared by Git-imported OpenSpec stories and native Postgres stories.
type Story struct {
	ID                 string
	PlanKey            string
	EpicID             string
	Project            string
	ChangeName         string
	StoryKey           string
	Title              string
	Body               string
	DeliverableKind    string
	Source             StorySource
	Status             StoryStatus
	Repository         string
	ReviewMode         string
	Depth              int
	HasSpec            bool
	Covers             []string
	AcceptanceCriteria []string
	StoryDigest        string
	ApprovedDigest     string
	NeedsReapproval    bool
	Supersedes         string
	DeliveredBy        []string
	Metadata           map[string]any
	CreatedBy          string
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// StoryDependencyKind classifies dependency edges in the work DAG.
type StoryDependencyKind string

const (
	DependencyBlocks     StoryDependencyKind = "blocks"
	DependencyEpicBlocks StoryDependencyKind = "epic_blocks"
)

// IsValidDependencyKind reports whether k is a valid StoryDependencyKind.
func IsValidDependencyKind(k StoryDependencyKind) bool {
	return k == DependencyBlocks || k == DependencyEpicBlocks
}

// StoryDependency records that BlockerID must complete before BlockedID.
type StoryDependency struct {
	BlockerID string
	BlockedID string
	Kind      StoryDependencyKind
	CreatedAt time.Time
}

// ApprovalRecord is an immutable, append-only audit entry recording an
// RBAC-authorized human decision on a story or HITL gate.
type ApprovalRecord struct {
	ID            int64
	StoryID       string
	GateID        string
	Principal     string
	PrincipalKey  string
	PrincipalName string
	Roles         []Role
	AuthMethod    AuthMethod
	AMR           []string
	Decision      ApprovalDecision
	Reason        string
	StoryDigest   string
	CreatedAt     time.Time
}

// DecisionRequest carries the parameters for validating and recording an RBAC
// approval, rejection, or cancellation decision.
type DecisionRequest struct {
	StoryID               string
	GateID                string
	Decision              ApprovalDecision
	Reason                string
	StoryDigest           string
	CurrentStatus         StoryStatus
	RequireMFA            bool
	RequireReasonOnReject bool
}

// ValidateDecision enforces fail-closed RBAC authorization (`approver` role),
// optional MFA step-up claims, decision validity, and story state transition
// legality before any approval state is mutated.
func ValidateDecision(principal Principal, req DecisionRequest) error {
	if !principal.IsAuthenticated() {
		return NewError(ErrCodeUnauthorized, "authenticated principal is required to record an approval decision")
	}
	if !principal.CanApprove() {
		return NewError(ErrCodeForbidden, "principal lacks required approver RBAC role")
	}
	if req.RequireMFA && !principal.HasMFA() {
		return NewError(ErrCodeForbidden, "MFA/WebAuthn step-up claim is required for this approval decision")
	}
	if !IsValidApprovalDecision(req.Decision) {
		return NewError(ErrCodeValidation, fmt.Sprintf("decision %q must be one of approve, reject, cancel", req.Decision))
	}
	if strings.TrimSpace(req.StoryID) == "" && strings.TrimSpace(req.GateID) == "" {
		return NewError(ErrCodeValidation, "story_id or gate_id is required")
	}
	if req.RequireReasonOnReject && req.Decision == DecisionReject && strings.TrimSpace(req.Reason) == "" {
		return NewError(ErrCodeValidation, "reason is required when rejecting")
	}
	if req.CurrentStatus != "" {
		target, err := TargetStoryStatus(req.Decision)
		if err != nil {
			return err
		}
		if err := ValidateStoryTransition(req.CurrentStatus, target); err != nil {
			return err
		}
	}
	return nil
}

// NewApprovalRecord validates the principal and request fail-closed and
// constructs a normalized, immutable ApprovalRecord ready for persistence.
func NewApprovalRecord(principal Principal, req DecisionRequest, now time.Time) (ApprovalRecord, error) {
	if err := ValidateDecision(principal, req); err != nil {
		return ApprovalRecord{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	return ApprovalRecord{
		StoryID:       strings.TrimSpace(req.StoryID),
		GateID:        strings.TrimSpace(req.GateID),
		Principal:     principal.CanonicalID(),
		PrincipalKey:  principal.Key(),
		PrincipalName: principal.DisplayName(),
		Roles:         NormalizeRoles(principal.Roles),
		AuthMethod:    principal.AuthMethod,
		AMR:           principal.NormalizedAMR(),
		Decision:      req.Decision,
		Reason:        strings.TrimSpace(req.Reason),
		StoryDigest:   strings.TrimSpace(req.StoryDigest),
		CreatedAt:     now,
	}, nil
}
