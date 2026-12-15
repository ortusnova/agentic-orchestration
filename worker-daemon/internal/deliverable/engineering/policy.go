package engineering

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// ReasonDiffInspectionError records a fail-closed diff inspection failure.
const ReasonDiffInspectionError workclass.DenialReason = "diff_inspection_failed"

// ArchBoundaryEscalationError is a typed escalation error returned fail-closed
// when a diff touches any protected_paths entry or when diff inspection fails.
// It wraps deliverable.ErrHumanWait so Hatchet parks the workstream durably
// for human arch-boundary approval without retrying or auto-merging.
type ArchBoundaryEscalationError struct {
	WorkClassID     string
	TargetWorkClass string
	Reason          workclass.DenialReason
	Message         string
	Violations      []workclass.PathViolation
	Cause           error
}

// Error implements error.
func (e *ArchBoundaryEscalationError) Error() string {
	target := e.TargetWorkClass
	if target == "" {
		target = workclass.PresetArchBoundary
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

// PolicyEvaluator enforces WorkClass gate and path policies deterministically.
type PolicyEvaluator interface {
	CheckGate(wc workclass.WorkClass, req workclass.GateRequest) workclass.Decision
	CheckPaths(wc workclass.WorkClass, req workclass.PathCheckRequest) workclass.Decision
}

// WorkClassResolver optionally resolves a WorkClass by ID when a workstream
// provides only work_class_id or a work_class label instead of an inline WorkClass.
type WorkClassResolver interface {
	ResolveWorkClass(ctx context.Context, id string) (workclass.WorkClass, bool, error)
}

// CatalogWorkClassResolver resolves WorkClass policies from a validated
// pkg/workclass.Catalog (embedded presets or merged deployment overlay).
type CatalogWorkClassResolver struct {
	Catalog *workclass.Catalog
}

// NewCatalogWorkClassResolver loads an optional workclasses.json deployment
// overlay (or the embedded upstream presets when overlayPath is empty) and
// returns a fail-closed WorkClassResolver.
func NewCatalogWorkClassResolver(overlayPath string) (*CatalogWorkClassResolver, error) {
	var (
		cat *workclass.Catalog
		err error
	)
	if strings.TrimSpace(overlayPath) != "" {
		cat, err = workclass.LoadOverlay(overlayPath)
	} else {
		cat, err = workclass.LoadPresets()
	}
	if err != nil {
		return nil, fmt.Errorf("engineering: load workclass catalog: %w", err)
	}
	return &CatalogWorkClassResolver{Catalog: cat}, nil
}

// ResolveWorkClass looks up id in the validated pkg/workclass.Catalog.
func (r *CatalogWorkClassResolver) ResolveWorkClass(_ context.Context, id string) (workclass.WorkClass, bool, error) {
	if r == nil || r.Catalog == nil {
		return workclass.WorkClass{}, false, errors.New("engineering: workclass catalog is not configured")
	}
	wc, ok := r.Catalog.Get(id)
	if !ok {
		return workclass.WorkClass{}, false, nil
	}
	return wc.Clone(), true, nil
}

// LocalPolicyEvaluator delegates directly to the canonical pkg/workclass engine.
type LocalPolicyEvaluator struct{}

// NewPolicyEvaluator returns the default fail-closed PolicyEvaluator backed by pkg/workclass.
func NewPolicyEvaluator() *LocalPolicyEvaluator {
	return &LocalPolicyEvaluator{}
}

// CheckGate enforces pre_execute or ship gate rules for wc via pkg/workclass.
func (*LocalPolicyEvaluator) CheckGate(wc workclass.WorkClass, req workclass.GateRequest) workclass.Decision {
	if err := validateEngineeringWorkClass(wc); err != nil {
		return workclass.Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      workclass.ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  workclass.GateActionDeny,
			Escalation:  workclass.EscalationHalt,
		}
	}
	return workclass.EvaluateGate(wc, req)
}

// CheckPaths canonicalizes and inspects every path in req.Entries against wc via pkg/workclass.
func (*LocalPolicyEvaluator) CheckPaths(wc workclass.WorkClass, req workclass.PathCheckRequest) workclass.Decision {
	if err := validateEngineeringWorkClass(wc); err != nil {
		return workclass.Decision{
			Allowed:     false,
			WorkClassID: wc.ID,
			Reason:      workclass.ReasonInvalidWorkClass,
			Message:     err.Error(),
			GateAction:  workclass.GateActionDeny,
			Escalation:  workclass.EscalationHalt,
		}
	}
	return workclass.EvaluatePaths(wc, req)
}

func validateEngineeringWorkClass(wc workclass.WorkClass) error {
	switch wc.DeliverableAdapter {
	case "", workclass.AdapterEngineering, workclass.AdapterResearch, workclass.AdapterPlanning:
	default:
		return fmt.Errorf("engineering: work_class %q targets deliverable_adapter %q, want %q", wc.ID, wc.DeliverableAdapter, Kind)
	}
	return wc.ValidatePolicy()
}
