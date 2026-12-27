// Package deliverable defines the Deliverable Adapter contract that isolates
// work-type-specific workspace preparation, session execution, verification
// gates, and shipping actions from Hatchet's universal durable orchestration
// (openspec hatchet-durable-deliverable-layer, design D3).
package deliverable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Lifecycle stage names mapped 1:1 to Hatchet workflow steps.
const (
	StepPrepareWorkspace = "prepare_workspace"
	StepExecuteSession   = "execute_session"
	StepVerifyGate       = "verify_gate"
	StepShipDeliverable  = "ship_deliverable"
)

type classifiedSentinel struct {
	msg  string
	kind string
}

func (e *classifiedSentinel) Error() string            { return e.msg }
func (e *classifiedSentinel) HatchetErrorKind() string { return e.kind }

// Standard sentinel errors returned by Deliverable Adapters so Hatchet's
// universal durable wrapper can distinguish human-wait pauses, non-transient
// stops (e.g. quota_exceeded/runaway_loop), and authorization refusals.
var (
	ErrUnknownAdapter error = &classifiedSentinel{msg: "deliverable: unknown adapter", kind: "fail"}
	ErrNotAuthorized  error = &classifiedSentinel{msg: "deliverable: workstream not authorized", kind: "not_authorized"}
	ErrGateFailed     error = &classifiedSentinel{msg: "deliverable: verification gate failed", kind: "fail"}
	ErrHumanWait      error = &classifiedSentinel{msg: "deliverable: waiting for human approval", kind: "human_wait"}
	ErrQuotaStopped   error = &classifiedSentinel{msg: "deliverable: stopped by egress quota or runaway breaker", kind: "quota_stopped"}
)

// RetryAfterError asks Hatchet to wait before another attempt. A step
// that returns one wraps the failure's cause.
type RetryAfterError struct {
	After time.Duration
	Err   error
}

// Error implements error.
func (e *RetryAfterError) Error() string { return e.Err.Error() }

// Unwrap returns the cause.
func (e *RetryAfterError) Unwrap() error { return e.Err }

// RetryAfterDuration reports the requested retry delay for orchestrators.
func (e *RetryAfterError) RetryAfterDuration() time.Duration { return e.After }

// WorkstreamContext carries immutable universal Hatchet metadata through every
// stage of a deliverable lifecycle.
type WorkstreamContext struct {
	TenantID     string            `json:"tenant_id,omitempty"`
	WorkstreamID string            `json:"workstream_id"`
	RunID        string            `json:"run_id"`
	Deliverable  string            `json:"deliverable"`
	DeployEnv    string            `json:"deploy_env"`
	WorkerID     string            `json:"worker_id"`
	Attempt      int               `json:"attempt"`
	Labels       map[string]string `json:"labels,omitempty"`
	Input        json.RawMessage   `json:"input,omitempty"`
}

// Validate checks that universal correlation fields are populated.
func (w WorkstreamContext) Validate() error {
	if w.WorkstreamID == "" {
		return errors.New("deliverable: workstream_id is required")
	}
	if w.RunID == "" {
		return errors.New("deliverable: run_id is required")
	}
	if w.Deliverable == "" {
		return errors.New("deliverable: deliverable type is required")
	}
	if w.DeployEnv == "" {
		return errors.New("deliverable: deploy_env is required")
	}
	return nil
}

// Workspace captures the prepared workspace state produced by PrepareWorkspace.
type Workspace struct {
	RootDir     string            `json:"root_dir"`
	SnapshotRef string            `json:"snapshot_ref,omitempty"`
	ResumedFrom string            `json:"resumed_from,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// SessionResult captures the outcome of ExecuteSession.
type SessionResult struct {
	SessionID   string            `json:"session_id"`
	Transcript  string            `json:"transcript_ref,omitempty"`
	SnapshotRef string            `json:"snapshot_ref,omitempty"`
	Summary     string            `json:"summary,omitempty"`
	StopReason  string            `json:"stop_reason,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// GateResult captures the verdict of VerifyGate.
type GateResult struct {
	Passed        bool              `json:"passed"`
	NeedsHuman    bool              `json:"needs_human,omitempty"`
	GateName      string            `json:"gate_name"`
	VerdictReason string            `json:"verdict_reason,omitempty"`
	Evidence      map[string]string `json:"evidence,omitempty"`
}

// ShipResult captures the published deliverable artifact returned by ShipDeliverable.
type ShipResult struct {
	Shipped     bool              `json:"shipped"`
	ArtifactURL string            `json:"artifact_url,omitempty"`
	CommitSHA   string            `json:"commit_sha,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Adapter is the domain-isolated interface every work-type deliverable
// (engineering, content, support, ops) implements. Hatchet owns durability,
// queues, retries, timeouts, and HITL waits; the Adapter owns domain behavior.
type Adapter interface {
	// Kind returns the unique deliverable kind (e.g. "engineering").
	Kind() string
	// PrepareWorkspace materializes or restores the isolated workspace before
	// agent execution starts.
	PrepareWorkspace(ctx context.Context, ws WorkstreamContext) (Workspace, error)
	// ExecuteSession runs the agent turn(s) inside the prepared workspace.
	ExecuteSession(ctx context.Context, ws WorkstreamContext, space Workspace) (SessionResult, error)
	// VerifyGate checks domain acceptance gates (CI, criteria review, proofs,
	// policy checks) prior to shipping.
	VerifyGate(ctx context.Context, ws WorkstreamContext, space Workspace, session SessionResult) (GateResult, error)
	// ShipDeliverable publishes or finalizes the verified deliverable.
	ShipDeliverable(ctx context.Context, ws WorkstreamContext, space Workspace, session SessionResult, gate GateResult) (ShipResult, error)
}

// Registry maps deliverable kinds to their registered Adapter implementations.
type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
}

// NewRegistry returns an empty thread-safe Adapter registry.
func NewRegistry() *Registry {
	return &Registry{adapters: make(map[string]Adapter)}
}

// Register registers an Adapter by its Kind(), rejecting empty or duplicate kinds.
func (r *Registry) Register(a Adapter) error {
	if a == nil || a.Kind() == "" {
		return errors.New("deliverable: adapter and kind are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.adapters[a.Kind()]; dup {
		return fmt.Errorf("deliverable: adapter %q already registered", a.Kind())
	}
	r.adapters[a.Kind()] = a
	return nil
}

// Get returns the Adapter registered for kind.
func (r *Registry) Get(kind string) (Adapter, error) {
	r.mu.RLock()
	a, ok := r.adapters[kind]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownAdapter, kind)
	}
	return a, nil
}

// PipelineOutcome captures all four lifecycle stage outputs for durable
// Hatchet step recording and observability.
type PipelineOutcome struct {
	Workspace Workspace     `json:"workspace"`
	Session   SessionResult `json:"session"`
	Gate      GateResult    `json:"gate"`
	Ship      ShipResult    `json:"ship"`
}

// StepObserver optionally receives callbacks as each lifecycle step begins
// and finishes (used for OTel span emission and durable Hatchet step checkpoints).
type StepObserver interface {
	OnStepStart(ctx context.Context, ws WorkstreamContext, step string)
	OnStepEnd(ctx context.Context, ws WorkstreamContext, step string, err error)
}

// Run executes the four-stage deliverable lifecycle in strict order:
// prepare_workspace -> execute_session -> verify_gate -> ship_deliverable.
// If VerifyGate reports NeedsHuman, Run returns ErrHumanWait so Hatchet can
// park durably on a wait_for event without calling ShipDeliverable.
func Run(ctx context.Context, reg *Registry, ws WorkstreamContext, obs StepObserver) (PipelineOutcome, error) {
	if err := ws.Validate(); err != nil {
		return PipelineOutcome{}, err
	}
	adapter, err := reg.Get(ws.Deliverable)
	if err != nil {
		return PipelineOutcome{}, err
	}

	var out PipelineOutcome
	notifyStart := func(step string) {
		if obs != nil {
			obs.OnStepStart(ctx, ws, step)
		}
	}
	notifyEnd := func(step string, stepErr error) {
		if obs != nil {
			obs.OnStepEnd(ctx, ws, step, stepErr)
		}
	}

	notifyStart(StepPrepareWorkspace)
	out.Workspace, err = adapter.PrepareWorkspace(ctx, ws)
	notifyEnd(StepPrepareWorkspace, err)
	if err != nil {
		return out, fmt.Errorf("%s: %w", StepPrepareWorkspace, err)
	}

	notifyStart(StepExecuteSession)
	out.Session, err = adapter.ExecuteSession(ctx, ws, out.Workspace)
	notifyEnd(StepExecuteSession, err)
	if err != nil {
		return out, fmt.Errorf("%s: %w", StepExecuteSession, err)
	}

	notifyStart(StepVerifyGate)
	out.Gate, err = adapter.VerifyGate(ctx, ws, out.Workspace, out.Session)
	if err == nil && out.Gate.NeedsHuman {
		err = fmt.Errorf("%w: %s", ErrHumanWait, out.Gate.VerdictReason)
	} else if err == nil && !out.Gate.Passed {
		err = fmt.Errorf("%w: %s", ErrGateFailed, out.Gate.VerdictReason)
	}
	notifyEnd(StepVerifyGate, err)
	if err != nil {
		return out, fmt.Errorf("%s: %w", StepVerifyGate, err)
	}

	notifyStart(StepShipDeliverable)
	out.Ship, err = adapter.ShipDeliverable(ctx, ws, out.Workspace, out.Session, out.Gate)
	notifyEnd(StepShipDeliverable, err)
	if err != nil {
		return out, fmt.Errorf("%s: %w", StepShipDeliverable, err)
	}
	return out, nil
}
