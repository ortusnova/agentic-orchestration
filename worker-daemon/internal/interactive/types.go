// Package interactive implements the durable Hatchet interactive:sandbox-lease
// workflow for human-first interactive sandbox sessions across gVisor warm
// pools (nested: false) and nested smolvm microVMs (nested: true), using the
// pluggable workspace.WorkspaceProvider contract (git://, scratch://, files://).
package interactive

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

const (
	// WorkflowNamespace is the Hatchet action namespace for interactive sessions.
	WorkflowNamespace = "interactive"
	// StepSandboxLease is the step name within the interactive namespace.
	StepSandboxLease = "sandbox-lease"
	// ActionSandboxLease is the canonical Hatchet action ID ("interactive:sandbox-lease").
	ActionSandboxLease = WorkflowNamespace + ":" + StepSandboxLease
	// SessionModeInteractive tags all interactive telemetry and broker state.
	SessionModeInteractive = "interactive"
	// DefaultIdleTimeout is used when a LeaseRequest omits IdleTimeoutSeconds.
	DefaultIdleTimeout = 15 * time.Minute
)

// LeaseState is the lifecycle state of an interactive sandbox lease.
type LeaseState string

const (
	LeaseStateRunning    LeaseState = "running"
	LeaseStateHibernated LeaseState = "hibernated"
	LeaseStateStopped    LeaseState = "stopped"
	LeaseStateFailed     LeaseState = "failed"
)

// LeaseRequest is the Hatchet input payload for interactive:sandbox-lease.
type LeaseRequest struct {
	SessionID           string              `json:"session_id"`
	TenantID            string              `json:"tenant_id,omitempty"`
	WorkstreamID        string              `json:"workstream_id,omitempty"`
	Principal           string              `json:"principal"`
	Profile             string              `json:"profile"`
	Workclass           string              `json:"workclass,omitempty"`
	DeployEnv           string              `json:"deploy_env"`
	Nested              bool                `json:"nested"`
	WorkspaceURI        string              `json:"workspace_uri,omitempty"`
	WorkspaceMode       workspace.Mode      `json:"workspace_mode,omitempty"`
	Bindings            []workspace.Binding `json:"bindings,omitempty"`
	Model               string              `json:"model,omitempty"`
	CapabilityGrantID   string              `json:"capability_grant_id,omitempty"`
	IdleTimeoutSeconds  int                 `json:"idle_timeout_seconds,omitempty"`
	ResumeCheckpointRef string              `json:"resume_checkpoint_ref,omitempty"`
	PreferredWorkerID   string              `json:"preferred_worker_id,omitempty"`
	SessionMode         string              `json:"session_mode,omitempty"`
}

// EffectiveBindings returns the normalized list of workspace bindings for req.
func (r LeaseRequest) EffectiveBindings() []workspace.Binding {
	if len(r.Bindings) > 0 {
		out := make([]workspace.Binding, len(r.Bindings))
		for i, b := range r.Bindings {
			if b.Mode == "" {
				b.Mode = workspace.ModeReadWrite
			}
			if b.MountPath == "" {
				b.MountPath = "/workspace"
			}
			if b.SessionID == "" {
				b.SessionID = r.SessionID
			}
			if b.Principal == "" {
				b.Principal = r.Principal
			}
			if i == 0 && b.CheckpointRef == "" && r.ResumeCheckpointRef != "" {
				b.CheckpointRef = r.ResumeCheckpointRef
			}
			out[i] = b
		}
		return out
	}
	if strings.TrimSpace(r.WorkspaceURI) == "" {
		return nil
	}
	mode := r.WorkspaceMode
	if mode == "" {
		mode = workspace.ModeReadWrite
	}
	return []workspace.Binding{{
		URI:           strings.TrimSpace(r.WorkspaceURI),
		Mode:          mode,
		MountPath:     "/workspace",
		SessionID:     r.SessionID,
		Principal:     r.Principal,
		CheckpointRef: r.ResumeCheckpointRef,
	}}
}

// IdleTimeout returns the configured idle hibernation duration.
func (r LeaseRequest) IdleTimeout() time.Duration {
	if r.IdleTimeoutSeconds <= 0 {
		return DefaultIdleTimeout
	}
	return time.Duration(r.IdleTimeoutSeconds) * time.Second
}

// Validate checks req fail-closed before materializing workspaces or leasing a sandbox.
func (r LeaseRequest) Validate() error {
	if strings.TrimSpace(r.SessionID) == "" {
		return errors.New("interactive: session_id is required")
	}
	if strings.TrimSpace(r.Principal) == "" {
		return errors.New("interactive: principal is required")
	}
	if len(r.EffectiveBindings()) == 0 {
		return errors.New("interactive: at least one workspace binding or workspace_uri is required")
	}
	return nil
}

// TargetBackend returns the sandbox runtime target for the requested nesting
// capability: gVisor warm pool for nested=false, smolvm for nested=true.
func TargetBackend(nested bool) string {
	if nested {
		return hatchet.BackendSmolvm
	}
	return hatchet.BackendGVisor
}

// RouteRequirements builds the Hatchet placement requirements for an interactive
// sandbox lease:
//   - nested: false -> non-nested placement preferring the gVisor warm pool
//     (k8s-sandbox / gvisor) while preserving scarce smolvm / GPU hosts.
//   - nested: true  -> hard nested + smolvm placement routing to nested smolvm workers.
func RouteRequirements(req LeaseRequest) hatchet.StepRequirements {
	sr := hatchet.StepRequirements{
		DeployEnv:         req.DeployEnv,
		WorkstreamID:      req.SessionID,
		Nested:            req.Nested,
		PreferredWorkerID: req.PreferredWorkerID,
	}
	if req.Nested {
		sr.Backend = hatchet.BackendSmolvm
	}
	return sr
}

// LeaseResult is returned when an interactive:sandbox-lease run transitions to
// hibernated or stopped.
type LeaseResult struct {
	SessionID     string                 `json:"session_id"`
	State         LeaseState             `json:"state"`
	Backend       string                 `json:"backend"`
	WorkerID      string                 `json:"worker_id,omitempty"`
	SandboxID     string                 `json:"sandbox_id,omitempty"`
	BrokerURL     string                 `json:"broker_url,omitempty"`
	SessionMode   string                 `json:"session_mode"`
	CheckpointRef string                 `json:"checkpoint_ref,omitempty"`
	ResumedFrom   string                 `json:"resumed_from,omitempty"`
	SyncResults   []workspace.SyncResult `json:"sync_results,omitempty"`
	HibernatedAt  *time.Time             `json:"hibernated_at,omitempty"`
	StoppedAt     *time.Time             `json:"stopped_at,omitempty"`
	Reason        string                 `json:"reason,omitempty"`
}

// LeaseStatus describes an active interactive sandbox lease hosted on this worker.
type LeaseStatus struct {
	SessionID     string     `json:"session_id"`
	State         LeaseState `json:"state"`
	Backend       string     `json:"backend"`
	SandboxID     string     `json:"sandbox_id"`
	BrokerURL     string     `json:"broker_url,omitempty"`
	ViewerToken   string     `json:"-"`
	CheckpointRef string     `json:"checkpoint_ref,omitempty"`
	LastActivity  time.Time  `json:"last_activity"`
}

// ErrLeaseNotFound is returned when a control signal names an unknown session lease.
var ErrLeaseNotFound = errors.New("interactive: active sandbox lease not found")

func (r LeaseRequest) String() string {
	return fmt.Sprintf("session=%s principal=%s profile=%s nested=%t", r.SessionID, r.Principal, r.Profile, r.Nested)
}
