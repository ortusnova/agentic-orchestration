// Package interactive implements the durable Hatchet interactive:sandbox-lease
// workflow for human-first interactive sandbox sessions across gVisor warm
// pools (nested: false) and nested smolvm microVMs (nested: true), using the
// pluggable workspace.WorkspaceProvider contract (git://, scratch://, files://).
package interactive

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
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

// ForgeRepoGrant declares an opt-in zero-credential forge repository access
// grant forwarded from control-plane into the session's scoped egress token.
type ForgeRepoGrant struct {
	Repository string `json:"repository"`
	Access     string `json:"access,omitempty"`
}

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
	ForgeRepos          []ForgeRepoGrant    `json:"forge_repos,omitempty"`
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
				if i == 0 {
					b.MountPath = "/workspace"
				} else {
					b.MountPath = fmt.Sprintf("/workspace-%d", i)
				}
			}
			if b.SessionID == "" {
				b.SessionID = r.SessionID
			}
			if b.TenantID == "" {
				b.TenantID = r.TenantID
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
		TenantID:      r.TenantID,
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
	for _, fr := range r.ForgeRepos {
		repo := strings.TrimSpace(fr.Repository)
		owner, name, ok := strings.Cut(repo, "/")
		if !ok || owner == "" || name == "" || strings.Contains(name, "/") || strings.Contains(repo, "..") {
			return fmt.Errorf("interactive: invalid forge repository %q (want owner/repo)", fr.Repository)
		}
		access := strings.ToLower(strings.TrimSpace(fr.Access))
		if access != "read" && access != "write" {
			return fmt.Errorf("interactive: invalid forge access %q for %s (want read or write)", fr.Access, repo)
		}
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

// SessionProfilePolicy constrains interactive session workspaces and runtime
// capabilities fail-closed on the worker side, mirroring control-plane
// filespolicy.SessionProfile and pkg/workclass policy rules.
type SessionProfilePolicy struct {
	Name           string
	WorkClass      string
	AllowedSchemes []string
	AllowedModes   []workspace.Mode
	AllowNested    bool
	MaxWorkspaceMB int64
	MaxBindings    int
}

// DefaultSessionProfilePolicies returns the canonical built-in session profile
// policies aligned with control-plane filespolicy.DefaultSessionProfiles().
func DefaultSessionProfilePolicies() map[string]SessionProfilePolicy {
	allSchemes := []string{"files", "git", "scratch"}
	rwModes := []workspace.Mode{workspace.ModeReadOnly, workspace.ModeReadWrite}
	roOnly := []workspace.Mode{workspace.ModeReadOnly}
	return map[string]SessionProfilePolicy{
		"standard": {
			Name:           "standard",
			WorkClass:      workclass.PresetAutonomousFeature,
			AllowedSchemes: allSchemes,
			AllowedModes:   rwModes,
			AllowNested:    false,
			MaxWorkspaceMB: workspace.DefaultMaxWorkspaceMB,
			MaxBindings:    8,
		},
		"nested": {
			Name:           "nested",
			WorkClass:      workclass.PresetAutonomousFeature,
			AllowedSchemes: allSchemes,
			AllowedModes:   rwModes,
			AllowNested:    true,
			MaxWorkspaceMB: workspace.DefaultMaxWorkspaceMB,
			MaxBindings:    8,
		},
		"research": {
			Name:           "research",
			WorkClass:      workclass.PresetResearchSpike,
			AllowedSchemes: allSchemes,
			AllowedModes:   rwModes,
			AllowNested:    false,
			MaxWorkspaceMB: workspace.DefaultMaxWorkspaceMB,
			MaxBindings:    8,
		},
		"readonly": {
			Name:           "readonly",
			WorkClass:      workclass.PresetOpsTriage,
			AllowedSchemes: allSchemes,
			AllowedModes:   roOnly,
			AllowNested:    false,
			MaxWorkspaceMB: workspace.DefaultMaxWorkspaceMB,
			MaxBindings:    8,
		},
	}
}

// ErrPolicyDenied indicates that a LeaseRequest violated SessionProfile or WorkClass policy.
var ErrPolicyDenied = errors.New("interactive: workspace policy denied")

// ValidateWorkspacesAgainstPolicy validates req and all effective workspace
// bindings fail-closed against the active SessionProfilePolicy map and
// pkg/workclass.Catalog.
func ValidateWorkspacesAgainstPolicy(req LeaseRequest, bindings []workspace.Binding, profiles map[string]SessionProfilePolicy, catalog *workclass.Catalog) error {
	if len(profiles) == 0 {
		profiles = DefaultSessionProfilePolicies()
	}
	profileName := strings.TrimSpace(req.Profile)
	if profileName == "" {
		return fmt.Errorf("%w: session profile is required", ErrPolicyDenied)
	}
	prof, ok := profiles[profileName]
	if !ok {
		return fmt.Errorf("%w: unknown session profile %q", ErrPolicyDenied, profileName)
	}
	if req.Nested && !prof.AllowNested {
		return fmt.Errorf("%w: session profile %q forbids nested virtualization", ErrPolicyDenied, profileName)
	}

	wcID := strings.TrimSpace(req.Workclass)
	if wcID == "" {
		wcID = strings.TrimSpace(prof.WorkClass)
	}
	if wcID == workclass.WorkClassProdMutation {
		return fmt.Errorf("%w: workclass %q is unconditionally forbidden", ErrPolicyDenied, wcID)
	}
	if wcID != "" {
		if catalog == nil {
			return fmt.Errorf("%w: workclass catalog is required to validate workclass %q", ErrPolicyDenied, wcID)
		}
		if _, found := catalog.Get(wcID); !found {
			return fmt.Errorf("%w: unknown workclass %q", ErrPolicyDenied, wcID)
		}
	}

	if prof.MaxBindings > 0 && len(bindings) > prof.MaxBindings {
		return fmt.Errorf("%w: %d workspace bindings exceed profile %q max_bindings %d", ErrPolicyDenied, len(bindings), profileName, prof.MaxBindings)
	}

	seenMounts := make(map[string]struct{}, len(bindings))
	for i, b := range bindings {
		u, err := url.Parse(strings.TrimSpace(b.URI))
		if err != nil || strings.TrimSpace(u.Scheme) == "" {
			return fmt.Errorf("%w: binding[%d] has invalid URI %q", ErrPolicyDenied, i, b.URI)
		}
		scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
		if len(prof.AllowedSchemes) > 0 && !slices.Contains(prof.AllowedSchemes, scheme) {
			return fmt.Errorf("%w: profile %q forbids workspace scheme %q", ErrPolicyDenied, profileName, scheme)
		}
		mode, err := workspace.ParseMode(string(b.Mode))
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPolicyDenied, err)
		}
		if len(prof.AllowedModes) > 0 && !slices.Contains(prof.AllowedModes, mode) {
			return fmt.Errorf("%w: profile %q forbids workspace mode %q", ErrPolicyDenied, profileName, mode)
		}
		if wcID == workclass.PresetOpsTriage && mode != workspace.ModeReadOnly {
			return fmt.Errorf("%w: workclass %q forbids read-write workspace mode %q", ErrPolicyDenied, wcID, mode)
		}
		if prof.MaxWorkspaceMB > 0 && b.MaxWorkspaceMB > prof.MaxWorkspaceMB {
			return fmt.Errorf("%w: binding[%d] max_workspace_mb %d exceeds profile %q limit %d", ErrPolicyDenied, i, b.MaxWorkspaceMB, profileName, prof.MaxWorkspaceMB)
		}
		mount := path.Clean(strings.TrimSpace(b.MountPath))
		if mount == "" || mount == "." || !strings.HasPrefix(mount, "/") || strings.Contains(b.MountPath, "..") {
			return fmt.Errorf("%w: binding[%d] invalid mount_path %q", ErrPolicyDenied, i, b.MountPath)
		}
		if _, dup := seenMounts[mount]; dup {
			return fmt.Errorf("%w: duplicate workspace mount_path %q", ErrPolicyDenied, mount)
		}
		seenMounts[mount] = struct{}{}
	}
	return nil
}

// RouteRequirements builds the Hatchet placement requirements for an interactive
// sandbox lease:
//   - nested: false -> non-nested placement preferring the gVisor warm pool
//     (k8s-sandbox / gvisor) while preserving scarce smolvm / GPU hosts.
//   - nested: true  -> hard nested + smolvm placement routing to nested smolvm workers.
func RouteRequirements(req LeaseRequest) hatchet.StepRequirements {
	sr := hatchet.StepRequirements{
		TenantID:          req.TenantID,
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
	TenantID      string                 `json:"tenant_id,omitempty"`
	WorkstreamID  string                 `json:"workstream_id,omitempty"`
	Principal     string                 `json:"principal,omitempty"`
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
	SessionID     string        `json:"session_id"`
	TenantID      string        `json:"tenant_id,omitempty"`
	WorkstreamID  string        `json:"workstream_id,omitempty"`
	Principal     string        `json:"principal,omitempty"`
	State         LeaseState    `json:"state"`
	Backend       string        `json:"backend"`
	SandboxID     string        `json:"sandbox_id"`
	BrokerURL     string        `json:"broker_url,omitempty"`
	ViewerToken   secret.Secret `json:"-"`
	CheckpointRef string        `json:"checkpoint_ref,omitempty"`
	LastActivity  time.Time     `json:"last_activity"`
}

// ErrLeaseNotFound is returned when a control signal names an unknown session lease.
var ErrLeaseNotFound = errors.New("interactive: active sandbox lease not found")

func (r LeaseRequest) String() string {
	return fmt.Sprintf("session=%s principal=%s profile=%s nested=%t", r.SessionID, r.Principal, r.Profile, r.Nested)
}
