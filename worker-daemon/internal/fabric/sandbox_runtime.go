package fabric

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
)

// SandboxBackendKind identifies a pluggable sandbox isolation backend.
type SandboxBackendKind string

const (
	BackendSmolVM     SandboxBackendKind = "smolvm"
	BackendK8sSandbox SandboxBackendKind = "k8s-sandbox"
	BackendGVisor     SandboxBackendKind = "gvisor"
)

// IsValid reports whether k is a non-empty valid backend identifier.
func (k SandboxBackendKind) IsValid() bool {
	raw := strings.TrimSpace(string(k))
	if raw == "" || len(raw) > 64 {
		return false
	}
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

// RuntimeCapabilities advertises orthogonal capabilities supported by a
// SandboxRuntime backend (never hostnames).
type RuntimeCapabilities struct {
	Kind        SandboxBackendKind `json:"kind"`
	NestedKVM   bool               `json:"nested_kvm"`
	ReflinkCopy bool               `json:"reflink_copy"`
	NetworkMode string             `json:"network_mode"`
}

// SandboxNetwork declares a sandbox's fail-closed egress network allowlist.
type SandboxNetwork struct {
	Hosts   []string `json:"hosts,omitempty"`
	UDP     []string `json:"udp,omitempty"`
	Private []string `json:"private,omitempty"`
}

// SandboxForward maps a guest loopback port to a host Unix socket.
type SandboxForward struct {
	Name       string `json:"name"`
	HostSocket string `json:"host_socket"`
	GuestPort  int    `json:"guest_port"`
}

// SandboxMount maps a host directory into the sandbox guest filesystem.
type SandboxMount struct {
	Host     string `json:"host"`
	Guest    string `json:"guest"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

// SandboxRepoMount maps a sibling repository directory inside /workspace.
type SandboxRepoMount struct {
	Name      string `json:"name"`
	Repo      string `json:"repo,omitempty"`
	RelPath   string `json:"rel_path,omitempty"`
	HostPath  string `json:"host_path,omitempty"`
	GuestPath string `json:"guest_path"`
	ReadOnly  bool   `json:"read_only,omitempty"`
}

// SandboxCgroup configures the back-seat Linux cgroup v2 slice and priority
// applied to a provisioned sandbox.
type SandboxCgroup struct {
	Slice          string  `json:"slice,omitempty"`
	CPUWeight      int     `json:"cpu_weight,omitempty"`
	IOWeight       int     `json:"io_weight,omitempty"`
	Nice           int     `json:"nice,omitempty"`
	OOMScoreAdjust int     `json:"oom_score_adjust,omitempty"`
	MemoryHighPct  float64 `json:"memory_high_pct,omitempty"`
	MemTotalBytes  uint64  `json:"mem_total_bytes,omitempty"`
}

// SandboxCreateSpec describes a generic sandbox instance to provision.
type SandboxCreateSpec struct {
	Name        string
	PackOrImage string
	ShareDir    string
	User        string
	Nested      bool
	Resources   ComputeResources
	Env         map[string]string
	Labels      map[string]string
	Network     *SandboxNetwork
	Forwards    []SandboxForward
	Mounts      []SandboxMount
	RepoMounts  []SandboxRepoMount
	Cgroup      *SandboxCgroup
	HostEnv     []string
}

// SandboxExecSpec describes a single command invocation inside a sandbox.
type SandboxExecSpec struct {
	Command []string
	WorkDir string
	Env     map[string]string
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
}

// SandboxHandle represents a provisioned isolated sandbox instance.
type SandboxHandle interface {
	ID() string
	Backend() SandboxBackendKind
	Exec(ctx context.Context, spec SandboxExecSpec) (exitCode int, err error)
	Stop(ctx context.Context) error
	Destroy(ctx context.Context) error
}

// SandboxRuntime abstracts provisioning and managing isolated sandboxes across
// heterogeneous runtimes (smolvm KVM microVMs, k8s-sandbox gVisor pods, or
// future custom backends).
type SandboxRuntime interface {
	Kind() SandboxBackendKind
	Capabilities() RuntimeCapabilities
	Provision(ctx context.Context, spec SandboxCreateSpec) (SandboxHandle, error)
	Healthy(ctx context.Context) error
}

// ErrUnknownSandboxRuntime is returned fail-closed when a requested runtime is
// not registered.
var ErrUnknownSandboxRuntime = errors.New("fabric: unknown sandbox runtime")

// RuntimeRegistry manages pluggable SandboxRuntime backends and resolves them
// fail-closed by kind or required capabilities.
type RuntimeRegistry struct {
	mu       sync.RWMutex
	runtimes map[SandboxBackendKind]SandboxRuntime
}

// NewRuntimeRegistry creates an empty RuntimeRegistry.
func NewRuntimeRegistry() *RuntimeRegistry {
	return &RuntimeRegistry{
		runtimes: make(map[SandboxBackendKind]SandboxRuntime),
	}
}

// Register adds rt under rt.Kind(), failing closed on nil or invalid kind.
func (r *RuntimeRegistry) Register(rt SandboxRuntime) error {
	if rt == nil {
		return errors.New("fabric: nil sandbox runtime")
	}
	kind := rt.Kind()
	if !kind.IsValid() {
		return fmt.Errorf("fabric: invalid sandbox runtime kind %q", kind)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.runtimes == nil {
		r.runtimes = make(map[SandboxBackendKind]SandboxRuntime)
	}
	r.runtimes[kind] = rt
	return nil
}

// Get returns the registered runtime for kind, or ErrUnknownSandboxRuntime.
func (r *RuntimeRegistry) Get(kind SandboxBackendKind) (SandboxRuntime, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rt, ok := r.runtimes[kind]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSandboxRuntime, kind)
	}
	return rt, nil
}

// Resolve selects a registered runtime matching preferredKind (if non-empty)
// and nestedKVM requirements, failing closed when no registered runtime
// satisfies the capability constraint.
func (r *RuntimeRegistry) Resolve(preferredKind SandboxBackendKind, requireNestedKVM bool) (SandboxRuntime, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if preferredKind != "" {
		rt, ok := r.runtimes[preferredKind]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownSandboxRuntime, preferredKind)
		}
		if requireNestedKVM && !rt.Capabilities().NestedKVM {
			return nil, fmt.Errorf("fabric: runtime %q does not support nested_kvm", preferredKind)
		}
		return rt, nil
	}

	kinds := make([]SandboxBackendKind, 0, len(r.runtimes))
	for k := range r.runtimes {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	for _, k := range kinds {
		rt := r.runtimes[k]
		if requireNestedKVM && !rt.Capabilities().NestedKVM {
			continue
		}
		return rt, nil
	}
	if requireNestedKVM {
		return nil, errors.New("fabric: no registered sandbox runtime supports nested_kvm")
	}
	return nil, ErrUnknownSandboxRuntime
}

// Kinds returns the sorted list of registered SandboxBackendKinds.
func (r *RuntimeRegistry) Kinds() []SandboxBackendKind {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]SandboxBackendKind, 0, len(r.runtimes))
	for k := range r.runtimes {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
