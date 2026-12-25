package machine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

// Compile-time interface assertions.
var (
	_ fabric.SandboxRuntime = (*BackendRuntimeAdapter)(nil)
	_ fabric.SandboxHandle  = (*machineHandleAdapter)(nil)
)

// BackendRuntimeAdapter adapts any [Backend] to [fabric.SandboxRuntime] with
// explicit orthogonal capabilities and an optional health probe.
type BackendRuntimeAdapter struct {
	backend     Backend
	caps        fabric.RuntimeCapabilities
	healthProbe func(context.Context) error
}

// NewBackendRuntimeAdapter wraps backend as a [fabric.SandboxRuntime].
// If caps.Kind is empty and backend is non-nil, it defaults to
// fabric.SandboxBackendKind(backend.Name()). If healthProbe is nil,
// Healthy delegates to backend.Available.
func NewBackendRuntimeAdapter(
	backend Backend,
	caps fabric.RuntimeCapabilities,
	healthProbe func(context.Context) error,
) *BackendRuntimeAdapter {
	if caps.Kind == "" && backend != nil {
		caps.Kind = fabric.SandboxBackendKind(strings.TrimSpace(backend.Name()))
	}
	return &BackendRuntimeAdapter{
		backend:     backend,
		caps:        caps,
		healthProbe: healthProbe,
	}
}

// NewSmolvmRuntime wraps a smolvm [Backend] as a [fabric.SandboxRuntime] with
// explicit nested KVM and reflink CoW capabilities.
func NewSmolvmRuntime(backend Backend, nestedKVM bool, reflink bool) *BackendRuntimeAdapter {
	return NewBackendRuntimeAdapter(backend, fabric.RuntimeCapabilities{
		Kind:        fabric.BackendSmolVM,
		NestedKVM:   nestedKVM,
		ReflinkCopy: reflink,
		NetworkMode: "virtio-net",
	}, nil)
}

// NewK8sSandboxRuntime wraps a Kubernetes agent-sandbox (gVisor) [Backend] as
// a [fabric.SandboxRuntime]. gVisor pods never advertise nested KVM.
func NewK8sSandboxRuntime(backend Backend) *BackendRuntimeAdapter {
	return NewBackendRuntimeAdapter(backend, fabric.RuntimeCapabilities{
		Kind:        fabric.BackendK8sSandbox,
		NestedKVM:   false,
		ReflinkCopy: false,
		NetworkMode: "k8s-networkpolicy",
	}, nil)
}

// NewDefaultRuntimeRegistry creates a [fabric.RuntimeRegistry] and registers
// every non-nil backend (smolvm and/or k8s-sandbox) with its canonical
// capabilities.
func NewDefaultRuntimeRegistry(smolvm, k8s Backend, nestedKVM bool) (*fabric.RuntimeRegistry, error) {
	reg := fabric.NewRuntimeRegistry()
	if smolvm != nil {
		if err := reg.Register(NewSmolvmRuntime(smolvm, nestedKVM, false)); err != nil {
			return nil, fmt.Errorf("machine: register smolvm runtime: %w", err)
		}
	}
	if k8s != nil {
		if err := reg.Register(NewK8sSandboxRuntime(k8s)); err != nil {
			return nil, fmt.Errorf("machine: register k8s-sandbox runtime: %w", err)
		}
	}
	return reg, nil
}

// WithHealthProbe returns a shallow copy of a configured with probe for
// [BackendRuntimeAdapter.Healthy]. Passing nil restores delegation to
// Backend.Available.
func (a *BackendRuntimeAdapter) WithHealthProbe(probe func(context.Context) error) *BackendRuntimeAdapter {
	if a == nil {
		return nil
	}
	cp := *a
	cp.healthProbe = probe
	return &cp
}

// Kind implements [fabric.SandboxRuntime].
func (a *BackendRuntimeAdapter) Kind() fabric.SandboxBackendKind {
	if a == nil {
		return ""
	}
	return a.caps.Kind
}

// Capabilities implements [fabric.SandboxRuntime].
func (a *BackendRuntimeAdapter) Capabilities() fabric.RuntimeCapabilities {
	if a == nil {
		return fabric.RuntimeCapabilities{}
	}
	return a.caps
}

// Healthy implements [fabric.SandboxRuntime].
func (a *BackendRuntimeAdapter) Healthy(ctx context.Context) error {
	if a == nil || a.backend == nil {
		return errors.New("machine: sandbox runtime has nil backend")
	}
	if a.healthProbe != nil {
		return a.healthProbe(ctx)
	}
	return a.backend.Available(ctx)
}

// Provision implements [fabric.SandboxRuntime] by validating spec fail-closed
// against the runtime's declared capabilities and delegating to Backend.Create.
func (a *BackendRuntimeAdapter) Provision(ctx context.Context, spec fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
	if a == nil || a.backend == nil {
		return nil, errors.New("machine: sandbox runtime has nil backend")
	}
	name := strings.TrimSpace(spec.Name)
	if name == "" {
		return nil, errors.New("machine: sandbox name is required")
	}
	pack := strings.TrimSpace(spec.PackOrImage)
	if pack == "" && a.caps.Kind != fabric.BackendK8sSandbox && a.caps.Kind != fabric.BackendGVisor {
		return nil, errors.New("machine: sandbox pack_or_image is required")
	}
	if spec.Resources.VCPUs < 0 || spec.Resources.MemoryMiB < 0 || spec.Resources.DiskMiB < 0 {
		return nil, errors.New("machine: sandbox resource bounds must be non-negative")
	}

	nested := spec.Nested || spec.Resources.NestedKVM
	if nested && !a.caps.NestedKVM {
		return nil, fmt.Errorf("machine: runtime %q does not support nested_kvm", a.caps.Kind)
	}

	mSpec := Spec{
		Name:    name,
		Pack:    pack,
		User:    spec.User,
		CPUs:    spec.Resources.VCPUs,
		MemMiB:  spec.Resources.MemoryMiB,
		DiskGiB: mibToGiBCeil(spec.Resources.DiskMiB),
		Labels:  maps.Clone(spec.Labels),
		Share:   spec.ShareDir,
		Nested:  nested,
		HostEnv: slices.Clone(spec.HostEnv),
	}
	if spec.Network != nil {
		mSpec.Network = &Network{
			Hosts:   slices.Clone(spec.Network.Hosts),
			UDP:     slices.Clone(spec.Network.UDP),
			Private: slices.Clone(spec.Network.Private),
		}
	}
	if len(spec.Forwards) > 0 {
		mSpec.Forwards = make([]Forward, len(spec.Forwards))
		for i, f := range spec.Forwards {
			mSpec.Forwards[i] = Forward{
				Name:       f.Name,
				HostSocket: f.HostSocket,
				GuestPort:  f.GuestPort,
			}
		}
	}
	if len(spec.Mounts) > 0 {
		mSpec.Mounts = make([]Mount, len(spec.Mounts))
		for i, mt := range spec.Mounts {
			mSpec.Mounts[i] = Mount{
				Host:     mt.Host,
				Guest:    mt.Guest,
				ReadOnly: mt.ReadOnly,
			}
		}
	}
	if len(spec.RepoMounts) > 0 {
		mSpec.RepoMounts = make([]RepoMount, len(spec.RepoMounts))
		for i, rm := range spec.RepoMounts {
			mSpec.RepoMounts[i] = RepoMount{
				Name:      rm.Name,
				Repo:      rm.Repo,
				RelPath:   rm.RelPath,
				HostPath:  rm.HostPath,
				GuestPath: rm.GuestPath,
				ReadOnly:  rm.ReadOnly,
			}
		}
	}
	if spec.Cgroup != nil {
		mSpec.Cgroup = &Cgroup{
			Slice:          spec.Cgroup.Slice,
			CPUWeight:      spec.Cgroup.CPUWeight,
			IOWeight:       spec.Cgroup.IOWeight,
			Nice:           spec.Cgroup.Nice,
			OOMScoreAdjust: spec.Cgroup.OOMScoreAdjust,
			MemoryHighPct:  spec.Cgroup.MemoryHighPct,
			MemTotalBytes:  spec.Cgroup.MemTotalBytes,
		}
	}

	m, err := a.backend.Create(ctx, mSpec)
	if err != nil {
		return nil, fmt.Errorf("machine: provision %s sandbox %q: %w", a.caps.Kind, name, err)
	}
	return &machineHandleAdapter{
		machine:    m,
		backend:    a.caps.Kind,
		defaultEnv: maps.Clone(spec.Env),
	}, nil
}

func mibToGiBCeil(mib int) int {
	if mib <= 0 {
		return 0
	}
	return (mib + 1023) / 1024
}

type machineHandleAdapter struct {
	machine    Machine
	backend    fabric.SandboxBackendKind
	defaultEnv map[string]string
}

func (h *machineHandleAdapter) ID() string {
	if h == nil || h.machine == nil {
		return ""
	}
	return h.machine.Name()
}

func (h *machineHandleAdapter) Backend() fabric.SandboxBackendKind {
	if h == nil {
		return ""
	}
	return h.backend
}

func (h *machineHandleAdapter) Exec(ctx context.Context, spec fabric.SandboxExecSpec) (int, error) {
	if h == nil || h.machine == nil {
		return -1, errors.New("machine: nil sandbox handle")
	}
	if len(spec.Command) == 0 || strings.TrimSpace(spec.Command[0]) == "" {
		return -1, errors.New("machine: exec command is required")
	}

	code, err := h.machine.Exec(ctx, Exec{
		Argv:    slices.Clone(spec.Command),
		Env:     mergeEnvMaps(h.defaultEnv, spec.Env),
		Workdir: spec.WorkDir,
		Stdin:   spec.Stdin,
		Stdout:  spec.Stdout,
		Stderr:  spec.Stderr,
	})
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && ctx.Err() == nil {
			return exitErr.ExitCode(), nil
		}
		if code == 0 {
			return -1, err
		}
		return code, err
	}
	return code, nil
}

func (h *machineHandleAdapter) Stop(ctx context.Context) error {
	if h == nil || h.machine == nil {
		return errors.New("machine: nil sandbox handle")
	}
	return h.machine.Stop(ctx)
}

func (h *machineHandleAdapter) Destroy(ctx context.Context) error {
	if h == nil || h.machine == nil {
		return errors.New("machine: nil sandbox handle")
	}
	return h.machine.Delete(ctx)
}

// Machine returns the underlying [Machine] backing this fabric sandbox handle.
func (h *machineHandleAdapter) Machine() Machine {
	if h == nil {
		return nil
	}
	return h.machine
}

// UnwrapMachine extracts the underlying [Machine] from a [fabric.SandboxHandle]
// provisioned by [BackendRuntimeAdapter].
func UnwrapMachine(handle fabric.SandboxHandle) (Machine, bool) {
	if u, ok := handle.(interface{ Machine() Machine }); ok {
		if m := u.Machine(); m != nil {
			return m, true
		}
	}
	return nil, false
}

func mergeEnvMaps(base, override map[string]string) []string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	keys := slices.Sorted(maps.Keys(merged))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}
