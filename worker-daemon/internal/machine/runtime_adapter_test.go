package machine_test

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
)

func TestBackendRuntimeAdapterLifecycle(t *testing.T) {
	ctx := context.Background()
	fb := &fakemachine.Backend{Dir: t.TempDir(), BackendName: "smolvm"}
	rt := machine.NewSmolvmRuntime(fb, true, true)

	if rt.Kind() != fabric.BackendSmolVM {
		t.Fatalf("Kind() = %q, want %q", rt.Kind(), fabric.BackendSmolVM)
	}
	caps := rt.Capabilities()
	if !caps.NestedKVM || !caps.ReflinkCopy || caps.Kind != fabric.BackendSmolVM {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
	if err := rt.Healthy(ctx); err != nil {
		t.Fatalf("Healthy() = %v, want nil", err)
	}

	shareDir := t.TempDir()
	handle, err := rt.Provision(ctx, fabric.SandboxCreateSpec{
		Name:        "sb-lifecycle-1",
		PackOrImage: "/packs/go-dev.smolmachine",
		ShareDir:    shareDir,
		User:        "builder",
		Nested:      true,
		Resources: fabric.ComputeResources{
			VCPUs:     4,
			MemoryMiB: 2048,
			DiskMiB:   1500, // rounds up to 2 GiB
		},
		Env:    map[string]string{"BASE_VAR": "from-create", "OVERRIDE_ME": "old"},
		Labels: map[string]string{"workstream": "ws-42"},
	})
	if err != nil {
		t.Fatalf("Provision() = %v", err)
	}
	if handle.ID() != "sb-lifecycle-1" {
		t.Fatalf("ID() = %q, want sb-lifecycle-1", handle.ID())
	}
	if handle.Backend() != fabric.BackendSmolVM {
		t.Fatalf("Backend() = %q, want %q", handle.Backend(), fabric.BackendSmolVM)
	}

	fm := fb.Machine("sb-lifecycle-1")
	if fm == nil {
		t.Fatal("expected fakemachine to record provisioned machine")
	}
	gotSpec := fm.Spec()
	if gotSpec.CPUs != 4 || gotSpec.MemMiB != 2048 || gotSpec.DiskGiB != 2 || !gotSpec.Nested || gotSpec.Share != shareDir || gotSpec.User != "builder" {
		t.Fatalf("unexpected machine.Spec: %+v", gotSpec)
	}
	if gotSpec.Labels["workstream"] != "ws-42" {
		t.Fatalf("unexpected labels: %+v", gotSpec.Labels)
	}

	var stdout, stderr bytes.Buffer
	code, err := handle.Exec(ctx, fabric.SandboxExecSpec{
		Command: []string{"sh", "-c", "cat; printf '%s:%s' \"$BASE_VAR\" \"$OVERRIDE_ME\"; printf 'err-msg' >&2"},
		WorkDir: machine.GuestWorkspace,
		Env:     map[string]string{"OVERRIDE_ME": "new"},
		Stdin:   strings.NewReader("hello-"),
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	if err != nil {
		t.Fatalf("Exec() error = %v", err)
	}
	if code != 0 {
		t.Fatalf("Exec() exit code = %d, want 0", code)
	}
	if stdout.String() != "hello-from-create:new" {
		t.Fatalf("stdout = %q, want %q", stdout.String(), "hello-from-create:new")
	}
	if stderr.String() != "err-msg" {
		t.Fatalf("stderr = %q, want %q", stderr.String(), "err-msg")
	}

	// Non-zero exit code is returned without an error.
	code, err = handle.Exec(ctx, fabric.SandboxExecSpec{
		Command: []string{"sh", "-c", "exit 42"},
	})
	if err != nil {
		t.Fatalf("Exec(exit 42) error = %v, want nil", err)
	}
	if code != 42 {
		t.Fatalf("Exec(exit 42) code = %d, want 42", code)
	}

	if err := handle.Stop(ctx); err != nil {
		t.Fatalf("Stop() = %v", err)
	}
	if fm.StoppedAt().IsZero() {
		t.Fatal("expected machine StoppedAt to be set after Stop")
	}
	if _, err := handle.Exec(ctx, fabric.SandboxExecSpec{Command: []string{"true"}}); err == nil {
		t.Fatal("expected Exec on stopped sandbox to fail")
	}

	if err := handle.Destroy(ctx); err != nil {
		t.Fatalf("Destroy() = %v", err)
	}
	if !fm.Deleted() {
		t.Fatal("expected machine to be marked deleted after Destroy")
	}
}

func TestBackendRuntimeAdapterValidationAndHealthProbe(t *testing.T) {
	ctx := context.Background()
	fb := &fakemachine.Backend{Dir: t.TempDir(), BackendName: "k8s-sandbox"}
	k8s := machine.NewK8sSandboxRuntime(fb)

	if k8s.Kind() != fabric.BackendK8sSandbox {
		t.Fatalf("Kind() = %q, want %q", k8s.Kind(), fabric.BackendK8sSandbox)
	}
	if k8s.Capabilities().NestedKVM {
		t.Fatal("k8s-sandbox must not advertise NestedKVM")
	}

	probeErr := errors.New("probe failed")
	unhealthy := k8s.WithHealthProbe(func(context.Context) error { return probeErr })
	if err := unhealthy.Healthy(ctx); !errors.Is(err, probeErr) {
		t.Fatalf("Healthy() = %v, want %v", err, probeErr)
	}
	if err := k8s.Healthy(ctx); err != nil {
		t.Fatalf("original adapter Healthy() = %v, want nil", err)
	}

	// Fail-closed validation cases.
	for _, tc := range []struct {
		name string
		rt   *machine.BackendRuntimeAdapter
		spec fabric.SandboxCreateSpec
	}{
		{name: "missing name", rt: k8s, spec: fabric.SandboxCreateSpec{PackOrImage: "img:1"}},
		{name: "missing pack on smolvm", rt: machine.NewSmolvmRuntime(&fakemachine.Backend{Dir: t.TempDir()}, true, false), spec: fabric.SandboxCreateSpec{Name: "sb-1"}},
		{name: "negative memory", rt: k8s, spec: fabric.SandboxCreateSpec{Name: "sb-1", PackOrImage: "img:1", Resources: fabric.ComputeResources{MemoryMiB: -1}}},
		{name: "nested on k8s-sandbox", rt: k8s, spec: fabric.SandboxCreateSpec{Name: "sb-1", PackOrImage: "img:1", Nested: true}},
		{name: "resources nested_kvm on k8s-sandbox", rt: k8s, spec: fabric.SandboxCreateSpec{Name: "sb-1", PackOrImage: "img:1", Resources: fabric.ComputeResources{NestedKVM: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.rt.Provision(ctx, tc.spec); err == nil {
				t.Fatalf("expected Provision(%s) to fail closed", tc.name)
			}
		})
	}

	// Empty exec command fails closed.
	handle, err := k8s.Provision(ctx, fabric.SandboxCreateSpec{Name: "sb-k8s-1", PackOrImage: "ghcr.io/example/agent:v1"})
	if err != nil {
		t.Fatalf("Provision k8s-sandbox: %v", err)
	}
	if _, err := handle.Exec(ctx, fabric.SandboxExecSpec{}); err == nil {
		t.Fatal("expected Exec with empty command to fail closed")
	}

	// Nil backend fails closed.
	nilAdapter := machine.NewBackendRuntimeAdapter(nil, fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM}, nil)
	if err := nilAdapter.Healthy(ctx); err == nil {
		t.Fatal("expected Healthy on nil backend to fail closed")
	}
	if _, err := nilAdapter.Provision(ctx, fabric.SandboxCreateSpec{Name: "x", PackOrImage: "y"}); err == nil {
		t.Fatal("expected Provision on nil backend to fail closed")
	}
}

func TestNewDefaultRuntimeRegistryCapabilityResolution(t *testing.T) {
	smolvmB := &fakemachine.Backend{Dir: filepath.Join(t.TempDir(), "smolvm"), BackendName: "smolvm"}
	k8sB := &fakemachine.Backend{Dir: filepath.Join(t.TempDir(), "k8s"), BackendName: "k8s-sandbox"}

	reg, err := machine.NewDefaultRuntimeRegistry(smolvmB, k8sB, true)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry() = %v", err)
	}
	kinds := reg.Kinds()
	if len(kinds) != 2 || kinds[0] != fabric.BackendK8sSandbox || kinds[1] != fabric.BackendSmolVM {
		t.Fatalf("Kinds() = %v, want [k8s-sandbox smolvm]", kinds)
	}

	// nested_kvm=true resolves to smolvm and rejects k8s-sandbox.
	rt, err := reg.Resolve("", true)
	if err != nil || rt.Kind() != fabric.BackendSmolVM {
		t.Fatalf("Resolve('', nested=true) = (%v, %v), want smolvm", rt, err)
	}
	if _, err := reg.Resolve(fabric.BackendK8sSandbox, true); err == nil {
		t.Fatal("expected Resolve(k8s-sandbox, nested=true) to fail closed")
	}
	rt, err = reg.Resolve(fabric.BackendK8sSandbox, false)
	if err != nil || rt.Kind() != fabric.BackendK8sSandbox {
		t.Fatalf("Resolve(k8s-sandbox, nested=false) = (%v, %v), want k8s-sandbox", rt, err)
	}

	// When smolvm does not advertise nestedKVM, nested resolution fails closed.
	noNestedReg, err := machine.NewDefaultRuntimeRegistry(smolvmB, k8sB, false)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry(nested=false) = %v", err)
	}
	if _, err := noNestedReg.Resolve("", true); err == nil {
		t.Fatal("expected Resolve('', nested=true) to fail when no backend supports nested_kvm")
	}

	// Partial registration registers only non-nil backends.
	k8sOnly, err := machine.NewDefaultRuntimeRegistry(nil, k8sB, false)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry(nil, k8s) = %v", err)
	}
	if got := k8sOnly.Kinds(); len(got) != 1 || got[0] != fabric.BackendK8sSandbox {
		t.Fatalf("k8sOnly.Kinds() = %v, want [k8s-sandbox]", got)
	}

	// Both nil yields an empty registry that fails closed on Resolve.
	emptyReg, err := machine.NewDefaultRuntimeRegistry(nil, nil, false)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry(nil, nil) = %v", err)
	}
	if _, err := emptyReg.Resolve("", false); !errors.Is(err, fabric.ErrUnknownSandboxRuntime) {
		t.Fatalf("emptyReg.Resolve() = %v, want ErrUnknownSandboxRuntime", err)
	}
}

type stubExitErrBackend struct{}

func (stubExitErrBackend) Name() string                    { return "custom-backend" }
func (stubExitErrBackend) Available(context.Context) error { return nil }
func (stubExitErrBackend) Create(_ context.Context, spec machine.Spec) (machine.Machine, error) {
	return stubExitErrMachine{name: spec.Name}, nil
}

type stubExitErrMachine struct{ name string }

func (m stubExitErrMachine) Name() string                 { return m.name }
func (m stubExitErrMachine) GuestAddr(string) string      { return "" }
func (m stubExitErrMachine) Stop(context.Context) error   { return nil }
func (m stubExitErrMachine) Delete(context.Context) error { return nil }
func (m stubExitErrMachine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	cmd := exec.CommandContext(ctx, e.Argv[0], e.Argv[1:]...)
	err := cmd.Run()
	if err != nil {
		return -1, err
	}
	return 0, nil
}

func TestMachineHandleAdapterExitErrorExtraction(t *testing.T) {
	ctx := context.Background()
	rt := machine.NewBackendRuntimeAdapter(stubExitErrBackend{}, fabric.RuntimeCapabilities{}, nil)
	if rt.Kind() != fabric.SandboxBackendKind("custom-backend") {
		t.Fatalf("defaulted Kind() = %q, want custom-backend", rt.Kind())
	}
	h, err := rt.Provision(ctx, fabric.SandboxCreateSpec{Name: "m-1", PackOrImage: "pack"})
	if err != nil {
		t.Fatalf("Provision() = %v", err)
	}
	code, err := h.Exec(ctx, fabric.SandboxExecSpec{Command: []string{"sh", "-c", "exit 7"}})
	if err != nil {
		t.Fatalf("Exec() error = %v, want nil for ExitError", err)
	}
	if code != 7 {
		t.Fatalf("Exec() code = %d, want 7", code)
	}
}
