package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

type fakeSandboxHandle struct {
	id         string
	backend    fabric.SandboxBackendKind
	execFn     func(ctx context.Context, spec fabric.SandboxExecSpec) (int, error)
	stopCalls  atomic.Int32
	destroyCnt atomic.Int32
	stopErr    error
	destroyErr error
}

func (h *fakeSandboxHandle) ID() string                         { return h.id }
func (h *fakeSandboxHandle) Backend() fabric.SandboxBackendKind { return h.backend }
func (h *fakeSandboxHandle) Exec(ctx context.Context, spec fabric.SandboxExecSpec) (int, error) {
	if h.execFn != nil {
		return h.execFn(ctx, spec)
	}
	return 0, nil
}
func (h *fakeSandboxHandle) Stop(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	h.stopCalls.Add(1)
	return h.stopErr
}
func (h *fakeSandboxHandle) Destroy(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	h.destroyCnt.Add(1)
	return h.destroyErr
}

type fakeSandboxRuntime struct {
	kind        fabric.SandboxBackendKind
	caps        fabric.RuntimeCapabilities
	provisionFn func(ctx context.Context, spec fabric.SandboxCreateSpec) (fabric.SandboxHandle, error)

	mu            sync.Mutex
	createdSpecs  []fabric.SandboxCreateSpec
	createdHandle []*fakeSandboxHandle
}

func (r *fakeSandboxRuntime) Kind() fabric.SandboxBackendKind          { return r.kind }
func (r *fakeSandboxRuntime) Capabilities() fabric.RuntimeCapabilities { return r.caps }
func (r *fakeSandboxRuntime) Healthy(context.Context) error            { return nil }
func (r *fakeSandboxRuntime) Provision(ctx context.Context, spec fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
	r.mu.Lock()
	r.createdSpecs = append(r.createdSpecs, spec)
	r.mu.Unlock()
	h, err := r.provisionFn(ctx, spec)
	if err != nil {
		return nil, err
	}
	if fh, ok := h.(*fakeSandboxHandle); ok {
		r.mu.Lock()
		r.createdHandle = append(r.createdHandle, fh)
		r.mu.Unlock()
	}
	return h, nil
}

func waitForTerminalStatus(t *testing.T, client fabric.JobClient, jobID string) fabric.JobStatus {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st, err := client.GetJobStatus(context.Background(), jobID)
		if err != nil {
			t.Fatalf("GetJobStatus(%s): %v", jobID, err)
		}
		if st.State.IsTerminal() {
			return st
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for job %s to reach terminal state", jobID)
	return fabric.JobStatus{}
}

func TestInProcessJobClientValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewInProcessJobClient(InProcessJobClientConfig{}); err == nil {
		t.Fatal("expected error for nil Registry")
	}

	reg := fabric.NewRuntimeRegistry()
	if _, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg, DefaultMaxLogs: -1}); err == nil {
		t.Fatal("expected error for negative DefaultMaxLogs")
	}
	if _, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg, CleanupTimeout: -1}); err == nil {
		t.Fatal("expected error for negative CleanupTimeout")
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}

	// Empty registry fails closed.
	_, err = client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-1",
		PackOrImage:  "go",
		Command:      []string{"true"},
	})
	if !errors.Is(err, fabric.ErrUnknownSandboxRuntime) {
		t.Fatalf("expected ErrUnknownSandboxRuntime, got %v", err)
	}

	if _, err := client.GetJobStatus(context.Background(), "missing"); !errors.Is(err, ErrInProcessJobNotFound) {
		t.Fatalf("expected ErrInProcessJobNotFound, got %v", err)
	}
	if err := client.CancelJob(context.Background(), "missing", "stop"); !errors.Is(err, ErrInProcessJobNotFound) {
		t.Fatalf("expected ErrInProcessJobNotFound, got %v", err)
	}
}

func TestInProcessJobClientSucceededAndBoundedTailCapture(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	release := make(chan struct{})

	handle := &fakeSandboxHandle{
		id:      "sb-1",
		backend: fabric.BackendSmolVM,
		execFn: func(_ context.Context, spec fabric.SandboxExecSpec) (int, error) {
			close(started)
			_, _ = io.WriteString(spec.Stdout, "0123456789ABCDEF")
			_, _ = io.WriteString(spec.Stderr, "err-prefix-TAIL")
			<-release
			return 0, nil
		},
	}

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendK8sSandbox,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendK8sSandbox, NestedKVM: false},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return nil, errors.New("should not select non-nested runtime")
		},
	}); err != nil {
		t.Fatalf("register k8s-sandbox: %v", err)
	}
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendSmolVM,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM, NestedKVM: true},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return handle, nil
		},
	}); err != nil {
		t.Fatalf("register smolvm: %v", err)
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{
		Registry: reg,
		WorkerID: "worker-local",
	})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	receipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		IdempotencyKey: "idem-key-1",
		WorkstreamID:   "ws-ok",
		PackOrImage:    "go-1.27",
		Command:        []string{"go", "test", "./..."},
		Resources: fabric.ComputeResources{
			NestedKVM:   true,
			MaxLogBytes: 6,
		},
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	if receipt.Backend != string(fabric.BackendSmolVM) || receipt.WorkerID != "worker-local" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	// Duplicate idempotency key returns the same job ID without spawning another sandbox.
	dupReceipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		IdempotencyKey: "idem-key-1",
		WorkstreamID:   "ws-ok",
		PackOrImage:    "go-1.27",
		Command:        []string{"go", "test", "./..."},
		Resources:      fabric.ComputeResources{NestedKVM: true, MaxLogBytes: 6},
	})
	if err != nil {
		t.Fatalf("duplicate SubmitJob: %v", err)
	}
	if dupReceipt.JobID != receipt.JobID {
		t.Fatalf("idempotency mismatch: %q != %q", dupReceipt.JobID, receipt.JobID)
	}

	<-started
	liveStatus, err := client.GetJobStatus(context.Background(), receipt.JobID)
	if err != nil {
		t.Fatalf("GetJobStatus while running: %v", err)
	}
	if liveStatus.State != fabric.JobStateRunning {
		t.Fatalf("expected running state, got %q", liveStatus.State)
	}

	close(release)
	final := waitForTerminalStatus(t, client, receipt.JobID)
	if final.State != fabric.JobStateSucceeded || final.ExitCode != 0 {
		t.Fatalf("unexpected final status: %+v", final)
	}
	if final.StdoutTail != "ABCDEF" {
		t.Fatalf("StdoutTail = %q, want %q", final.StdoutTail, "ABCDEF")
	}
	if final.StderrTail != "x-TAIL" {
		t.Fatalf("StderrTail = %q, want %q", final.StderrTail, "x-TAIL")
	}
	if final.StartedAt == nil || final.FinishedAt == nil {
		t.Fatalf("expected StartedAt and FinishedAt to be set: %+v", final)
	}
	if handle.stopCalls.Load() != 1 || handle.destroyCnt.Load() != 1 {
		t.Fatalf("expected Stop=1 Destroy=1 before terminal state, got Stop=%d Destroy=%d",
			handle.stopCalls.Load(), handle.destroyCnt.Load())
	}
}

func TestInProcessJobClientFailedExitCodeAndCleanup(t *testing.T) {
	t.Parallel()

	handle := &fakeSandboxHandle{
		id:      "sb-fail",
		backend: fabric.BackendK8sSandbox,
		execFn: func(_ context.Context, spec fabric.SandboxExecSpec) (int, error) {
			_, _ = io.WriteString(spec.Stdout, "FAIL test\n")
			_, _ = io.WriteString(spec.Stderr, "boom\n")
			return 7, nil
		},
	}

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendK8sSandbox,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendK8sSandbox},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return handle, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	receipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-fail",
		Backend:      fabric.BackendK8sSandbox,
		PackOrImage:  "alpine",
		Command:      []string{"sh", "-c", "exit 7"},
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	final := waitForTerminalStatus(t, client, receipt.JobID)
	if final.State != fabric.JobStateFailed || final.ExitCode != 7 {
		t.Fatalf("unexpected failed status: %+v", final)
	}
	if final.StdoutTail != "FAIL test\n" || final.StderrTail != "boom\n" {
		t.Fatalf("unexpected tails: %+v", final)
	}
	if !strings.Contains(final.Error, "code 7") {
		t.Fatalf("expected exit code in error, got %q", final.Error)
	}
	if handle.stopCalls.Load() != 1 || handle.destroyCnt.Load() != 1 {
		t.Fatalf("expected Stop=1 Destroy=1, got Stop=%d Destroy=%d",
			handle.stopCalls.Load(), handle.destroyCnt.Load())
	}
}

func TestInProcessJobClientCancelJobAndCleanup(t *testing.T) {
	t.Parallel()

	running := make(chan struct{})
	handle := &fakeSandboxHandle{
		id:      "sb-cancel",
		backend: fabric.BackendSmolVM,
		execFn: func(ctx context.Context, spec fabric.SandboxExecSpec) (int, error) {
			_, _ = io.WriteString(spec.Stdout, "started")
			close(running)
			<-ctx.Done()
			return 137, ctx.Err()
		},
	}

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendSmolVM,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM, NestedKVM: true},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return handle, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	receipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-cancel",
		PackOrImage:  "go-1.27",
		Command:      []string{"sleep", "30"},
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	<-running
	if err := client.CancelJob(context.Background(), receipt.JobID, "operator aborted"); err != nil {
		t.Fatalf("CancelJob: %v", err)
	}

	final := waitForTerminalStatus(t, client, receipt.JobID)
	if final.State != fabric.JobStateCanceled {
		t.Fatalf("State = %q, want %q", final.State, fabric.JobStateCanceled)
	}
	if final.Error != "operator aborted" {
		t.Fatalf("Error = %q, want %q", final.Error, "operator aborted")
	}
	if final.StdoutTail != "started" {
		t.Fatalf("StdoutTail = %q, want %q", final.StdoutTail, "started")
	}
	if handle.stopCalls.Load() != 1 || handle.destroyCnt.Load() != 1 {
		t.Fatalf("expected Stop=1 Destroy=1 on cancel, got Stop=%d Destroy=%d",
			handle.stopCalls.Load(), handle.destroyCnt.Load())
	}

	// Idempotent cancel after terminal state succeeds.
	if err := client.CancelJob(context.Background(), receipt.JobID, "again"); err != nil {
		t.Fatalf("idempotent CancelJob failed: %v", err)
	}
}

func TestInProcessJobClientTimeoutEnforcementAndCleanup(t *testing.T) {
	t.Parallel()

	handle := &fakeSandboxHandle{
		id:      "sb-timeout",
		backend: fabric.BackendSmolVM,
		execFn: func(ctx context.Context, _ fabric.SandboxExecSpec) (int, error) {
			<-ctx.Done()
			return 124, ctx.Err()
		},
	}

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendSmolVM,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return handle, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{Registry: reg})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	receipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-timeout",
		PackOrImage:  "go-1.27",
		Command:      []string{"sleep", "30"},
		Resources:    fabric.ComputeResources{TimeoutSecs: 1},
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	final := waitForTerminalStatus(t, client, receipt.JobID)
	if final.State != fabric.JobStateFailed || !strings.Contains(final.Error, "timed out") {
		t.Fatalf("expected timeout failure, got %+v", final)
	}
	if handle.stopCalls.Load() != 1 || handle.destroyCnt.Load() != 1 {
		t.Fatalf("expected Stop=1 Destroy=1 on timeout, got Stop=%d Destroy=%d",
			handle.stopCalls.Load(), handle.destroyCnt.Load())
	}
}

func TestInProcessJobClientLifecycleContextAndPostCloseFailClosed(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	handle := &fakeSandboxHandle{
		id: "sb-lifecycle",
		execFn: func(ctx context.Context, _ fabric.SandboxExecSpec) (int, error) {
			close(started)
			<-ctx.Done()
			return 143, ctx.Err()
		},
	}

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendSmolVM,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM},
		provisionFn: func(context.Context, fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return handle, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())
	client, err := NewInProcessJobClient(InProcessJobClientConfig{
		Registry:    reg,
		BaseContext: baseCtx,
	})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}

	receipt, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		IdempotencyKey: "idem-lifecycle-1",
		WorkstreamID:   "ws-life",
		PackOrImage:    "go-1.27",
		Command:        []string{"sleep", "60"},
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	<-started

	// Canceling the parent daemon BaseContext must cancel the running job and clean up its sandbox.
	cancelBase()
	final := waitForTerminalStatus(t, client, receipt.JobID)
	if !final.State.IsTerminal() {
		t.Fatalf("expected terminal state after BaseContext cancel, got %+v", final)
	}
	if handle.stopCalls.Load() != 1 || handle.destroyCnt.Load() != 1 {
		t.Fatalf("expected Stop=1 Destroy=1 after BaseContext cancel, got Stop=%d Destroy=%d",
			handle.stopCalls.Load(), handle.destroyCnt.Load())
	}

	// Close(nil) must not panic and must close cleanly.
	var nilCtx context.Context
	if err := client.Close(nilCtx); err != nil {
		t.Fatalf("Close(nil): %v", err)
	}
	if _, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-after-close",
		PackOrImage:  "go-1.27",
		Command:      []string{"true"},
	}); !errors.Is(err, ErrInProcessClientClosed) {
		t.Fatalf("SubmitJob after Close err = %v, want ErrInProcessClientClosed", err)
	}
	// Post-Close submission reusing a previously seen IdempotencyKey MUST also fail closed.
	if _, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		IdempotencyKey: "idem-lifecycle-1",
		WorkstreamID:   "ws-life",
		PackOrImage:    "go-1.27",
		Command:        []string{"sleep", "60"},
	}); !errors.Is(err, ErrInProcessClientClosed) {
		t.Fatalf("SubmitJob(seen idemKey) after Close err = %v, want ErrInProcessClientClosed", err)
	}
}

func TestInProcessJobClientEvictsOldestTerminalJobsAndIdempotencyKeys(t *testing.T) {
	t.Parallel()

	reg := fabric.NewRuntimeRegistry()
	if err := reg.Register(&fakeSandboxRuntime{
		kind: fabric.BackendSmolVM,
		caps: fabric.RuntimeCapabilities{Kind: fabric.BackendSmolVM},
		provisionFn: func(_ context.Context, spec fabric.SandboxCreateSpec) (fabric.SandboxHandle, error) {
			return &fakeSandboxHandle{
				id:      spec.Name,
				backend: fabric.BackendSmolVM,
				execFn: func(context.Context, fabric.SandboxExecSpec) (int, error) {
					return 0, nil
				},
			}, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	client, err := NewInProcessJobClient(InProcessJobClientConfig{
		Registry:                reg,
		MaxRetainedTerminalJobs: 3,
	})
	if err != nil {
		t.Fatalf("NewInProcessJobClient: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	ids := make([]string, 0, 6)
	for i := range 6 {
		rec, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
			IdempotencyKey: fmt.Sprintf("idem-%d", i),
			WorkstreamID:   fmt.Sprintf("ws-%d", i),
			PackOrImage:    "go-1.27",
			Command:        []string{"true"},
		})
		if err != nil {
			t.Fatalf("SubmitJob %d: %v", i, err)
		}
		ids = append(ids, rec.JobID)
		final := waitForTerminalStatus(t, client, rec.JobID)
		if final.State != fabric.JobStateSucceeded {
			t.Fatalf("job %d state = %s, want succeeded", i, final.State)
		}
	}

	client.mu.Lock()
	jobCount := len(client.jobs)
	idemCount := len(client.idem)
	client.mu.Unlock()
	if jobCount != 3 || idemCount != 3 {
		t.Fatalf("retained counts = (jobs=%d, idem=%d), want (3, 3)", jobCount, idemCount)
	}

	// Oldest 3 jobs must have been evicted.
	for _, oldID := range ids[:3] {
		if _, err := client.GetJobStatus(context.Background(), oldID); !errors.Is(err, ErrInProcessJobNotFound) {
			t.Fatalf("GetJobStatus(%s) err = %v, want ErrInProcessJobNotFound", oldID, err)
		}
	}
	// Newest 3 jobs must still be queryable.
	for _, keptID := range ids[3:] {
		if st, err := client.GetJobStatus(context.Background(), keptID); err != nil || st.State != fabric.JobStateSucceeded {
			t.Fatalf("GetJobStatus(%s) = (%+v, %v), want succeeded", keptID, st, err)
		}
	}
	// Re-submitting an evicted idempotency key creates a fresh job ID.
	reused, err := client.SubmitJob(context.Background(), fabric.ComputeJobSpec{
		IdempotencyKey: "idem-0",
		WorkstreamID:   "ws-0",
		PackOrImage:    "go-1.27",
		Command:        []string{"true"},
	})
	if err != nil {
		t.Fatalf("re-submit evicted idem-0: %v", err)
	}
	if reused.JobID == ids[0] {
		t.Fatalf("expected fresh job ID for evicted idempotency key, got old %s", reused.JobID)
	}
	_ = waitForTerminalStatus(t, client, reused.JobID)
}
