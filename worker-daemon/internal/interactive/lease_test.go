package interactive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

type fakeSandboxLeaser struct {
	mu       sync.Mutex
	acquired []SandboxSpec
	released []SandboxHandle
}

func (f *fakeSandboxLeaser) Acquire(_ context.Context, spec SandboxSpec) (SandboxHandle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired = append(f.acquired, spec)
	return SandboxHandle{
		ID:      fmt.Sprintf("fake-%s-%d", spec.Backend, len(f.acquired)),
		Backend: spec.Backend,
		Warm:    !spec.Nested,
	}, nil
}

func (f *fakeSandboxLeaser) Release(_ context.Context, h SandboxHandle) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, h)
	return nil
}

type fakeBrokerStarter struct {
	mu      sync.Mutex
	started []BrokerSpec
	stopped int
}

func (f *fakeBrokerStarter) Start(_ context.Context, spec BrokerSpec) (BrokerHandle, error) {
	f.mu.Lock()
	f.started = append(f.started, spec)
	idx := len(f.started)
	f.mu.Unlock()
	return BrokerHandle{
		URL: fmt.Sprintf("http://127.0.0.1:%d", 19000+idx),
		Stop: func(_ context.Context) error {
			f.mu.Lock()
			f.stopped++
			f.mu.Unlock()
			return nil
		},
	}, nil
}

func TestCapabilityRoutingNestedFalseGVisorVsNestedTrueSmolvm(t *testing.T) {
	t.Parallel()

	hosts := []hatchet.HostPlacement{
		{
			Labels: hatchet.WorkerLabels{
				DeployEnv:        "prod",
				WorkerID:         "gvisor-pool-1",
				OS:               "linux",
				Arch:             "amd64",
				Backend:          hatchet.BackendK8sSandbox,
				Nested:           false,
				KVM:              false,
				GPU:              "none",
				CPU:              8,
				MemGiB:           32,
				DiskGiB:          100,
				PressureGateOpen: true,
			},
			Slots: 4,
		},
		{
			Labels: hatchet.WorkerLabels{
				DeployEnv:        "prod",
				WorkerID:         "worker-gpu-1",
				OS:               "linux",
				Arch:             "amd64",
				Backend:          hatchet.BackendSmolvm,
				Nested:           true,
				KVM:              true,
				GPU:              "none",
				CPU:              16,
				MemGiB:           64,
				DiskGiB:          200,
				PressureGateOpen: true,
			},
			Slots: 4,
		},
	}

	nonNested := hatchet.SelectWorker(hosts, RouteRequirements(LeaseRequest{
		SessionID: "sess-gvisor",
		DeployEnv: "prod",
		Nested:    false,
	}))
	if nonNested.Worker != "gvisor-pool-1" {
		t.Fatalf("nested=false routed to %q, want gvisor-pool-1 (reason: %s)", nonNested.Worker, nonNested.Reason)
	}

	nested := hatchet.SelectWorker(hosts, RouteRequirements(LeaseRequest{
		SessionID: "sess-worker-gpu-1",
		DeployEnv: "prod",
		Nested:    true,
	}))
	if nested.Worker != "worker-gpu-1" {
		t.Fatalf("nested=true routed to %q, want worker-gpu-1 (reason: %s)", nested.Worker, nested.Reason)
	}
}

func TestInteractiveSandboxLeaseIdleHibernationAndTransparentResume(t *testing.T) {
	t.Parallel()

	ckptDir := filepath.Join(t.TempDir(), "ckpts")
	ckpts := &workspace.DirCheckpointStore{Dir: ckptDir}
	wsReg := workspace.NewRegistry(
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: ckpts}),
	)
	leaser := &fakeSandboxLeaser{}
	broker := &fakeBrokerStarter{}
	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "talos-gvisor-pool-1",
		WorkspaceRoot: filepath.Join(t.TempDir(), "work"),
		Workspaces:    wsReg,
		Leaser:        leaser,
		Broker:        broker,
	})

	step, err := Step(mgr)
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	if step.Name != ActionSandboxLease {
		t.Fatalf("step.Name = %q, want %q", step.Name, ActionSandboxLease)
	}

	// Start lease with 1s idle timeout; write a file into the materialized workspace while active.
	resCh := make(chan any, 1)
	errCh := make(chan error, 1)
	go func() {
		out, rerr := step.Run(context.Background(), hatchet.StepInput{
			Payload: map[string]any{
				"session_id":           "sess-idle-1",
				"principal":            "user:alice",
				"profile":              "standard",
				"deploy_env":           "prod",
				"nested":               false,
				"workspace_uri":        "scratch://interactive-notes",
				"idle_timeout_seconds": 1,
			},
		})
		resCh <- out
		errCh <- rerr
	}()

	// Wait for lease to become active.
	deadline := time.Now().Add(20 * time.Second)
	var active bool
	for time.Now().Before(deadline) {
		if _, ok := mgr.Active("sess-idle-1"); ok {
			active = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !active {
		t.Fatalf("lease sess-idle-1 did not become active")
	}

	leaser.mu.Lock()
	wsDir1 := leaser.acquired[0].WorkspaceDir
	if leaser.acquired[0].Backend != hatchet.BackendGVisor || !leaser.acquired[0].SessionModeEquals(SessionModeInteractive) {
		leaser.mu.Unlock()
		t.Fatalf("unexpected sandbox spec: %+v", leaser.acquired[0])
	}
	leaser.mu.Unlock()

	if err := os.WriteFile(filepath.Join(wsDir1, "draft.md"), []byte("persisted across hibernation"), 0o600); err != nil {
		t.Fatalf("write workspace file: %v", err)
	}

	// Let idle timer expire -> automatic checkpoint & hibernation.
	if err := <-errCh; err != nil {
		t.Fatalf("RunLease returned error: %v", err)
	}
	rawOut := <-resCh
	res, ok := rawOut.(LeaseResult)
	if !ok {
		t.Fatalf("expected LeaseResult, got %T", rawOut)
	}
	if res.State != LeaseStateHibernated {
		t.Fatalf("expected state=%q, got %q", LeaseStateHibernated, res.State)
	}
	if res.CheckpointRef == "" {
		t.Fatalf("expected non-empty CheckpointRef after idle hibernation")
	}
	if res.SessionMode != SessionModeInteractive {
		t.Fatalf("expected SessionMode=%q, got %q", SessionModeInteractive, res.SessionMode)
	}

	// Transparent auto-resume on a second worker using CheckpointRef.
	leaser2 := &fakeSandboxLeaser{}
	mgr2 := NewLeaseManager(ManagerConfig{
		WorkerID:      "talos-gvisor-pool-2",
		WorkspaceRoot: filepath.Join(t.TempDir(), "work2"),
		Workspaces:    wsReg,
		Leaser:        leaser2,
		Broker:        broker,
	})
	resumeCh := make(chan LeaseResult, 1)
	resumeErrCh := make(chan error, 1)
	go func() {
		r, rerr := mgr2.RunLease(context.Background(), LeaseRequest{
			SessionID:           "sess-idle-1",
			Principal:           "user:alice",
			Profile:             "standard",
			DeployEnv:           "prod",
			Nested:              false,
			WorkspaceURI:        "scratch://interactive-notes",
			IdleTimeoutSeconds:  60,
			ResumeCheckpointRef: res.CheckpointRef,
		})
		resumeCh <- r
		resumeErrCh <- rerr
	}()

	deadline = time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := mgr2.Active("sess-idle-1"); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	leaser2.mu.Lock()
	if len(leaser2.acquired) == 0 {
		leaser2.mu.Unlock()
		t.Fatalf("resumed lease did not acquire sandbox")
	}
	wsDir2 := leaser2.acquired[0].WorkspaceDir
	leaser2.mu.Unlock()

	data, err := os.ReadFile(filepath.Join(wsDir2, "draft.md"))
	if err != nil || string(data) != "persisted across hibernation" {
		t.Fatalf("resumed draft.md = %q, err=%v", string(data), err)
	}

	if _, err := mgr2.Stop(context.Background(), "sess-idle-1", "test done"); err != nil {
		t.Fatalf("Stop resumed lease: %v", err)
	}
	if err := <-resumeErrCh; err != nil {
		t.Fatalf("resumed RunLease error: %v", err)
	}
	res2 := <-resumeCh
	if res2.State != LeaseStateStopped || res2.ResumedFrom != res.CheckpointRef {
		t.Fatalf("unexpected resumed result: %+v", res2)
	}
}

func TestInteractiveGitLeaseNestedSmolvmAndWorkflowDefinition(t *testing.T) {
	t.Parallel()

	wfDef, err := WorkflowDefinition("prod")
	if err != nil {
		t.Fatalf("WorkflowDefinition: %v", err)
	}
	if wfDef.Name != WorkflowNamespace || len(wfDef.Tasks) != 1 || !wfDef.Tasks[0].IsDurable ||
		wfDef.Tasks[0].ReadableID != StepSandboxLease || wfDef.Tasks[0].Action != ActionSandboxLease {
		t.Fatalf("unexpected workflow definition: %+v", wfDef)
	}

	originDir := filepath.Join(t.TempDir(), "origin")
	initGitOrigin(t, originDir)

	ckpts := &workspace.DirCheckpointStore{Dir: filepath.Join(t.TempDir(), "ckpts")}
	wsReg := workspace.NewRegistry(
		workspace.NewGitProvider(workspace.GitProviderConfig{
			Checkpoints: ckpts,
			ResolveCloneURL: func(_ workspace.GitSpec) (string, error) {
				return originDir, nil
			},
		}),
	)
	leaser := &fakeSandboxLeaser{}
	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "worker-gpu-1",
		WorkspaceRoot: filepath.Join(t.TempDir(), "work"),
		Workspaces:    wsReg,
		Leaser:        leaser,
	})

	doneCh := make(chan LeaseResult, 1)
	errCh := make(chan error, 1)
	go func() {
		r, rerr := mgr.RunLease(context.Background(), LeaseRequest{
			SessionID:          "sess-nested-git",
			Principal:          "user:alice",
			Profile:            "nested",
			DeployEnv:          "prod",
			Nested:             true,
			WorkspaceURI:       "git://github.com/ortusnova/demo@main",
			IdleTimeoutSeconds: 60,
		})
		doneCh <- r
		errCh <- rerr
	}()

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := mgr.Active("sess-nested-git"); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	leaser.mu.Lock()
	if len(leaser.acquired) != 1 || leaser.acquired[0].Backend != hatchet.BackendSmolvm || !leaser.acquired[0].Nested {
		leaser.mu.Unlock()
		t.Fatalf("expected nested smolvm acquisition, got %+v", leaser.acquired)
	}
	wsDir := leaser.acquired[0].WorkspaceDir
	leaser.mu.Unlock()

	if err := os.WriteFile(filepath.Join(wsDir, "feature.go"), []byte("package demo\n"), 0o600); err != nil {
		t.Fatalf("write feature.go: %v", err)
	}

	ckptRef, _, err := mgr.Checkpoint(context.Background(), "sess-nested-git", true)
	if err != nil {
		t.Fatalf("Checkpoint(hibernate=true): %v", err)
	}
	if ckptRef == "" {
		t.Fatalf("expected checkpoint ref")
	}
	if err := <-errCh; err != nil {
		t.Fatalf("RunLease error: %v", err)
	}
	res := <-doneCh
	if res.State != LeaseStateHibernated || res.Backend != hatchet.BackendSmolvm {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestLeaseManagerTouchContextHandling(t *testing.T) {
	t.Parallel()

	mgr := NewLeaseManager(ManagerConfig{
		WorkerID:      "worker-touch",
		WorkspaceRoot: t.TempDir(),
		Workspaces:    workspace.NewRegistry(),
		Leaser:        &fakeSandboxLeaser{},
	})
	if err := mgr.Touch(nil, "sess-1"); err == nil { //nolint:staticcheck // SA1012: intentionally testing nil-context guard.
		t.Fatal("Touch(nil, ...) must fail closed")
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.Touch(canceledCtx, "sess-missing"); !errors.Is(err, ErrLeaseNotFound) && !errors.Is(err, context.Canceled) {
		t.Fatalf("Touch(canceled, missing) = %v, want ErrLeaseNotFound or context.Canceled", err)
	}
}

func (s SandboxSpec) SessionModeEquals(want string) bool {
	return s.SessionMode == want && s.SandboxEnv["ACP_SESSION_MODE"] == want
}

func initGitOrigin(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	run := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
			"GIT_CONFIG_NOSYSTEM=1",
			"HOME=/nonexistent",
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("demo\n"), 0o600); err != nil {
		t.Fatalf("write README: %v", err)
	}
	run("add", ".")
	run("commit", "-m", "init")
}
