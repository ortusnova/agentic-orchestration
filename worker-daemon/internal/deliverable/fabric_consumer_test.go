package deliverable

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

type fakeJobClient struct {
	mu           sync.Mutex
	submitted    []fabric.ComputeJobSpec
	submitErr    error
	receipt      fabric.JobReceipt
	statuses     []fabric.JobStatus
	statusIdx    int
	statusErr    error
	statusHook   func(call int)
	canceledIDs  []string
	cancelReason []string
	cancelCtxErr []error
	cancelErr    error
}

func (f *fakeJobClient) SubmitJob(_ context.Context, spec fabric.ComputeJobSpec) (fabric.JobReceipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.submitted = append(f.submitted, spec)
	if f.submitErr != nil {
		return fabric.JobReceipt{}, f.submitErr
	}
	return f.receipt, nil
}

func (f *fakeJobClient) GetJobStatus(_ context.Context, _ string) (fabric.JobStatus, error) {
	f.mu.Lock()
	call := f.statusIdx
	hook := f.statusHook
	err := f.statusErr
	var st fabric.JobStatus
	if len(f.statuses) > 0 {
		idx := min(f.statusIdx, len(f.statuses)-1)
		st = f.statuses[idx]
		f.statusIdx++
	}
	f.mu.Unlock()

	if hook != nil {
		hook(call)
	}
	if err != nil {
		return fabric.JobStatus{}, err
	}
	return st, nil
}

func (f *fakeJobClient) CancelJob(ctx context.Context, jobID string, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.canceledIDs = append(f.canceledIDs, jobID)
	f.cancelReason = append(f.cancelReason, reason)
	f.cancelCtxErr = append(f.cancelCtxErr, ctx.Err())
	return f.cancelErr
}

func TestNewFabricExecutorValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewFabricExecutor(nil, time.Millisecond); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, err := NewFabricExecutor(&fakeJobClient{}, -time.Millisecond); err == nil {
		t.Fatal("expected error for negative poll interval")
	}
	exec, err := NewFabricExecutor(&fakeJobClient{}, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exec.PollInterval() != DefaultFabricPollInterval {
		t.Fatalf("PollInterval() = %v, want %v", exec.PollInterval(), DefaultFabricPollInterval)
	}
}

func TestFabricExecutorHappyPath(t *testing.T) {
	t.Parallel()

	client := &fakeJobClient{
		receipt: fabric.JobReceipt{JobID: "job-100", State: fabric.JobStateQueued},
		statuses: []fabric.JobStatus{
			{JobID: "job-100", State: fabric.JobStateQueued},
			{JobID: "job-100", State: fabric.JobStateRunning, StdoutTail: "running...\n"},
			{
				JobID:      "job-100",
				State:      fabric.JobStateSucceeded,
				ExitCode:   0,
				StdoutTail: "ok package/a\n",
				StderrTail: "warn: none\n",
			},
		},
	}

	exec, err := NewFabricExecutor(client, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}

	status, err := exec.Execute(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-happy",
		TenantID:     "tenant-1",
		PackOrImage:  "go-base",
		Command:      []string{"go", "test", "./..."},
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if status.State != fabric.JobStateSucceeded || status.ExitCode != 0 {
		t.Fatalf("unexpected terminal status: %+v", status)
	}
	if status.StdoutTail != "ok package/a\n" || status.StderrTail != "warn: none\n" {
		t.Fatalf("missing output tails: %+v", status)
	}
	if len(client.canceledIDs) != 0 {
		t.Fatalf("unexpected CancelJob calls: %v", client.canceledIDs)
	}
}

func TestFabricExecutorFailedExitCodeReturnsTerminalStatusAndTails(t *testing.T) {
	t.Parallel()

	client := &fakeJobClient{
		receipt: fabric.JobReceipt{JobID: "job-fail", State: fabric.JobStateQueued},
		statuses: []fabric.JobStatus{
			{JobID: "job-fail", State: fabric.JobStateRunning},
			{
				JobID:      "job-fail",
				State:      fabric.JobStateFailed,
				ExitCode:   2,
				StdoutTail: "FAIL TestBroken\n",
				StderrTail: "assertion failed at line 42\n",
				Error:      "command exited with code 2",
			},
		},
	}

	exec, err := NewFabricExecutor(client, 2*time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}

	status, err := exec.Execute(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-fail",
		PackOrImage:  "go-base",
		Command:      []string{"go", "test", "./..."},
	})
	if err != nil {
		t.Fatalf("Execute returned unexpected transport error: %v", err)
	}
	if status.State != fabric.JobStateFailed || status.ExitCode != 2 {
		t.Fatalf("unexpected failed status: %+v", status)
	}
	if status.StdoutTail != "FAIL TestBroken\n" || status.StderrTail != "assertion failed at line 42\n" {
		t.Fatalf("expected stdout/stderr tails to be preserved, got %+v", status)
	}
}

func TestFabricExecutorContextCancellationCallsCancelJob(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	client := &fakeJobClient{
		receipt: fabric.JobReceipt{JobID: "job-cancel-me", State: fabric.JobStateQueued},
		statuses: []fabric.JobStatus{
			{JobID: "job-cancel-me", State: fabric.JobStateRunning, StdoutTail: "working..."},
		},
		statusHook: func(call int) {
			if call == 0 {
				cancel()
			}
		},
	}

	exec, err := NewFabricExecutor(client, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}

	_, err = exec.Execute(ctx, fabric.ComputeJobSpec{
		WorkstreamID: "ws-cancel",
		PackOrImage:  "go-base",
		Command:      []string{"sleep", "60"},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.canceledIDs) != 1 || client.canceledIDs[0] != "job-cancel-me" {
		t.Fatalf("expected CancelJob(job-cancel-me), got %v", client.canceledIDs)
	}
	if client.cancelCtxErr[0] != nil {
		t.Fatalf("CancelJob received already-canceled ctx (%v); want detached cleanup ctx", client.cancelCtxErr[0])
	}
}

func TestFabricExecutorInvalidSpecRejectedBeforeSubmit(t *testing.T) {
	t.Parallel()

	client := &fakeJobClient{
		receipt: fabric.JobReceipt{JobID: "job-never", State: fabric.JobStateQueued},
	}
	exec, err := NewFabricExecutor(client, time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}

	_, err = exec.Execute(context.Background(), fabric.ComputeJobSpec{
		WorkstreamID: "ws-invalid",
		PackOrImage:  "go-base",
		// Missing Command
	})
	if err == nil {
		t.Fatal("expected invalid spec error")
	}
	if len(client.submitted) != 0 {
		t.Fatalf("expected SubmitJob not to be called, got %d calls", len(client.submitted))
	}
}

func TestFabricExecutorExecuteForWorkstreamCorrelatesLabels(t *testing.T) {
	t.Parallel()

	client := &fakeJobClient{
		receipt: fabric.JobReceipt{JobID: "job-ws", State: fabric.JobStateQueued},
		statuses: []fabric.JobStatus{
			{JobID: "job-ws", State: fabric.JobStateSucceeded, ExitCode: 0},
		},
	}
	exec, err := NewFabricExecutor(client, time.Millisecond)
	if err != nil {
		t.Fatalf("NewFabricExecutor: %v", err)
	}

	ws := WorkstreamContext{
		WorkstreamID: "ws-777",
		RunID:        "run-1",
		Deliverable:  "ci-rehearsal",
		DeployEnv:    "staging",
		Attempt:      2,
	}
	callerLabels := map[string]string{"custom": "val"}

	if _, err := exec.ExecuteForWorkstream(context.Background(), ws, fabric.ComputeJobSpec{
		PackOrImage: "go-base",
		Command:     []string{"go", "test"},
		Labels:      callerLabels,
	}); err != nil {
		t.Fatalf("ExecuteForWorkstream: %v", err)
	}

	if _, mutated := callerLabels["workstream_id"]; mutated {
		t.Fatal("caller Labels map was mutated")
	}
	got := client.submitted[0]
	if got.WorkstreamID != "ws-777" || got.Labels["run_id"] != "run-1" || got.Labels["attempt"] != "2" || got.Labels["custom"] != "val" {
		t.Fatalf("unexpected correlated spec: %+v", got)
	}
}
