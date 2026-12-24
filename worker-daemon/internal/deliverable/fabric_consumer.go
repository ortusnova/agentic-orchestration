package deliverable

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

const (
	// DefaultFabricPollInterval is used when FabricExecutor's PollInterval is 0.
	DefaultFabricPollInterval = 250 * time.Millisecond
	// DefaultFabricCancelTimeout bounds the CancelJob cleanup RPC issued when
	// the caller's execution context is canceled.
	DefaultFabricCancelTimeout = 5 * time.Second
)

// FabricExecutor submits isolated compute jobs through a least-privilege
// fabric.JobClient, polls until a terminal JobState is observed, and cancels
// the active compute job if the caller context is canceled.
type FabricExecutor struct {
	client        fabric.JobClient
	pollInterval  time.Duration
	cancelTimeout time.Duration
}

// NewFabricExecutor validates client and pollInterval fail-closed and returns
// a FabricExecutor. A zero pollInterval selects DefaultFabricPollInterval.
func NewFabricExecutor(client fabric.JobClient, pollInterval time.Duration) (*FabricExecutor, error) {
	if client == nil {
		return nil, errors.New("deliverable: fabric job client is required")
	}
	if pollInterval < 0 {
		return nil, errors.New("deliverable: poll interval must be non-negative")
	}
	if pollInterval == 0 {
		pollInterval = DefaultFabricPollInterval
	}
	return &FabricExecutor{
		client:        client,
		pollInterval:  pollInterval,
		cancelTimeout: DefaultFabricCancelTimeout,
	}, nil
}

// PollInterval returns the configured status polling cadence.
func (e *FabricExecutor) PollInterval() time.Duration {
	if e == nil {
		return 0
	}
	return e.pollInterval
}

// Execute validates spec fail-closed, submits it via fabric.JobClient, polls
// until a terminal fabric.JobStatus is reached, and returns that terminal
// status (including StdoutTail and StderrTail).
//
// Cleanly observed terminal states (succeeded, failed, canceled) return
// (status, nil) so Deliverable Adapters can inspect ExitCode, StdoutTail,
// StderrTail, and Error directly. Transport/validation failures or caller
// context cancellation return a non-nil error; on caller cancellation,
// CancelJob is invoked using a bounded detached cleanup context.
func (e *FabricExecutor) Execute(ctx context.Context, spec fabric.ComputeJobSpec) (fabric.JobStatus, error) {
	if e == nil || e.client == nil {
		return fabric.JobStatus{}, errors.New("deliverable: nil fabric executor")
	}
	if err := spec.Validate(); err != nil {
		return fabric.JobStatus{}, err
	}
	if err := ctx.Err(); err != nil {
		return fabric.JobStatus{}, err
	}

	receipt, err := e.client.SubmitJob(ctx, spec)
	if err != nil {
		return fabric.JobStatus{}, fmt.Errorf("deliverable: submit fabric job: %w", err)
	}
	if strings.TrimSpace(receipt.JobID) == "" {
		return fabric.JobStatus{}, errors.New("deliverable: fabric submit returned empty job_id")
	}

	lastStatus := fabric.JobStatus{
		JobID:    receipt.JobID,
		State:    receipt.State,
		WorkerID: receipt.WorkerID,
		Backend:  receipt.Backend,
	}

	ticker := time.NewTicker(e.pollInterval)
	defer ticker.Stop()

	for {
		if err := ctx.Err(); err != nil {
			return lastStatus, e.cancelOnContextDone(ctx, receipt.JobID)
		}

		status, err := e.client.GetJobStatus(ctx, receipt.JobID)
		if err != nil {
			if ctx.Err() != nil {
				return lastStatus, e.cancelOnContextDone(ctx, receipt.JobID)
			}
			return lastStatus, fmt.Errorf("deliverable: get fabric job %s status: %w", receipt.JobID, err)
		}
		lastStatus = status
		if status.State.IsTerminal() {
			return status, nil
		}

		select {
		case <-ctx.Done():
			return lastStatus, e.cancelOnContextDone(ctx, receipt.JobID)
		case <-ticker.C:
		}
	}
}

// ExecuteForWorkstream validates ws, enriches spec with immutable Workstream
// correlation fields (without mutating caller maps), and executes the job via
// Execute.
func (e *FabricExecutor) ExecuteForWorkstream(ctx context.Context, ws WorkstreamContext, spec fabric.ComputeJobSpec) (fabric.JobStatus, error) {
	if err := ws.Validate(); err != nil {
		return fabric.JobStatus{}, err
	}
	if spec.WorkstreamID == "" {
		spec.WorkstreamID = ws.WorkstreamID
	} else if spec.WorkstreamID != ws.WorkstreamID {
		return fabric.JobStatus{}, fmt.Errorf("deliverable: spec workstream_id %q does not match context %q", spec.WorkstreamID, ws.WorkstreamID)
	}

	labels := make(map[string]string, len(spec.Labels)+4)
	maps.Copy(labels, spec.Labels)
	labels["workstream_id"] = ws.WorkstreamID
	labels["run_id"] = ws.RunID
	labels["deliverable"] = ws.Deliverable
	labels["deploy_env"] = ws.DeployEnv
	if ws.Attempt > 0 {
		labels["attempt"] = strconv.Itoa(ws.Attempt)
	}
	spec.Labels = labels

	return e.Execute(ctx, spec)
}

func (e *FabricExecutor) cancelOnContextDone(ctx context.Context, jobID string) error {
	cause := ctx.Err()
	reason := "caller context canceled"
	if errors.Is(cause, context.DeadlineExceeded) {
		reason = "caller context deadline exceeded"
	}

	cancelTimeout := e.cancelTimeout
	if cancelTimeout <= 0 {
		cancelTimeout = DefaultFabricCancelTimeout
	}
	cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
	defer cancel()

	if err := e.client.CancelJob(cancelCtx, jobID, reason); err != nil {
		return errors.Join(cause, fmt.Errorf("deliverable: cancel fabric job %s: %w", jobID, err))
	}
	return cause
}
