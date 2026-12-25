package cirehearsal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// ActionName returns the Hatchet action ID for a ci-rehearsal step, e.g.
// "ci-rehearsal:run_rehearsal".
func ActionName(step string) string { return hatchet.Action(WorkflowName, step) }

// Steps returns the Hatchet step handlers for workflow "ci-rehearsal", ready
// to register directly in daemon/hatchet.go alongside engineering and steward
// workflows.
func Steps(runner *Runner) ([]hatchet.Step, error) {
	if runner == nil {
		return nil, errors.New("cirehearsal: runner is required")
	}
	return []hatchet.Step{
		{
			Name:        ActionName(StepRunRehearsal),
			Deliverable: WorkflowName,
			Step:        StepRunRehearsal,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				req, err := decodeStepInput(in, runner.cfg.DeployEnv)
				if err != nil {
					return nil, err
				}
				return runner.Execute(ctx, req)
			},
		},
	}, nil
}

// WorkflowDefinition constructs the Hatchet v1 workflow declaration for
// "ci-rehearsal" carrying exact scalar DesiredWorkerLabels on the rehearsal
// task (deploy_env, pressure_gate_open, nested=true, backend=smolvm,
// pack_<slug>=true, baseline_<slug>).
func WorkflowDefinition(deployEnv, pack, baseline, compatHash string) (*v1.CreateWorkflowVersionRequest, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, fmt.Errorf("%w: deploy_env is required for workflow definition", ErrInvalidInput)
	}
	req := StepRequirements(env, pack, baseline, compatHash)
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}

	maxRuns := int32(1)
	cancelNewest := v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	concKey := fmt.Sprintf("'%s:' + input.repository + ':' + input.head_sha", env)
	scheduleTimeout := DefaultScheduleTimeout
	backoffFactor := DefaultBackoffFactor
	backoffMaxSeconds := DefaultBackoffMaxSeconds

	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowName,
		Description:   "Isolated CoW smolvm warm-vm PR CI rehearsal dispatched via scalar capability, pack, and warm-baseline labels.",
		EventTriggers: []string{"ci.rehearsal.requested"},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    concKey,
				MaxRuns:       &maxRuns,
				LimitStrategy: &cancelNewest,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:        StepRunRehearsal,
				Action:            ActionName(StepRunRehearsal),
				Timeout:           "75m",
				ScheduleTimeout:   &scheduleTimeout,
				Retries:           DefaultRetries,
				BackoffFactor:     &backoffFactor,
				BackoffMaxSeconds: &backoffMaxSeconds,
				WorkerLabels:      req.DesiredWorkerLabels(),
			},
		},
	}, nil
}

// RegisterWorkflow publishes the ci-rehearsal Hatchet v1 workflow definition
// via v1.AdminService.PutWorkflow.
func RegisterWorkflow(ctx context.Context, svc *hatchet.Services, deployEnv, pack, baseline, compatHash string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("cirehearsal: hatchet services is required")
	}
	def, err := WorkflowDefinition(deployEnv, pack, baseline, compatHash)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, def)
}

func decodeStepInput(in hatchet.StepInput, defaultDeployEnv string) (RehearsalInput, error) {
	var req RehearsalInput
	source := in.Payload
	if nested, ok := in.Payload["input"].(map[string]any); ok && len(nested) > 0 {
		source = nested
	}
	if len(source) > 0 {
		raw, err := json.Marshal(source)
		if err != nil {
			return RehearsalInput{}, fmt.Errorf("cirehearsal: marshal step payload: %w", err)
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return RehearsalInput{}, fmt.Errorf("cirehearsal: decode step payload: %w", err)
		}
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.DeployEnv == "" {
		req.DeployEnv = defaultDeployEnv
	}
	if req.WorkstreamID == "" {
		req.WorkstreamID = in.Requirements.WorkstreamID
	}
	if req.WorkstreamID == "" {
		req.WorkstreamID = in.WorkflowRunID
	}
	if req.TenantID == "" {
		req.TenantID = in.Requirements.TenantID
	} else if in.Requirements.TenantID != "" && req.TenantID != in.Requirements.TenantID {
		return RehearsalInput{}, fmt.Errorf("cirehearsal: conflicting tenant_id (%q vs %q)", req.TenantID, in.Requirements.TenantID)
	}
	if req.TaskRunExternalID == "" {
		req.TaskRunExternalID = in.TaskRunExternalID
	}
	if req.Pack == "" && len(in.Requirements.RequiredPacks) > 0 {
		req.Pack = in.Requirements.RequiredPacks[0]
	}
	if req.Baseline == "" && len(in.Requirements.RequiredBaselines) > 0 {
		bName, bHash, hasEq := strings.Cut(strings.TrimSpace(in.Requirements.RequiredBaselines[0]), "=")
		req.Baseline = strings.TrimSpace(bName)
		if hasEq && req.BaselineCompatHash == "" {
			req.BaselineCompatHash = strings.TrimSpace(bHash)
		}
	}
	return req, nil
}
