package interactive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// Step builds the Hatchet step handler for interactive:sandbox-lease.
func Step(mgr *LeaseManager) (hatchet.Step, error) {
	if mgr == nil {
		return hatchet.Step{}, errors.New("interactive: lease manager is required")
	}
	return hatchet.Step{
		Name:        ActionSandboxLease,
		Deliverable: WorkflowNamespace,
		Step:        StepSandboxLease,
		Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
			req, err := decodeLeaseRequest(in)
			if err != nil {
				return nil, err
			}
			return mgr.RunLease(ctx, req)
		},
	}, nil
}

// WorkflowNameForBackend returns the backend-scoped Hatchet v1 workflow name
// (e.g. "interactive-gvisor", "interactive-smolvm") so Hatchet routes sessions
// deterministically via registration-time WorkerLabels.
func WorkflowNameForBackend(backend string) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "gvisor", "smolvm":
		return WorkflowNamespace + "-" + b
	default:
		return WorkflowNamespace
	}
}

// WorkflowDefinition builds the Hatchet v1 durable workflow declaration for
// interactive:sandbox-lease.
func WorkflowDefinition(deployEnv string) (*v1.CreateWorkflowVersionRequest, error) {
	return WorkflowDefinitionForBackend(deployEnv, "")
}

// WorkflowDefinitionForBackend builds the Hatchet v1 durable workflow
// declaration for interactive:sandbox-lease scoped to deployEnv and an optional
// backend ("gvisor" or "smolvm").
func WorkflowDefinitionForBackend(deployEnv, backend string) (*v1.CreateWorkflowVersionRequest, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, errors.New("interactive: deploy_env is required")
	}
	b := strings.ToLower(strings.TrimSpace(backend))
	req := hatchet.StepRequirements{DeployEnv: env}
	switch b {
	case "gvisor", hatchet.BackendK8sSandbox:
		req.Backend = hatchet.BackendK8sSandbox
	case "smolvm":
		req.Backend = "smolvm"
		req.Nested = true
	}
	labels := req.DesiredWorkerLabels()
	maxRuns := int32(1)
	strategy := v1.ConcurrencyLimitStrategy_CANCEL_IN_PROGRESS
	concKey := fmt.Sprintf("'%s:' + input.session_id", env)
	scheduleTimeout := "5m"
	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowNameForBackend(b),
		Description:   "Durable interactive sandbox session lease across gVisor warm pools (nested: false) and nested smolvm hosts (nested: true), with idle checkpoint/hibernation and transparent auto-resume.",
		EventTriggers: []string{"interactive.session.lease"},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    concKey,
				MaxRuns:       &maxRuns,
				LimitStrategy: &strategy,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:      StepSandboxLease,
				Action:          ActionSandboxLease,
				Timeout:         "4h",
				ScheduleTimeout: &scheduleTimeout,
				IsDurable:       true,
				Retries:         0,
				WorkerLabels:    labels,
			},
		},
	}, nil
}

// RegisterWorkflow publishes the interactive:sandbox-lease workflow definition
// to Hatchet via v1.AdminService.PutWorkflow.
func RegisterWorkflow(ctx context.Context, svc *hatchet.Services, deployEnv string) (*v1.CreateWorkflowVersionResponse, error) {
	return RegisterWorkflowForBackend(ctx, svc, deployEnv, "")
}

// RegisterWorkflowForBackend publishes a backend-scoped interactive:sandbox-lease
// workflow definition to Hatchet via v1.AdminService.PutWorkflow.
func RegisterWorkflowForBackend(ctx context.Context, svc *hatchet.Services, deployEnv, backend string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("interactive: hatchet services is required")
	}
	req, err := WorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, req)
}

func decodeLeaseRequest(in hatchet.StepInput) (LeaseRequest, error) {
	var req LeaseRequest
	rawPayload := in.Payload
	if nested, ok := rawPayload["input"]; ok && nested != nil {
		if b, err := json.Marshal(nested); err == nil {
			if err := json.Unmarshal(b, &req); err != nil {
				return LeaseRequest{}, fmt.Errorf("interactive: decode lease input: %w", err)
			}
		}
	} else {
		b, err := json.Marshal(rawPayload)
		if err != nil {
			return LeaseRequest{}, fmt.Errorf("interactive: encode lease payload: %w", err)
		}
		if err := json.Unmarshal(b, &req); err != nil {
			return LeaseRequest{}, fmt.Errorf("interactive: decode lease payload: %w", err)
		}
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.TenantID == "" {
		req.TenantID = in.Requirements.TenantID
	} else if in.Requirements.TenantID != "" && req.TenantID != in.Requirements.TenantID {
		return LeaseRequest{}, fmt.Errorf("interactive: conflicting tenant_id (%q vs %q)", req.TenantID, in.Requirements.TenantID)
	}
	if req.SessionMode == "" {
		req.SessionMode = SessionModeInteractive
	}
	return req, nil
}
