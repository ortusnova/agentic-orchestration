package interactive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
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

// WorkflowNameForBackend returns the backend-scoped Hatchet workflow name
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

// WorkflowDefinition builds the Hatchet durable workflow declaration for
// interactive:sandbox-lease.
func WorkflowDefinition(deployEnv string) (hatchet.WorkflowSpec, error) {
	return WorkflowDefinitionForBackend(deployEnv, "")
}

// WorkflowDefinitionForBackend builds the Hatchet durable workflow declaration
// for interactive:sandbox-lease scoped to deployEnv and an optional backend
// ("gvisor" or "smolvm").
func WorkflowDefinitionForBackend(deployEnv, backend string) (hatchet.WorkflowSpec, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return hatchet.WorkflowSpec{}, errors.New("interactive: deploy_env is required")
	}
	b := strings.ToLower(strings.TrimSpace(backend))
	req := hatchet.StepRequirements{DeployEnv: env}
	switch b {
	case "gvisor", hatchet.BackendK8sSandbox:
		req.Backend = hatchet.BackendK8sSandbox
	case "smolvm":
		req.Backend = hatchet.BackendSmolvm
		req.Nested = true
	}
	concKey := fmt.Sprintf("'%s:' + input.session_id", env)
	return hatchet.WorkflowSpec{
		Name:          WorkflowNameForBackend(b),
		Description:   "Durable interactive sandbox session lease across gVisor warm pools (nested: false) and nested smolvm hosts (nested: true), with idle checkpoint/hibernation and transparent auto-resume.",
		EventTriggers: []string{"interactive.session.lease"},
		Concurrency: []hatchet.ConcurrencySpec{
			{
				Expression:    concKey,
				MaxRuns:       1,
				LimitStrategy: hatchet.ConcurrencyCancelInProgress,
			},
		},
		Tasks: []hatchet.TaskSpec{
			{
				ReadableID:      StepSandboxLease,
				Action:          ActionSandboxLease,
				Timeout:         "4h",
				ScheduleTimeout: "5m",
				IsDurable:       true,
				Retries:         0,
				WorkerLabels:    req.DesiredLabels(),
			},
		},
	}, nil
}

// RegisterWorkflow publishes the interactive:sandbox-lease workflow definition
// to Hatchet via reg.PutWorkflow.
func RegisterWorkflow(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv string) (hatchet.WorkflowVersion, error) {
	return RegisterWorkflowForBackend(ctx, reg, deployEnv, "")
}

// RegisterWorkflowForBackend publishes a backend-scoped interactive:sandbox-lease
// workflow definition to Hatchet via reg.PutWorkflow.
func RegisterWorkflowForBackend(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv, backend string) (hatchet.WorkflowVersion, error) {
	if reg == nil {
		return hatchet.WorkflowVersion{}, errors.New("interactive: hatchet workflow registrar is required")
	}
	spec, err := WorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return hatchet.WorkflowVersion{}, err
	}
	return reg.PutWorkflow(ctx, spec)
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
