package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

var errNilRegistry = errors.New("ops: a deliverable registry is required")

// Steps returns all Hatchet worker steps backed by the registered "ops"
// Deliverable Adapter: universal "ops:*" steps plus workflow-scoped
// "ops-triage:*" and "ops-repair:*" steps.
func Steps(reg *deliverable.Registry) ([]hatchet.Step, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	if _, err := reg.Get(Kind); err != nil {
		return nil, err
	}
	out := make([]hatchet.Step, 0, len(hatchet.StepActions)*3)
	out = append(out, buildWorkflowSteps(reg, Kind, "")...)
	out = append(out, buildWorkflowSteps(reg, WorkflowTriage, WorkflowTriage)...)
	out = append(out, buildWorkflowSteps(reg, WorkflowRepair, WorkflowRepair)...)
	return out, nil
}

// TriageSteps returns the four Hatchet lifecycle steps for the ops-triage workflow.
func TriageSteps(reg *deliverable.Registry) ([]hatchet.Step, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	if _, err := reg.Get(Kind); err != nil {
		return nil, err
	}
	return buildWorkflowSteps(reg, WorkflowTriage, WorkflowTriage), nil
}

// RepairSteps returns the four Hatchet lifecycle steps for the ops-repair workflow.
func RepairSteps(reg *deliverable.Registry) ([]hatchet.Step, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	if _, err := reg.Get(Kind); err != nil {
		return nil, err
	}
	return buildWorkflowSteps(reg, WorkflowRepair, WorkflowRepair), nil
}

func buildWorkflowSteps(reg *deliverable.Registry, actionPrefix, forcedWorkflow string) []hatchet.Step {
	steps := make([]hatchet.Step, 0, len(hatchet.StepActions))
	for _, stepName := range hatchet.StepActions {
		steps = append(steps, hatchet.Step{
			Name:        hatchet.Action(actionPrefix, stepName),
			Deliverable: Kind,
			Step:        stepName,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				return runOpsStep(ctx, reg, stepName, forcedWorkflow, in)
			},
		})
	}
	return steps
}

func runOpsStep(ctx context.Context, reg *deliverable.Registry, step, forcedWorkflow string, in hatchet.StepInput) (any, error) {
	ws, err := hatchet.WorkstreamFrom(in, Kind)
	if err != nil {
		return nil, err
	}
	if forcedWorkflow != "" {
		ws.Input, err = ensureWorkflowField(ws.Input, forcedWorkflow)
		if err != nil {
			return nil, err
		}
	}
	adapter, err := reg.Get(Kind)
	if err != nil {
		return nil, err
	}
	p := hatchet.StepInputPayload(in)
	switch step {
	case deliverable.StepPrepareWorkspace:
		return adapter.PrepareWorkspace(ctx, ws)
	case deliverable.StepExecuteSession:
		return adapter.ExecuteSession(ctx, ws, p.Workspace)
	case deliverable.StepVerifyGate:
		return adapter.VerifyGate(ctx, ws, p.Workspace, p.Session)
	case deliverable.StepShipDeliverable:
		return adapter.ShipDeliverable(ctx, ws, p.Workspace, p.Session, p.Gate)
	default:
		return nil, fmt.Errorf("ops: unknown deliverable step %q", step)
	}
}

func ensureWorkflowField(raw json.RawMessage, workflow string) (json.RawMessage, error) {
	if len(raw) == 0 {
		return json.Marshal(map[string]string{"workflow": workflow})
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("ops: decode workflow input: %w", err)
	}
	if obj == nil {
		obj = map[string]any{}
	}
	if rawWF, exists := obj["workflow"]; exists && rawWF != nil {
		cur, ok := rawWF.(string)
		if !ok {
			return nil, fmt.Errorf("ops: workflow input field must be a string, got %T", rawWF)
		}
		if cur != "" && cur != workflow {
			return nil, fmt.Errorf("%w: step requires workflow %q, got %q", deliverable.ErrNotAuthorized, workflow, cur)
		}
	}
	obj["workflow"] = workflow
	return json.Marshal(obj)
}

func pressureGateWorkerLabels() map[string]*v1.DesiredWorkerLabels {
	openVal := "true"
	required := true
	comp := v1.WorkerLabelComparator_EQUAL
	return map[string]*v1.DesiredWorkerLabels{
		"pressure_gate_open": {
			StrValue:   &openVal,
			Required:   &required,
			Comparator: &comp,
		},
	}
}

// TriageWorkflowDefinition returns the Hatchet v1 workflow definition for
// ops-triage, triggered by internal alert.fired and ci.failed events and
// deduplicated concurrently per incident_fingerprint.
func TriageWorkflowDefinition() *v1.CreateWorkflowVersionRequest {
	maxRuns := int32(1)
	cancelNewest := v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	workerLabels := pressureGateWorkerLabels()
	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowTriage,
		Description:   "Read-only ops triage: correlates openobserve-ro and cluster-ro evidence into a deduplicated IncidentBrief and escalates or spawns bounded dev-verified ops-repair.",
		EventTriggers: []string{EventAlertFired, EventCIFailed},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    "input.incident_fingerprint",
				MaxRuns:       &maxRuns,
				LimitStrategy: &cancelNewest,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   deliverable.StepPrepareWorkspace,
				Action:       hatchet.Action(WorkflowTriage, deliverable.StepPrepareWorkspace),
				Timeout:      "2m",
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepExecuteSession,
				Action:       hatchet.Action(WorkflowTriage, deliverable.StepExecuteSession),
				Parents:      []string{deliverable.StepPrepareWorkspace},
				Timeout:      "10m",
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepVerifyGate,
				Action:       hatchet.Action(WorkflowTriage, deliverable.StepVerifyGate),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:      "5m",
				IsDurable:    true,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepShipDeliverable,
				Action:       hatchet.Action(WorkflowTriage, deliverable.StepShipDeliverable),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:      "5m",
				WorkerLabels: workerLabels,
			},
		},
	}
}

// RepairWorkflowDefinition returns the Hatchet v1 workflow definition for
// ops-repair, triggered by ops.repair.requested and running a bounded
// dev/ENV=vm-verified remediation PR flow without auto-merge.
func RepairWorkflowDefinition() *v1.CreateWorkflowVersionRequest {
	maxRuns := int32(1)
	cancelNewest := v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	workerLabels := pressureGateWorkerLabels()
	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowRepair,
		Description:   "Bounded ops repair: verifies non-protected fixes against dev/ENV=vm and drafts a remediation PR without auto-merge, pausing fail-closed on prod mutation or protected_paths.",
		EventTriggers: []string{EventRepairRequested},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    "input.incident_fingerprint",
				MaxRuns:       &maxRuns,
				LimitStrategy: &cancelNewest,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   deliverable.StepPrepareWorkspace,
				Action:       hatchet.Action(WorkflowRepair, deliverable.StepPrepareWorkspace),
				Timeout:      "5m",
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepExecuteSession,
				Action:       hatchet.Action(WorkflowRepair, deliverable.StepExecuteSession),
				Parents:      []string{deliverable.StepPrepareWorkspace},
				Timeout:      "20m",
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepVerifyGate,
				Action:       hatchet.Action(WorkflowRepair, deliverable.StepVerifyGate),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:      "15m",
				IsDurable:    true,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   deliverable.StepShipDeliverable,
				Action:       hatchet.Action(WorkflowRepair, deliverable.StepShipDeliverable),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:      "5m",
				WorkerLabels: workerLabels,
			},
		},
	}
}

// RegisterWorkflows registers both ops-triage and ops-repair workflow
// definitions on the Hatchet v1 AdminService.
func RegisterWorkflows(ctx context.Context, admin v1.AdminServiceClient) error {
	if admin == nil {
		return errors.New("ops: hatchet admin service client is required")
	}
	if _, err := admin.PutWorkflow(ctx, TriageWorkflowDefinition()); err != nil {
		return fmt.Errorf("ops: register %s workflow: %w", WorkflowTriage, err)
	}
	if _, err := admin.PutWorkflow(ctx, RepairWorkflowDefinition()); err != nil {
		return fmt.Errorf("ops: register %s workflow: %w", WorkflowRepair, err)
	}
	return nil
}
