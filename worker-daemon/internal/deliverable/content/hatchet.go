package content

import (
	"context"
	"errors"
	"fmt"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

var errNilRegistry = errors.New("content: a deliverable registry is required")

// Steps returns the four Hatchet worker steps backed by the registered "content"
// Deliverable Adapter ("content:prepare_workspace", "content:execute_session",
// "content:verify_gate", and "content:ship_deliverable").
func Steps(reg *deliverable.Registry) ([]hatchet.Step, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	if _, err := reg.Get(Kind); err != nil {
		return nil, err
	}
	steps := make([]hatchet.Step, 0, len(hatchet.StepActions))
	for _, stepName := range hatchet.StepActions {
		steps = append(steps, hatchet.Step{
			Name:        hatchet.Action(Kind, stepName),
			Deliverable: Kind,
			Step:        stepName,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				return runContentStep(ctx, reg, stepName, in)
			},
		})
	}
	return steps, nil
}

func runContentStep(ctx context.Context, reg *deliverable.Registry, step string, in hatchet.StepInput) (any, error) {
	ws, err := hatchet.WorkstreamFrom(in, Kind)
	if err != nil {
		return nil, err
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
		return nil, fmt.Errorf("content: unknown deliverable step %q", step)
	}
}

// WorkflowDefinition returns the Hatchet v1 workflow definition for the
// "content" deliverable lifecycle, wiring all four content:* actions with a
// durable verify_gate step for the mandatory exact-SHA HITL approval pause.
func WorkflowDefinition() *v1.CreateWorkflowVersionRequest {
	maxRuns := int32(1)
	cancelNewest := v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowName,
		Description:   "Content deliverable workflow: research, draft, and editorial review paused behind a mandatory exact-SHA Hatchet HITL approval gate before emitting a checksummed artifact bundle and publishing.",
		EventTriggers: []string{EventContentRequested},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    "input.content_id",
				MaxRuns:       &maxRuns,
				LimitStrategy: &cancelNewest,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId: deliverable.StepPrepareWorkspace,
				Action:     hatchet.Action(Kind, deliverable.StepPrepareWorkspace),
				Timeout:    "2m",
			},
			{
				ReadableId: deliverable.StepExecuteSession,
				Action:     hatchet.Action(Kind, deliverable.StepExecuteSession),
				Parents:    []string{deliverable.StepPrepareWorkspace},
				Timeout:    "20m",
			},
			{
				ReadableId: deliverable.StepVerifyGate,
				Action:     hatchet.Action(Kind, deliverable.StepVerifyGate),
				Parents:    []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:    "5m",
				IsDurable:  true,
			},
			{
				ReadableId: deliverable.StepShipDeliverable,
				Action:     hatchet.Action(Kind, deliverable.StepShipDeliverable),
				Parents:    []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:    "5m",
			},
		},
	}
}

// RegisterWorkflow registers the content workflow definition on the Hatchet v1
// AdminService.
func RegisterWorkflow(ctx context.Context, admin v1.AdminServiceClient) error {
	if admin == nil {
		return errors.New("content: hatchet admin service client is required")
	}
	if _, err := admin.PutWorkflow(ctx, WorkflowDefinition()); err != nil {
		return fmt.Errorf("content: register %s workflow: %w", WorkflowName, err)
	}
	return nil
}
