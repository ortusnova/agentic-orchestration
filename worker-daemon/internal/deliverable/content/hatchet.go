package content

import (
	"context"
	"errors"
	"fmt"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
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
	steps := make([]hatchet.Step, 0, len(deliverable.StepActions))
	for _, stepName := range deliverable.StepActions {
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
	ws, err := deliverable.WorkstreamFrom(in, Kind)
	if err != nil {
		return nil, err
	}
	adapter, err := reg.Get(Kind)
	if err != nil {
		return nil, err
	}
	p := deliverable.StepInputPayload(in)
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

// WorkflowDefinition returns the Hatchet workflow declaration for the
// "content" deliverable lifecycle, wiring all four content:* actions with a
// durable verify_gate step for the mandatory exact-SHA HITL approval pause.
func WorkflowDefinition() hatchet.WorkflowSpec {
	return hatchet.WorkflowSpec{
		Name:          WorkflowName,
		Description:   "Content deliverable workflow: research, draft, and editorial review paused behind a mandatory exact-SHA Hatchet HITL approval gate before emitting a checksummed artifact bundle and publishing.",
		EventTriggers: []string{EventContentRequested},
		Concurrency: []hatchet.ConcurrencySpec{
			{
				Expression:    "input.content_id",
				MaxRuns:       1,
				LimitStrategy: hatchet.ConcurrencyCancelNewest,
			},
		},
		Tasks: []hatchet.TaskSpec{
			{
				ReadableID: deliverable.StepPrepareWorkspace,
				Action:     hatchet.Action(Kind, deliverable.StepPrepareWorkspace),
				Timeout:    "2m",
			},
			{
				ReadableID: deliverable.StepExecuteSession,
				Action:     hatchet.Action(Kind, deliverable.StepExecuteSession),
				Parents:    []string{deliverable.StepPrepareWorkspace},
				Timeout:    "20m",
			},
			{
				ReadableID: deliverable.StepVerifyGate,
				Action:     hatchet.Action(Kind, deliverable.StepVerifyGate),
				Parents:    []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:    "5m",
				IsDurable:  true,
			},
			{
				ReadableID: deliverable.StepShipDeliverable,
				Action:     hatchet.Action(Kind, deliverable.StepShipDeliverable),
				Parents:    []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:    "5m",
			},
		},
	}
}

// RegisterWorkflow registers the content workflow definition on reg.
func RegisterWorkflow(ctx context.Context, reg hatchet.WorkflowRegistrar) error {
	if reg == nil {
		return errors.New("content: hatchet workflow registrar is required")
	}
	if _, err := reg.PutWorkflow(ctx, WorkflowDefinition()); err != nil {
		return fmt.Errorf("content: register %s workflow: %w", WorkflowName, err)
	}
	return nil
}
