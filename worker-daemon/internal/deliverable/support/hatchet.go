package support

import (
	"context"
	"errors"
	"fmt"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

var errNilRegistry = errors.New("support: a deliverable registry is required")

// Steps returns all four Hatchet lifecycle steps ("support:*") backed by the
// registered "support" Deliverable Adapter.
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
				return runSupportStep(ctx, reg, stepName, in)
			},
		})
	}
	return steps, nil
}

func runSupportStep(ctx context.Context, reg *deliverable.Registry, step string, in hatchet.StepInput) (any, error) {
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
		return nil, fmt.Errorf("support: unknown deliverable step %q", step)
	}
}

// WorkflowDefinition returns the Hatchet workflow declaration for the support
// deliverable, deduplicated concurrently per input.ticket_id with a durable
// verify_gate task supporting Hatchet HITL human-wait pauses.
func WorkflowDefinition() hatchet.WorkflowSpec {
	return hatchet.WorkflowSpec{
		Name:          WorkflowSupport,
		Description:   "Support ticket triage, PII-redacted intake, citation-grounded response drafting, escalation classification, mandatory HITL approval gate, and exact-SHA-verified external dispatch.",
		EventTriggers: []string{EventTicketReceived, EventTicketUpdated, EventReplyApproved},
		Concurrency: []hatchet.ConcurrencySpec{
			{
				Expression:    "input.ticket_id",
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
				Timeout:    "10m",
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

// RegisterWorkflows registers the support workflow definition on reg.
func RegisterWorkflows(ctx context.Context, reg hatchet.WorkflowRegistrar) error {
	if reg == nil {
		return errors.New("support: hatchet workflow registrar is required")
	}
	if _, err := reg.PutWorkflow(ctx, WorkflowDefinition()); err != nil {
		return fmt.Errorf("support: register %s workflow: %w", WorkflowSupport, err)
	}
	return nil
}
