package hatchet

import (
	"context"
	"errors"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

const (
	// EngineeringWorkflowName is the canonical Hatchet v1 workflow name
	// triggered by ao-control's story dispatcher and workstream intake.
	EngineeringWorkflowName = EngKind

	// EventEngineeringRequested is the Hatchet event trigger for engineering
	// story dispatches.
	EventEngineeringRequested = "engineering.story.dispatched"
)

// EngineeringWorkflowDefinition builds the Hatchet v1 workflow declaration for
// the "engineering" deliverable lifecycle (prepare_workspace -> execute_session
// -> verify_gate -> ship_deliverable), isolated by deploy_env.
func EngineeringWorkflowDefinition(deployEnv string) (*v1.CreateWorkflowVersionRequest, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, errors.New("hatchet: deploy_env is required for engineering workflow definition")
	}
	req := StepRequirements{DeployEnv: env}
	labels := req.DesiredWorkerLabels()

	return &v1.CreateWorkflowVersionRequest{
		Name:          EngineeringWorkflowName,
		Description:   "Engineering story deliverable lifecycle: sandboxed workspace preparation, ACP coding session, adversarial verification gate, and PR shipping.",
		EventTriggers: []string{EventEngineeringRequested},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   deliverable.StepPrepareWorkspace,
				Action:       Action(EngKind, deliverable.StepPrepareWorkspace),
				Timeout:      "10m",
				WorkerLabels: labels,
			},
			{
				ReadableId:   deliverable.StepExecuteSession,
				Action:       Action(EngKind, deliverable.StepExecuteSession),
				Parents:      []string{deliverable.StepPrepareWorkspace},
				Timeout:      "2h",
				WorkerLabels: labels,
			},
			{
				ReadableId:   deliverable.StepVerifyGate,
				Action:       Action(EngKind, deliverable.StepVerifyGate),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:      "45m",
				IsDurable:    true,
				WorkerLabels: labels,
			},
			{
				ReadableId:   deliverable.StepShipDeliverable,
				Action:       Action(EngKind, deliverable.StepShipDeliverable),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:      "15m",
				WorkerLabels: labels,
			},
		},
	}, nil
}

// RegisterEngineeringWorkflow publishes the engineering Hatchet v1 workflow
// definition via v1.AdminService.PutWorkflow.
func RegisterEngineeringWorkflow(ctx context.Context, svc *Services, deployEnv string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("hatchet: services is required")
	}
	def, err := EngineeringWorkflowDefinition(deployEnv)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, def)
}
