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

	// ResearchWorkflowName is the canonical Hatchet v1 workflow name triggered
	// for research-spike workclasses (deliverable_adapter: "research"), backed
	// by the engineering adapter with ship: report_only.
	ResearchWorkflowName = "research"

	// EventResearchRequested is the Hatchet event trigger for research-spike
	// workstream dispatches.
	EventResearchRequested = "research.spike.dispatched"
)

// ResearchWorkflowNameForBackend returns the backend-scoped Hatchet v1
// workflow name (e.g. "research-gvisor", "research-smolvm") matching
// EngineeringWorkflowNameForBackend.
func ResearchWorkflowNameForBackend(backend string) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "gvisor", "smolvm":
		return ResearchWorkflowName + "-" + b
	default:
		return ResearchWorkflowName
	}
}

// EngineeringWorkflowNameForBackend returns the backend-scoped Hatchet v1
// workflow name (e.g. "engineering-gvisor", "engineering-smolvm") so Hatchet's
// workflow-registration-time WorkerLabels route gVisor and nested smolvm runs
// deterministically without cross-backend refusals.
func EngineeringWorkflowNameForBackend(backend string) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "gvisor", "smolvm":
		return EngineeringWorkflowName + "-" + b
	default:
		return EngineeringWorkflowName
	}
}

// EngineeringWorkflowDefinition builds the Hatchet v1 workflow declaration for
// the "engineering" deliverable lifecycle (prepare_workspace -> execute_session
// -> verify_gate -> ship_deliverable), isolated by deploy_env.
func EngineeringWorkflowDefinition(deployEnv string) (*v1.CreateWorkflowVersionRequest, error) {
	return EngineeringWorkflowDefinitionForBackend(deployEnv, "")
}

// EngineeringWorkflowDefinitionForBackend builds the Hatchet v1 workflow
// declaration scoped to deployEnv and an optional execution backend ("gvisor"
// or "smolvm").
func EngineeringWorkflowDefinitionForBackend(deployEnv, backend string) (*v1.CreateWorkflowVersionRequest, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, errors.New("hatchet: deploy_env is required for engineering workflow definition")
	}
	b := strings.ToLower(strings.TrimSpace(backend))
	req := StepRequirements{DeployEnv: env}
	switch b {
	case "gvisor", BackendK8sSandbox:
		req.Backend = BackendK8sSandbox
	case "smolvm":
		req.Backend = "smolvm"
		req.Nested = true
	}
	labels := req.DesiredWorkerLabels()
	wfName := EngineeringWorkflowNameForBackend(b)

	return &v1.CreateWorkflowVersionRequest{
		Name:          wfName,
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
	return RegisterEngineeringWorkflowForBackend(ctx, svc, deployEnv, "")
}

// RegisterEngineeringWorkflowForBackend publishes a backend-scoped engineering
// Hatchet v1 workflow definition via v1.AdminService.PutWorkflow.
func RegisterEngineeringWorkflowForBackend(ctx context.Context, svc *Services, deployEnv, backend string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("hatchet: services is required")
	}
	def, err := EngineeringWorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, def)
}

// ResearchWorkflowDefinition builds the Hatchet v1 workflow declaration for
// the "research" deliverable lifecycle (backed by the engineering adapter steps
// with ship: report_only), isolated by deploy_env.
func ResearchWorkflowDefinition(deployEnv string) (*v1.CreateWorkflowVersionRequest, error) {
	return ResearchWorkflowDefinitionForBackend(deployEnv, "")
}

// ResearchWorkflowDefinitionForBackend builds a backend-scoped "research"
// Hatchet v1 workflow declaration backed by the engineering adapter steps.
func ResearchWorkflowDefinitionForBackend(deployEnv, backend string) (*v1.CreateWorkflowVersionRequest, error) {
	def, err := EngineeringWorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return nil, err
	}
	def.Name = ResearchWorkflowNameForBackend(backend)
	def.Description = "Research spike deliverable lifecycle: sandboxed workspace preparation, ACP investigation session, report_only verification gate, and brief delivery."
	def.EventTriggers = []string{EventResearchRequested}
	return def, nil
}

// RegisterResearchWorkflow publishes the "research" Hatchet v1 workflow
// definition via v1.AdminService.PutWorkflow.
func RegisterResearchWorkflow(ctx context.Context, svc *Services, deployEnv string) (*v1.CreateWorkflowVersionResponse, error) {
	return RegisterResearchWorkflowForBackend(ctx, svc, deployEnv, "")
}

// RegisterResearchWorkflowForBackend publishes a backend-scoped "research"
// Hatchet v1 workflow definition via v1.AdminService.PutWorkflow.
func RegisterResearchWorkflowForBackend(ctx context.Context, svc *Services, deployEnv, backend string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("hatchet: services is required")
	}
	def, err := ResearchWorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, def)
}
