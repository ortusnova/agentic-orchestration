package engineering

import (
	"context"
	"errors"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

const (
	// WorkflowName is the canonical Hatchet workflow name triggered by
	// ao-control's story dispatcher and workstream intake.
	WorkflowName = Kind

	// EventRequested is the Hatchet event trigger for engineering story dispatches.
	EventRequested = "engineering.story.dispatched"

	// ResearchWorkflowName is the canonical Hatchet workflow name triggered for
	// research-spike workclasses (deliverable_adapter: "research"), backed by
	// the engineering adapter with ship: report_only.
	ResearchWorkflowName = "research"

	// EventResearchRequested is the Hatchet event trigger for research-spike
	// workstream dispatches.
	EventResearchRequested = "research.spike.dispatched"
)

var errNilDeliverableRegistry = errors.New("engineering: a deliverable registry is required")

// WorkflowNameForBackend returns the backend-scoped Hatchet workflow name
// (e.g. "engineering-gvisor", "engineering-smolvm") so Hatchet's
// workflow-registration-time WorkerLabels route gVisor and nested smolvm runs
// deterministically without cross-backend refusals.
func WorkflowNameForBackend(backend string) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "gvisor", "smolvm":
		return WorkflowName + "-" + b
	default:
		return WorkflowName
	}
}

// ResearchWorkflowNameForBackend returns the backend-scoped Hatchet workflow
// name (e.g. "research-gvisor", "research-smolvm") matching
// WorkflowNameForBackend.
func ResearchWorkflowNameForBackend(backend string) string {
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "gvisor", "smolvm":
		return ResearchWorkflowName + "-" + b
	default:
		return ResearchWorkflowName
	}
}

// Steps returns the four lifecycle Hatchet steps of the registered engineering
// Deliverable Adapter. It fails when no engineering adapter is registered.
func Steps(reg *deliverable.Registry) ([]hatchet.Step, error) {
	if reg == nil {
		return nil, errNilDeliverableRegistry
	}
	if _, err := reg.Get(Kind); err != nil {
		return nil, err
	}
	steps := make([]hatchet.Step, 0, len(deliverable.StepActions))
	for _, name := range deliverable.StepActions {
		steps = append(steps, hatchet.Step{
			Name:        hatchet.Action(Kind, name),
			Deliverable: Kind,
			Step:        name,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				return runStepAction(ctx, reg, name, in)
			},
		})
	}
	return steps, nil
}

func runStepAction(ctx context.Context, reg *deliverable.Registry, step string, in hatchet.StepInput) (any, error) {
	ws, err := deliverable.WorkstreamFrom(in, Kind)
	if err != nil {
		return nil, err
	}
	adapter, err := reg.Get(Kind)
	if err != nil {
		return nil, err
	}
	p := deliverable.StepInputPayload(in)
	if tok, ok := in.Payload["attempt_token"].(string); ok && tok != "" {
		ctx = WithEgressToken(ctx, tok)
	}
	switch step {
	case deliverable.StepPrepareWorkspace:
		return adapter.PrepareWorkspace(ctx, ws)
	case deliverable.StepExecuteSession:
		return adapter.ExecuteSession(ctx, ws, p.Workspace)
	case deliverable.StepVerifyGate:
		return adapter.VerifyGate(ctx, ws, p.Workspace, p.Session)
	case deliverable.StepShipDeliverable:
		return adapter.ShipDeliverable(ctx, ws, p.Workspace, p.Session, p.Gate)
	}
	return nil, errors.New("engineering: unknown deliverable step " + step)
}

// WorkflowDefinition builds the Hatchet workflow declaration for the
// "engineering" deliverable lifecycle (prepare_workspace -> execute_session ->
// verify_gate -> ship_deliverable), isolated by deploy_env.
func WorkflowDefinition(deployEnv string) (hatchet.WorkflowSpec, error) {
	return WorkflowDefinitionForBackend(deployEnv, "")
}

// WorkflowDefinitionForBackend builds the Hatchet workflow declaration scoped
// to deployEnv and an optional execution backend ("gvisor" or "smolvm").
func WorkflowDefinitionForBackend(deployEnv, backend string) (hatchet.WorkflowSpec, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return hatchet.WorkflowSpec{}, errors.New("engineering: deploy_env is required for engineering workflow definition")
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
	labels := req.DesiredLabels()
	wfName := WorkflowNameForBackend(b)

	return hatchet.WorkflowSpec{
		Name:          wfName,
		Description:   "Engineering story deliverable lifecycle: sandboxed workspace preparation, ACP coding session, adversarial verification gate, and PR shipping.",
		EventTriggers: []string{EventRequested},
		Tasks: []hatchet.TaskSpec{
			{
				ReadableID:   deliverable.StepPrepareWorkspace,
				Action:       hatchet.Action(Kind, deliverable.StepPrepareWorkspace),
				Timeout:      "10m",
				WorkerLabels: labels,
			},
			{
				ReadableID:   deliverable.StepExecuteSession,
				Action:       hatchet.Action(Kind, deliverable.StepExecuteSession),
				Parents:      []string{deliverable.StepPrepareWorkspace},
				Timeout:      "2h",
				WorkerLabels: labels,
			},
			{
				ReadableID:   deliverable.StepVerifyGate,
				Action:       hatchet.Action(Kind, deliverable.StepVerifyGate),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession},
				Timeout:      "45m",
				IsDurable:    true,
				WorkerLabels: labels,
			},
			{
				ReadableID:   deliverable.StepShipDeliverable,
				Action:       hatchet.Action(Kind, deliverable.StepShipDeliverable),
				Parents:      []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate},
				Timeout:      "15m",
				WorkerLabels: labels,
			},
		},
	}, nil
}

// RegisterWorkflow publishes the engineering Hatchet workflow definition via
// reg.PutWorkflow.
func RegisterWorkflow(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv string) (hatchet.WorkflowVersion, error) {
	return RegisterWorkflowForBackend(ctx, reg, deployEnv, "")
}

// RegisterWorkflowForBackend publishes a backend-scoped engineering Hatchet
// workflow definition via reg.PutWorkflow.
func RegisterWorkflowForBackend(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv, backend string) (hatchet.WorkflowVersion, error) {
	if reg == nil {
		return hatchet.WorkflowVersion{}, errors.New("engineering: hatchet workflow registrar is required")
	}
	def, err := WorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return hatchet.WorkflowVersion{}, err
	}
	return reg.PutWorkflow(ctx, def)
}

// ResearchWorkflowDefinition builds the Hatchet workflow declaration for the
// "research" deliverable lifecycle (backed by the engineering adapter steps
// with ship: report_only), isolated by deploy_env.
func ResearchWorkflowDefinition(deployEnv string) (hatchet.WorkflowSpec, error) {
	return ResearchWorkflowDefinitionForBackend(deployEnv, "")
}

// ResearchWorkflowDefinitionForBackend builds a backend-scoped "research"
// Hatchet workflow declaration backed by the engineering adapter steps.
func ResearchWorkflowDefinitionForBackend(deployEnv, backend string) (hatchet.WorkflowSpec, error) {
	def, err := WorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return hatchet.WorkflowSpec{}, err
	}
	def.Name = ResearchWorkflowNameForBackend(backend)
	def.Description = "Research spike deliverable lifecycle: sandboxed workspace preparation, ACP investigation session, report_only verification gate, and brief delivery."
	def.EventTriggers = []string{EventResearchRequested}
	return def, nil
}

// RegisterResearchWorkflow publishes the "research" Hatchet workflow
// definition via reg.PutWorkflow.
func RegisterResearchWorkflow(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv string) (hatchet.WorkflowVersion, error) {
	return RegisterResearchWorkflowForBackend(ctx, reg, deployEnv, "")
}

// RegisterResearchWorkflowForBackend publishes a backend-scoped "research"
// Hatchet workflow definition via reg.PutWorkflow.
func RegisterResearchWorkflowForBackend(ctx context.Context, reg hatchet.WorkflowRegistrar, deployEnv, backend string) (hatchet.WorkflowVersion, error) {
	if reg == nil {
		return hatchet.WorkflowVersion{}, errors.New("engineering: hatchet workflow registrar is required")
	}
	def, err := ResearchWorkflowDefinitionForBackend(deployEnv, backend)
	if err != nil {
		return hatchet.WorkflowVersion{}, err
	}
	return reg.PutWorkflow(ctx, def)
}
