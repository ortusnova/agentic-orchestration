package steward

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// Workflow and event names registered with Hatchet v1.
const (
	WorkflowPlannerSteward = "planner-steward"
	WorkflowSpecSteward    = "spec-steward"

	EventGoalUpdated        = "goal.updated"
	EventMilestoneCompleted = "milestone.completed"
	EventPRMerged           = "pr.merged"
	EventReleasePromoted    = "release.promoted"

	StepPlannerLoadContext = "load_context"
	StepPlannerPlanSlices  = "plan_slices"
	StepPlannerDispatch    = "dispatch"
	StepPlannerRun         = "run"

	StepSpecInspectStore   = "inspect_store"
	StepSpecComputeHygiene = "compute_hygiene"
	StepSpecOpenHygienePR  = "open_hygiene_pr"
	StepSpecRun            = "run"

	DefaultPlannerCron = "*/15 * * * *"
	DefaultSpecCron    = "0 */6 * * *"
)

// Hatchet action names registered on worker-daemon.
var (
	ActionPlannerLoadContext = hatchet.Action(WorkflowPlannerSteward, StepPlannerLoadContext)
	ActionPlannerPlanSlices  = hatchet.Action(WorkflowPlannerSteward, StepPlannerPlanSlices)
	ActionPlannerDispatch    = hatchet.Action(WorkflowPlannerSteward, StepPlannerDispatch)
	ActionPlannerRun         = hatchet.Action(WorkflowPlannerSteward, StepPlannerRun)

	ActionSpecInspectStore   = hatchet.Action(WorkflowSpecSteward, StepSpecInspectStore)
	ActionSpecComputeHygiene = hatchet.Action(WorkflowSpecSteward, StepSpecComputeHygiene)
	ActionSpecOpenHygienePR  = hatchet.Action(WorkflowSpecSteward, StepSpecOpenHygienePR)
	ActionSpecRun            = hatchet.Action(WorkflowSpecSteward, StepSpecRun)
)

// WorkflowOptions customizes Hatchet workflow registration for planner-steward
// and spec-steward.
type WorkflowOptions struct {
	DeployEnv   string
	PlannerCron string
	SpecCron    string
	Version     string
}

// PlannerWorkflowDefinition builds the Hatchet v1 CreateWorkflowVersionRequest
// for planner-steward: triggered by goal updates, milestone completions, and
// periodic schedules, with single-flight concurrency per planning store.
func PlannerWorkflowDefinition(opts WorkflowOptions) *v1.CreateWorkflowVersionRequest {
	cron := opts.PlannerCron
	if cron == "" {
		cron = DefaultPlannerCron
	}
	version := opts.Version
	if version == "" {
		version = "1"
	}
	maxRuns := int32(1)
	strategy := v1.ConcurrencyLimitStrategy_GROUP_ROUND_ROBIN
	workerLabels := desiredDeployEnvLabels(opts.DeployEnv)

	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowPlannerSteward,
		Description:   "Rung-4 planner-steward: reads goals.yaml, factory-state, and openobserve-ro to decompose active goals into deduplicated bounded child workstreams and batch arch-boundary proposals.",
		Version:       version,
		EventTriggers: []string{EventGoalUpdated, EventMilestoneCompleted},
		CronTriggers:  []string{cron},
		CronInput:     hatchet.CronInput(opts.DeployEnv),
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    "'planner-steward'",
				MaxRuns:       &maxRuns,
				LimitStrategy: &strategy,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   StepPlannerLoadContext,
				Action:       ActionPlannerLoadContext,
				Timeout:      "60s",
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepPlannerPlanSlices,
				Action:       ActionPlannerPlanSlices,
				Timeout:      "60s",
				Retries:      1,
				Parents:      []string{StepPlannerLoadContext},
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepPlannerDispatch,
				Action:       ActionPlannerDispatch,
				Timeout:      "120s",
				Retries:      1,
				Parents:      []string{StepPlannerLoadContext, StepPlannerPlanSlices},
				WorkerLabels: workerLabels,
			},
		},
	}
}

// SpecWorkflowDefinition builds the Hatchet v1 CreateWorkflowVersionRequest for
// spec-steward: triggered by pr.merged, release.promoted, and periodic hygiene
// schedules, with single-flight concurrency to prevent racing hygiene PRs.
func SpecWorkflowDefinition(opts WorkflowOptions) *v1.CreateWorkflowVersionRequest {
	cron := opts.SpecCron
	if cron == "" {
		cron = DefaultSpecCron
	}
	version := opts.Version
	if version == "" {
		version = "1"
	}
	maxRuns := int32(1)
	strategy := v1.ConcurrencyLimitStrategy_GROUP_ROUND_ROBIN
	workerLabels := desiredDeployEnvLabels(opts.DeployEnv)

	return &v1.CreateWorkflowVersionRequest{
		Name:          WorkflowSpecSteward,
		Description:   "Rung-4 spec-steward: reacts to pr.merged, release.promoted, and hygiene schedules to tick verified tasks.md checkboxes, archive delivered changes, and triage stale/superseded specs without mutating decisions or keys.yaml.",
		Version:       version,
		EventTriggers: []string{EventPRMerged, EventReleasePromoted},
		CronTriggers:  []string{cron},
		CronInput:     hatchet.CronInput(opts.DeployEnv),
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    "'spec-steward'",
				MaxRuns:       &maxRuns,
				LimitStrategy: &strategy,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   StepSpecInspectStore,
				Action:       ActionSpecInspectStore,
				Timeout:      "60s",
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepSpecComputeHygiene,
				Action:       ActionSpecComputeHygiene,
				Timeout:      "60s",
				Retries:      1,
				Parents:      []string{StepSpecInspectStore},
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepSpecOpenHygienePR,
				Action:       ActionSpecOpenHygienePR,
				Timeout:      "120s",
				Retries:      1,
				Parents:      []string{StepSpecInspectStore, StepSpecComputeHygiene},
				WorkerLabels: workerLabels,
			},
		},
	}
}

func desiredDeployEnvLabels(deployEnv string) map[string]*v1.DesiredWorkerLabels {
	required := true
	comp := v1.WorkerLabelComparator_EQUAL
	openVal := "true"
	labels := map[string]*v1.DesiredWorkerLabels{
		"pressure_gate_open": {
			StrValue:   &openVal,
			Required:   &required,
			Comparator: &comp,
		},
	}
	if env := strings.TrimSpace(deployEnv); env != "" {
		labels["deploy_env"] = &v1.DesiredWorkerLabels{
			StrValue:   &env,
			Required:   &required,
			Comparator: &comp,
		}
	}
	return labels
}

// RegisterWorkflows registers both planner-steward and spec-steward workflow
// versions with the Hatchet engine via v1.AdminService.PutWorkflow.
func RegisterWorkflows(ctx context.Context, svc *hatchet.Services, opts WorkflowOptions) error {
	if svc == nil {
		return errors.New("steward: hatchet services is nil")
	}
	admin, err := svc.AdminService()
	if err != nil {
		return err
	}
	if _, err := admin.PutWorkflow(ctx, PlannerWorkflowDefinition(opts)); err != nil {
		return fmt.Errorf("steward: register %s workflow: %w", WorkflowPlannerSteward, err)
	}
	if _, err := admin.PutWorkflow(ctx, SpecWorkflowDefinition(opts)); err != nil {
		return fmt.Errorf("steward: register %s workflow: %w", WorkflowSpecSteward, err)
	}
	return nil
}

// PlannerSteps returns the Hatchet step handlers for planner-steward.
func PlannerSteps(p *PlannerSteward) ([]hatchet.Step, error) {
	if p == nil {
		return nil, errors.New("steward: planner-steward is nil")
	}
	return []hatchet.Step{
		{
			Name:        ActionPlannerLoadContext,
			Deliverable: WorkflowPlannerSteward,
			Step:        StepPlannerLoadContext,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var req PlannerInput
				if err := decodeStepInput(in, &req); err != nil {
					return nil, fmt.Errorf("steward: decode planner input: %w", err)
				}
				return p.LoadContext(ctx, req)
			},
		},
		{
			Name:        ActionPlannerPlanSlices,
			Deliverable: WorkflowPlannerSteward,
			Step:        StepPlannerPlanSlices,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var snap PlannerSnapshot
				if err := decodeParentOrField(in, []string{StepPlannerLoadContext, "snapshot"}, &snap); err != nil {
					return nil, fmt.Errorf("steward: decode planner snapshot: %w", err)
				}
				return p.PlanSlices(ctx, snap)
			},
		},
		{
			Name:        ActionPlannerDispatch,
			Deliverable: WorkflowPlannerSteward,
			Step:        StepPlannerDispatch,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var snap PlannerSnapshot
				if err := decodeParentOrField(in, []string{StepPlannerLoadContext, "snapshot"}, &snap); err != nil {
					return nil, fmt.Errorf("steward: decode planner snapshot: %w", err)
				}
				var plan PlannerPlan
				if err := decodeParentOrField(in, []string{StepPlannerPlanSlices, "plan"}, &plan); err != nil {
					return nil, fmt.Errorf("steward: decode planner plan: %w", err)
				}
				return p.Dispatch(ctx, snap, plan)
			},
		},
		{
			Name:        ActionPlannerRun,
			Deliverable: WorkflowPlannerSteward,
			Step:        StepPlannerRun,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var req PlannerInput
				if err := decodeStepInput(in, &req); err != nil {
					return nil, fmt.Errorf("steward: decode planner input: %w", err)
				}
				return p.Run(ctx, req)
			},
		},
	}, nil
}

// SpecSteps returns the Hatchet step handlers for spec-steward.
func SpecSteps(s *SpecSteward) ([]hatchet.Step, error) {
	if s == nil {
		return nil, errors.New("steward: spec-steward is nil")
	}
	return []hatchet.Step{
		{
			Name:        ActionSpecInspectStore,
			Deliverable: WorkflowSpecSteward,
			Step:        StepSpecInspectStore,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var req SpecStewardInput
				if err := decodeStepInput(in, &req); err != nil {
					return nil, fmt.Errorf("steward: decode spec-steward input: %w", err)
				}
				return s.InspectStore(ctx, req)
			},
		},
		{
			Name:        ActionSpecComputeHygiene,
			Deliverable: WorkflowSpecSteward,
			Step:        StepSpecComputeHygiene,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var snap SpecSnapshot
				if err := decodeParentOrField(in, []string{StepSpecInspectStore, "snapshot"}, &snap); err != nil {
					return nil, fmt.Errorf("steward: decode spec snapshot: %w", err)
				}
				return s.ComputeHygiene(ctx, snap)
			},
		},
		{
			Name:        ActionSpecOpenHygienePR,
			Deliverable: WorkflowSpecSteward,
			Step:        StepSpecOpenHygienePR,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var snap SpecSnapshot
				if err := decodeParentOrField(in, []string{StepSpecInspectStore, "snapshot"}, &snap); err != nil {
					return nil, fmt.Errorf("steward: decode spec snapshot: %w", err)
				}
				var plan SpecHygienePlan
				if err := decodeParentOrField(in, []string{StepSpecComputeHygiene, "plan"}, &plan); err != nil {
					return nil, fmt.Errorf("steward: decode spec hygiene plan: %w", err)
				}
				return s.OpenHygienePR(ctx, snap, plan)
			},
		},
		{
			Name:        ActionSpecRun,
			Deliverable: WorkflowSpecSteward,
			Step:        StepSpecRun,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				var req SpecStewardInput
				if err := decodeStepInput(in, &req); err != nil {
					return nil, fmt.Errorf("steward: decode spec-steward input: %w", err)
				}
				return s.Run(ctx, req)
			},
		},
	}, nil
}

// RegisterSteps registers planner-steward and/or spec-steward actions on reg.
func RegisterSteps(reg *hatchet.Registry, p *PlannerSteward, s *SpecSteward) error {
	if reg == nil {
		return errors.New("steward: hatchet registry is nil")
	}
	if p != nil {
		steps, err := PlannerSteps(p)
		if err != nil {
			return err
		}
		if err := reg.Register(steps...); err != nil {
			return err
		}
	}
	if s != nil {
		steps, err := SpecSteps(s)
		if err != nil {
			return err
		}
		if err := reg.Register(steps...); err != nil {
			return err
		}
	}
	return nil
}

func decodeStepInput(in hatchet.StepInput, out any) error {
	if raw, ok := in.Payload["input"]; ok && raw != nil {
		return remarshalJSON(raw, out)
	}
	if len(in.Payload) == 0 {
		return nil
	}
	return remarshalJSON(in.Payload, out)
}

func decodeParentOrField(in hatchet.StepInput, keys []string, out any) error {
	for _, k := range keys {
		if raw, ok := in.Parents[k]; ok && raw != nil {
			return remarshalJSON(raw, out)
		}
	}
	for _, k := range keys {
		if raw, ok := in.Payload[k]; ok && raw != nil {
			return remarshalJSON(raw, out)
		}
	}
	return fmt.Errorf("missing required parent output (%v)", keys)
}

func remarshalJSON(src any, dst any) error {
	raw, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}
