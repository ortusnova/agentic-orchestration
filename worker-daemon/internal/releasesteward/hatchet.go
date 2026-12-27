package releasesteward

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// StepActions lists the four Hatchet actions of the release-steward workflow in
// DAG execution order.
var StepActions = []string{
	StepCollectAndVerify,
	StepStagePromotion,
	StepHumanApprovalGate,
	StepSoakWatch,
}

// ActionName returns the Hatchet action ID for a release-steward step, e.g.
// "release-steward:stage_promotion".
func ActionName(step string) string { return hatchet.Action(WorkflowActionNamespace, step) }

// Steps wires the four release-steward workflow steps as hatchet.Step handlers
// ready to register on a hatchet.Registry.
func Steps(wf *Workflow) ([]hatchet.Step, error) {
	if wf == nil {
		return nil, errors.New("release-steward: workflow is required")
	}
	return []hatchet.Step{
		{
			Name:        ActionName(StepCollectAndVerify),
			Deliverable: WorkflowActionNamespace,
			Step:        StepCollectAndVerify,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				req, err := decodeCollectInput(in, wf.cfg)
				if err != nil {
					return nil, err
				}
				return wf.CollectAndVerify(ctx, req)
			},
		},
		{
			Name:        ActionName(StepStagePromotion),
			Deliverable: WorkflowActionNamespace,
			Step:        StepStagePromotion,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				batch, err := decodeBatchOutput(in)
				if err != nil {
					return nil, err
				}
				return wf.StagePromotion(ctx, batch)
			},
		},
		{
			Name:        ActionName(StepHumanApprovalGate),
			Deliverable: WorkflowActionNamespace,
			Step:        StepHumanApprovalGate,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				req, err := decodeHumanGateInput(in, wf.cfg)
				if err != nil {
					return nil, err
				}
				return wf.EvaluateHumanGate(ctx, req)
			},
		},
		{
			Name:        ActionName(StepSoakWatch),
			Deliverable: WorkflowActionNamespace,
			Step:        StepSoakWatch,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				req, err := decodeSoakWatchInput(in, wf.cfg)
				if err != nil {
					return nil, err
				}
				return wf.RunSoakWatch(ctx, req)
			},
		},
	}, nil
}

// WorkflowDefinition builds the Hatchet v1 workflow declaration for
// release-steward: triggered by pr.merged events (plus optional cron sweeps),
// serialized per deploy_env + target_environment via concurrency control, and
// wired as the four-step DAG:
// collect_and_verify -> stage_promotion -> human_approval_gate -> soak_watch.
func WorkflowDefinition(cfg Config) (*v1.CreateWorkflowVersionRequest, error) {
	norm, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	var crons []string
	var cronInput *string
	if norm.CronTrigger != "" {
		crons = []string{norm.CronTrigger}
		cronInput = hatchet.CronInput(norm.DeployEnv, map[string]any{
			"target_environment": norm.TargetEnvironment,
		})
	}
	maxRuns := int32(1)
	strategy := v1.ConcurrencyLimitStrategy_GROUP_ROUND_ROBIN
	concKey := fmt.Sprintf("'%s:%s'", norm.DeployEnv, norm.TargetEnvironment)
	required := true
	comp := v1.WorkerLabelComparator_EQUAL
	openVal := "true"
	workerLabels := map[string]*v1.DesiredWorkerLabels{
		"pressure_gate_open": {
			StrValue:   &openVal,
			Required:   &required,
			Comparator: &comp,
		},
	}
	if env := strings.TrimSpace(norm.DeployEnv); env != "" {
		workerLabels["deploy_env"] = &v1.DesiredWorkerLabels{
			StrValue:   &env,
			Required:   &required,
			Comparator: &comp,
		}
	}

	return &v1.CreateWorkflowVersionRequest{
		Name:          norm.WorkflowName,
		Description:   "Generic release-steward workflow: batches verified signed zot image digests into fleet promotion PRs, pauses on human Flux approval, and runs OpenObserve soak watch with automated rollback PRs.",
		EventTriggers: []string{norm.EventTrigger},
		CronTriggers:  crons,
		CronInput:     cronInput,
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    concKey,
				MaxRuns:       &maxRuns,
				LimitStrategy: &strategy,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:   StepCollectAndVerify,
				Action:       ActionName(StepCollectAndVerify),
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepStagePromotion,
				Action:       ActionName(StepStagePromotion),
				Parents:      []string{StepCollectAndVerify},
				Retries:      2,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepHumanApprovalGate,
				Action:       ActionName(StepHumanApprovalGate),
				Parents:      []string{StepStagePromotion},
				IsDurable:    true,
				Retries:      0,
				WorkerLabels: workerLabels,
			},
			{
				ReadableId:   StepSoakWatch,
				Action:       ActionName(StepSoakWatch),
				Parents:      []string{StepHumanApprovalGate},
				IsDurable:    true,
				Retries:      1,
				WorkerLabels: workerLabels,
			},
		},
	}, nil
}

// RegisterWorkflow publishes the release-steward workflow definition to Hatchet
// via v1.AdminService.PutWorkflow.
func RegisterWorkflow(ctx context.Context, svc *hatchet.Services, cfg Config) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("release-steward: hatchet services is required")
	}
	req, err := WorkflowDefinition(cfg)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, req)
}

func decodeCollectInput(in hatchet.StepInput, cfg Config) (CollectAndVerifyInput, error) {
	var req CollectAndVerifyInput
	if err := decodeFromPayload(in.Payload, &req); err != nil {
		return CollectAndVerifyInput{}, fmt.Errorf("release-steward: decode %s input: %w", StepCollectAndVerify, err)
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.DeployEnv == "" {
		req.DeployEnv = cfg.DeployEnv
	}
	if req.TargetEnvironment == "" {
		req.TargetEnvironment = cfg.TargetEnvironment
	}
	return req, nil
}

func decodeBatchOutput(in hatchet.StepInput) (BatchVerificationOutput, error) {
	var batch BatchVerificationOutput
	if raw, ok := parentOrPayload(in, StepCollectAndVerify, "batch"); ok {
		if err := remarshal(raw, &batch); err != nil {
			return BatchVerificationOutput{}, fmt.Errorf("release-steward: decode %s input: %w", StepStagePromotion, err)
		}
		return batch, nil
	}
	if err := decodeFromPayload(in.Payload, &batch); err != nil {
		return BatchVerificationOutput{}, fmt.Errorf("release-steward: decode %s input: %w", StepStagePromotion, err)
	}
	return batch, nil
}

func decodeHumanGateInput(in hatchet.StepInput, cfg Config) (HumanGateInput, error) {
	var req HumanGateInput
	if err := decodeFromPayload(in.Payload, &req); err != nil {
		return HumanGateInput{}, fmt.Errorf("release-steward: decode %s input: %w", StepHumanApprovalGate, err)
	}
	if raw, ok := parentOrPayload(in, StepStagePromotion, "stage"); ok {
		var staged StagePromotionOutput
		if err := remarshal(raw, &staged); err == nil {
			if staged.Skipped {
				req.Skipped = true
				if req.SkipReason == "" {
					req.SkipReason = staged.SkipReason
				}
			}
			if req.PromotionID == "" {
				req.PromotionID = staged.PromotionID
			}
			if req.PRNumber == 0 {
				req.PRNumber = staged.PR.Number
			}
		}
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.DeployEnv == "" {
		req.DeployEnv = cfg.DeployEnv
	}
	return req, nil
}

func decodeSoakWatchInput(in hatchet.StepInput, cfg Config) (SoakWatchInput, error) {
	var req SoakWatchInput
	if err := decodeFromPayload(in.Payload, &req); err != nil {
		return SoakWatchInput{}, fmt.Errorf("release-steward: decode %s input: %w", StepSoakWatch, err)
	}
	if raw, ok := parentOrPayload(in, StepHumanApprovalGate, "human_gate"); ok {
		var gate HumanGateOutput
		if err := remarshal(raw, &gate); err == nil {
			if gate.Skipped {
				req.Skipped = true
				if req.SkipReason == "" {
					req.SkipReason = gate.SkipReason
				}
			}
			if req.PromotionID == "" {
				req.PromotionID = gate.PromotionID
			}
			if req.PRNumber == 0 {
				req.PRNumber = gate.PR.Number
			}
		}
	}
	if req.PromotionID == "" && !req.Skipped {
		if raw, ok := parentOrPayload(in, StepStagePromotion, "stage"); ok {
			var staged StagePromotionOutput
			if err := remarshal(raw, &staged); err == nil {
				if staged.Skipped {
					req.Skipped = true
					if req.SkipReason == "" {
						req.SkipReason = staged.SkipReason
					}
				}
				req.PromotionID = staged.PromotionID
				if req.PRNumber == 0 {
					req.PRNumber = staged.PR.Number
				}
			}
		}
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.DeployEnv == "" {
		req.DeployEnv = cfg.DeployEnv
	}
	return req, nil
}

func parentOrPayload(in hatchet.StepInput, parentKey, payloadKey string) (any, bool) {
	if raw, ok := in.Parents[parentKey]; ok && raw != nil {
		return raw, true
	}
	if raw, ok := in.Payload[payloadKey]; ok && raw != nil {
		return raw, true
	}
	if raw, ok := in.Payload[parentKey]; ok && raw != nil {
		return raw, true
	}
	return nil, false
}

func decodeFromPayload(payload map[string]any, out any) error {
	if raw, ok := payload["input"]; ok && raw != nil {
		if err := remarshal(raw, out); err == nil {
			return nil
		}
	}
	return remarshal(payload, out)
}

func remarshal(v, out any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}
