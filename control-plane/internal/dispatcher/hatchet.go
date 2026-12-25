package dispatcher

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/orchestrator"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// HTTPHatchetConfig configures the stdlib HTTP/REST Hatchet v1 trigger client.
// Credentials stay strictly on the control plane and are never returned in
// errors or exposed inside sandboxes.
type HTTPHatchetConfig struct {
	BaseURL    string
	Tenant     string
	Token      string
	TokenFile  string
	HTTPClient *http.Client
	Timeout    time.Duration
}

// HTTPHatchetTrigger implements HatchetTrigger against Hatchet v1's REST API
// by delegating workflow trigger transport to the canonical
// orchestrator.HatchetClient adapter.
type HTTPHatchetTrigger struct {
	orch ports.Orchestrator
}

// NewHTTPHatchetTrigger constructs a validated HTTPHatchetTrigger.
func NewHTTPHatchetTrigger(cfg HTTPHatchetConfig) (*HTTPHatchetTrigger, error) {
	orch, err := orchestrator.NewHatchetClient(orchestrator.HatchetConfig{
		BaseURL:    cfg.BaseURL,
		Tenant:     cfg.Tenant,
		Token:      cfg.Token,
		TokenFile:  cfg.TokenFile,
		HTTPClient: cfg.HTTPClient,
		Timeout:    cfg.Timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("dispatcher: %w", err)
	}
	return &HTTPHatchetTrigger{orch: orch}, nil
}

// TriggerEngineering submits a Hatchet v1 workflow run for the engineering
// Deliverable Adapter with the exact StorySpec JSON, StepRequirements,
// DesiredWorkerLabels, and minted attempt token.
func (c *HTTPHatchetTrigger) TriggerEngineering(ctx context.Context, req TriggerRequest) (TriggerReceipt, error) {
	if c == nil || c.orch == nil {
		return TriggerReceipt{}, fmt.Errorf("%w: hatchet trigger client is nil", ErrTriggerFailed)
	}
	wf := strings.TrimSpace(req.WorkflowName)
	if wf == "" {
		wf = DefaultWorkflowName
	}
	if wf == DefaultWorkflowName {
		if req.Requirements.Nested || strings.EqualFold(strings.TrimSpace(req.Requirements.Backend), "smolvm") {
			wf = DefaultWorkflowName + "-smolvm"
		} else {
			wf = DefaultWorkflowName + "-gvisor"
		}
	}

	triggerReq := ports.WorkflowTriggerRequest{
		WorkflowName:        wf,
		Input:               buildWorkflowInput(req),
		AdditionalMetadata:  req.Metadata,
		DesiredWorkerLabels: toPortWorkerLabels(req.DesiredWorkerLabels),
	}

	receipt, err := c.orch.TriggerWorkflow(ctx, triggerReq)
	if err != nil && wf == DefaultWorkflowName+"-smolvm" {
		triggerReq.WorkflowName = DefaultWorkflowName
		if fallbackReceipt, fbErr := c.orch.TriggerWorkflow(ctx, triggerReq); fbErr == nil {
			receipt = fallbackReceipt
			wf = DefaultWorkflowName
			err = nil
		}
	}
	if err != nil {
		if req.AttemptToken != "" && strings.Contains(err.Error(), req.AttemptToken) {
			return TriggerReceipt{}, fmt.Errorf("%w: %s", ErrTriggerFailed, scrubSecrets(err.Error(), req.AttemptToken))
		}
		return TriggerReceipt{}, fmt.Errorf("%w: %w", ErrTriggerFailed, err)
	}
	if receipt.RunID == "" {
		return TriggerReceipt{}, fmt.Errorf("%w: hatchet trigger response omitted workflow_run_id", ErrTriggerFailed)
	}
	return TriggerReceipt{
		WorkflowRunID: receipt.RunID,
		WorkflowName:  wf,
		Accepted:      true,
	}, nil
}

// buildWorkflowInput builds the Hatchet trigger "input" object so that
// worker-daemon's StepEnvelope / V1StepRunData parser reads scheduling
// StepRequirements at top-level and engineering.Adapter reads the exact
// StorySpec JSON from nested "input".
func buildWorkflowInput(req TriggerRequest) map[string]any {
	r := req.Requirements
	input := map[string]any{
		"workstream_id":         req.WorkstreamID,
		"deploy_env":            r.DeployEnv,
		"branch":                req.Spec.Branch,
		"story_id":              req.StoryID,
		"work_class_id":         req.WorkClassID,
		"attempt":               req.Attempt,
		"desired_worker_labels": req.DesiredWorkerLabels,
		"input":                 req.Spec,
	}
	if req.TenantID != "" {
		input["tenant_id"] = req.TenantID
	}
	if req.AttemptToken != "" {
		input["attempt_token"] = req.AttemptToken
	}
	if !req.TokenExpiresAt.IsZero() {
		input["token_expires_at"] = req.TokenExpiresAt.UTC().Format(time.RFC3339)
	}
	if r.Nested {
		input["nested"] = true
	}
	if r.GPU != "" {
		input["gpu"] = r.GPU
	}
	if r.GPUVRAMGiB > 0 {
		input["gpu_vram_gib"] = r.GPUVRAMGiB
	}
	if r.GPUArch != "" {
		input["gpu_arch"] = r.GPUArch
	}
	if r.OS != "" {
		input["os"] = r.OS
	}
	if r.Arch != "" {
		input["arch"] = r.Arch
	}
	if r.Backend != "" {
		input["backend"] = r.Backend
	}
	if len(r.RequiredPacks) > 0 {
		input["required_packs"] = r.RequiredPacks
	}
	if len(r.RequiredBaselines) > 0 {
		input["required_baselines"] = r.RequiredBaselines
	}
	if len(r.RequiredLabels) > 0 {
		input["required_labels"] = r.RequiredLabels
	}
	if r.MinCPU > 0 {
		input["min_cpu"] = r.MinCPU
	}
	if r.MaxCPU > 0 {
		input["max_cpu"] = r.MaxCPU
	}
	if r.MinMemGiB > 0 {
		input["min_mem_gib"] = r.MinMemGiB
	}
	if r.MaxMemGiB > 0 {
		input["max_mem_gib"] = r.MaxMemGiB
	}
	if r.MinDiskGiB > 0 {
		input["min_disk_gib"] = r.MinDiskGiB
	}
	if r.MaxDiskGiB > 0 {
		input["max_disk_gib"] = r.MaxDiskGiB
	}
	if r.PreferredWorkerID != "" {
		input["preferred_worker_id"] = r.PreferredWorkerID
	}
	if r.StickyRequired {
		input["sticky_required"] = true
	}
	if len(r.Repositories) > 0 {
		input["repositories"] = r.Repositories
	}
	return input
}

func toPortWorkerLabels(in map[string]DesiredWorkerLabel) map[string]ports.WorkerLabelPredicate {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]ports.WorkerLabelPredicate, len(in))
	for k, v := range in {
		out[k] = ports.WorkerLabelPredicate{
			StrValue:   v.StrValue,
			IntValue:   v.IntValue,
			Required:   v.Required,
			Comparator: v.Comparator,
			Weight:     v.Weight,
		}
	}
	return out
}

func scrubSecrets(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	return s
}
