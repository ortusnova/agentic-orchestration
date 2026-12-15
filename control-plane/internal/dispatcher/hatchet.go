package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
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
// (POST /api/v1/stable/tenants/{tenant}/workflow-runs/trigger) using pure Go
// stdlib, matching control-plane/internal/workstream/hatchet.go conventions.
type HTTPHatchetTrigger struct {
	baseURL *url.URL
	tenant  string
	token   string
	client  *http.Client
}

// NewHTTPHatchetTrigger constructs a validated HTTPHatchetTrigger.
func NewHTTPHatchetTrigger(cfg HTTPHatchetConfig) (*HTTPHatchetTrigger, error) {
	u, err := parseHTTPURL(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: hatchet url: %w", err)
	}
	tenant := strings.TrimSpace(cfg.Tenant)
	if tenant == "" {
		return nil, errors.New("dispatcher: hatchet tenant is required")
	}
	if strings.Contains(tenant, "..") || strings.ContainsAny(tenant, `/\?#%`+" \t\r\n") {
		return nil, fmt.Errorf("dispatcher: hatchet tenant %q contains invalid characters", tenant)
	}
	tok, err := resolveSecret(cfg.Token, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: hatchet token: %w", err)
	}
	if tok == "" {
		return nil, errors.New("dispatcher: hatchet token or token_file is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &HTTPHatchetTrigger{
		baseURL: u,
		tenant:  tenant,
		token:   tok,
		client:  client,
	}, nil
}

// TriggerEngineering submits a Hatchet v1 workflow run for the engineering
// Deliverable Adapter with the exact StorySpec JSON, StepRequirements,
// DesiredWorkerLabels, and minted attempt token.
func (c *HTTPHatchetTrigger) TriggerEngineering(ctx context.Context, req TriggerRequest) (TriggerReceipt, error) {
	if c == nil {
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

	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(c.tenant) + "/workflow-runs/trigger"

	inputPayload := buildWorkflowInput(req)
	body := map[string]any{
		"workflowName":        wf,
		"input":               inputPayload,
		"additionalMetadata":  req.Metadata,
		"desiredWorkerLabels": req.DesiredWorkerLabels,
	}

	respMap, err := c.postJSON(ctx, u.String(), body, req.AttemptToken)
	if err != nil && wf == DefaultWorkflowName+"-smolvm" {
		body["workflowName"] = DefaultWorkflowName
		if fallbackResp, fbErr := c.postJSON(ctx, u.String(), body, req.AttemptToken); fbErr == nil {
			respMap = fallbackResp
			wf = DefaultWorkflowName
			err = nil
		}
	}
	if err != nil {
		return TriggerReceipt{}, fmt.Errorf("%w: %w", ErrTriggerFailed, err)
	}
	runID := firstStringField(respMap, "run.metadata.id", "metadata.id", "workflowRunId", "workflow_run_id", "run_id", "id")
	if runID == "" {
		return TriggerReceipt{}, fmt.Errorf("%w: hatchet trigger response omitted workflow_run_id", ErrTriggerFailed)
	}
	return TriggerReceipt{
		WorkflowRunID: runID,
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

func (c *HTTPHatchetTrigger) postJSON(ctx context.Context, endpoint string, payload any, attemptToken string) (map[string]any, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal hatchet request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- operator-configured Hatchet base URL and validated tenant
	if err != nil {
		return nil, fmt.Errorf("build hatchet request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.client.Do(req) // #nosec G704 -- operator-configured Hatchet base URL and validated tenant
	if err != nil {
		return nil, errors.New(scrubSecrets(fmt.Sprintf("hatchet request failed: %v", err), c.token, attemptToken))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, errors.New(scrubSecrets(fmt.Sprintf("read hatchet response: %v", err), c.token, attemptToken))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(scrubSecrets(string(body), c.token, attemptToken))
		if len(msg) > 256 {
			msg = msg[:256]
		}
		return nil, fmt.Errorf("hatchet API returned HTTP %d: %s", resp.StatusCode, msg)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("decode hatchet response: %w", err)
	}
	return out, nil
}

func scrubSecrets(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	return s
}

func firstStringField(m map[string]any, paths ...string) string {
	for _, p := range paths {
		cur := any(m)
		ok := true
		for seg := range strings.SplitSeq(p, ".") {
			obj, isMap := cur.(map[string]any)
			if !isMap {
				ok = false
				break
			}
			cur, ok = obj[seg]
			if !ok {
				break
			}
		}
		if ok {
			if s, isStr := cur.(string); isStr && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func resolveSecret(inline, file string) (string, error) {
	if s := strings.TrimSpace(inline); s != "" {
		return s, nil
	}
	file = strings.TrimSpace(file)
	if file == "" {
		return "", nil
	}
	b, err := os.ReadFile(file) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", file)
	}
	return s, nil
}

func parseHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not a valid http(s) URL", raw)
	}
	if u.User != nil {
		return nil, errors.New("credentials must not be embedded in URL; use token_file instead")
	}
	return u, nil
}
