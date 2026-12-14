package cirehearsal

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

// WorkflowDispatcher triggers Hatchet's ci-rehearsal workflow with scalar
// DesiredWorkerLabels.
type WorkflowDispatcher interface {
	DispatchCIRehearsal(ctx context.Context, req DispatchRequest) (DispatchReceipt, error)
}

// WorkflowWaiter optionally awaits completion of a dispatched ci-rehearsal run
// so the poller can finalize the GitHub Check Run with its terminal outcome.
type WorkflowWaiter interface {
	WaitCIRehearsal(ctx context.Context, workflowRunID string) (RehearsalOutcome, error)
}

// HatchetDispatcherConfig configures the stdlib HTTP Hatchet workflow trigger
// client used by ao-control --role=control.
type HatchetDispatcherConfig struct {
	BaseURL      string
	Tenant       string
	Token        string
	TokenFile    string
	RunURLBase   string
	HTTPClient   *http.Client
	Timeout      time.Duration
	PollInterval time.Duration
}

// HTTPHatchetDispatcher dispatches ci-rehearsal workflows to Hatchet v1 over
// HTTP using Go stdlib.
type HTTPHatchetDispatcher struct {
	baseURL      *url.URL
	tenant       string
	token        string
	runURLBase   string
	client       *http.Client
	pollInterval time.Duration
}

// NewHTTPHatchetDispatcher validates cfg and returns a ready HTTPHatchetDispatcher.
func NewHTTPHatchetDispatcher(cfg HatchetDispatcherConfig) (*HTTPHatchetDispatcher, error) {
	rawBase := strings.TrimSpace(cfg.BaseURL)
	u, err := url.Parse(rawBase)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("%w: invalid hatchet base_url %q", ErrInvalidConfig, rawBase)
	}
	tenant := strings.TrimSpace(cfg.Tenant)
	if tenant == "" || strings.Contains(tenant, "..") || strings.ContainsAny(tenant, `/\?#%`+" \t\r\n") {
		return nil, fmt.Errorf("%w: invalid hatchet tenant %q", ErrInvalidConfig, cfg.Tenant)
	}
	tok := strings.TrimSpace(cfg.Token)
	if tok == "" && strings.TrimSpace(cfg.TokenFile) != "" {
		b, err := os.ReadFile(strings.TrimSpace(cfg.TokenFile)) // #nosec G304 -- operator-configured Hatchet token path
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: read hatchet token_file: %w", err)
		}
		tok = strings.TrimSpace(string(b))
	}
	if tok == "" {
		return nil, fmt.Errorf("%w: hatchet token or token_file is required", ErrInvalidConfig)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	return &HTTPHatchetDispatcher{
		baseURL:      u,
		tenant:       tenant,
		token:        tok,
		runURLBase:   strings.TrimRight(strings.TrimSpace(cfg.RunURLBase), "/"),
		client:       client,
		pollInterval: pollInterval,
	}, nil
}

// DispatchCIRehearsal triggers Hatchet's ci-rehearsal workflow carrying the
// exact scalar DesiredWorkerLabels and PR metadata.
func (d *HTTPHatchetDispatcher) DispatchCIRehearsal(ctx context.Context, req DispatchRequest) (DispatchReceipt, error) {
	if d == nil {
		return DispatchReceipt{}, errors.New("cirehearsal: hatchet dispatcher is nil")
	}
	if len(req.DesiredWorkerLabels) == 0 {
		return DispatchReceipt{}, fmt.Errorf("%w: desired_worker_labels is required", ErrInvalidRequest)
	}

	baselineReq := req.Baseline
	if baselineReq == "" {
		baselineReq = DefaultBaselineName
	}
	if req.BaselineCompatHash != "" {
		baselineReq = baselineReq + "=" + req.BaselineCompatHash
	}
	pack := req.Pack
	if pack == "" {
		pack = DefaultPackName
	}

	body := map[string]any{
		"workflowName": WorkflowName,
		"input": map[string]any{
			"deploy_env":            req.DeployEnv,
			"workstream_id":         req.WorkstreamID,
			"repository":            req.Repository,
			"pr_number":             req.PRNumber,
			"head_sha":              req.HeadSHA,
			"base_ref":              req.BaseRef,
			"head_ref":              req.HeadRef,
			"check_run_id":          req.CheckRunID,
			"changed_files":         req.ChangedFiles,
			"target_env":            "vm",
			"pack":                  pack,
			"baseline":              req.Baseline,
			"baseline_compat_hash":  req.BaselineCompatHash,
			"requested_by":          req.RequestedBy,
			"desired_worker_labels": req.DesiredWorkerLabels,
			"requires": map[string]any{
				"deploy_env":         req.DeployEnv,
				"workstream_id":      req.WorkstreamID,
				"nested":             true,
				"backend":            DefaultBackendName,
				"required_packs":     []string{pack},
				"required_baselines": []string{baselineReq},
			},
		},
		"additionalMetadata": map[string]string{
			"deploy_env":   req.DeployEnv,
			"repository":   req.Repository,
			"head_sha":     req.HeadSHA,
			"check_run_id": fmt.Sprintf("%d", req.CheckRunID),
			"pr_number":    fmt.Sprintf("%d", req.PRNumber),
		},
	}

	encoded, err := json.Marshal(body)
	if err != nil {
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: marshal hatchet trigger payload: %w", err)
	}

	endpoint := d.baseURL.JoinPath("/api/v1/stable/tenants", d.tenant, "workflow-runs/trigger").String()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded)) // #nosec G704 -- operator-configured Hatchet URL
	if err != nil {
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: build hatchet trigger request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+d.token)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := d.client.Do(httpReq) // #nosec G704 -- operator-configured Hatchet URL
	if err != nil {
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: hatchet trigger request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: read hatchet trigger response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		detail := d.sanitizeErrorBody(raw)
		if detail != "" {
			return DispatchReceipt{}, fmt.Errorf("cirehearsal: hatchet trigger answered HTTP %d: %s", resp.StatusCode, detail)
		}
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: hatchet trigger answered HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		WorkflowRunID      string `json:"workflow_run_id"`
		WorkflowRunIDCamel string `json:"workflowRunId"`
		RunID              string `json:"run_id"`
		ID                 string `json:"id"`
		RunURL             string `json:"run_url"`
		Metadata           struct {
			ID string `json:"id"`
		} `json:"metadata"`
		Run struct {
			Metadata struct {
				ID string `json:"id"`
			} `json:"metadata"`
		} `json:"run"`
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return DispatchReceipt{}, fmt.Errorf("cirehearsal: decode hatchet trigger response: %w", err)
		}
	}
	runID := firstNonEmpty(
		parsed.Run.Metadata.ID,
		parsed.Metadata.ID,
		parsed.WorkflowRunIDCamel,
		parsed.WorkflowRunID,
		parsed.RunID,
		parsed.ID,
	)
	if runID == "" {
		return DispatchReceipt{}, errors.New("cirehearsal: hatchet trigger response omitted workflow_run_id")
	}
	runURL := strings.TrimSpace(parsed.RunURL)
	if runURL == "" && d.runURLBase != "" {
		runURL = d.runURLBase + "/workflow-runs/" + url.PathEscape(runID)
	}
	return DispatchReceipt{
		WorkflowRunID: runID,
		RunURL:        runURL,
		Accepted:      true,
	}, nil
}

// WaitCIRehearsal polls Hatchet v1 GET /api/v1/stable/workflow-runs/{run}
// until the ci-rehearsal run reaches a terminal status and maps the result to
// a fail-closed RehearsalOutcome.
func (d *HTTPHatchetDispatcher) WaitCIRehearsal(ctx context.Context, workflowRunID string) (RehearsalOutcome, error) {
	if d == nil {
		return RehearsalOutcome{}, errors.New("cirehearsal: hatchet dispatcher is nil")
	}
	runID := strings.TrimSpace(workflowRunID)
	if runID == "" || strings.Contains(runID, "..") || strings.ContainsAny(runID, `/\?#%`+" \t\r\n") {
		return RehearsalOutcome{}, fmt.Errorf("%w: invalid hatchet workflow_run_id %q", ErrInvalidRequest, workflowRunID)
	}
	endpoint := d.baseURL.JoinPath("/api/v1/stable/workflow-runs", runID).String()

	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	for {
		outcome, done, err := d.pollRunOnce(ctx, endpoint, runID)
		if err != nil {
			return RehearsalOutcome{}, err
		}
		if done {
			return outcome, nil
		}
		select {
		case <-ctx.Done():
			return RehearsalOutcome{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (d *HTTPHatchetDispatcher) pollRunOnce(ctx context.Context, endpoint, runID string) (RehearsalOutcome, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil) // #nosec G704 -- operator-configured Hatchet URL
	if err != nil {
		return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: build hatchet status request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+d.token)
	httpReq.Header.Set("Accept", "application/json")

	resp, err := d.client.Do(httpReq) // #nosec G704 -- operator-configured Hatchet URL
	if err != nil {
		return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: hatchet status request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubResponseSize))
	if err != nil {
		return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: read hatchet status response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		detail := d.sanitizeErrorBody(raw)
		if detail != "" {
			return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: hatchet status answered HTTP %d: %s", resp.StatusCode, detail)
		}
		return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: hatchet status answered HTTP %d", resp.StatusCode)
	}

	var details struct {
		Status string `json:"status"`
		Run    struct {
			Status       string         `json:"status"`
			ErrorMessage string         `json:"errorMessage"`
			Output       map[string]any `json:"output"`
			Duration     int64          `json:"duration"`
		} `json:"run"`
		Tasks []struct {
			Status       string         `json:"status"`
			ErrorMessage string         `json:"errorMessage"`
			Output       map[string]any `json:"output"`
			WorkerID     string         `json:"workerId"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(raw, &details); err != nil {
		return RehearsalOutcome{}, false, fmt.Errorf("cirehearsal: decode hatchet status response: %w", err)
	}

	status := strings.ToUpper(strings.TrimSpace(firstNonEmpty(details.Run.Status, details.Status)))
	switch status {
	case "", "QUEUED", "RUNNING", "PENDING":
		return RehearsalOutcome{}, false, nil
	}

	outMap := details.Run.Output
	var taskErr, taskWorker string
	for _, task := range details.Tasks {
		if len(outMap) == 0 && len(task.Output) > 0 {
			outMap = task.Output
		}
		if taskErr == "" && strings.TrimSpace(task.ErrorMessage) != "" {
			taskErr = strings.TrimSpace(task.ErrorMessage)
		}
		if taskWorker == "" && strings.TrimSpace(task.WorkerID) != "" {
			taskWorker = strings.TrimSpace(task.WorkerID)
		}
	}

	runURL := ""
	if d.runURLBase != "" {
		runURL = d.runURLBase + "/workflow-runs/" + url.PathEscape(runID)
	}
	outcome := RehearsalOutcome{
		Conclusion:   ConclusionFailure,
		Summary:      stringField(outMap, "summary"),
		DetailsText:  stringField(outMap, "details_text"),
		RunURL:       firstNonEmpty(stringField(outMap, "run_url"), runURL),
		WorkerID:     firstNonEmpty(stringField(outMap, "worker_id"), taskWorker),
		BaselineHash: stringField(outMap, "baseline_hash"),
		Error:        firstNonEmpty(stringField(outMap, "error"), strings.TrimSpace(details.Run.ErrorMessage), taskErr),
	}
	if dms, ok := outMap["duration_ms"].(float64); ok && dms > 0 {
		outcome.Duration = time.Duration(dms) * time.Millisecond
	} else if details.Run.Duration > 0 {
		outcome.Duration = time.Duration(details.Run.Duration) * time.Millisecond
	}

	if status == "COMPLETED" {
		outConc := strings.ToLower(strings.TrimSpace(stringField(outMap, "conclusion")))
		if (outConc == "" || outConc == ConclusionSuccess) && outcome.Error == "" {
			outcome.Conclusion = ConclusionSuccess
			if outcome.Summary == "" {
				outcome.Summary = "warm-vm rehearsal succeeded"
			}
		} else {
			outcome.Conclusion = ConclusionFailure
			if outcome.Summary == "" {
				outcome.Summary = "warm-vm rehearsal failed"
			}
		}
	} else {
		outcome.Conclusion = ConclusionFailure
		if outcome.Summary == "" {
			outcome.Summary = fmt.Sprintf("Hatchet ci-rehearsal ended with status %s; failing closed.", status)
		}
	}
	return outcome, true, nil
}

func (d *HTTPHatchetDispatcher) sanitizeErrorBody(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return ""
	}
	if d.token != "" {
		s = strings.ReplaceAll(s, d.token, "[REDACTED]")
	}
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 256 {
		s = s[:256]
	}
	return s
}

func stringField(m map[string]any, key string) string {
	if len(m) == 0 {
		return ""
	}
	v, ok := m[key].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(v)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
