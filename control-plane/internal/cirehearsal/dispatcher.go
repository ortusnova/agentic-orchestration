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
	BaseURL    string
	Tenant     string
	Token      string
	TokenFile  string
	RunURLBase string
	HTTPClient *http.Client
	Timeout    time.Duration
}

// HTTPHatchetDispatcher dispatches ci-rehearsal workflows to Hatchet v1 over
// HTTP using Go stdlib.
type HTTPHatchetDispatcher struct {
	baseURL    *url.URL
	tenant     string
	token      string
	runURLBase string
	client     *http.Client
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
	return &HTTPHatchetDispatcher{
		baseURL:    u,
		tenant:     tenant,
		token:      tok,
		runURLBase: strings.TrimRight(strings.TrimSpace(cfg.RunURLBase), "/"),
		client:     client,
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
		"workflow_name":         WorkflowName,
		"desired_worker_labels": req.DesiredWorkerLabels,
		"input": map[string]any{
			"deploy_env":           req.DeployEnv,
			"workstream_id":        req.WorkstreamID,
			"repository":           req.Repository,
			"pr_number":            req.PRNumber,
			"head_sha":             req.HeadSHA,
			"base_ref":             req.BaseRef,
			"head_ref":             req.HeadRef,
			"check_run_id":         req.CheckRunID,
			"changed_files":        req.ChangedFiles,
			"target_env":           "vm",
			"pack":                 pack,
			"baseline":             req.Baseline,
			"baseline_compat_hash": req.BaselineCompatHash,
			"requested_by":         req.RequestedBy,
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

	endpoint := d.baseURL.JoinPath("/api/v1/tenants", d.tenant, "workflows", WorkflowName, "trigger").String()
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
		return DispatchReceipt{}, fmt.Errorf("cirehearsal: hatchet trigger answered HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		WorkflowRunID string `json:"workflow_run_id"`
		RunID         string `json:"run_id"`
		ID            string `json:"id"`
		RunURL        string `json:"run_url"`
		Metadata      struct {
			ID string `json:"id"`
		} `json:"metadata"`
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return DispatchReceipt{}, fmt.Errorf("cirehearsal: decode hatchet trigger response: %w", err)
		}
	}
	runID := firstNonEmpty(parsed.WorkflowRunID, parsed.RunID, parsed.ID, parsed.Metadata.ID)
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

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
