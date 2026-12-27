package fabric

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// DefaultHTTPTimeout is applied when HTTPJobClientConfig.HTTPClient is nil.
	DefaultHTTPTimeout = 30 * time.Second
	// DefaultMaxResponseBytes bounds HTTP response reads when MaxResponseBytes is 0.
	DefaultMaxResponseBytes int64 = 4 << 20 // 4 MiB
)

// HTTPJobClientConfig configures an HTTPJobClient talking to a compute-fabric
// JobClient HTTP API (POST /v1/jobs, GET /v1/jobs/{id}, POST /v1/jobs/{id}/cancel).
type HTTPJobClientConfig struct {
	BaseURL          string
	BearerToken      secret.Secret
	HTTPClient       *http.Client
	MaxResponseBytes int64
}

// HTTPJobError represents a structured non-2xx error returned by a remote
// compute-fabric HTTP endpoint.
type HTTPJobError struct {
	Operation  string
	StatusCode int
	Message    string
	Body       string
}

// Error implements error.
func (e *HTTPJobError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return fmt.Sprintf("fabric http %s failed with status %d: %s", e.Operation, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("fabric http %s failed with status %d", e.Operation, e.StatusCode)
}

type cancelJobRequest struct {
	Reason string `json:"reason,omitempty"`
}

type httpErrorEnvelope struct {
	Error   string `json:"error,omitempty"`
	Message string `json:"message,omitempty"`
}

// HTTPJobClient implements JobClient over a least-privilege HTTP/JSON API.
type HTTPJobClient struct {
	baseURL          string
	bearerToken      secret.Secret
	httpClient       *http.Client
	maxResponseBytes int64
}

var _ JobClient = (*HTTPJobClient)(nil)

// NewHTTPJobClient validates cfg fail-closed and constructs an HTTPJobClient.
func NewHTTPJobClient(cfg HTTPJobClientConfig) (*HTTPJobClient, error) {
	rawURL := strings.TrimSpace(cfg.BaseURL)
	if rawURL == "" {
		return nil, errors.New("fabric: base_url is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("fabric: invalid base_url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("fabric: unsupported base_url scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, errors.New("fabric: base_url host is required")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("fabric: base_url must not contain query or fragment")
	}
	if cfg.MaxResponseBytes < 0 {
		return nil, errors.New("fabric: max_response_bytes must be non-negative")
	}

	maxBytes := cfg.MaxResponseBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxResponseBytes
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultHTTPTimeout}
	}

	baseURL := strings.TrimRight(parsed.String(), "/")
	return &HTTPJobClient{
		baseURL:          baseURL,
		bearerToken:      secret.New(strings.TrimSpace(cfg.BearerToken.Expose())),
		httpClient:       httpClient,
		maxResponseBytes: maxBytes,
	}, nil
}

// SubmitJob validates spec fail-closed and submits it to POST /v1/jobs.
func (c *HTTPJobClient) SubmitJob(ctx context.Context, spec ComputeJobSpec) (JobReceipt, error) {
	if c == nil {
		return JobReceipt{}, errors.New("fabric: nil HTTPJobClient")
	}
	if err := spec.Validate(); err != nil {
		return JobReceipt{}, err
	}

	rawBody, err := json.Marshal(spec)
	if err != nil {
		return JobReceipt{}, fmt.Errorf("fabric: marshal compute job spec: %w", err)
	}

	respBody, err := c.doJSON(ctx, "submit_job", http.MethodPost, "/v1/jobs", rawBody)
	if err != nil {
		return JobReceipt{}, err
	}

	var receipt JobReceipt
	if err := json.Unmarshal(respBody, &receipt); err != nil {
		return JobReceipt{}, fmt.Errorf("fabric: decode job receipt: %w", err)
	}
	if strings.TrimSpace(receipt.JobID) == "" {
		return JobReceipt{}, errors.New("fabric: empty job_id in submit response")
	}
	return receipt, nil
}

// GetJobStatus validates jobID fail-closed and fetches GET /v1/jobs/{id}.
func (c *HTTPJobClient) GetJobStatus(ctx context.Context, jobID string) (JobStatus, error) {
	if c == nil {
		return JobStatus{}, errors.New("fabric: nil HTTPJobClient")
	}
	if err := validateJobID(jobID); err != nil {
		return JobStatus{}, err
	}

	endpoint := "/v1/jobs/" + url.PathEscape(jobID)
	respBody, err := c.doJSON(ctx, "get_job_status", http.MethodGet, endpoint, nil)
	if err != nil {
		return JobStatus{}, err
	}

	var status JobStatus
	if err := json.Unmarshal(respBody, &status); err != nil {
		return JobStatus{}, fmt.Errorf("fabric: decode job status: %w", err)
	}
	if strings.TrimSpace(status.JobID) == "" {
		return JobStatus{}, errors.New("fabric: empty job_id in status response")
	}
	if status.State == "" {
		return JobStatus{}, errors.New("fabric: empty state in status response")
	}
	return status, nil
}

// CancelJob validates jobID fail-closed and sends POST /v1/jobs/{id}/cancel.
func (c *HTTPJobClient) CancelJob(ctx context.Context, jobID string, reason string) error {
	if c == nil {
		return errors.New("fabric: nil HTTPJobClient")
	}
	if err := validateJobID(jobID); err != nil {
		return err
	}

	rawBody, err := json.Marshal(cancelJobRequest{Reason: strings.TrimSpace(reason)})
	if err != nil {
		return fmt.Errorf("fabric: marshal cancel request: %w", err)
	}

	endpoint := "/v1/jobs/" + url.PathEscape(jobID) + "/cancel"
	_, err = c.doJSON(ctx, "cancel_job", http.MethodPost, endpoint, rawBody)
	return err
}

func (c *HTTPJobClient) doJSON(ctx context.Context, operation, method, path string, reqBody []byte) ([]byte, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		bodyReader = bytes.NewReader(reqBody)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("fabric: build %s request: %w", operation, err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if !c.bearerToken.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken.Expose())
	}

	resp, err := c.httpClient.Do(req) // #nosec G704 -- BaseURL is validated at construction and path segments are validated/escaped.
	if err != nil {
		return nil, fmt.Errorf("fabric: %s request failed: %w", operation, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	limited := io.LimitReader(resp.Body, c.maxResponseBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("fabric: read %s response: %w", operation, err)
	}
	if int64(len(raw)) > c.maxResponseBytes {
		return nil, fmt.Errorf("fabric: %s response exceeded max_response_bytes (%d)", operation, c.maxResponseBytes)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, parseHTTPJobError(operation, resp.StatusCode, raw)
	}
	return raw, nil
}

func parseHTTPJobError(operation string, statusCode int, raw []byte) *HTTPJobError {
	bodyText := strings.TrimSpace(string(raw))
	msg := ""
	if len(raw) > 0 {
		var env httpErrorEnvelope
		if err := json.Unmarshal(raw, &env); err == nil {
			switch {
			case strings.TrimSpace(env.Error) != "":
				msg = strings.TrimSpace(env.Error)
			case strings.TrimSpace(env.Message) != "":
				msg = strings.TrimSpace(env.Message)
			}
		}
	}
	if msg == "" {
		if bodyText != "" {
			msg = bodyText
		} else {
			msg = http.StatusText(statusCode)
		}
	}
	return &HTTPJobError{
		Operation:  operation,
		StatusCode: statusCode,
		Message:    msg,
		Body:       bodyText,
	}
}

func validateJobID(jobID string) error {
	if jobID == "" || strings.TrimSpace(jobID) != jobID {
		return errors.New("fabric: job_id is required and must not have leading/trailing whitespace")
	}
	if len(jobID) > 128 {
		return errors.New("fabric: job_id exceeds maximum length")
	}
	if jobID == "." || jobID == ".." || strings.Contains(jobID, "..") {
		return fmt.Errorf("fabric: invalid job_id %q: path traversal rejected", jobID)
	}
	for _, r := range jobID {
		switch {
		case r == '/' || r == '\\' || r == '?' || r == '#' || r == '%':
			return fmt.Errorf("fabric: invalid job_id %q: disallowed character %q", jobID, r)
		case r <= 0x20 || r == 0x7f:
			return fmt.Errorf("fabric: invalid job_id %q: control or whitespace character rejected", jobID)
		}
	}
	return nil
}
