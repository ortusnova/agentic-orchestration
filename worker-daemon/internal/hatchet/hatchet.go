package hatchet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Routes served over Pomerium downstream_mtls toward Hatchet engine.
const (
	RegisterPath   = "/Dispatcher/Register"
	HeartbeatPath  = "/Dispatcher/Heartbeat"
	UnregisterPath = "/Dispatcher/Unregister"
)

// ErrStepRefused is returned when a worker refuses an assignment whose
// deploy_env or capability requirements do not match this worker.
var ErrStepRefused = errors.New("hatchet: step refused by worker")

// ErrCapacityUnavailable is returned when a worker cannot accept a step right
// this moment (for example, insufficient free RAM/CPU/disk headroom or a
// closed pressure gate). Workers never hold a local queue; they reject
// immediately so Hatchet retries and routes the task onto another worker.
var ErrCapacityUnavailable = errors.New("hatchet: worker lacks immediate capacity")

// ErrNonRetryable marks a deterministic step error that retrying on any worker
// will not cure (ShouldNotRetry=true).
var ErrNonRetryable = errors.New("hatchet: non-retryable step error")

// ErrPressureYield is returned when a step stops itself because its host's
// pressure gate closed: the engine should reschedule the step elsewhere,
// resuming from ResumeSnapshotRef rather than retrying it in place.
var ErrPressureYield = errors.New("hatchet: step yielded under pressure")

// RegistrationRequest is sent by worker-daemon when registering with Hatchet
// over Pomerium downstream_mtls.
type RegistrationRequest struct {
	WorkerName string         `json:"worker_name"`
	TenantID   string         `json:"tenant_id,omitempty"`
	DeployEnv  string         `json:"deploy_env"`
	Slots      int            `json:"slots"`
	Actions    []string       `json:"actions"`
	Labels     map[string]any `json:"labels"`
}

// RegistrationResponse is returned by Hatchet on successful registration.
type RegistrationResponse struct {
	WorkerID   string `json:"worker_id"`
	TenantID   string `json:"tenant_id"`
	DeployEnv  string `json:"deploy_env"`
	Registered bool   `json:"registered"`
}

// HeartbeatRequest updates live capacity and sticky labels for a registered worker.
type HeartbeatRequest struct {
	WorkerID  string         `json:"worker_id"`
	DeployEnv string         `json:"deploy_env"`
	Slots     int            `json:"slots"`
	Labels    map[string]any `json:"labels"`
}

// Assignment represents a Hatchet workflow step offered to a worker.
type Assignment struct {
	RunID        string           `json:"run_id"`
	StepID       string           `json:"step_id"`
	WorkstreamID string           `json:"workstream_id"`
	Action       string           `json:"action"`
	Requirements StepRequirements `json:"requirements"`
	Payload      json.RawMessage  `json:"payload,omitempty"`
}

// Client registers and heartbeats this worker with Hatchet through Pomerium
// downstream_mtls.
type Client struct {
	BaseURL        string
	WorkerID       string
	IdentityHeader string
	TokenFile      string
	DeployEnv      string
	TenantID       string
	HTTP           *http.Client
	Timeout        time.Duration
}

// NewClient builds a Hatchet client sharing the worker's Pomerium mTLS
// certificates and CA trust store.
func NewClient(cfg config.Config) (*Client, error) {
	if cfg.Hatchet == nil {
		return nil, errors.New("hatchet: config.hatchet is nil")
	}
	tlsCfg, err := cp.TLSConfig(cfg.ControlPlane.TLS)
	if err != nil {
		return nil, fmt.Errorf("hatchet: %w", err)
	}
	idHeader := cfg.ControlPlane.IdentityHeader
	if idHeader == "" {
		idHeader = protocol.DefaultIdentityHeader
	}
	return &Client{
		BaseURL:        cfg.Hatchet.URL,
		WorkerID:       cfg.WorkerID,
		IdentityHeader: idHeader,
		TokenFile:      cfg.Hatchet.TokenFile,
		DeployEnv:      cfg.DeployEnv,
		TenantID:       cfg.Hatchet.TenantID,
		HTTP:           cp.HTTPClient(tlsCfg),
		Timeout:        30 * time.Second,
	}, nil
}

func (c *Client) readToken() (string, error) {
	raw, err := os.ReadFile(c.TokenFile) // #nosec G304 -- operator configures token_file path
	if err != nil {
		return "", fmt.Errorf("hatchet: read token_file: %w", err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return "", errors.New("hatchet: token_file is empty")
	}
	return tok, nil
}

func (c *Client) postJSON(ctx context.Context, path string, body any, out any) error {
	tok, err := c.readToken()
	if err != nil {
		return err
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set(c.IdentityHeader, c.WorkerID)
	req.Header.Set("X-Hatchet-Deploy-Env", c.DeployEnv)

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("hatchet: %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return fmt.Errorf("hatchet: %s: %w", path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("hatchet: %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	if out != nil && len(respBody) > 0 {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("hatchet: %s: decode response: %w", path, err)
		}
	}
	return nil
}

// Register registers this worker's actions, slot count, and capability/sticky
// labels with Hatchet over Pomerium mTLS, verifying that the returned tenant
// deploy_env matches this worker's configured deploy_env.
func (c *Client) Register(ctx context.Context, labels WorkerLabels, slots int, actions []string) (RegistrationResponse, error) {
	if labels.DeployEnv == "" || labels.DeployEnv != c.DeployEnv {
		return RegistrationResponse{}, fmt.Errorf("hatchet: worker deploy_env mismatch (%q vs %q)", labels.DeployEnv, c.DeployEnv)
	}
	req := RegistrationRequest{
		WorkerName: c.WorkerID,
		TenantID:   c.TenantID,
		DeployEnv:  c.DeployEnv,
		Slots:      slots,
		Actions:    actions,
		Labels:     labels.Map(),
	}
	var resp RegistrationResponse
	if err := c.postJSON(ctx, RegisterPath, req, &resp); err != nil {
		return RegistrationResponse{}, err
	}
	if resp.DeployEnv != "" && resp.DeployEnv != c.DeployEnv {
		return RegistrationResponse{}, fmt.Errorf("hatchet: control plane deploy_env %q does not match worker %q", resp.DeployEnv, c.DeployEnv)
	}
	return resp, nil
}

// Heartbeat publishes updated live capacity and labels for a registered worker.
func (c *Client) Heartbeat(ctx context.Context, workerID string, labels WorkerLabels, slots int) error {
	return c.postJSON(ctx, HeartbeatPath, HeartbeatRequest{
		WorkerID:  workerID,
		DeployEnv: c.DeployEnv,
		Slots:     slots,
		Labels:    labels.Map(),
	}, nil)
}

// Unregister deregisters the worker cleanly on daemon shutdown.
func (c *Client) Unregister(ctx context.Context, workerID string) error {
	return c.postJSON(ctx, UnregisterPath, map[string]string{
		"worker_id":  workerID,
		"deploy_env": c.DeployEnv,
	}, nil)
}

// VerifyAssignment performs client-side defense-in-depth validation before
// executing an assigned Hatchet step so a misrouted prod step can never run
// on a dev worker (or vice versa), and a step this worker's gate or headroom
// cannot take is never started here.
func VerifyAssignment(labels WorkerLabels, a Assignment) (MatchResult, error) {
	res := Match(labels, a.Requirements)
	if !res.Allowed {
		return res, fmt.Errorf("%w: run=%s step=%s: %s", ErrStepRefused, a.RunID, a.StepID, res.Reason)
	}
	return res, nil
}

// sortedKeys returns m's keys, sorted, so a refusal or a rendered label map
// is deterministic.
func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
