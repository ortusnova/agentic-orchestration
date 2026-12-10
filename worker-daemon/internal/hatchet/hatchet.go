// Package hatchet integrates worker-daemon with Hatchet v1 over Pomerium
// downstream_mtls, advertising host capability and sticky affinity labels
// (deploy_env, nested, gpu, cpu, mem_gib, disk_gib) and enforcing strict
// deploy_env isolation so dev workers can never claim prod steps.
package hatchet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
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

// WorkerLabels captures the structured capability and affinity labels a
// worker advertises to Hatchet.
type WorkerLabels struct {
	DeployEnv string            `json:"deploy_env"`
	WorkerID  string            `json:"worker_id"`
	OS        string            `json:"os"`
	Arch      string            `json:"arch"`
	Nested    bool              `json:"nested"`
	GPU       string            `json:"gpu"`
	CPU       int               `json:"cpu"`
	MemGiB    int               `json:"mem_gib"`
	DiskGiB   int               `json:"disk_gib"`
	Sticky    bool              `json:"sticky"`
	Extra     map[string]string `json:"extra,omitempty"`
}

// BuildLabels computes the authoritative capability labels for this worker
// from its validated Config and live hostinfo.Snapshot, honoring reserves,
// disk floors, and explicit Smolvm.Nested overrides.
func BuildLabels(cfg config.Config, snap hostinfo.Snapshot) WorkerLabels {
	nested := snap.Nested
	if cfg.Smolvm.Nested != nil {
		nested = *cfg.Smolvm.Nested
	}
	freeCPU := max(0, int(math.Floor(snap.CPUs-cfg.Reserve.CPU+1e-9)))
	freeMem := max(0, int(math.Floor(snap.MemAvailableGiB-cfg.ReserveMemGiB()+1e-9)))
	freeDisk := max(0, int(math.Floor(snap.DiskAvailableGiB-cfg.FloorDiskGiB()+1e-9)))

	gpu := "none"
	sticky := false
	var extra map[string]string
	if cfg.Hatchet != nil {
		if cfg.Hatchet.GPU != "" {
			gpu = cfg.Hatchet.GPU
		}
		sticky = cfg.Hatchet.Sticky
		if len(cfg.Hatchet.ExtraLabels) > 0 {
			extra = make(map[string]string, len(cfg.Hatchet.ExtraLabels))
			for k, v := range cfg.Hatchet.ExtraLabels {
				if !reservedLabelKey(k) {
					extra[k] = v
				}
			}
		}
	}
	return WorkerLabels{
		DeployEnv: cfg.DeployEnv,
		WorkerID:  cfg.WorkerID,
		OS:        snap.OS,
		Arch:      snap.Arch,
		Nested:    nested,
		GPU:       gpu,
		CPU:       freeCPU,
		MemGiB:    freeMem,
		DiskGiB:   freeDisk,
		Sticky:    sticky,
		Extra:     extra,
	}
}

func reservedLabelKey(k string) bool {
	switch k {
	case "deploy_env", "worker_id", "os", "arch", "nested", "gpu", "cpu", "mem_gib", "disk_gib", "sticky":
		return true
	}
	return false
}

// Map renders Hatchet worker affinity labels (string and int values).
func (l WorkerLabels) Map() map[string]any {
	m := map[string]any{
		"deploy_env": l.DeployEnv,
		"worker_id":  l.WorkerID,
		"os":         l.OS,
		"arch":       l.Arch,
		"nested":     fmt.Sprintf("%t", l.Nested),
		"gpu":        l.GPU,
		"cpu":        l.CPU,
		"mem_gib":    l.MemGiB,
		"disk_gib":   l.DiskGiB,
		"sticky":     fmt.Sprintf("%t", l.Sticky),
	}
	for k, v := range l.Extra {
		if _, reserved := m[k]; !reserved {
			m[k] = v
		}
	}
	return m
}

// StepRequirements declares the scheduling and isolation requirements of a
// Hatchet workflow step.
type StepRequirements struct {
	DeployEnv string `json:"deploy_env"`
	// WorkstreamID names the workstream, for logs and events.
	WorkstreamID      string            `json:"workstream_id,omitempty"`
	Nested            bool              `json:"nested,omitempty"`
	GPU               string            `json:"gpu,omitempty"`
	MinCPU            int               `json:"min_cpu,omitempty"`
	MinMemGiB         int               `json:"min_mem_gib,omitempty"`
	MinDiskGiB        int               `json:"min_disk_gib,omitempty"`
	PreferredWorkerID string            `json:"preferred_worker_id,omitempty"`
	StickyRequired    bool              `json:"sticky_required,omitempty"`
	RequiredLabels    map[string]string `json:"required_labels,omitempty"`
	// Raw is the step's payload decoded loosely, for the handler.
	Raw map[string]any `json:"-"`
}

// MatchResult describes whether a worker can claim a step and whether sticky
// host affinity was satisfied.
type MatchResult struct {
	Allowed   bool
	StickyHit bool
	Reason    string
}

// Match evaluates whether a worker advertising labels may claim a step with
// req. Enforces strict deploy_env isolation: a dev worker can never claim a
// prod step, and a prod worker refuses unlabeled or non-prod steps.
func Match(labels WorkerLabels, req StepRequirements) MatchResult {
	if req.DeployEnv == "" {
		return MatchResult{Allowed: false, Reason: "step omits required deploy_env"}
	}
	if labels.DeployEnv == "" {
		return MatchResult{Allowed: false, Reason: "worker declares no deploy_env"}
	}
	if labels.DeployEnv != req.DeployEnv {
		return MatchResult{
			Allowed: false,
			Reason:  fmt.Sprintf("deploy_env mismatch: worker=%q step=%q", labels.DeployEnv, req.DeployEnv),
		}
	}
	if req.Nested && !labels.Nested {
		return MatchResult{Allowed: false, Reason: "step requires nested=true"}
	}
	if req.GPU != "" {
		if req.GPU == "any" {
			if labels.GPU == "" || labels.GPU == "none" {
				return MatchResult{Allowed: false, Reason: "step requires a GPU worker"}
			}
		} else if labels.GPU != req.GPU {
			return MatchResult{Allowed: false, Reason: fmt.Sprintf("gpu mismatch: worker=%q step=%q", labels.GPU, req.GPU)}
		}
	}
	if req.MinCPU > 0 && labels.CPU < req.MinCPU {
		return MatchResult{Allowed: false, Reason: fmt.Sprintf("insufficient cpu: have=%d need=%d", labels.CPU, req.MinCPU)}
	}
	if req.MinMemGiB > 0 && labels.MemGiB < req.MinMemGiB {
		return MatchResult{Allowed: false, Reason: fmt.Sprintf("insufficient mem_gib: have=%d need=%d", labels.MemGiB, req.MinMemGiB)}
	}
	if req.MinDiskGiB > 0 && labels.DiskGiB < req.MinDiskGiB {
		return MatchResult{Allowed: false, Reason: fmt.Sprintf("insufficient disk_gib: have=%d need=%d", labels.DiskGiB, req.MinDiskGiB)}
	}
	for k, want := range req.RequiredLabels {
		if got, ok := labels.Extra[k]; !ok || got != want {
			return MatchResult{Allowed: false, Reason: fmt.Sprintf("missing required label %s=%s", k, want)}
		}
	}
	stickyHit := labels.Sticky && req.PreferredWorkerID != "" && labels.WorkerID == req.PreferredWorkerID
	if req.StickyRequired && req.PreferredWorkerID != "" && labels.WorkerID != req.PreferredWorkerID {
		return MatchResult{
			Allowed: false,
			Reason:  fmt.Sprintf("sticky worker required: want=%q have=%q", req.PreferredWorkerID, labels.WorkerID),
		}
	}
	return MatchResult{Allowed: true, StickyHit: stickyHit}
}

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
// on a dev worker (or vice versa).
func VerifyAssignment(labels WorkerLabels, a Assignment) (MatchResult, error) {
	res := Match(labels, a.Requirements)
	if !res.Allowed {
		return res, fmt.Errorf("%w: run=%s step=%s: %s", ErrStepRefused, a.RunID, a.StepID, res.Reason)
	}
	return res, nil
}
