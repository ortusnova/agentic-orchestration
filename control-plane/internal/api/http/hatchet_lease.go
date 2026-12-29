package apihttp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/orchestrator"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	// SessionModeInteractive tags interactive session telemetry, broker state,
	// and acp-gateway provider catalogs.
	SessionModeInteractive = "interactive"

	// HatchetWorkflowSandboxLease is the canonical Hatchet v1 workflow name for
	// durable interactive sandbox session leases (step "sandbox-lease" -> action
	// "interactive:sandbox-lease").
	HatchetWorkflowSandboxLease = "interactive"

	// LeaseBackendGVisor is the default non-nested sandbox backend.
	LeaseBackendGVisor = "gvisor"
	// LeaseBackendSmolvm is the nested microVM sandbox backend.
	LeaseBackendSmolvm = "smolvm"

	hatchetComparatorEqual    = "EQUAL"
	hatchetComparatorNotEqual = "NOT_EQUAL"
)

// InteractiveSessionError is a structured domain/transport error mapped cleanly
// to HTTP JSON responses and ACP JSON-RPC 2.0 errors.
type InteractiveSessionError struct {
	Status  int
	Code    string
	Message string
	Extra   map[string]any
}

// Error implements error.
func (e *InteractiveSessionError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Payload returns the JSON-serializable detail map for HTTP/JSON-RPC error responses.
func (e *InteractiveSessionError) Payload() map[string]any {
	out := map[string]any{
		"code":    e.Code,
		"message": e.Message,
	}
	for k, v := range e.Extra {
		if k != "code" && k != "message" {
			out[k] = v
		}
	}
	return out
}

func newSessionError(status int, code, message string) *InteractiveSessionError {
	return &InteractiveSessionError{
		Status:  status,
		Code:    code,
		Message: message,
	}
}

// LeaseDesiredWorkerLabel represents one Hatchet v1 scalar worker affinity
// predicate (matching Hatchet v1 REST desiredWorkerLabels).
type LeaseDesiredWorkerLabel struct {
	StrValue   *string `json:"strValue,omitempty"`
	IntValue   *int32  `json:"intValue,omitempty"`
	Required   bool    `json:"required"`
	Comparator string  `json:"comparator"`
	Weight     *int32  `json:"weight,omitempty"`
}

// LeasePlacement captures orthogonal, deployment-agnostic capability predicates
// used to schedule an interactive sandbox lease on any matching worker-daemon.
type LeasePlacement struct {
	DeployEnv         string            `json:"deploy_env,omitempty"`
	Nested            bool              `json:"nested"`
	Backend           string            `json:"backend"`
	WorkClass         string            `json:"workclass,omitempty"`
	Packs             []string          `json:"packs,omitempty"`
	WarmBaselines     []string          `json:"warm_baselines,omitempty"`
	LocalCoWHost      string            `json:"local_cow_host,omitempty"`
	ExtraLabels       map[string]string `json:"extra_labels,omitempty"`
	PreferredWorkerID string            `json:"preferred_worker_id,omitempty"`
}

// BuildLeasePlacement derives capability-only placement predicates from a
// validated filespolicy result, optional workclass catalog, and requested
// runtime capabilities. Never injects hardcoded hostnames.
func BuildLeasePlacement(
	deployEnv string,
	catalog *workclass.Catalog,
	validated *filespolicy.ValidateBindingsResult,
	packs []string,
	warmBaselines []string,
	preferredWorkerID string,
) LeasePlacement {
	nested := false
	backend := LeaseBackendGVisor
	wcID := ""
	if validated != nil {
		nested = validated.Nested
		wcID = strings.TrimSpace(validated.WorkClass)
		if strings.TrimSpace(validated.Backend) != "" {
			backend = strings.TrimSpace(validated.Backend)
		}
	}
	if nested {
		backend = LeaseBackendSmolvm
	} else if backend == "" {
		backend = LeaseBackendGVisor
	}

	reqPacks := cleanSortedUnique(packs)
	reqBaselines := cleanSortedUnique(warmBaselines)

	// If a workclass is configured in the catalog and mandates dev/VM proof or
	// specific nested packs, preserve its canonical ID for worker routing.
	if wcID != "" && catalog != nil {
		if wc, ok := catalog.Get(wcID); ok {
			wcID = wc.ID
		}
	}

	return LeasePlacement{
		DeployEnv:         strings.TrimSpace(deployEnv),
		Nested:            nested,
		Backend:           backend,
		WorkClass:         wcID,
		Packs:             reqPacks,
		WarmBaselines:     reqBaselines,
		PreferredWorkerID: strings.TrimSpace(preferredWorkerID),
	}
}

// DesiredWorkerLabels renders Hatchet v1 desiredWorkerLabels predicates from p.
func (p LeasePlacement) DesiredWorkerLabels() map[string]LeaseDesiredWorkerLabel {
	out := make(map[string]LeaseDesiredWorkerLabel)
	reqStr := func(key, val, comp string) {
		v := val
		out[key] = LeaseDesiredWorkerLabel{
			StrValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}

	if env := strings.TrimSpace(p.DeployEnv); env != "" {
		reqStr("deploy_env", env, hatchetComparatorEqual)
	}
	reqStr("pressure_gate_open", "true", hatchetComparatorEqual)

	if p.Nested || strings.TrimSpace(p.LocalCoWHost) != "" {
		reqStr("nested", "true", hatchetComparatorEqual)
		reqStr("backend", LeaseBackendSmolvm, hatchetComparatorEqual)
	} else {
		backend := strings.TrimSpace(p.Backend)
		if backend == "" {
			backend = LeaseBackendGVisor
		}
		reqStr("backend", backend, hatchetComparatorEqual)
	}
	if cowHost := strings.ToLower(strings.TrimSpace(p.LocalCoWHost)); cowHost != "" {
		reqStr("local_cow", "true", hatchetComparatorEqual)
		reqStr("local_cow_host", cowHost, hatchetComparatorEqual)
	}

	if wc := strings.TrimSpace(p.WorkClass); wc != "" {
		reqStr("workclass", wc, hatchetComparatorEqual)
	}

	for _, img := range cleanSortedUnique(p.Packs) {
		if key := leasePackLabelKey(img); key != "" {
			reqStr(key, "true", hatchetComparatorEqual)
		}
	}

	for _, raw := range cleanSortedUnique(p.WarmBaselines) {
		name, wantHash, hasEq := strings.Cut(raw, "=")
		key := leaseBaselineLabelKey(name)
		if key == "" {
			continue
		}
		wantHash = strings.TrimSpace(wantHash)
		if hasEq && wantHash != "" {
			reqStr(key, wantHash, hatchetComparatorEqual)
		} else {
			reqStr(key, "", hatchetComparatorNotEqual)
		}
	}

	extraKeys := make([]string, 0, len(p.ExtraLabels))
	for k := range p.ExtraLabels {
		extraKeys = append(extraKeys, k)
	}
	slices.Sort(extraKeys)
	for _, k := range extraKeys {
		cleanKey := strings.TrimSpace(k)
		cleanVal := strings.TrimSpace(p.ExtraLabels[k])
		if cleanKey == "" || cleanVal == "" {
			continue
		}
		if _, reserved := out[cleanKey]; reserved {
			continue
		}
		reqStr(cleanKey, cleanVal, hatchetComparatorEqual)
	}

	// Optional soft stickiness for resuming a previously placed session.
	if workerID := strings.TrimSpace(p.PreferredWorkerID); workerID != "" {
		v := workerID
		weight := int32(100)
		out["worker_id"] = LeaseDesiredWorkerLabel{
			StrValue:   &v,
			Required:   false,
			Comparator: hatchetComparatorEqual,
			Weight:     &weight,
		}
	}

	return out
}

// LeaseSpec describes the Hatchet interactive:sandbox-lease trigger input.
type LeaseSpec struct {
	SessionID           string                         `json:"session_id"`
	Principal           string                         `json:"principal"`
	Profile             string                         `json:"profile"`
	WorkClass           string                         `json:"workclass,omitempty"`
	DeployEnv           string                         `json:"deploy_env,omitempty"`
	Nested              bool                           `json:"nested"`
	WorkspaceURI        string                         `json:"workspace_uri,omitempty"`
	Bindings            []filespolicy.ValidatedBinding `json:"bindings,omitempty"`
	ForgeRepos          []ForgeRepoSpec                `json:"forge_repos,omitempty"`
	Model               string                         `json:"model,omitempty"`
	CapabilityGrantID   string                         `json:"capability_grant_id,omitempty"`
	IdleTimeoutSeconds  int                            `json:"idle_timeout_seconds,omitempty"`
	ResumeCheckpointRef string                         `json:"resume_checkpoint_ref,omitempty"`
	PreferredWorkerID   string                         `json:"preferred_worker_id,omitempty"`
	SessionMode         string                         `json:"session_mode,omitempty"`
	Placement           LeasePlacement                 `json:"placement"`
}

// LeaseHandle is returned by StartLease / ResumeLease.
type LeaseHandle struct {
	HatchetRunID string `json:"hatchet_run_id"`
	SandboxID    string `json:"sandbox_id"`
	Backend      string `json:"backend"`
	WorkerID     string `json:"worker_id"`
	BrokerURL    string `json:"broker_url,omitempty"`
	ACPSessionID string `json:"acp_session_id,omitempty"`
	WarmPool     bool   `json:"warm_pool"`
}

// CheckpointResult is returned by CheckpointLease / StopLease.
type CheckpointResult struct {
	CheckpointRef string `json:"checkpoint_ref"`
	Hibernated    bool   `json:"hibernated"`
	BytesSynced   int64  `json:"bytes_synced"`
}

// LeaseRunStatus summarizes the live Hatchet v1 status of a sandbox lease run.
type LeaseRunStatus struct {
	RunID         string         `json:"run_id"`
	Status        string         `json:"status"`
	WorkerID      string         `json:"worker_id,omitempty"`
	CheckpointRef string         `json:"checkpoint_ref,omitempty"`
	Output        map[string]any `json:"output,omitempty"`
}

// HatchetLeaseClient abstracts Hatchet v1 interactive:sandbox-lease lifecycle
// operations so control-plane session management stays decoupled from transport.
type HatchetLeaseClient interface {
	StartLease(ctx context.Context, spec LeaseSpec) (LeaseHandle, error)
	CheckpointLease(ctx context.Context, sessionID, hatchetRunID string, hibernate bool) (CheckpointResult, error)
	ResumeLease(ctx context.Context, spec LeaseSpec, checkpointRef string) (LeaseHandle, error)
	StopLease(ctx context.Context, sessionID, hatchetRunID, reason string) (CheckpointResult, error)
	GetLeaseStatus(ctx context.Context, hatchetRunID string) (LeaseRunStatus, error)
	Close() error
}

// HTTPHatchetLeaseConfig configures HTTPHatchetLeaseClient against Hatchet v1's
// REST API (/api/v1/stable/tenants/{tenant}/...).
type HTTPHatchetLeaseConfig struct {
	BaseURL      string
	Tenant       string
	Token        string
	TokenFile    string
	DeployEnv    string
	WorkflowName string
	HTTPClient   *http.Client
	Timeout      time.Duration
}

// HTTPHatchetLeaseClient implements HatchetLeaseClient by delegating Hatchet v1
// REST calls to the canonical orchestrator.HatchetClient adapter:
//   - POST /api/v1/stable/tenants/{tenant}/workflow-runs/trigger
//   - GET  /api/v1/stable/workflow-runs/{run}
//   - POST /api/v1/stable/tenants/{tenant}/tasks/cancel
type HTTPHatchetLeaseClient struct {
	orch         *orchestrator.HatchetClient
	deployEnv    string
	workflowName string
}

// NewHTTPHatchetLeaseClient validates cfg and constructs an HTTPHatchetLeaseClient.
func NewHTTPHatchetLeaseClient(cfg HTTPHatchetLeaseConfig) (*HTTPHatchetLeaseClient, error) {
	orch, err := orchestrator.NewHatchetClient(orchestrator.HatchetConfig{
		BaseURL:    cfg.BaseURL,
		Tenant:     cfg.Tenant,
		Token:      cfg.Token,
		TokenFile:  cfg.TokenFile,
		HTTPClient: cfg.HTTPClient,
		Timeout:    cfg.Timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("hatchet lease: %w", err)
	}
	wf := strings.TrimSpace(cfg.WorkflowName)
	if wf == "" {
		wf = HatchetWorkflowSandboxLease
	}
	return &HTTPHatchetLeaseClient{
		orch:         orch,
		deployEnv:    strings.TrimSpace(cfg.DeployEnv),
		workflowName: wf,
	}, nil
}

// Close releases any idle transport resources.
func (c *HTTPHatchetLeaseClient) Close() error {
	if c != nil && c.orch != nil {
		return c.orch.Close()
	}
	return nil
}

// ListWorkers returns active workers registered with Hatchet so workspace
// capability discovery can check for online Tier 2 local CoW smolvm workers.
func (c *HTTPHatchetLeaseClient) ListWorkers(ctx context.Context) ([]ports.WorkerInfo, error) {
	if c == nil || c.orch == nil {
		return nil, nil
	}
	return c.orch.ListWorkers(ctx)
}

// StartLease triggers a new Hatchet v1 interactive:sandbox-lease workflow run
// with capability-only DesiredWorkerLabels.
func (c *HTTPHatchetLeaseClient) StartLease(ctx context.Context, spec LeaseSpec) (LeaseHandle, error) {
	if c == nil || c.orch == nil {
		return LeaseHandle{}, newSessionError(http.StatusBadGateway, "hatchet_unconfigured", "hatchet lease client is not configured")
	}
	placement := spec.Placement
	if placement.DeployEnv == "" {
		placement.DeployEnv = spec.DeployEnv
	}
	if placement.DeployEnv == "" {
		placement.DeployEnv = c.deployEnv
	}
	if spec.Nested {
		placement.Nested = true
		placement.Backend = LeaseBackendSmolvm
	} else if placement.Backend == "" {
		placement.Backend = LeaseBackendGVisor
	}
	if placement.WorkClass == "" {
		placement.WorkClass = strings.TrimSpace(spec.WorkClass)
	}
	if placement.PreferredWorkerID == "" {
		placement.PreferredWorkerID = strings.TrimSpace(spec.PreferredWorkerID)
	}

	desiredLabels := placement.DesiredWorkerLabels()
	sessionMode := strings.TrimSpace(spec.SessionMode)
	if sessionMode == "" {
		sessionMode = SessionModeInteractive
	}

	input := map[string]any{
		"session_id":            spec.SessionID,
		"principal":             spec.Principal,
		"profile":               spec.Profile,
		"workclass":             placement.WorkClass,
		"deploy_env":            placement.DeployEnv,
		"nested":                placement.Nested,
		"backend":               placement.Backend,
		"workspace_uri":         spec.WorkspaceURI,
		"bindings":              spec.Bindings,
		"model":                 spec.Model,
		"capability_grant_id":   spec.CapabilityGrantID,
		"idle_timeout_seconds":  spec.IdleTimeoutSeconds,
		"session_mode":          sessionMode,
		"desired_worker_labels": desiredLabels,
	}
	if spec.ResumeCheckpointRef != "" {
		input["resume_checkpoint_ref"] = spec.ResumeCheckpointRef
	}
	if len(spec.ForgeRepos) > 0 {
		input["forge_repos"] = spec.ForgeRepos
	}
	if len(placement.Packs) > 0 {
		input["required_packs"] = placement.Packs
	}
	if len(placement.WarmBaselines) > 0 {
		input["required_baselines"] = placement.WarmBaselines
	}
	if placement.PreferredWorkerID != "" {
		input["preferred_worker_id"] = placement.PreferredWorkerID
	}

	additionalMeta := map[string]string{
		"session_id":   spec.SessionID,
		"principal":    spec.Principal,
		"profile":      spec.Profile,
		"session_mode": sessionMode,
		"backend":      placement.Backend,
	}
	if placement.DeployEnv != "" {
		additionalMeta["deploy_env"] = placement.DeployEnv
	}
	if placement.WorkClass != "" {
		additionalMeta["workclass"] = placement.WorkClass
	}

	workflowName := c.workflowName
	if workflowName == HatchetWorkflowSandboxLease {
		switch placement.Backend {
		case LeaseBackendGVisor, LeaseBackendSmolvm:
			workflowName = HatchetWorkflowSandboxLease + "-" + placement.Backend
		}
	}

	var tenantID string
	if tid, err := tenantIDFromContext(ctx); err == nil && !tid.IsEmpty() {
		tenantID = string(tid)
		input["tenant_id"] = tenantID
	}

	triggerReq := ports.WorkflowTriggerRequest{
		WorkflowName:        workflowName,
		TenantID:            tenantID,
		Input:               input,
		AdditionalMetadata:  additionalMeta,
		DesiredWorkerLabels: toPortWorkerLabels(desiredLabels),
	}

	receipt, respMap, err := c.orch.TriggerWorkflowRaw(ctx, triggerReq)
	// If backend-scoped smolvm workflow is not yet registered on host workers,
	// fall back to base interactive workflow cleanly during rolling upgrades.
	if err != nil && workflowName == HatchetWorkflowSandboxLease+"-"+LeaseBackendSmolvm {
		if httpErr, ok := errors.AsType[*orchestrator.HTTPError](err); ok && (httpErr.StatusCode == http.StatusNotFound || httpErr.StatusCode >= http.StatusInternalServerError) {
			triggerReq.WorkflowName = HatchetWorkflowSandboxLease
			receipt, respMap, err = c.orch.TriggerWorkflowRaw(ctx, triggerReq)
		}
	}
	if err != nil {
		return LeaseHandle{}, mapOrchestratorErr(err)
	}

	runID := receipt.RunID
	if runID == "" {
		return LeaseHandle{}, newSessionError(http.StatusBadGateway, "hatchet_invalid_response", "Hatchet trigger response omitted workflow_run_id")
	}
	backend := receipt.Backend
	if backend == "" {
		backend = placement.Backend
	}
	sandboxID := extractFirstString(respMap, "sandbox_id", "run.output.sandbox_id")
	if sandboxID == "" {
		sandboxID = "sb-" + backend + "-" + randomHexToken(4)
	}
	acpSessionID := extractFirstString(respMap, "acp_session_id", "run.output.acp_session_id")
	if acpSessionID == "" {
		acpSessionID = spec.SessionID
	}
	workerID := extractFirstString(respMap, "worker_id", "run.workerId", "run.output.worker_id")
	brokerURL := extractFirstString(respMap, "broker_url", "run.output.broker_url")
	warmPool := !placement.Nested
	if wp, ok := respMap["warm_pool"].(bool); ok {
		warmPool = wp
	}

	return LeaseHandle{
		HatchetRunID: runID,
		SandboxID:    sandboxID,
		Backend:      backend,
		WorkerID:     workerID,
		BrokerURL:    brokerURL,
		ACPSessionID: acpSessionID,
		WarmPool:     warmPool,
	}, nil
}

// GetLeaseStatus fetches the current status of a Hatchet v1 workflow run via
// GET /api/v1/stable/workflow-runs/{run}.
func (c *HTTPHatchetLeaseClient) GetLeaseStatus(ctx context.Context, hatchetRunID string) (LeaseRunStatus, error) {
	if c == nil || c.orch == nil {
		return LeaseRunStatus{}, newSessionError(http.StatusBadGateway, "hatchet_unconfigured", "hatchet lease client is not configured")
	}
	st, err := c.orch.GetRunStatus(ctx, hatchetRunID)
	if err != nil {
		return LeaseRunStatus{}, mapOrchestratorErr(err)
	}

	return LeaseRunStatus{
		RunID:         firstNonEmpty(st.RunID, strings.TrimSpace(hatchetRunID)),
		Status:        st.Status,
		WorkerID:      st.WorkerID,
		CheckpointRef: extractFirstString(st.Output, "checkpoint_ref"),
		Output:        st.Output,
	}, nil
}

// CheckpointLease checkpoints a running interactive lease. When hibernate is
// true, it cancels the Hatchet v1 task via
// POST /api/v1/stable/tenants/{tenant}/tasks/cancel so the worker flushes
// its workspace checkpoint and releases the sandbox. When hibernate is false,
// it inspects GET /api/v1/stable/workflow-runs/{run}.
func (c *HTTPHatchetLeaseClient) CheckpointLease(ctx context.Context, sessionID, hatchetRunID string, hibernate bool) (CheckpointResult, error) {
	if c == nil || c.orch == nil {
		return CheckpointResult{}, newSessionError(http.StatusBadGateway, "hatchet_unconfigured", "hatchet lease client is not configured")
	}
	runID := strings.TrimSpace(hatchetRunID)
	if !isSafePathSegment(runID) {
		return CheckpointResult{}, newSessionError(http.StatusBadRequest, "invalid_hatchet_run_id", "invalid Hatchet workflow run ID")
	}

	if hibernate {
		respMap, err := c.orch.CancelRunRaw(ctx, runID)
		if err != nil {
			return CheckpointResult{}, mapOrchestratorErr(err)
		}
		ref := extractFirstString(respMap, "checkpoint_ref", "output.checkpoint_ref")
		if ref == "" {
			ref = fmt.Sprintf("ckpt-%s-%s", sessionID, randomHexToken(4))
		}
		return CheckpointResult{
			CheckpointRef: ref,
			Hibernated:    true,
			BytesSynced:   extractInt64(respMap, "bytes_synced"),
		}, nil
	}

	runStatus, err := c.GetLeaseStatus(ctx, runID)
	if err != nil {
		return CheckpointResult{}, err
	}
	ref := runStatus.CheckpointRef
	if ref == "" {
		ref = fmt.Sprintf("ckpt-%s-%s", sessionID, randomHexToken(4))
	}
	return CheckpointResult{
		CheckpointRef: ref,
		Hibernated:    false,
		BytesSynced:   extractInt64(runStatus.Output, "bytes_synced"),
	}, nil
}

// ResumeLease starts a new Hatchet v1 interactive:sandbox-lease run referencing
// checkpointRef for workspace restoration.
func (c *HTTPHatchetLeaseClient) ResumeLease(ctx context.Context, spec LeaseSpec, checkpointRef string) (LeaseHandle, error) {
	spec.ResumeCheckpointRef = strings.TrimSpace(checkpointRef)
	return c.StartLease(ctx, spec)
}

// StopLease cancels the active Hatchet v1 interactive:sandbox-lease task via
// POST /api/v1/stable/tenants/{tenant}/tasks/cancel.
func (c *HTTPHatchetLeaseClient) StopLease(ctx context.Context, sessionID, hatchetRunID, reason string) (CheckpointResult, error) {
	if c == nil || c.orch == nil {
		return CheckpointResult{}, newSessionError(http.StatusBadGateway, "hatchet_unconfigured", "hatchet lease client is not configured")
	}
	respMap, err := c.orch.CancelRunRaw(ctx, hatchetRunID)
	if err != nil {
		if httpErr, ok := errors.AsType[*orchestrator.HTTPError](err); ok && httpErr.StatusCode == http.StatusNotFound {
			// Already finished or gone in Hatchet; treat stop as idempotent.
			return CheckpointResult{Hibernated: false}, nil
		}
		return CheckpointResult{}, mapOrchestratorErr(err)
	}
	return CheckpointResult{
		CheckpointRef: extractFirstString(respMap, "checkpoint_ref", "output.checkpoint_ref"),
		Hibernated:    false,
		BytesSynced:   extractInt64(respMap, "bytes_synced"),
	}, nil
}

func toPortWorkerLabels(in map[string]LeaseDesiredWorkerLabel) map[string]ports.WorkerLabelPredicate {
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

func mapOrchestratorErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, orchestrator.ErrInvalidRunID) {
		return newSessionError(http.StatusBadRequest, "invalid_hatchet_run_id", "invalid Hatchet workflow run ID")
	}
	if errors.Is(err, orchestrator.ErrUnreachable) {
		slog.Error("orchestrator unreachable", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		return newSessionError(http.StatusBadGateway, "hatchet_unreachable", "orchestrator service unavailable")
	}
	if errors.Is(err, orchestrator.ErrResponseRead) {
		slog.Error("orchestrator response read failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		return newSessionError(http.StatusBadGateway, "hatchet_read_error", "failed reading orchestrator response")
	}
	if httpErr, ok := errors.AsType[*orchestrator.HTTPError](err); ok {
		slog.Error("orchestrator returned HTTP error",
			slog.Int("status", httpErr.StatusCode),
			slog.String("error", defaultErrorRedactor.Scrub(httpErr.Message)),
		)
		return newSessionError(http.StatusBadGateway, "hatchet_error", "orchestrator request failed")
	}
	slog.Error("orchestrator error", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
	return newSessionError(http.StatusBadGateway, "hatchet_error", "orchestrator request failed")
}

// LocalLeaseEvent records one operation invoked on LocalHatchetLeaseClient.
type LocalLeaseEvent struct {
	Op            string
	SessionID     string
	HatchetRunID  string
	CheckpointRef string
	Hibernate     bool
	Reason        string
	Spec          LeaseSpec
	Handle        LeaseHandle
}

// LocalHatchetLeaseClient is an in-process, capability-only Hatchet lease
// simulator for single-box local/dev runs and tests. Never uses personal hostnames.
type LocalHatchetLeaseClient struct {
	mu     sync.Mutex
	seq    int
	events []LocalLeaseEvent
	runs   map[string]LeaseRunStatus
}

// NewLocalHatchetLeaseClient constructs an empty LocalHatchetLeaseClient.
func NewLocalHatchetLeaseClient() *LocalHatchetLeaseClient {
	return &LocalHatchetLeaseClient{
		runs: make(map[string]LeaseRunStatus),
	}
}

// Events returns a snapshot copy of all recorded lease operations.
func (l *LocalHatchetLeaseClient) Events() []LocalLeaseEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// Close is a no-op for the in-memory local client.
func (l *LocalHatchetLeaseClient) Close() error { return nil }

// StartLease allocates a local simulated sandbox lease using capability-only pool names.
func (l *LocalHatchetLeaseClient) StartLease(_ context.Context, spec LeaseSpec) (LeaseHandle, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	backend := LeaseBackendGVisor
	workerPool := "gvisor-pool"
	if spec.Nested {
		backend = LeaseBackendSmolvm
		workerPool = "smolvm-pool"
	}
	workerID := strings.TrimSpace(spec.PreferredWorkerID)
	if workerID == "" {
		workerID = workerPool
	}
	acpID := strings.TrimSpace(spec.SessionID)
	if acpID == "" {
		acpID = fmt.Sprintf("acp-%d", l.seq)
	}
	handle := LeaseHandle{
		HatchetRunID: fmt.Sprintf("local-hrun-%d", l.seq),
		SandboxID:    fmt.Sprintf("local-sb-%s-%d", backend, l.seq),
		Backend:      backend,
		WorkerID:     workerID,
		ACPSessionID: acpID,
		WarmPool:     !spec.Nested,
	}
	l.runs[handle.HatchetRunID] = LeaseRunStatus{
		RunID:    handle.HatchetRunID,
		Status:   "RUNNING",
		WorkerID: handle.WorkerID,
	}
	l.events = append(l.events, LocalLeaseEvent{
		Op:           "start",
		SessionID:    spec.SessionID,
		HatchetRunID: handle.HatchetRunID,
		Spec:         spec,
		Handle:       handle,
	})
	return handle, nil
}

// CheckpointLease records a local checkpoint (and optional hibernation).
func (l *LocalHatchetLeaseClient) CheckpointLease(_ context.Context, sessionID, hatchetRunID string, hibernate bool) (CheckpointResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	ref := fmt.Sprintf("ckpt-%s-%d", sessionID, l.seq)
	if st, ok := l.runs[hatchetRunID]; ok {
		st.CheckpointRef = ref
		if hibernate {
			st.Status = "CANCELLED"
		}
		l.runs[hatchetRunID] = st
	}
	l.events = append(l.events, LocalLeaseEvent{
		Op:            "checkpoint",
		SessionID:     sessionID,
		HatchetRunID:  hatchetRunID,
		CheckpointRef: ref,
		Hibernate:     hibernate,
	})
	return CheckpointResult{
		CheckpointRef: ref,
		Hibernated:    hibernate,
	}, nil
}

// ResumeLease starts a fresh local lease carrying checkpointRef.
func (l *LocalHatchetLeaseClient) ResumeLease(ctx context.Context, spec LeaseSpec, checkpointRef string) (LeaseHandle, error) {
	spec.ResumeCheckpointRef = checkpointRef
	handle, err := l.StartLease(ctx, spec)
	if err != nil {
		return LeaseHandle{}, err
	}
	l.mu.Lock()
	l.events = append(l.events, LocalLeaseEvent{
		Op:            "resume",
		SessionID:     spec.SessionID,
		HatchetRunID:  handle.HatchetRunID,
		CheckpointRef: checkpointRef,
		Spec:          spec,
		Handle:        handle,
	})
	l.mu.Unlock()
	return handle, nil
}

// StopLease marks the local lease stopped and returns a final checkpoint reference.
func (l *LocalHatchetLeaseClient) StopLease(_ context.Context, sessionID, hatchetRunID, reason string) (CheckpointResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seq++
	ref := fmt.Sprintf("ckpt-%s-final-%d", sessionID, l.seq)
	if st, ok := l.runs[hatchetRunID]; ok {
		st.Status = "CANCELLED"
		st.CheckpointRef = ref
		l.runs[hatchetRunID] = st
	}
	l.events = append(l.events, LocalLeaseEvent{
		Op:            "stop",
		SessionID:     sessionID,
		HatchetRunID:  hatchetRunID,
		CheckpointRef: ref,
		Reason:        reason,
	})
	return CheckpointResult{
		CheckpointRef: ref,
		Hibernated:    false,
	}, nil
}

// GetLeaseStatus returns the simulated status for hatchetRunID.
func (l *LocalHatchetLeaseClient) GetLeaseStatus(_ context.Context, hatchetRunID string) (LeaseRunStatus, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	st, ok := l.runs[hatchetRunID]
	if !ok {
		return LeaseRunStatus{}, newSessionError(http.StatusNotFound, "hatchet_run_not_found", fmt.Sprintf("lease run %q not found", hatchetRunID))
	}
	return st, nil
}

func leaseNormalizeSlug(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSep := false
	for i := range len(s) {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteByte(ch)
			lastSep = false
			continue
		}
		if !lastSep {
			b.WriteByte('_')
			lastSep = true
		}
	}
	return strings.Trim(b.String(), "_")
}

func leasePackLabelKey(image string) string {
	slug := leaseNormalizeSlug(image)
	if slug == "" {
		return ""
	}
	return "pack_" + slug
}

func leaseBaselineLabelKey(name string) string {
	slug := leaseNormalizeSlug(name)
	if slug == "" {
		return ""
	}
	return "baseline_" + slug
}

func cleanSortedUnique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func parseStrictHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not a valid http(s) URL", raw)
	}
	if u.User != nil {
		return nil, errors.New("credentials must not be embedded in URL")
	}
	return u, nil
}

func isSafePathSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return !strings.Contains(s, "..") && !strings.ContainsAny(s, `/\?#%`+" \t\r\n")
}

func resolveTokenOrFile(inline, file string) (string, error) {
	if s := strings.TrimSpace(inline); s != "" {
		return s, nil
	}
	f := strings.TrimSpace(file)
	if f == "" {
		return "", nil
	}
	b, err := os.ReadFile(f) // #nosec G304 -- operator-configured secret file path
	if err != nil {
		return "", err
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", f)
	}
	return s, nil
}

func scrubSecretValues(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	return s
}

func extractFirstString(m map[string]any, paths ...string) string {
	if m == nil {
		return ""
	}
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

func extractInt64(m map[string]any, key string) int64 {
	if m == nil {
		return 0
	}
	v, ok := m[key]
	if !ok {
		return 0
	}
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		iv, _ := n.Int64()
		return iv
	default:
		return 0
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func randomHexToken(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic("apihttp: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b)
}
