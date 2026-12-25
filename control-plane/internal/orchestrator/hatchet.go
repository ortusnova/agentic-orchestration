// Package orchestrator provides concrete ports.Orchestrator adapters for the
// control plane. HatchetClient isolates all Hatchet v1 REST transport behind
// ports.Orchestrator so HTTP handlers, story dispatchers, and workstream
// submitters never duplicate vendor HTTP plumbing.
package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

const (
	// DefaultTimeout is the default HTTP client timeout for Hatchet REST calls.
	DefaultTimeout = 15 * time.Second
	// DefaultMaxResponseBytes bounds Hatchet REST response body reads.
	DefaultMaxResponseBytes int64 = 2 << 20
	// DefaultListRunsLimit is the default maximum workflow runs returned by ListRuns.
	DefaultListRunsLimit = 50
	// MaxListRunsLimit caps the maximum workflow runs requested in one ListRuns call.
	MaxListRunsLimit = 200
)

var (
	// ErrUnreachable indicates the Hatchet REST endpoint could not be reached.
	ErrUnreachable = errors.New("orchestrator: hatchet unreachable")
	// ErrResponseRead indicates reading the Hatchet HTTP response body failed.
	ErrResponseRead = errors.New("orchestrator: failed reading hatchet response")
	// ErrInvalidRunID indicates a caller supplied an empty or unsafe workflow run ID.
	ErrInvalidRunID = errors.New("orchestrator: invalid hatchet workflow run ID")
)

// HTTPError is a structured error returned on non-2xx responses from Hatchet's
// REST API. All fields are pre-scrubbed so bearer tokens never leak into logs
// or caller responses.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Message    string
	Body       string
}

// Error implements error.
func (e *HTTPError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("hatchet API returned HTTP %d: %s", e.StatusCode, e.Message)
	}
	if e.Body != "" {
		return fmt.Sprintf("hatchet API returned HTTP %d: %s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("hatchet API returned HTTP %d", e.StatusCode)
}

// HatchetConfig configures a HatchetClient against Hatchet v1's REST API.
// Credentials stay strictly on the control plane and are scrubbed from errors.
type HatchetConfig struct {
	BaseURL          string
	Tenant           string
	Token            string
	TokenFile        string
	HTTPClient       *http.Client
	Timeout          time.Duration
	MaxResponseBytes int64
}

// HatchetClient is the canonical Hatchet v1 REST adapter implementing
// ports.Orchestrator across the control plane.
type HatchetClient struct {
	baseURL          *url.URL
	tenant           string
	token            string
	client           *http.Client
	maxResponseBytes int64
	now              func() time.Time
}

var _ ports.Orchestrator = (*HatchetClient)(nil)

// NewHatchetClient validates cfg (auto-discovering Tenant from a JWT token's
// "sub" claim when Tenant is omitted) and constructs a HatchetClient.
func NewHatchetClient(cfg HatchetConfig) (*HatchetClient, error) {
	u, err := parseStrictHTTPURL(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("hatchet url: %w", err)
	}
	tok, err := resolveTokenOrFile(cfg.Token, cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("hatchet token: %w", err)
	}
	if tok == "" {
		return nil, errors.New("hatchet token or token_file is required")
	}
	tenant := strings.TrimSpace(cfg.Tenant)
	if tenant == "" {
		tenant = ExtractTenantFromJWT(tok)
	}
	if tenant == "" {
		return nil, errors.New("hatchet tenant is required (provide Tenant or a JWT token with sub claim)")
	}
	if !isSafePathSegment(tenant) {
		return nil, fmt.Errorf("hatchet tenant %q contains invalid characters", tenant)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	maxBytes := cfg.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}
	return &HatchetClient{
		baseURL:          u,
		tenant:           tenant,
		token:            tok,
		client:           client,
		maxResponseBytes: maxBytes,
		now:              time.Now,
	}, nil
}

// ExtractTenantFromJWT extracts the Hatchet tenant identifier from the payload
// "sub" (or fallback "tenant_id") claim of a JWT API token. Returns "" when
// token is not a JWT or does not carry a tenant claim.
func ExtractTenantFromJWT(token string) string {
	token = strings.TrimSpace(token)
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[1] == "" {
		return ""
	}
	seg := strings.TrimRight(parts[1], "=")
	payload, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return ""
	}
	var claims struct {
		Sub      string `json:"sub"`
		TenantID string `json:"tenant_id"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	if sub := strings.TrimSpace(claims.Sub); sub != "" {
		return sub
	}
	return strings.TrimSpace(claims.TenantID)
}

// Tenant returns the resolved Hatchet tenant identifier.
func (c *HatchetClient) Tenant() string {
	if c == nil {
		return ""
	}
	return c.tenant
}

// SecretValues returns raw credential material held by the client so hosting
// servers can register it with response/error redactors.
func (c *HatchetClient) SecretValues() []string {
	if c == nil || c.token == "" {
		return nil
	}
	return []string{c.token}
}

// Close releases any idle HTTP transport connections.
func (c *HatchetClient) Close() error {
	if c != nil && c.client != nil {
		c.client.CloseIdleConnections()
	}
	return nil
}

// TriggerWorkflow submits a durable Hatchet v1 workflow run via
// POST /api/v1/stable/tenants/{tenant}/workflow-runs/trigger.
func (c *HatchetClient) TriggerWorkflow(ctx context.Context, req ports.WorkflowTriggerRequest) (ports.WorkflowTriggerReceipt, error) {
	receipt, _, err := c.TriggerWorkflowRaw(ctx, req)
	return receipt, err
}

// TriggerWorkflowRaw submits a durable Hatchet v1 workflow run and returns
// both the normalized receipt and the parsed JSON response body for callers
// that inspect adapter-specific output fields (e.g. interactive sandbox leases).
func (c *HatchetClient) TriggerWorkflowRaw(ctx context.Context, req ports.WorkflowTriggerRequest) (ports.WorkflowTriggerReceipt, map[string]any, error) {
	if c == nil {
		return ports.WorkflowTriggerReceipt{}, nil, errors.New("orchestrator: hatchet client is nil")
	}
	wfName := strings.TrimSpace(req.WorkflowName)
	if wfName == "" {
		return ports.WorkflowTriggerReceipt{}, nil, errors.New("orchestrator: workflow name is required")
	}

	input := make(map[string]any, len(req.Input)+1)
	maps.Copy(input, req.Input)
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID != "" {
		if _, exists := input["tenant_id"]; !exists {
			input["tenant_id"] = tenantID
		}
	}
	meta := make(map[string]string, len(req.AdditionalMetadata)+1)
	maps.Copy(meta, req.AdditionalMetadata)
	if tenantID != "" {
		meta["tenant_id"] = tenantID
	}
	body := map[string]any{
		"workflowName": wfName,
		"input":        input,
	}
	if len(meta) > 0 {
		body["additionalMetadata"] = meta
	}
	if len(req.DesiredWorkerLabels) > 0 {
		body["desiredWorkerLabels"] = req.DesiredWorkerLabels
	}
	if req.Priority > 0 {
		body["priority"] = req.Priority
	}

	var extraHdrs map[string]string
	if tp := strings.TrimSpace(req.Traceparent); tp != "" {
		extraHdrs = map[string]string{"traceparent": tp}
	}
	if rid := strings.TrimSpace(req.RequestID); rid != "" {
		if extraHdrs == nil {
			extraHdrs = map[string]string{}
		}
		extraHdrs["X-Request-ID"] = rid
	}

	respMap, err := c.doJSONMapWithHeaders(ctx, http.MethodPost, c.tenantStablePath("/workflow-runs/trigger"), body, extraHdrs)
	if err != nil {
		return ports.WorkflowTriggerReceipt{}, nil, err
	}
	receipt := ports.WorkflowTriggerReceipt{
		RunID:   firstStringField(respMap, "run.metadata.id", "metadata.id", "workflowRunId", "workflow_run_id", "run_id", "id"),
		Status:  firstStringField(respMap, "run.status", "status"),
		Backend: firstStringField(respMap, "backend", "run.output.backend"),
	}
	return receipt, respMap, nil
}

// GetRunRaw fetches the raw JSON object for GET /api/v1/stable/workflow-runs/{runID}.
func (c *HatchetClient) GetRunRaw(ctx context.Context, runID string) (map[string]any, error) {
	if c == nil {
		return nil, errors.New("orchestrator: hatchet client is nil")
	}
	cleanRunID := strings.TrimSpace(runID)
	if !isSafePathSegment(cleanRunID) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRunID, runID)
	}
	return c.doJSONMap(ctx, http.MethodGet, c.workflowRunPath(cleanRunID), nil)
}

// ListWorkersRaw fetches the raw worker row objects from GET /api/v1/tenants/{tenant}/worker.
func (c *HatchetClient) ListWorkersRaw(ctx context.Context) ([]map[string]any, error) {
	if c == nil {
		return nil, errors.New("orchestrator: hatchet client is nil")
	}
	data, err := c.doJSONAny(ctx, http.MethodGet, c.tenantV1Path("/worker"), nil)
	if err != nil {
		return nil, err
	}
	var rawRows []any
	switch v := data.(type) {
	case map[string]any:
		if rows, ok := v["rows"].([]any); ok {
			rawRows = rows
		}
	case []any:
		rawRows = v
	}
	out := make([]map[string]any, 0, len(rawRows))
	for _, item := range rawRows {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out, nil
}

// GetTaskLogTail queries Hatchet's task log endpoint best-effort, returning up
// to maxBytes of trailing log lines.
func (c *HatchetClient) GetTaskLogTail(ctx context.Context, taskID string, maxBytes int) string {
	if c == nil {
		return ""
	}
	id := strings.TrimSpace(taskID)
	if !isSafePathSegment(id) {
		return ""
	}
	if maxBytes <= 0 {
		maxBytes = 12 * 1024
	}
	logCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	for _, suffix := range []string{
		"/api/v1/stable/tasks/" + url.PathEscape(id) + "/logs?limit=100",
		"/api/v1/tasks/" + url.PathEscape(id) + "/logs?limit=100",
	} {
		u := *c.baseURL
		pathPart, queryPart, _ := strings.Cut(suffix, "?")
		u.Path = strings.TrimRight(c.baseURL.Path, "/") + pathPart
		u.RawQuery = queryPart
		raw, err := c.doJSONRawWithHeaders(logCtx, http.MethodGet, u.String(), nil, nil)
		if err != nil {
			continue
		}
		var body struct {
			Rows []struct {
				Message string `json:"message"`
			} `json:"rows"`
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			return ""
		}
		var b strings.Builder
		for _, row := range body.Rows {
			msg := strings.TrimRight(row.Message, "\r\n")
			if msg == "" {
				continue
			}
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(msg)
		}
		text := b.String()
		if len(text) > maxBytes {
			text = text[len(text)-maxBytes:]
			if nl := strings.IndexByte(text, '\n'); nl >= 0 && nl+1 < len(text) {
				text = text[nl+1:]
			}
		}
		return text
	}
	return ""
}

// RunListOptions filters ListRunsFiltered queries against Hatchet v1.
type RunListOptions struct {
	// HatchetTenant optionally overrides the Hatchet API tenant path segment
	// (for example from a per-tenant TenantHatchetMap). Defaults to c.tenant.
	HatchetTenant string
	// TenantID filters runs by additional_metadata=tenant_id:<tid> AND enforces
	// defense-in-depth post-filtering on returned runs unless SkipTenantPostFilter is set.
	TenantID             string
	SkipTenantPostFilter bool
	Status               string
	WorkflowID           string
	WorkflowName         string
	Limit                int
}

// ListRunsFiltered fetches recent workflow runs filtered by optional tenant
// additional_metadata, status, workflow ID, and workflow name, with
// defense-in-depth tenant_id post-filtering when TenantID is set.
func (c *HatchetClient) ListRunsFiltered(ctx context.Context, opts RunListOptions) ([]ports.WorkflowRunSummary, error) {
	if c == nil {
		return nil, errors.New("orchestrator: hatchet client is nil")
	}
	limit := opts.Limit
	if limit <= 0 || limit > MaxListRunsLimit {
		limit = DefaultListRunsLimit
	}
	hatchetTenant := strings.TrimSpace(opts.HatchetTenant)
	if hatchetTenant == "" {
		hatchetTenant = c.tenant
	}
	if !isSafePathSegment(hatchetTenant) {
		return nil, fmt.Errorf("orchestrator: invalid hatchet tenant %q", hatchetTenant)
	}
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(hatchetTenant) + "/workflow-runs"

	nowFn := c.now
	if nowFn == nil {
		nowFn = time.Now
	}
	q := u.Query()
	q.Set("limit", strconv.Itoa(limit))
	q.Set("since", nowFn().UTC().Add(-24*time.Hour).Format(time.RFC3339))
	q.Set("only_tasks", "false")
	tid := strings.TrimSpace(opts.TenantID)
	if tid != "" {
		q.Add("additional_metadata", "tenant_id:"+tid)
	}
	if st := strings.TrimSpace(opts.Status); st != "" {
		q.Add("statuses", strings.ToUpper(st))
	}
	if wfID := strings.TrimSpace(opts.WorkflowID); wfID != "" {
		q.Set("workflow_ids", wfID)
	}
	if wf := strings.TrimSpace(opts.WorkflowName); wf != "" {
		q.Set("workflow_name", wf)
	}
	u.RawQuery = q.Encode()

	data, err := c.doJSONAny(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	postFilterTenant := ""
	if tid != "" && !opts.SkipTenantPostFilter {
		postFilterTenant = tid
	}
	return decodeWorkflowRunSummaries(data, limit, postFilterTenant), nil
}

// GetRunStatus fetches the current status of a Hatchet v1 workflow run via
// GET /api/v1/stable/workflow-runs/{runID}.
func (c *HatchetClient) GetRunStatus(ctx context.Context, runID string) (ports.WorkflowRunStatus, error) {
	if c == nil {
		return ports.WorkflowRunStatus{}, errors.New("orchestrator: hatchet client is nil")
	}
	cleanRunID := strings.TrimSpace(runID)
	if !isSafePathSegment(cleanRunID) {
		return ports.WorkflowRunStatus{}, fmt.Errorf("%w: %q", ErrInvalidRunID, runID)
	}

	respMap, err := c.doJSONMap(ctx, http.MethodGet, c.workflowRunPath(cleanRunID), nil)
	if err != nil {
		return ports.WorkflowRunStatus{}, err
	}

	var output map[string]any
	if outObj, ok := respMap["output"].(map[string]any); ok {
		output = outObj
	} else if runObj, ok := respMap["run"].(map[string]any); ok {
		if nestedOut, ok := runObj["output"].(map[string]any); ok {
			output = nestedOut
		}
	}

	workerID := firstStringField(respMap, "run.workerId", "workerId", "worker_id", "output.worker_id", "run.output.worker_id")
	errMsg := firstStringField(respMap, "run.errorMessage", "errorMessage", "error")
	if tasks, ok := respMap["tasks"].([]any); ok {
		for _, rawTask := range tasks {
			taskMap, ok := rawTask.(map[string]any)
			if !ok {
				continue
			}
			if workerID == "" {
				workerID = firstStringField(taskMap, "workerId", "worker_id")
			}
			if errMsg == "" {
				errMsg = firstStringField(taskMap, "errorMessage", "error")
			}
		}
	}

	return ports.WorkflowRunStatus{
		RunID:      firstNonEmpty(firstStringField(respMap, "run.metadata.id", "metadata.id", "id"), cleanRunID),
		Status:     firstStringField(respMap, "run.status", "status"),
		WorkerID:   workerID,
		WorkerName: firstStringField(respMap, "run.workerName", "workerName", "worker_name"),
		Output:     output,
		Error:      errMsg,
		StartedAt:  parseRFC3339Time(firstStringField(respMap, "run.startedAt", "startedAt", "run.createdAt", "createdAt")),
		FinishedAt: parseRFC3339Time(firstStringField(respMap, "run.finishedAt", "finishedAt")),
	}, nil
}

// CancelRun cancels a Hatchet v1 workflow run via
// POST /api/v1/stable/tenants/{tenant}/tasks/cancel.
func (c *HatchetClient) CancelRun(ctx context.Context, runID string) error {
	_, err := c.CancelRunRaw(ctx, runID)
	return err
}

// CancelRunRaw cancels a Hatchet v1 workflow run and returns the parsed JSON
// response body for callers that extract lease checkpoint metadata.
func (c *HatchetClient) CancelRunRaw(ctx context.Context, runID string) (map[string]any, error) {
	if c == nil {
		return nil, errors.New("orchestrator: hatchet client is nil")
	}
	cleanRunID := strings.TrimSpace(runID)
	if !isSafePathSegment(cleanRunID) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRunID, runID)
	}
	body := map[string]any{
		"externalIds": []string{cleanRunID},
	}
	return c.doJSONMap(ctx, http.MethodPost, c.tenantStablePath("/tasks/cancel"), body)
}

// EmitEvent sends a normalized event to Hatchet's REST events endpoint
// POST /api/v1/tenants/{tenant}/events and returns the acknowledged event ID.
func (c *HatchetClient) EmitEvent(ctx context.Context, key string, data map[string]any, additionalMeta map[string]string) (string, error) {
	if c == nil {
		return "", errors.New("orchestrator: hatchet client is nil")
	}
	reqBody := map[string]any{
		"key":                key,
		"data":               data,
		"additionalMetadata": additionalMeta,
	}
	respMap, err := c.doJSONMap(ctx, http.MethodPost, c.tenantV1Path("/events"), reqBody)
	if err != nil {
		return "", err
	}
	return firstStringField(respMap, "metadata.id", "eventId", "event_id", "id"), nil
}

// ListWorkers fetches active execution workers registered with the Hatchet
// tenant via GET /api/v1/tenants/{tenant}/worker.
func (c *HatchetClient) ListWorkers(ctx context.Context) ([]ports.WorkerInfo, error) {
	if c == nil {
		return nil, errors.New("orchestrator: hatchet client is nil")
	}
	data, err := c.doJSONAny(ctx, http.MethodGet, c.tenantV1Path("/worker"), nil)
	if err != nil {
		return nil, err
	}
	var rawRows []any
	switch v := data.(type) {
	case map[string]any:
		if rows, ok := v["rows"].([]any); ok {
			rawRows = rows
		}
	case []any:
		rawRows = v
	}

	out := make([]ports.WorkerInfo, 0, len(rawRows))
	for _, item := range rawRows {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		status := strings.ToUpper(strings.TrimSpace(mapString(m, "status")))
		if status == "INACTIVE" {
			continue
		}
		id := mapString(m, "id")
		if id == "" {
			if meta, ok := m["metadata"].(map[string]any); ok {
				id = mapString(meta, "id")
			}
		}
		name := firstNonEmpty(mapString(m, "name"), id)
		maxRuns := mapInt(m, "maxRuns")
		availRuns := mapInt(m, "availableRuns")
		active := max(0, maxRuns-availRuns)
		if sc, ok := m["slotConfig"].(map[string]any); ok {
			if def, ok := sc["default"].(map[string]any); ok {
				if lim := mapInt(def, "limit"); lim > 0 {
					maxRuns = lim
				}
				if av := mapInt(def, "available"); av >= 0 && maxRuns >= av {
					active = maxRuns - av
				}
			}
		}
		var labels []string
		if rawLabels, ok := m["labels"].([]any); ok {
			for _, rl := range rawLabels {
				lm, ok := rl.(map[string]any)
				if !ok {
					continue
				}
				k := strings.TrimSpace(mapString(lm, "key"))
				v := strings.TrimSpace(firstNonEmpty(mapString(lm, "value"), mapString(lm, "strValue"), mapString(lm, "intValue")))
				if k != "" {
					if v != "" {
						labels = append(labels, k+"="+v)
					} else {
						labels = append(labels, k)
					}
				}
			}
		}
		out = append(out, ports.WorkerInfo{
			ID:       id,
			Name:     name,
			Status:   firstNonEmpty(status, "ACTIVE"),
			Slots:    maxRuns,
			Active:   active,
			Labels:   labels,
			LastSeen: parseRFC3339Epoch(mapString(m, "lastHeartbeatAt")),
		})
	}
	return out, nil
}

// ListRuns fetches recent workflow runs for the Hatchet tenant via
// GET /api/v1/stable/tenants/{tenant}/workflow-runs.
func (c *HatchetClient) ListRuns(ctx context.Context, limit int) ([]ports.WorkflowRunSummary, error) {
	return c.ListRunsFiltered(ctx, RunListOptions{Limit: limit})
}

func decodeWorkflowRunSummaries(data any, limit int, filterTenantID string) []ports.WorkflowRunSummary {
	var rawRuns []any
	switch v := data.(type) {
	case map[string]any:
		if rows, ok := v["rows"].([]any); ok {
			rawRuns = rows
		} else if rows, ok := v["runs"].([]any); ok {
			rawRuns = rows
		}
	case []any:
		rawRuns = v
	}

	out := make([]ports.WorkflowRunSummary, 0, min(len(rawRuns), limit))
	for _, item := range rawRuns {
		if len(out) >= limit {
			break
		}
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if filterTenantID != "" && !hatchetRunMatchesTenant(m, filterTenantID) {
			continue
		}
		id := mapString(m, "id")
		if id == "" {
			if meta, ok := m["metadata"].(map[string]any); ok {
				id = mapString(meta, "id")
			}
		}
		wfName := firstNonEmpty(mapString(m, "workflowName"), mapString(m, "displayName"))
		planKey := mapString(m, "planKey")
		if meta, ok := m["additionalMetadata"].(map[string]any); ok && planKey == "" {
			planKey = firstNonEmpty(mapString(meta, "plan_key"), mapString(meta, "story_id"))
		}
		out = append(out, ports.WorkflowRunSummary{
			ID:           id,
			WorkflowID:   mapString(m, "workflowId"),
			WorkflowName: wfName,
			Status:       strings.ToUpper(strings.TrimSpace(mapString(m, "status"))),
			PlanKey:      planKey,
			WorkerID:     mapString(m, "workerId"),
			WorkerName:   mapString(m, "workerName"),
			StartedAt:    parseRFC3339Epoch(firstNonEmpty(mapString(m, "startedAt"), mapString(m, "createdAt"))),
			FinishedAt:   parseRFC3339Epoch(mapString(m, "finishedAt")),
			Error:        mapString(m, "errorMessage"),
		})
	}
	return out
}

func hatchetRunMatchesTenant(m map[string]any, tenantID string) bool {
	if am, ok := m["additionalMetadata"].(map[string]any); ok {
		if v, ok := am["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
			return true
		}
	}
	if inp, ok := m["input"].(map[string]any); ok {
		if v, ok := inp["tenant_id"].(string); ok && strings.EqualFold(strings.TrimSpace(v), tenantID) {
			return true
		}
	}
	return false
}

func (c *HatchetClient) tenantStablePath(suffix string) string {
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/stable/tenants/" + url.PathEscape(c.tenant) + suffix
	return u.String()
}

func (c *HatchetClient) tenantV1Path(suffix string) string {
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/tenants/" + url.PathEscape(c.tenant) + suffix
	return u.String()
}

func (c *HatchetClient) workflowRunPath(runID string) string {
	u := *c.baseURL
	u.Path = strings.TrimRight(c.baseURL.Path, "/") + "/api/v1/stable/workflow-runs/" + url.PathEscape(runID)
	return u.String()
}

func (c *HatchetClient) doJSONRaw(ctx context.Context, method, endpoint string, payload any) ([]byte, error) {
	return c.doJSONRawWithHeaders(ctx, method, endpoint, payload, nil)
}

func (c *HatchetClient) doJSONRawWithHeaders(ctx context.Context, method, endpoint string, payload any, extraHeaders map[string]string) ([]byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("orchestrator: marshal hatchet request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader) // #nosec G704 -- operator-configured Hatchet base URL with validated tenant and run ID
	if err != nil {
		return nil, fmt.Errorf("orchestrator: build hatchet request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range extraHeaders {
		if strings.TrimSpace(v) != "" {
			req.Header.Set(k, v)
		}
	}

	resp, err := c.client.Do(req) // #nosec G704 -- operator-configured Hatchet base URL with validated tenant and run ID
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrUnreachable, scrubSecrets(err.Error(), c.token))
	}
	defer func() { _ = resp.Body.Close() }()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, c.maxResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrResponseRead, scrubSecrets(err.Error(), c.token))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		scrubbedBody := strings.TrimSpace(scrubSecrets(string(rawResp), c.token))
		if len(scrubbedBody) > 256 {
			scrubbedBody = scrubbedBody[:256]
		}
		msg := ""
		var errMap map[string]any
		if len(bytes.TrimSpace(rawResp)) > 0 && json.Unmarshal(rawResp, &errMap) == nil {
			msg = strings.TrimSpace(scrubSecrets(firstStringField(errMap, "message", "error.message", "error"), c.token))
		}
		if msg == "" {
			msg = scrubbedBody
		}
		return nil, &HTTPError{
			Method:     method,
			Path:       extractURLPath(endpoint),
			StatusCode: resp.StatusCode,
			Message:    msg,
			Body:       scrubbedBody,
		}
	}
	return rawResp, nil
}

func (c *HatchetClient) doJSONMap(ctx context.Context, method, endpoint string, payload any) (map[string]any, error) {
	return c.doJSONMapWithHeaders(ctx, method, endpoint, payload, nil)
}

func (c *HatchetClient) doJSONMapWithHeaders(ctx context.Context, method, endpoint string, payload any, extraHeaders map[string]string) (map[string]any, error) {
	rawResp, err := c.doJSONRawWithHeaders(ctx, method, endpoint, payload, extraHeaders)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(rawResp)) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(rawResp, &out); err != nil {
		return nil, fmt.Errorf("orchestrator: decode hatchet response: %w", err)
	}
	return out, nil
}

func (c *HatchetClient) doJSONAny(ctx context.Context, method, endpoint string, payload any) (any, error) {
	rawResp, err := c.doJSONRaw(ctx, method, endpoint, payload)
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(rawResp)) == 0 {
		return map[string]any{}, nil
	}
	var out any
	if err := json.Unmarshal(rawResp, &out); err != nil {
		return nil, fmt.Errorf("orchestrator: decode hatchet response: %w", err)
	}
	return out, nil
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
		return nil, errors.New("credentials must not be embedded in URL; use token_file instead")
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

func scrubSecrets(s string, secrets ...string) string {
	for _, sec := range secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "[REDACTED]")
		}
	}
	return s
}

func extractURLPath(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Path
}

func firstStringField(m map[string]any, paths ...string) string {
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

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func mapString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	default:
		return ""
	}
}

func mapInt(m map[string]any, key string) int {
	v, ok := m[key]
	if !ok || v == nil {
		return 0
	}
	switch t := v.(type) {
	case float64:
		return int(t)
	case int:
		return t
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(t))
		return n
	default:
		return 0
	}
}

func parseRFC3339Time(raw string) *time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if t, err := time.Parse(layout, raw); err == nil {
			utc := t.UTC()
			return &utc
		}
	}
	return nil
}

func parseRFC3339Epoch(raw string) *float64 {
	t := parseRFC3339Time(raw)
	if t == nil {
		return nil
	}
	sec := float64(t.UnixNano()) / 1e9
	return &sec
}
