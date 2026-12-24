package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

const (
	backendSmolVM     = "smolvm"
	backendK8sSandbox = "k8s-sandbox"
	backendGVisor     = "gvisor"

	defaultSSEHeartbeat = 15 * time.Second
	maxBufferedEvents   = 200
)

var knownBackends = []string{backendSmolVM, backendK8sSandbox, backendGVisor}

// RemoteTaskStore is the minimal tenant-scoped Unit-of-Work persistence
// interface required for remote tasks, satisfied directly by *store.Store.
type RemoteTaskStore interface {
	store.TenantTxRunner
}

// CapabilityRouting describes the deterministic worker-label placement computed
// for a remote task without any hardcoded hostnames.
type CapabilityRouting struct {
	DeployEnv           string                    `json:"deploy_env"`
	RuntimeClass        string                    `json:"runtime_class"`
	Backend             string                    `json:"backend"`
	PreferredBackend    string                    `json:"preferred_backend"`
	AllowedBackends     []string                  `json:"allowed_backends"`
	ExcludedBackends    []string                  `json:"excluded_backends"`
	Nested              bool                      `json:"nested"`
	RequiresKVM         bool                      `json:"requires_kvm"`
	DesiredWorkerLabels map[string]map[string]any `json:"desired_worker_labels"`
	Labels              map[string]string         `json:"labels"`
	StepRequirements    map[string]any            `json:"step_requirements"`
}

// TaskDispatchRequest carries a validated, policy-admitted remote task ready for
// backend execution (e.g. Hatchet workflow trigger).
type TaskDispatchRequest struct {
	TaskID              string
	WorkstreamID        string
	WorkClassID         string
	WorkflowName        string
	Title               string
	Prompt              string
	Description         string
	Repository          string
	Branch              string
	Project             string
	PlanKey             string
	TargetPaths         []string
	EstimatedUSD        float64
	DeployEnv           string
	Nested              bool
	RequiresKVM         bool
	Routing             CapabilityRouting
	DesiredWorkerLabels map[string]map[string]any
	Metadata            map[string]string
	Input               map[string]any
	Trace               TraceContext
	Caller              domain.Principal
}

// TaskDispatchReceipt is returned by TaskDispatcher.DispatchTask once a workflow
// run has been accepted by the execution backend.
type TaskDispatchReceipt struct {
	WorkflowRunID   string
	HatchetStatus   string
	Status          domain.WorkstreamStatus
	DispatchBackend string
	WorkerHost      string
	SessionID       string
	BrokerURL       string
}

// TaskLiveStatus carries refreshed runtime status returned by TaskDispatcher.
type TaskLiveStatus struct {
	Status        domain.WorkstreamStatus
	HatchetStatus string
	Branch        string
	PRRef         string
	WorkerHost    string
	SessionID     string
	BrokerURL     string
	Output        any
	Error         string
}

// TaskDispatcher abstracts the execution backend (Hatchet or workstream spawner)
// so control-plane HTTP and MCP routes remain decoupled from concrete Hatchet
// transport wiring.
type TaskDispatcher interface {
	DispatchTask(ctx context.Context, req TaskDispatchRequest) (TaskDispatchReceipt, error)
	GetTaskStatus(ctx context.Context, workstreamID, workflowRunID string, trace TraceContext) (TaskLiveStatus, error)
	CancelTask(ctx context.Context, workstreamID, workflowRunID, reason string, trace TraceContext) error
}

// TaskEvent is a single redacted lifecycle or agent event emitted for a task.
type TaskEvent struct {
	Seq   int64          `json:"seq,omitempty"`
	ID    string         `json:"id,omitempty"`
	Event string         `json:"event"`
	Time  string         `json:"time,omitempty"`
	Data  map[string]any `json:"data,omitempty"`
}

// TaskEventProvider optionally fetches and streams live acp-broker or transcript
// events for a remote task.
type TaskEventProvider interface {
	FetchEvents(ctx context.Context, taskID, sessionID, brokerURL string, sinceSeq *int64, limit int, trace TraceContext) (source string, events []TaskEvent, hasMore bool, err error)
	StreamEvents(ctx context.Context, taskID, sessionID, brokerURL, lastEventID string, trace TraceContext, emit func(TaskEvent) error) error
}

// SignedApprovalVerifier verifies server-side signed approval attestations for
// arch-boundary requests. Raw client booleans are never trusted on their own.
type SignedApprovalVerifier func(ctx context.Context, args map[string]any, caller domain.Principal) (bool, error)

// RemoteTaskError is a structured error returned by RemoteTaskService with HTTP
// and JSON-RPC 2.0 status semantics.
type RemoteTaskError struct {
	Status     int
	Code       string
	Message    string
	Reason     string
	Violations []workclass.PathViolation
}

// Error implements error.
func (e *RemoteTaskError) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

// AsMap returns a JSON-serializable map representation of the error.
func (e *RemoteTaskError) AsMap(redactor *SecretRedactor) map[string]any {
	out := map[string]any{
		"code":    e.Code,
		"message": redactor.Scrub(e.Message),
	}
	if e.Reason != "" {
		out["reason"] = e.Reason
	}
	if len(e.Violations) > 0 {
		out["violations"] = e.Violations
	}
	return out
}

// RemoteTaskConfig configures RemoteTaskService.
type RemoteTaskConfig struct {
	Store                  RemoteTaskStore
	Evaluator              *workclass.PolicyEvaluator
	Catalog                *workclass.Catalog
	CatalogError           string
	Dispatcher             TaskDispatcher
	Events                 TaskEventProvider
	SignedApprovalVerifier SignedApprovalVerifier
	SpanEmitter            SpanEmitter
	Redactor               *SecretRedactor
	DeployEnv              string
	DefaultBrokerURL       string
	MultiTenant            bool
	DefaultTenantID        domain.TenantID
	SSEHeartbeat           time.Duration
	Clock                  func() time.Time
	Logger                 *slog.Logger
}

// RemoteTaskService implements fail-closed WorkClass admission, deterministic
// capability routing, durable CNPG/SQLite task persistence, and live SSE event
// streaming shared by `/api/v1/remote-tasks*`, `/mcp/remote`, and `/mcp/workstream`.
type RemoteTaskService struct {
	store            RemoteTaskStore
	evaluator        *workclass.PolicyEvaluator
	catalogErr       string
	dispatcher       TaskDispatcher
	events           TaskEventProvider
	signedVerifier   SignedApprovalVerifier
	spans            SpanEmitter
	redactor         *SecretRedactor
	deployEnv        string
	defaultBrokerURL string
	defaultTenantID  domain.TenantID
	sseHeartbeat     time.Duration
	now              func() time.Time
	log              *slog.Logger

	subMu       sync.RWMutex
	subscribers map[string]map[chan TaskEvent]struct{}
}

// NewRemoteTaskService constructs a RemoteTaskService from cfg.
func NewRemoteTaskService(cfg RemoteTaskConfig) *RemoteTaskService {
	eval := cfg.Evaluator
	if eval == nil && cfg.Catalog != nil {
		eval = workclass.NewPolicyEvaluator(cfg.Catalog)
	}
	redactor := cfg.Redactor
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	deployEnv := strings.TrimSpace(cfg.DeployEnv)
	if deployEnv == "" {
		deployEnv = "prod"
	}
	hb := cfg.SSEHeartbeat
	if hb <= 0 {
		hb = defaultSSEHeartbeat
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	defTenant := cfg.DefaultTenantID.Normalized()
	if cfg.MultiTenant {
		defTenant = ""
	} else if defTenant.IsEmpty() {
		defTenant = domain.DefaultTenantID
	}
	return &RemoteTaskService{
		store:            cfg.Store,
		evaluator:        eval,
		catalogErr:       strings.TrimSpace(cfg.CatalogError),
		dispatcher:       cfg.Dispatcher,
		events:           cfg.Events,
		signedVerifier:   cfg.SignedApprovalVerifier,
		spans:            cfg.SpanEmitter,
		redactor:         redactor,
		deployEnv:        deployEnv,
		defaultBrokerURL: strings.TrimRight(strings.TrimSpace(cfg.DefaultBrokerURL), "/"),
		defaultTenantID:  defTenant,
		sseHeartbeat:     hb,
		now:              clock,
		log:              log,
		subscribers:      make(map[string]map[chan TaskEvent]struct{}),
	}
}

// Redactor returns the service's SecretRedactor.
func (s *RemoteTaskService) Redactor() *SecretRedactor {
	if s == nil {
		return nil
	}
	return s.redactor
}

// PublishEvent fans out a redacted event to active SSE subscribers of taskID.
func (s *RemoteTaskService) PublishEvent(taskID string, ev TaskEvent) {
	if s == nil {
		return
	}
	clean := s.scrubEvent(ev)
	s.subMu.RLock()
	subs := s.subscribers[taskID]
	for ch := range subs {
		select {
		case ch <- clean:
		default:
			// Drop if subscriber buffer is full to avoid blocking writers.
		}
	}
	s.subMu.RUnlock()
}

func (s *RemoteTaskService) subscribe(taskID string) (chan TaskEvent, func()) {
	ch := make(chan TaskEvent, 64)
	s.subMu.Lock()
	if s.subscribers[taskID] == nil {
		s.subscribers[taskID] = make(map[chan TaskEvent]struct{})
	}
	s.subscribers[taskID][ch] = struct{}{}
	s.subMu.Unlock()
	return ch, func() {
		s.subMu.Lock()
		if subs, ok := s.subscribers[taskID]; ok {
			delete(subs, ch)
			if len(subs) == 0 {
				delete(s.subscribers, taskID)
			}
		}
		s.subMu.Unlock()
	}
}

// RegisterRemoteTaskRoutes registers the 5 `/api/v1/remote-tasks*` REST + SSE
// endpoints on mux with authentication, RBAC, and CSRF/Origin protection.
func RegisterRemoteTaskRoutes(mux *http.ServeMux, auth *Authenticator, svc *RemoteTaskService) {
	h := &remoteTaskHandler{svc: svc}
	mux.Handle("POST /api/v1/remote-tasks", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handleDispatch))))
	mux.Handle("GET /api/v1/remote-tasks", auth.RequireOperator(http.HandlerFunc(h.handleList)))
	mux.Handle("GET /api/v1/remote-tasks/{task_id}", auth.RequireOperator(http.HandlerFunc(h.handleGet)))
	mux.Handle("GET /api/v1/remote-tasks/{task_id}/events", auth.RequireOperator(http.HandlerFunc(h.handleEvents)))
	mux.Handle("POST /api/v1/remote-tasks/{task_id}/cancel", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handleCancel))))
}

type remoteTaskHandler struct {
	svc *RemoteTaskService
}

func (h *remoteTaskHandler) handleDispatch(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "remote task service is not configured")
		return
	}
	principal, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read request body")
		return
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil || body == nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be a JSON object")
		return
	}
	trace := TraceContextFromRequest(r, stringArg(body, "traceparent"), stringArg(body, "correlation_id"))
	doc, err := h.svc.DispatchTask(r.Context(), body, principal, trace)
	if err != nil {
		h.writeTaskError(w, err)
		return
	}
	if tp, _ := doc["traceparent"].(string); tp != "" {
		w.Header().Set("traceparent", tp)
	}
	if wid, _ := doc["workstream_id"].(string); wid != "" {
		w.Header().Set("X-Workstream-Id", wid)
	}
	if cid, _ := doc["correlation_id"].(string); cid != "" {
		w.Header().Set("X-Correlation-Id", cid)
	}
	if trace.RequestID != "" {
		w.Header().Set("X-Request-ID", trace.RequestID)
	}
	writeJSON(w, http.StatusCreated, doc)
}

func (h *remoteTaskHandler) handleList(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "remote task service is not configured")
		return
	}
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	q := r.URL.Query()
	limit := 50
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be an integer")
			return
		}
		limit = parsed
	}
	var nestedFilter *bool
	if rawNested := strings.TrimSpace(q.Get("nested")); rawNested != "" {
		b, err := strconv.ParseBool(rawNested)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "nested must be a boolean")
			return
		}
		nestedFilter = &b
	}
	doc, err := h.svc.ListTasks(r.Context(), ListTasksFilter{
		Status:    strings.TrimSpace(q.Get("status")),
		WorkClass: strings.TrimSpace(q.Get("workclass")),
		Repo:      strings.TrimSpace(q.Get("repo")),
		Project:   strings.TrimSpace(q.Get("project")),
		Nested:    nestedFilter,
		Limit:     limit,
	})
	if err != nil {
		h.writeTaskError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (h *remoteTaskHandler) handleGet(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "remote task service is not configured")
		return
	}
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	taskID := strings.TrimSpace(r.PathValue("task_id"))
	refresh := true
	if rawRefresh := strings.TrimSpace(r.URL.Query().Get("refresh")); rawRefresh != "" {
		b, err := strconv.ParseBool(rawRefresh)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "refresh must be a boolean")
			return
		}
		refresh = b
	}
	trace := TraceContextFromRequest(r, "", "")
	doc, err := h.svc.TaskStatus(r.Context(), taskID, refresh, trace)
	if err != nil {
		h.writeTaskError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (h *remoteTaskHandler) handleEvents(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "remote task service is not configured")
		return
	}
	if _, _, ok := requirePrincipalTenant(w, r); !ok {
		return
	}
	taskID := strings.TrimSpace(r.PathValue("task_id"))
	q := r.URL.Query()
	var sinceSeq *int64
	if rawSince := strings.TrimSpace(q.Get("since_seq")); rawSince != "" {
		v, err := strconv.ParseInt(rawSince, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "since_seq must be an integer")
			return
		}
		sinceSeq = &v
	} else if rawCursor := strings.TrimSpace(q.Get("cursor")); rawCursor != "" {
		v, err := strconv.ParseInt(rawCursor, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "cursor must be an integer sequence")
			return
		}
		sinceSeq = &v
	} else if lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); lastID != "" {
		if v, err := strconv.ParseInt(lastID, 10, 64); err == nil {
			sinceSeq = &v
		}
	}

	limit := 100
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		v, err := strconv.Atoi(rawLimit)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "limit must be an integer")
			return
		}
		limit = v
	}

	accept := strings.ToLower(r.Header.Get("Accept"))
	wantStream := strings.EqualFold(strings.TrimSpace(q.Get("stream")), "true") ||
		q.Get("stream") == "1" ||
		(strings.Contains(accept, "text/event-stream") && !strings.Contains(accept, "application/json"))

	trace := TraceContextFromRequest(r, "", "")
	if !wantStream {
		doc, err := h.svc.TaskEvents(r.Context(), taskID, sinceSeq, limit, trace)
		if err != nil {
			h.writeTaskError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, doc)
		return
	}

	follow := true
	if rawFollow := strings.TrimSpace(q.Get("follow")); rawFollow != "" {
		if b, err := strconv.ParseBool(rawFollow); err == nil {
			follow = b
		}
	}

	// Verify task exists before committing SSE headers.
	ws, err := h.svc.loadRemoteWorkstream(r.Context(), taskID)
	if err != nil {
		h.writeTaskError(w, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unsupported", "streaming is not supported by response writer")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	writeSSE := func(ev TaskEvent) error {
		scrubbed := h.svc.scrubEvent(ev)
		evType := strings.TrimSpace(scrubbed.Event)
		if evType == "" {
			evType = "message"
		}
		payload := scrubbed.Data
		if payload == nil {
			payload = map[string]any{}
		}
		dataBytes, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if scrubbed.Seq > 0 {
			if _, err := fmt.Fprintf(w, "id: %d\n", scrubbed.Seq); err != nil {
				return err
			}
		} else if scrubbed.ID != "" {
			if _, err := fmt.Fprintf(w, "id: %s\n", scrubbed.ID); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evType, string(dataBytes)); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	// If an external live event provider is wired and has a broker URL, try it first.
	brokerURL := strings.TrimSpace(stringMeta(ws.Metadata, "broker_url"))
	if brokerURL == "" {
		brokerURL = h.svc.defaultBrokerURL
	}
	if h.svc.events != nil && brokerURL != "" {
		lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
		if lastID == "" && sinceSeq != nil {
			lastID = strconv.FormatInt(*sinceSeq, 10)
		}
		emitted := false
		err := h.svc.events.StreamEvents(r.Context(), taskID, ws.SessionID, brokerURL, lastID, trace, func(ev TaskEvent) error {
			emitted = true
			return writeSSE(ev)
		})
		if err == nil || emitted || r.Context().Err() != nil {
			return
		}
	}

	// Subscribe BEFORE replaying buffered events so no live event is missed.
	var subCh chan TaskEvent
	var unsub func()
	if follow && !domain.IsTerminalWorkstreamStatus(ws.Status) {
		subCh, unsub = h.svc.subscribe(taskID)
		defer unsub()
	}

	var lastSentSeq int64
	if sinceSeq != nil {
		lastSentSeq = *sinceSeq
	}
	buffered := h.svc.bufferedEvents(ws.Metadata, sinceSeq, limit)
	for _, ev := range buffered {
		if err := writeSSE(ev); err != nil {
			return
		}
		if ev.Seq > lastSentSeq {
			lastSentSeq = ev.Seq
		}
	}

	if !follow || subCh == nil {
		return
	}

	ticker := time.NewTicker(h.svc.sseHeartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-subCh:
			if ev.Seq > 0 && ev.Seq <= lastSentSeq {
				continue
			}
			if err := writeSSE(ev); err != nil {
				return
			}
			if ev.Seq > lastSentSeq {
				lastSentSeq = ev.Seq
			}
			if isTerminalTaskEvent(ev) {
				return
			}
		}
	}
}

func (h *remoteTaskHandler) handleCancel(w http.ResponseWriter, r *http.Request) {
	if h.svc == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "remote task service is not configured")
		return
	}
	principal, _, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	taskID := strings.TrimSpace(r.PathValue("task_id"))
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read cancel request")
		return
	}
	reason := ""
	if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
		var body map[string]any
		if err := json.Unmarshal([]byte(trimmed), &body); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_json", "cancel body must be valid JSON")
			return
		}
		if body != nil {
			reason = stringArg(body, "reason")
		}
	}
	trace := TraceContextFromRequest(r, "", "")
	doc, err := h.svc.CancelTask(r.Context(), taskID, principal, reason, trace)
	if err != nil {
		h.writeTaskError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (h *remoteTaskHandler) writeTaskError(w http.ResponseWriter, err error) {
	if rte, ok := errors.AsType[*RemoteTaskError](err); ok {
		status := rte.Status
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		writeJSON(w, status, map[string]any{
			"error": rte.AsMap(h.svc.redactor),
		})
		return
	}
	writeRedactedDomainError(w, err, h.svc.redactor)
}

// ---------------------------------------------------------------------------
// Core RemoteTaskService operations
// ---------------------------------------------------------------------------

// ListTasksFilter filters ListTasks results.
type ListTasksFilter struct {
	Status    string
	WorkClass string
	Repo      string
	Project   string
	Nested    *bool
	Limit     int
}

// ComputeCapabilityRouting deterministically maps capability predicates onto
// Hatchet desired_worker_labels without any personal hostnames.
func ComputeCapabilityRouting(
	deployEnv string,
	nested, requiresKVM bool,
	backend, gpu, osName, arch string,
	minCPU, minMemGiB, minDiskGiB *int,
	preferredWorkerID string,
) (CapabilityRouting, error) {
	cleanEnv := strings.TrimSpace(deployEnv)
	if cleanEnv == "" {
		cleanEnv = "prod"
	}
	cleanBackend := strings.ToLower(strings.TrimSpace(backend))
	if cleanBackend != "" && !slices.Contains(knownBackends, cleanBackend) {
		return CapabilityRouting{}, &RemoteTaskError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_backend",
			Message: fmt.Sprintf("backend %q must be one of %s", cleanBackend, strings.Join(knownBackends, ", ")),
		}
	}
	needsSmolVM := nested || requiresKVM
	if needsSmolVM && (cleanBackend == backendK8sSandbox || cleanBackend == backendGVisor) {
		return CapabilityRouting{}, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    "incompatible_capability_routing",
			Message: fmt.Sprintf("nested/KVM tasks cannot target %q; smolvm with KVM is required", cleanBackend),
		}
	}

	desired := map[string]map[string]any{
		"deploy_env":         {"value": cleanEnv, "required": true, "comparator": "EQUAL"},
		"pressure_gate_open": {"value": "true", "required": true, "comparator": "EQUAL"},
	}
	flatLabels := map[string]string{
		"deploy_env":         cleanEnv,
		"pressure_gate_open": "true",
	}
	stepReq := map[string]any{
		"deploy_env": cleanEnv,
		"nested":     nested,
	}

	var (
		runtimeClass     string
		hardBackend      string
		preferredBackend string
		allowedBackends  []string
		excludedBackends []string
	)
	if needsSmolVM {
		runtimeClass = backendSmolVM
		hardBackend = backendSmolVM
		preferredBackend = backendSmolVM
		allowedBackends = []string{backendSmolVM}
		excludedBackends = []string{backendK8sSandbox, backendGVisor}

		desired["backend"] = map[string]any{"value": backendSmolVM, "required": true, "comparator": "EQUAL"}
		desired["kvm"] = map[string]any{"value": "true", "required": true, "comparator": "EQUAL"}
		flatLabels["backend"] = backendSmolVM
		flatLabels["kvm"] = "true"
		if nested {
			desired["nested"] = map[string]any{"value": "true", "required": true, "comparator": "EQUAL"}
			flatLabels["nested"] = "true"
		}
		stepReq["backend"] = backendSmolVM
		reqLabels := make(map[string]string, len(flatLabels))
		maps.Copy(reqLabels, flatLabels)
		stepReq["required_labels"] = reqLabels
	} else {
		runtimeClass = "gvisor_or_smolvm"
		if cleanBackend != "" {
			hardBackend = cleanBackend
			preferredBackend = cleanBackend
			allowedBackends = []string{cleanBackend}
			excludedBackends = make([]string, 0, len(knownBackends)-1)
			for _, b := range knownBackends {
				if b != cleanBackend {
					excludedBackends = append(excludedBackends, b)
				}
			}
			desired["backend"] = map[string]any{"value": cleanBackend, "required": true, "comparator": "EQUAL"}
			flatLabels["backend"] = cleanBackend
			stepReq["backend"] = cleanBackend
		} else {
			preferredBackend = backendK8sSandbox
			allowedBackends = []string{backendK8sSandbox, backendGVisor, backendSmolVM}
			excludedBackends = []string{}
			desired["backend"] = map[string]any{
				"value":      backendK8sSandbox,
				"required":   false,
				"weight":     100,
				"comparator": "EQUAL",
			}
			desired["nested"] = map[string]any{
				"value":      "false",
				"required":   false,
				"weight":     50,
				"comparator": "EQUAL",
			}
			flatLabels["preferred_backend"] = backendK8sSandbox
			flatLabels["nested"] = "false"
		}
	}

	if g := strings.TrimSpace(gpu); g != "" {
		desired["gpu"] = map[string]any{"value": g, "required": true, "comparator": "EQUAL"}
		flatLabels["gpu"] = g
		stepReq["gpu"] = g
	}
	if o := strings.TrimSpace(osName); o != "" {
		desired["os"] = map[string]any{"value": o, "required": true, "comparator": "EQUAL"}
		flatLabels["os"] = o
		stepReq["os"] = o
	}
	if a := strings.TrimSpace(arch); a != "" {
		desired["arch"] = map[string]any{"value": a, "required": true, "comparator": "EQUAL"}
		flatLabels["arch"] = a
		stepReq["arch"] = a
	}
	if minCPU != nil {
		if *minCPU < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_cpu must be >= 0"}
		}
		if *minCPU > 0 {
			desired["cpu"] = map[string]any{"value": *minCPU, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_cpu"] = *minCPU
		}
	}
	if minMemGiB != nil {
		if *minMemGiB < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_mem_gib must be >= 0"}
		}
		if *minMemGiB > 0 {
			desired["mem_gib"] = map[string]any{"value": *minMemGiB, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_mem_gib"] = *minMemGiB
		}
	}
	if minDiskGiB != nil {
		if *minDiskGiB < 0 {
			return CapabilityRouting{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "min_disk_gib must be >= 0"}
		}
		if *minDiskGiB > 0 {
			desired["disk_gib"] = map[string]any{"value": *minDiskGiB, "required": true, "comparator": "GREATER_THAN_OR_EQUAL"}
			stepReq["min_disk_gib"] = *minDiskGiB
		}
	}
	if pwid := strings.TrimSpace(preferredWorkerID); pwid != "" {
		desired["worker_id"] = map[string]any{
			"value":      pwid,
			"required":   false,
			"weight":     80,
			"comparator": "EQUAL",
		}
		stepReq["preferred_worker_id"] = pwid
	}

	return CapabilityRouting{
		DeployEnv:           cleanEnv,
		RuntimeClass:        runtimeClass,
		Backend:             hardBackend,
		PreferredBackend:    preferredBackend,
		AllowedBackends:     allowedBackends,
		ExcludedBackends:    excludedBackends,
		Nested:              nested,
		RequiresKVM:         requiresKVM,
		DesiredWorkerLabels: desired,
		Labels:              flatLabels,
		StepRequirements:    stepReq,
	}, nil
}

// DispatchTask validates args fail-closed against pkg/workclass, computes
// capability routing, dispatches via TaskDispatcher, and persists the durable
// workstream record in api_store.
func (s *RemoteTaskService) DispatchTask(
	ctx context.Context,
	args map[string]any,
	caller domain.Principal,
	trace TraceContext,
) (map[string]any, error) {
	start := s.now()
	if s.store == nil {
		return nil, &RemoteTaskError{Status: http.StatusServiceUnavailable, Code: "store_unavailable", Message: "execution store is not configured"}
	}
	tenantID, err := tenantIDFromPrincipal(caller, s.defaultTenantID)
	if err != nil {
		return nil, err
	}
	ctx = ContextWithTenantID(ctx, tenantID)
	wc, canonicalPaths, signedApproved, err := s.evaluatePolicy(ctx, args, caller)
	if err != nil {
		s.emitSpan(ctx, "remote_mcp.dispatch_task", trace, start, map[string]any{
			"workclass.id": firstNonEmpty(stringArg(args, "workclass"), stringArg(args, "work_class")),
			"error.code":   errorCodeOf(err),
		}, false, err.Error())
		return nil, err
	}

	title := stringArg(args, "title")
	prompt := stringArg(args, "prompt")
	description := stringArg(args, "description")
	if title == "" && prompt != "" {
		firstLine, _, _ := strings.Cut(prompt, "\n")
		if len(firstLine) > 120 {
			firstLine = firstLine[:120]
		}
		title = strings.TrimSpace(firstLine)
	}
	if title == "" {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "title or prompt is required"}
	}

	nested, err := parseBoolArg(args, "nested", false)
	if err != nil {
		return nil, err
	}
	requiresKVM, err := parseBoolArg(args, "requires_kvm", false)
	if err != nil {
		return nil, err
	}
	deployEnv := firstNonEmpty(stringArg(args, "deploy_env"), s.deployEnv)
	minCPU, err := parseOptionalNonNegInt(args, "min_cpu")
	if err != nil {
		return nil, err
	}
	minMemGiB, err := parseOptionalNonNegInt(args, "min_mem_gib")
	if err != nil {
		return nil, err
	}
	minDiskGiB, err := parseOptionalNonNegInt(args, "min_disk_gib")
	if err != nil {
		return nil, err
	}

	routing, err := ComputeCapabilityRouting(
		deployEnv,
		nested,
		requiresKVM,
		stringArg(args, "backend"),
		stringArg(args, "gpu"),
		stringArg(args, "os"),
		stringArg(args, "arch"),
		minCPU,
		minMemGiB,
		minDiskGiB,
		stringArg(args, "preferred_worker_id"),
	)
	if err != nil {
		return nil, err
	}

	repo := firstNonEmpty(stringArg(args, "repo"), stringArg(args, "repository"))
	branch := stringArg(args, "branch")
	project := stringArg(args, "project")
	planKey := stringArg(args, "plan_key")
	workflowName := firstNonEmpty(stringArg(args, "workflow_name"), string(wc.DeliverableAdapter))
	if workflowName != string(wc.DeliverableAdapter) && workflowName != wc.ID {
		return nil, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    "workflow_not_allowed",
			Message: fmt.Sprintf("workflow_name %q is not bound to workclass %q", workflowName, wc.ID),
		}
	}

	estimatedUSD, err := parseNonNegFloat(args, "estimated_usd")
	if err != nil {
		return nil, err
	}
	if s.dispatcher == nil {
		return nil, &RemoteTaskError{
			Status:  http.StatusServiceUnavailable,
			Code:    "dispatcher_not_configured",
			Message: "task dispatcher backend is not configured",
		}
	}

	taskID := "rtask-" + randomHexBytes(6)
	workstreamID := taskID

	stampedMeta := map[string]string{}
	if rawUserMeta, ok := args["metadata"].(map[string]any); ok {
		for k, v := range rawUserMeta {
			stampedMeta[k] = fmt.Sprint(v)
		}
	}
	effectiveBackend := routing.Backend
	if effectiveBackend == "" {
		effectiveBackend = routing.PreferredBackend
	}
	// Authoritative control-plane lineage keys cannot be overwritten by caller metadata.
	stampedMeta["workstream.id"] = workstreamID
	stampedMeta["correlation_id"] = trace.CorrelationID
	stampedMeta["request_id"] = trace.RequestID
	stampedMeta["traceparent"] = trace.Traceparent()
	stampedMeta["trace_id"] = trace.TraceID
	stampedMeta["workclass"] = wc.ID
	stampedMeta["deploy_env"] = deployEnv
	stampedMeta["nested"] = strconv.FormatBool(nested)
	stampedMeta["requires_kvm"] = strconv.FormatBool(requiresKVM)
	stampedMeta["routing.runtime_class"] = routing.RuntimeClass
	stampedMeta["routing.preferred_backend"] = routing.PreferredBackend
	stampedMeta["routing.backend"] = effectiveBackend
	stampedMeta["actor"] = caller.Key()

	var userInput map[string]any
	if m, ok := args["input"].(map[string]any); ok {
		userInput = m
	}

	receipt, err := s.dispatcher.DispatchTask(ctx, TaskDispatchRequest{
		TaskID:              taskID,
		WorkstreamID:        workstreamID,
		WorkClassID:         wc.ID,
		WorkflowName:        workflowName,
		Title:               title,
		Prompt:              prompt,
		Description:         description,
		Repository:          repo,
		Branch:              branch,
		Project:             project,
		PlanKey:             planKey,
		TargetPaths:         canonicalPaths,
		EstimatedUSD:        estimatedUSD,
		DeployEnv:           deployEnv,
		Nested:              nested,
		RequiresKVM:         requiresKVM,
		Routing:             routing,
		DesiredWorkerLabels: routing.DesiredWorkerLabels,
		Metadata:            stampedMeta,
		Input:               userInput,
		Trace:               trace,
		Caller:              caller,
	})
	if err != nil {
		if rte, ok := errors.AsType[*RemoteTaskError](err); ok {
			return nil, rte
		}
		return nil, &RemoteTaskError{
			Status:  http.StatusBadGateway,
			Code:    "dispatch_failed",
			Message: s.redactor.Scrub(err.Error()),
		}
	}

	normStatus := receipt.Status
	if !domain.IsValidWorkstreamStatus(normStatus) {
		normStatus = domain.WorkstreamStatusQueued
	}
	hatchetStatus := strings.TrimSpace(receipt.HatchetStatus)
	if hatchetStatus == "" {
		hatchetStatus = strings.ToUpper(string(normStatus))
	}
	dispatchBackend := strings.TrimSpace(receipt.DispatchBackend)
	if dispatchBackend == "" {
		dispatchBackend = "hatchet"
	}
	brokerURL := firstNonEmpty(strings.TrimRight(strings.TrimSpace(receipt.BrokerURL), "/"), strings.TrimRight(stringArg(args, "broker_url"), "/"), s.defaultBrokerURL)

	now := s.now()
	dispatchedEvent := TaskEvent{
		Seq:   1,
		Event: "dispatched",
		Time:  now.Format(time.RFC3339Nano),
		Data: map[string]any{
			"task_id":         taskID,
			"workstream_id":   workstreamID,
			"workclass_id":    wc.ID,
			"workflow_run_id": receipt.WorkflowRunID,
			"runtime_class":   routing.RuntimeClass,
			"backend":         effectiveBackend,
		},
	}

	metaDoc := map[string]any{
		"remote_task":              true,
		"task_id":                  taskID,
		"workstream_id":            workstreamID,
		"workclass_id":             wc.ID,
		"workflow_name":            workflowName,
		"workflow_run_id":          receipt.WorkflowRunID,
		"hatchet_status":           hatchetStatus,
		"dispatch_backend":         dispatchBackend,
		"title":                    title,
		"prompt":                   s.redactor.Scrub(prompt),
		"description":              s.redactor.Scrub(description),
		"target_paths":             canonicalPaths,
		"signed_approval_verified": signedApproved,
		"estimated_usd":            estimatedUSD,
		"deploy_env":               deployEnv,
		"nested":                   nested,
		"requires_kvm":             requiresKVM,
		"routing":                  routingToMap(routing),
		"traceparent":              trace.Traceparent(),
		"trace_id":                 trace.TraceID,
		"span_id":                  trace.SpanID,
		"correlation_id":           trace.CorrelationID,
		"request_id":               trace.RequestID,
		"broker_url":               brokerURL,
		"actor": map[string]any{
			"id":   caller.Key(),
			"name": caller.DisplayName(),
		},
		"buffered_events": []any{eventToMap(dispatchedEvent)},
	}

	var ws domain.Workstream
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		ws, txErr = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:         workstreamID,
			Project:    project,
			PlanKey:    planKey,
			Kind:       string(wc.DeliverableAdapter),
			Status:     normStatus,
			Repository: repo,
			Branch:     branch,
			WorkerHost: receipt.WorkerHost,
			SessionID:  receipt.SessionID,
			Metadata:   metaDoc,
		})
		return txErr
	})
	if err != nil {
		return nil, err
	}

	s.PublishEvent(taskID, dispatchedEvent)
	s.emitSpan(ctx, "remote_mcp.dispatch_task", trace, start, map[string]any{
		"workstream.id":           workstreamID,
		"workclass.id":            wc.ID,
		"routing.runtime_class":   routing.RuntimeClass,
		"routing.backend":         effectiveBackend,
		"routing.nested":          nested,
		"routing.requires_kvm":    requiresKVM,
		"hatchet.workflow_run_id": receipt.WorkflowRunID,
		"deploy.env":              deployEnv,
	}, true, "")

	s.log.Info("remote task dispatched",
		slog.String("task_id", taskID),
		slog.String("workclass_id", wc.ID),
		slog.String("actor", caller.Key()),
		slog.String("correlation_id", trace.CorrelationID),
		slog.String("trace_id", trace.TraceID))

	return s.formatTask(ws), nil
}

// TaskStatus returns durable task status, refreshing live status from the
// TaskDispatcher when refresh is true and the task is non-terminal.
func (s *RemoteTaskService) TaskStatus(
	ctx context.Context,
	taskID string,
	refresh bool,
	trace TraceContext,
) (map[string]any, error) {
	tenantID, err := tenantIDFromContext(ctx, s.defaultTenantID)
	if err != nil {
		return nil, err
	}
	ws, err := s.loadRemoteWorkstream(ctx, taskID)
	if err != nil {
		return nil, err
	}

	meta := cloneMap(ws.Metadata)
	runID := strings.TrimSpace(stringMeta(meta, "workflow_run_id"))
	synced := false
	syncErr := ""

	if refresh && s.dispatcher != nil && runID != "" && !domain.IsTerminalWorkstreamStatus(ws.Status) {
		live, err := s.dispatcher.GetTaskStatus(ctx, ws.ID, runID, trace)
		if err != nil {
			syncErr = s.redactor.Scrub(err.Error())
		} else {
			synced = true
			if live.HatchetStatus != "" {
				meta["hatchet_status"] = live.HatchetStatus
			}
			if live.BrokerURL != "" {
				meta["broker_url"] = live.BrokerURL
			}
			if live.Output != nil {
				meta["output"] = s.redactor.ScrubValue(live.Output)
			}
			if live.Error != "" {
				meta["error"] = s.redactor.Scrub(live.Error)
			}
			nextStatus := ws.Status
			if domain.IsValidWorkstreamStatus(live.Status) {
				nextStatus = live.Status
			}
			var statusEv *TaskEvent
			if nextStatus != ws.Status {
				ev := appendBufferedEvent(meta, s.now(), "status", map[string]any{
					"status":         string(nextStatus),
					"hatchet_status": live.HatchetStatus,
				})
				statusEv = &ev
			}
			var updated domain.Workstream
			upErr := s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
				var txErr error
				updated, txErr = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
					ID:         ws.ID,
					Kind:       ws.Kind,
					Status:     nextStatus,
					Branch:     live.Branch,
					PRRef:      live.PRRef,
					WorkerHost: live.WorkerHost,
					SessionID:  live.SessionID,
					Metadata:   meta,
				})
				return txErr
			})
			if upErr == nil {
				ws = updated
				if statusEv != nil {
					s.PublishEvent(ws.ID, *statusEv)
				}
			}
		}
	}

	doc := s.formatTask(ws)
	doc["hatchet_synced"] = synced
	if syncErr != "" {
		doc["hatchet_sync_error"] = syncErr
	}
	return doc, nil
}

// TaskEvents returns redacted buffered or broker events for taskID.
func (s *RemoteTaskService) TaskEvents(
	ctx context.Context,
	taskID string,
	sinceSeq *int64,
	limit int,
	trace TraceContext,
) (map[string]any, error) {
	if limit < 1 || limit > 1000 {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "limit must be between 1 and 1000"}
	}
	ws, err := s.loadRemoteWorkstream(ctx, taskID)
	if err != nil {
		return nil, err
	}

	meta := ws.Metadata
	brokerURL := firstNonEmpty(stringMeta(meta, "broker_url"), s.defaultBrokerURL)
	source := "buffered"
	var events []TaskEvent
	hasMore := false

	if s.events != nil && brokerURL != "" {
		if provSrc, provEvents, provMore, provErr := s.events.FetchEvents(ctx, ws.ID, ws.SessionID, brokerURL, sinceSeq, limit, trace); provErr == nil {
			source = provSrc
			events = make([]TaskEvent, len(provEvents))
			for i, ev := range provEvents {
				events[i] = s.scrubEvent(ev)
			}
			hasMore = provMore
		}
	}

	if len(events) == 0 && source == "buffered" {
		all := s.bufferedEvents(meta, sinceSeq, limit+1)
		if len(all) > limit {
			hasMore = true
			events = all[:limit]
		} else {
			events = all
		}
	}

	var nextCursor any
	if len(events) > 0 {
		last := events[len(events)-1]
		if last.Seq > 0 {
			nextCursor = strconv.FormatInt(last.Seq, 10)
		} else if last.ID != "" {
			nextCursor = last.ID
		}
	}

	eventDocs := make([]map[string]any, len(events))
	for i, ev := range events {
		eventDocs[i] = eventToMap(ev)
	}

	return map[string]any{
		"task_id":        ws.ID,
		"workstream_id":  ws.ID,
		"source":         source,
		"events":         eventDocs,
		"next_cursor":    nextCursor,
		"has_more":       hasMore,
		"traceparent":    firstNonEmpty(stringMeta(meta, "traceparent"), trace.Traceparent()),
		"correlation_id": firstNonEmpty(stringMeta(meta, "correlation_id"), trace.CorrelationID),
	}, nil
}

// CancelTask cancels a running or queued remote task via TaskDispatcher and
// persists the cancelled state and audit event in api_store.
func (s *RemoteTaskService) CancelTask(
	ctx context.Context,
	taskID string,
	caller domain.Principal,
	reason string,
	trace TraceContext,
) (map[string]any, error) {
	start := s.now()
	tenantID, err := tenantIDFromPrincipal(caller, s.defaultTenantID)
	if err != nil {
		return nil, err
	}
	ctx = ContextWithTenantID(ctx, tenantID)
	ws, err := s.loadRemoteWorkstream(ctx, taskID)
	if err != nil {
		return nil, err
	}

	meta := cloneMap(ws.Metadata)
	cleanReason := strings.TrimSpace(reason)
	if cleanReason == "" {
		cleanReason = "cancelled by operator"
	}

	if ws.Status == domain.WorkstreamStatusCancelled {
		doc := s.formatTask(ws)
		doc["hatchet_cancelled"] = false
		doc["cancel_reason"] = firstNonEmpty(stringMeta(meta, "cancel_reason"), cleanReason)
		return doc, nil
	}
	if ws.Status == domain.WorkstreamStatusCompleted || ws.Status == domain.WorkstreamStatusFailed {
		return nil, &RemoteTaskError{
			Status:  http.StatusConflict,
			Code:    "task_already_terminal",
			Message: fmt.Sprintf("remote task %q is already in terminal status %q", ws.ID, ws.Status),
		}
	}

	runID := strings.TrimSpace(stringMeta(meta, "workflow_run_id"))
	hatchetCancelled := false
	if s.dispatcher != nil && runID != "" {
		if err := s.dispatcher.CancelTask(ctx, ws.ID, runID, cleanReason, trace); err != nil {
			if rte, ok := errors.AsType[*RemoteTaskError](err); ok {
				return nil, rte
			}
			return nil, &RemoteTaskError{
				Status:  http.StatusBadGateway,
				Code:    "cancel_failed",
				Message: s.redactor.Scrub(err.Error()),
			}
		}
		hatchetCancelled = true
	}

	now := s.now()
	meta["hatchet_status"] = "CANCELLED"
	meta["cancelled_by"] = caller.Key()
	meta["cancel_reason"] = s.redactor.Scrub(cleanReason)
	meta["cancelled_at"] = float64(now.UnixNano()) / 1e9
	cancelEv := appendBufferedEvent(meta, now, "cancelled", map[string]any{
		"cancelled_by": caller.Key(),
		"reason":       s.redactor.Scrub(cleanReason),
	})

	var updated domain.Workstream
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		updated, txErr = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:       ws.ID,
			Kind:     ws.Kind,
			Status:   domain.WorkstreamStatusCancelled,
			Metadata: meta,
		})
		return txErr
	})
	if err != nil {
		return nil, err
	}

	s.PublishEvent(ws.ID, cancelEv)
	s.emitSpan(ctx, "remote_mcp.cancel_task", trace, start, map[string]any{
		"workstream.id":           ws.ID,
		"hatchet.workflow_run_id": runID,
		"cancel.reason":           cleanReason,
	}, true, "")

	s.log.Info("remote task cancelled",
		slog.String("task_id", ws.ID),
		slog.String("actor", caller.Key()),
		slog.String("correlation_id", trace.CorrelationID))

	doc := s.formatTask(updated)
	doc["hatchet_cancelled"] = hatchetCancelled
	doc["cancel_reason"] = s.redactor.Scrub(cleanReason)
	return doc, nil
}

// ListTasks returns durable remote tasks filtered by status, workclass, repo,
// project, and nested flags.
func (s *RemoteTaskService) ListTasks(ctx context.Context, filter ListTasksFilter) (map[string]any, error) {
	if s.store == nil {
		return nil, &RemoteTaskError{Status: http.StatusServiceUnavailable, Code: "store_unavailable", Message: "execution store is not configured"}
	}
	limit := filter.Limit
	if limit == 0 {
		limit = 50
	}
	if limit < 1 || limit > 500 {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "limit must be between 1 and 500"}
	}

	var statusFilter domain.WorkstreamStatus
	if st := strings.TrimSpace(filter.Status); st != "" {
		statusFilter = domain.WorkstreamStatus(st)
		if !domain.IsValidWorkstreamStatus(statusFilter) {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: fmt.Sprintf("invalid status %q", st)}
		}
	}

	tenantID, err := tenantIDFromContext(ctx, s.defaultTenantID)
	if err != nil {
		return nil, err
	}
	var rows []domain.Workstream
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{
			Project: strings.TrimSpace(filter.Project),
			Status:  statusFilter,
		})
		return listErr
	})
	if err != nil {
		return nil, err
	}

	cleanWC := strings.TrimSpace(filter.WorkClass)
	cleanRepo := strings.TrimSpace(filter.Repo)
	tasks := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		if !isRemoteTaskMetadata(row.Metadata) {
			continue
		}
		if cleanWC != "" && stringMeta(row.Metadata, "workclass_id") != cleanWC {
			continue
		}
		if cleanRepo != "" && row.Repository != cleanRepo {
			continue
		}
		if filter.Nested != nil && boolMeta(row.Metadata, "nested") != *filter.Nested {
			continue
		}
		tasks = append(tasks, s.formatTask(row))
	}
	total := len(tasks)
	if len(tasks) > limit {
		tasks = tasks[:limit]
	}
	return map[string]any{
		"tasks": tasks,
		"total": total,
	}, nil
}

// ---------------------------------------------------------------------------
// Policy evaluation (fail-closed via pkg/workclass)
// ---------------------------------------------------------------------------

func (s *RemoteTaskService) evaluatePolicy(
	ctx context.Context,
	args map[string]any,
	caller domain.Principal,
) (workclass.WorkClass, []string, bool, error) {
	if s.evaluator == nil || s.evaluator.Catalog() == nil {
		msg := "workclasses.json policy catalog is not loaded; refusing dispatch fail-closed"
		if s.catalogErr != "" {
			msg += " (" + s.catalogErr + ")"
		}
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    "policy_unavailable",
			Message: msg,
		}
	}

	wcID := firstNonEmpty(stringArg(args, "workclass"), stringArg(args, "work_class"))
	if wcID == "" {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusBadRequest,
			Code:    "invalid_request",
			Message: "workclass is required",
		}
	}
	wc, ok := s.evaluator.Catalog().Get(wcID)
	if !ok {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonUnknownWorkClass),
			Message: fmt.Sprintf("unknown workclass %q", wcID),
		}
	}

	if wc.Gates.PreExecute == workclass.GateDeny {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonGateDenied),
			Message: fmt.Sprintf("workclass %q: pre_execute gate is set to deny", wc.ID),
		}
	}

	signedApproved := false
	if s.signedVerifier != nil {
		verified, err := s.signedVerifier(ctx, args, caller)
		if err != nil {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    "signed_approval_verification_failed",
				Message: s.redactor.Scrub("signed approval verification failed fail-closed: " + err.Error()),
			}
		}
		signedApproved = verified
	}

	if (wc.ID == workclass.PresetArchBoundary || wc.Gates.PreExecute == workclass.GateSignedApproval) && !signedApproved {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonSignedApprovalReq),
			Message: fmt.Sprintf("workclass %q requires server-verified signed human approval", wc.ID),
		}
	}
	if wc.Gates.PreExecute == workclass.GateHumanApproval && !signedApproved && !caller.HasRole(domain.RoleApprover) {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonApprovalRequired),
			Message: fmt.Sprintf("workclass %q requires human approver authorization", wc.ID),
		}
	}

	repo := firstNonEmpty(stringArg(args, "repo"), stringArg(args, "repository"))
	if trigger := stringArg(args, "trigger"); trigger != "" {
		dec := s.evaluator.CheckTrigger(workclass.TriggerRequest{
			WorkClassID: wc.ID,
			Trigger:     workclass.Trigger(trigger),
			Repo:        repo,
		})
		if !dec.Allowed {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    string(dec.Reason),
				Message: dec.Message,
				Reason:  string(dec.Reason),
			}
		}
	}

	if len(wc.Scope.Repos) > 0 && !workclass.RepoAllowed(repo, wc.Scope.Repos) {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonRepoOutOfScope),
			Message: fmt.Sprintf("workclass %q: repository %q is outside scope.repos", wc.ID, repo),
		}
	}

	rawPaths, err := extractStringSliceArg(args, "target_paths", "paths")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	entries := make([]workclass.DiffEntry, 0, len(rawPaths))
	for _, p := range rawPaths {
		entries = append(entries, workclass.DiffEntry{Path: p})
	}
	if len(entries) > 0 {
		pathDec := s.evaluator.CheckPaths(workclass.PathCheckRequest{
			WorkClassID:                wc.ID,
			Repo:                       repo,
			Entries:                    entries,
			ArchBoundarySignedApproval: wc.ID == workclass.PresetArchBoundary && signedApproved,
		})
		if !pathDec.Allowed {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:     http.StatusForbidden,
				Code:       string(pathDec.Reason),
				Message:    pathDec.Message,
				Reason:     string(pathDec.Reason),
				Violations: pathDec.Violations,
			}
		}
	}

	canonicalPaths := make([]string, 0, len(rawPaths))
	for _, p := range rawPaths {
		canon, err := workclass.CanonicalizePath(p)
		if err != nil {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusForbidden,
				Code:    string(workclass.ReasonMalformedPath),
				Message: err.Error(),
			}
		}
		canonicalPaths = append(canonicalPaths, canon)
	}

	estimatedUSD, err := parseNonNegFloat(args, "estimated_usd")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	maxUSD, err := parseNonNegFloat(args, "max_usd")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	effectiveUSD := max(estimatedUSD, maxUSD)

	wallSecs, err := parseNonNegFloat(args, "max_wall_clock_seconds")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	if rawWall := stringArg(args, "max_wall_clock"); rawWall != "" {
		dur, err := time.ParseDuration(rawWall)
		if err != nil || dur < 0 {
			return workclass.WorkClass{}, nil, false, &RemoteTaskError{
				Status:  http.StatusBadRequest,
				Code:    "invalid_request",
				Message: fmt.Sprintf("invalid max_wall_clock duration %q", rawWall),
			}
		}
		wallSecs = max(wallSecs, dur.Seconds())
	}
	if wallSecs > wc.Budget.MaxWallClock.Duration().Seconds() {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonWallClockExceeded),
			Message: fmt.Sprintf("workclass %q: requested wall clock %gs exceeds budget.max_wall_clock %s", wc.ID, wallSecs, wc.Budget.MaxWallClock.Duration()),
		}
	}

	spawnDepth, err := parseNonNegInt(args, "spawn_depth")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	maxRetries, err := parseNonNegInt(args, "max_retries")
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}
	if maxRetries > wc.Budget.MaxRetries {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(workclass.ReasonRetriesExceeded),
			Message: fmt.Sprintf("workclass %q: max_retries %d exceeds budget.max_retries %d", wc.ID, maxRetries, wc.Budget.MaxRetries),
		}
	}

	activeCount, err := s.countActiveTasksForWorkClass(ctx, wc.ID)
	if err != nil {
		return workclass.WorkClass{}, nil, false, err
	}

	spawnDec := s.evaluator.CheckSpawn(workclass.SpawnRequest{
		WorkClassID:  wc.ID,
		ActiveRuns:   activeCount,
		SpawnDepth:   spawnDepth,
		EstimatedUSD: effectiveUSD,
		Repo:         repo,
	})
	if !spawnDec.Allowed {
		return workclass.WorkClass{}, nil, false, &RemoteTaskError{
			Status:  http.StatusForbidden,
			Code:    string(spawnDec.Reason),
			Message: spawnDec.Message,
			Reason:  string(spawnDec.Reason),
		}
	}

	return wc, canonicalPaths, signedApproved, nil
}

func (s *RemoteTaskService) countActiveTasksForWorkClass(ctx context.Context, wcID string) (int, error) {
	tenantID, err := tenantIDFromContext(ctx, s.defaultTenantID)
	if err != nil {
		return 0, err
	}
	var rows []domain.Workstream
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		rows, listErr = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{})
		return listErr
	})
	if err != nil {
		return 0, err
	}
	count := 0
	for _, row := range rows {
		if !isRemoteTaskMetadata(row.Metadata) {
			continue
		}
		if stringMeta(row.Metadata, "workclass_id") == wcID && !domain.IsTerminalWorkstreamStatus(row.Status) {
			count++
		}
	}
	return count, nil
}

func (s *RemoteTaskService) loadRemoteWorkstream(ctx context.Context, taskID string) (domain.Workstream, error) {
	cleanID := strings.TrimSpace(taskID)
	if cleanID == "" {
		return domain.Workstream{}, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "task_id is required"}
	}
	if s.store == nil {
		return domain.Workstream{}, &RemoteTaskError{Status: http.StatusServiceUnavailable, Code: "store_unavailable", Message: "execution store is not configured"}
	}
	tenantID, err := tenantIDFromContext(ctx, s.defaultTenantID)
	if err != nil {
		return domain.Workstream{}, err
	}
	var ws domain.Workstream
	err = s.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var getErr error
		ws, getErr = repos.Execution.GetWorkstream(ctx, cleanID)
		return getErr
	})
	if err != nil {
		if domain.IsCode(err, domain.ErrCodeNotFound) {
			return domain.Workstream{}, &RemoteTaskError{Status: http.StatusNotFound, Code: "task_not_found", Message: fmt.Sprintf("remote task %q was not found", cleanID)}
		}
		return domain.Workstream{}, err
	}
	if !isRemoteTaskMetadata(ws.Metadata) {
		return domain.Workstream{}, &RemoteTaskError{Status: http.StatusNotFound, Code: "task_not_found", Message: fmt.Sprintf("remote task %q was not found", cleanID)}
	}
	return ws, nil
}

func (s *RemoteTaskService) formatTask(ws domain.Workstream) map[string]any {
	meta := ws.Metadata
	var completedAt any
	if ws.CompletedAt != nil {
		completedAt = float64(ws.CompletedAt.UnixNano()) / 1e9
	}
	routingVal := meta["routing"]
	if routingVal == nil {
		routingVal = map[string]any{}
	}
	targetPathsVal := meta["target_paths"]
	if targetPathsVal == nil {
		targetPathsVal = []string{}
	}
	doc := map[string]any{
		"task_id":          ws.ID,
		"workstream_id":    ws.ID,
		"status":           string(ws.Status),
		"workclass_id":     stringMeta(meta, "workclass_id"),
		"workflow_name":    firstNonEmpty(stringMeta(meta, "workflow_name"), ws.Kind),
		"workflow_run_id":  stringMeta(meta, "workflow_run_id"),
		"hatchet_status":   stringMeta(meta, "hatchet_status"),
		"dispatch_backend": stringMeta(meta, "dispatch_backend"),
		"title":            stringMeta(meta, "title"),
		"repository":       ws.Repository,
		"branch":           ws.Branch,
		"pr_ref":           ws.PRRef,
		"project":          ws.Project,
		"plan_key":         ws.PlanKey,
		"worker_host":      ws.WorkerHost,
		"session_id":       ws.SessionID,
		"deploy_env":       stringMeta(meta, "deploy_env"),
		"nested":           boolMeta(meta, "nested"),
		"requires_kvm":     boolMeta(meta, "requires_kvm"),
		"routing":          routingVal,
		"target_paths":     targetPathsVal,
		"traceparent":      stringMeta(meta, "traceparent"),
		"trace_id":         stringMeta(meta, "trace_id"),
		"correlation_id":   stringMeta(meta, "correlation_id"),
		"created_at":       float64(ws.CreatedAt.UnixNano()) / 1e9,
		"updated_at":       float64(ws.UpdatedAt.UnixNano()) / 1e9,
		"completed_at":     completedAt,
	}
	if out, ok := meta["output"]; ok && out != nil {
		doc["output"] = out
	}
	if errMsg := stringMeta(meta, "error"); errMsg != "" {
		doc["error"] = errMsg
	}
	if cb := stringMeta(meta, "cancelled_by"); cb != "" {
		doc["cancelled_by"] = cb
		doc["cancel_reason"] = stringMeta(meta, "cancel_reason")
	}
	scrubbed, _ := s.redactor.ScrubValue(doc).(map[string]any)
	return scrubbed
}

func (s *RemoteTaskService) bufferedEvents(meta map[string]any, sinceSeq *int64, limit int) []TaskEvent {
	rawList, _ := meta["buffered_events"].([]any)
	out := make([]TaskEvent, 0, len(rawList))
	for _, raw := range rawList {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		ev := mapToEvent(m)
		if sinceSeq != nil && ev.Seq > 0 && ev.Seq <= *sinceSeq {
			continue
		}
		out = append(out, s.scrubEvent(ev))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

func (s *RemoteTaskService) scrubEvent(ev TaskEvent) TaskEvent {
	ev.Event = s.redactor.Scrub(ev.Event)
	ev.ID = s.redactor.Scrub(ev.ID)
	if ev.Data != nil {
		if scrubbed, ok := s.redactor.ScrubValue(ev.Data).(map[string]any); ok {
			ev.Data = scrubbed
		}
	}
	return ev
}

func (s *RemoteTaskService) emitSpan(ctx context.Context, name string, trace TraceContext, start time.Time, attrs map[string]any, ok bool, errMsg string) {
	if s.spans == nil {
		return
	}
	s.spans.EmitSpan(ctx, SpanRecord{
		Name:        name,
		Trace:       trace,
		StartTime:   start,
		EndTime:     s.now(),
		Attributes:  attrs,
		StatusOK:    ok,
		StatusError: errMsg,
	})
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

func appendBufferedEvent(meta map[string]any, now time.Time, eventType string, data map[string]any) TaskEvent {
	rawList, _ := meta["buffered_events"].([]any)
	var maxSeq int64
	for _, item := range rawList {
		if m, ok := item.(map[string]any); ok {
			if seq := int64FromAny(m["seq"]); seq > maxSeq {
				maxSeq = seq
			}
		}
	}
	ev := TaskEvent{
		Seq:   maxSeq + 1,
		Event: eventType,
		Time:  now.Format(time.RFC3339Nano),
		Data:  data,
	}
	rawList = append(rawList, eventToMap(ev))
	if len(rawList) > maxBufferedEvents {
		rawList = rawList[len(rawList)-maxBufferedEvents:]
	}
	meta["buffered_events"] = rawList
	return ev
}

func eventToMap(ev TaskEvent) map[string]any {
	m := map[string]any{
		"event": ev.Event,
	}
	if ev.Seq > 0 {
		m["seq"] = ev.Seq
	}
	if ev.ID != "" {
		m["id"] = ev.ID
	}
	if ev.Time != "" {
		m["time"] = ev.Time
	}
	if ev.Data != nil {
		m["data"] = ev.Data
	}
	return m
}

func mapToEvent(m map[string]any) TaskEvent {
	ev := TaskEvent{
		Seq:   int64FromAny(m["seq"]),
		ID:    stringMeta(m, "id"),
		Event: stringMeta(m, "event"),
		Time:  stringMeta(m, "time"),
	}
	if d, ok := m["data"].(map[string]any); ok {
		ev.Data = d
	}
	return ev
}

func isTerminalTaskEvent(ev TaskEvent) bool {
	switch strings.ToLower(strings.TrimSpace(ev.Event)) {
	case "completed", "failed", "cancelled":
		return true
	case "status":
		if ev.Data != nil {
			st := domain.WorkstreamStatus(strings.ToLower(strings.TrimSpace(stringMeta(ev.Data, "status"))))
			return domain.IsTerminalWorkstreamStatus(st)
		}
	}
	return false
}

func routingToMap(r CapabilityRouting) map[string]any {
	return map[string]any{
		"deploy_env":            r.DeployEnv,
		"runtime_class":         r.RuntimeClass,
		"backend":               r.Backend,
		"preferred_backend":     r.PreferredBackend,
		"allowed_backends":      r.AllowedBackends,
		"excluded_backends":     r.ExcludedBackends,
		"nested":                r.Nested,
		"requires_kvm":          r.RequiresKVM,
		"desired_worker_labels": r.DesiredWorkerLabels,
		"labels":                r.Labels,
		"step_requirements":     r.StepRequirements,
	}
}

func isRemoteTaskMetadata(meta map[string]any) bool {
	return boolMeta(meta, "remote_task")
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(src))
	maps.Copy(out, src)
	return out
}

func stringArg(args map[string]any, key string) string {
	if args == nil {
		return ""
	}
	s, ok := args[key].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func stringMeta(meta map[string]any, key string) string {
	return stringArg(meta, key)
}

func boolMeta(meta map[string]any, key string) bool {
	if meta == nil {
		return false
	}
	b, _ := meta[key].(bool)
	return b
}

func parseBoolArg(args map[string]any, key string, fallback bool) (bool, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return fallback, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a boolean"}
	}
	return b, nil
}

func parseNonNegFloat(args map[string]any, key string) (float64, error) {
	v, ok := args[key]
	if !ok || v == nil || v == "" {
		return 0, nil
	}
	if _, isBool := v.(bool); isBool {
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int:
		f = float64(x)
	case int64:
		f = float64(x)
	case json.Number:
		parsed, err := x.Float64()
		if err != nil {
			return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
		}
		f = parsed
	default:
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be a number"}
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be finite and >= 0"}
	}
	return f, nil
}

func parseNonNegInt(args map[string]any, key string) (int, error) {
	p, err := parseOptionalNonNegInt(args, key)
	if err != nil || p == nil {
		return 0, err
	}
	return *p, nil
}

func parseOptionalNonNegInt(args map[string]any, key string) (*int, error) {
	v, ok := args[key]
	if !ok || v == nil || v == "" {
		return nil, nil
	}
	if _, isBool := v.(bool); isBool {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
	}
	var n int
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
		}
		n = int(x)
	case int:
		n = x
	case int64:
		n = int(x)
	case json.Number:
		parsed, err := x.Int64()
		if err != nil {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
		}
		n = int(parsed)
	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be an integer"}
	}
	if n < 0 {
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: key + " must be >= 0"}
	}
	return &n, nil
}

func extractStringSliceArg(args map[string]any, primary, fallback string) ([]string, error) {
	raw, ok := args[primary]
	if !ok || raw == nil {
		raw, ok = args[fallback]
		if !ok || raw == nil {
			return nil, nil
		}
	}
	switch arr := raw.(type) {
	case []string:
		return slices.Clone(arr), nil
	case []any:
		out := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: primary + " elements must be strings"}
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: primary + " must be a list of relative file paths"}
	}
}

func int64FromAny(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	default:
		return 0
	}
}

func errorCodeOf(err error) string {
	if rte, ok := errors.AsType[*RemoteTaskError](err); ok {
		return rte.Code
	}
	if de, ok := errors.AsType[*domain.Error](err); ok {
		return string(de.Code)
	}
	return "internal_error"
}
