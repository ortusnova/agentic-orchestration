package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

// RemoteTaskStore is the minimal tenant-scoped Unit-of-Work persistence
// interface required for remote tasks, satisfied directly by *store.Store.
type RemoteTaskStore interface {
	store.TenantTxRunner
}

// TaskDispatchRequest carries a validated, policy-admitted remote task ready for
// backend execution (e.g. Hatchet workflow trigger).
type TaskDispatchRequest struct {
	TenantID            domain.TenantID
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
	Provider            string
	Model               string
	ACPPolicy           string
	Principal           string
	DelegatedBy         string
	PrincipalGroups     []string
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
	WorkClassResolver      func(ctx context.Context, tenantID domain.TenantID) (*workclass.Catalog, error)
	CatalogError           string
	Dispatcher             TaskDispatcher
	ProviderCatalog        ACPGatewayClient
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

// ListTasksFilter filters ListTasks results.
type ListTasksFilter struct {
	Status    string
	WorkClass string
	Repo      string
	Project   string
	Nested    *bool
	Limit     int
}

type tenantTaskKey struct {
	tenantID domain.TenantID
	taskID   string
}

// RemoteTaskService implements fail-closed WorkClass admission, deterministic
// capability routing, durable CNPG/SQLite task persistence, and live SSE event
// streaming shared by `/api/v1/remote-tasks*`, `/mcp/remote`, and `/mcp/workstream`.
type RemoteTaskService struct {
	store             RemoteTaskStore
	evaluator         *workclass.PolicyEvaluator
	workClassResolver func(ctx context.Context, tenantID domain.TenantID) (*workclass.Catalog, error)
	catalogErr        string
	dispatcher        TaskDispatcher
	providerCatalog   ACPGatewayClient
	events            TaskEventProvider
	signedVerifier    SignedApprovalVerifier
	spans             SpanEmitter
	redactor          *SecretRedactor
	deployEnv         string
	defaultBrokerURL  string
	defaultTenantID   domain.TenantID
	sseHeartbeat      time.Duration
	now               func() time.Time
	log               *slog.Logger

	// subMu guards subscribers for live SSE fanout, strictly scoped by (tenantID, taskID).
	subMu       sync.RWMutex
	subscribers map[tenantTaskKey]map[chan TaskEvent]struct{}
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
		store:             cfg.Store,
		evaluator:         eval,
		workClassResolver: cfg.WorkClassResolver,
		catalogErr:        strings.TrimSpace(cfg.CatalogError),
		dispatcher:        cfg.Dispatcher,
		providerCatalog:   cfg.ProviderCatalog,
		events:            cfg.Events,
		signedVerifier:    cfg.SignedApprovalVerifier,
		spans:             cfg.SpanEmitter,
		redactor:          redactor,
		deployEnv:         deployEnv,
		defaultBrokerURL:  strings.TrimRight(strings.TrimSpace(cfg.DefaultBrokerURL), "/"),
		defaultTenantID:   defTenant,
		sseHeartbeat:      hb,
		now:               clock,
		log:               log,
		subscribers:       make(map[tenantTaskKey]map[chan TaskEvent]struct{}),
	}
}

// Redactor returns the service's SecretRedactor.
func (s *RemoteTaskService) Redactor() *SecretRedactor {
	if s == nil {
		return nil
	}
	return s.redactor
}

func (s *RemoteTaskService) tenantIDFromCtx(ctx context.Context) (domain.TenantID, error) {
	return tenantIDFromContext(ctx, s.defaultTenantID)
}

// PublishEvent fans out a redacted event to active SSE subscribers of taskID
// in the service's default tenant. Multi-tenant callers should prefer
// PublishEventForTenant.
func (s *RemoteTaskService) PublishEvent(taskID string, ev TaskEvent) {
	if s == nil {
		return
	}
	s.PublishEventForTenant(s.defaultTenantID, taskID, ev)
}

// PublishEventForTenant fans out a redacted event strictly to active SSE
// subscribers bound to (tenantID, taskID).
func (s *RemoteTaskService) PublishEventForTenant(tenantID domain.TenantID, taskID string, ev TaskEvent) {
	if s == nil {
		return
	}
	key := tenantTaskKey{tenantID: tenantID.Normalized(), taskID: taskID}
	clean := s.scrubEvent(ev)
	s.subMu.RLock()
	subs := s.subscribers[key]
	for ch := range subs {
		select {
		case ch <- clean:
		default:
			// Drop if subscriber buffer is full to avoid blocking writers.
		}
	}
	s.subMu.RUnlock()
}

func (s *RemoteTaskService) subscribe(tenantID domain.TenantID, taskID string) (chan TaskEvent, func()) {
	key := tenantTaskKey{tenantID: tenantID.Normalized(), taskID: taskID}
	ch := make(chan TaskEvent, 64)
	s.subMu.Lock()
	if s.subscribers[key] == nil {
		s.subscribers[key] = make(map[chan TaskEvent]struct{})
	}
	s.subscribers[key][ch] = struct{}{}
	s.subMu.Unlock()
	return ch, func() {
		s.subMu.Lock()
		if subs, ok := s.subscribers[key]; ok {
			delete(subs, ch)
			if len(subs) == 0 {
				delete(s.subscribers, key)
			}
		}
		s.subMu.Unlock()
	}
}

// ---------------------------------------------------------------------------
// Core RemoteTaskService lifecycle operations
// ---------------------------------------------------------------------------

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

	provider, model, acpPolicy, err := parseSubagentProviderArgs(args)
	if err != nil {
		return nil, err
	}

	taskID := "rtask-" + randomHexBytes(6)
	workstreamID := taskID

	subagentPrincipal, delegatedBy, principalGroups := deriveSubagentDelegation(workstreamID, caller)
	resolvedProvider, resolvedModel, err := s.authorizeSubagentProvider(ctx, tenantID, subagentPrincipal, delegatedBy, principalGroups, provider, model)
	if err != nil {
		s.emitSpan(ctx, "remote_mcp.dispatch_task", trace, start, map[string]any{
			"workclass.id":         wc.ID,
			"gen_ai.provider.name": provider,
			"gen_ai.request.model": model,
			"denied.code":          errorCodeOf(err),
		}, false, err.Error())
		return nil, err
	}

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
	stampedMeta["tenant_id"] = string(tenantID)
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
	stampedMeta["subagent.principal"] = subagentPrincipal
	if delegatedBy != "" {
		stampedMeta["subagent.delegated_by"] = delegatedBy
	} else {
		delete(stampedMeta, "subagent.delegated_by")
	}
	if resolvedProvider != "" {
		stampedMeta["subagent.provider"] = resolvedProvider
	} else {
		delete(stampedMeta, "subagent.provider")
	}
	if resolvedModel != "" {
		stampedMeta["subagent.model"] = resolvedModel
	} else {
		delete(stampedMeta, "subagent.model")
	}
	if acpPolicy != "" {
		stampedMeta["subagent.acp_policy"] = acpPolicy
	} else {
		delete(stampedMeta, "subagent.acp_policy")
	}

	var userInput map[string]any
	if m, ok := args["input"].(map[string]any); ok {
		userInput = m
	}

	receipt, err := s.dispatcher.DispatchTask(ctx, TaskDispatchRequest{
		TenantID:            tenantID,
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
		Provider:            resolvedProvider,
		Model:               resolvedModel,
		ACPPolicy:           acpPolicy,
		Principal:           subagentPrincipal,
		DelegatedBy:         delegatedBy,
		PrincipalGroups:     principalGroups,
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
		slog.Error("remote task dispatch failed", slog.String("error", s.redactor.Scrub(err.Error())))
		return nil, &RemoteTaskError{
			Status:  http.StatusBadGateway,
			Code:    "dispatch_failed",
			Message: "upstream dispatch service unavailable",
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
	dispatchedEventData := map[string]any{
		"task_id":         taskID,
		"workstream_id":   workstreamID,
		"workclass_id":    wc.ID,
		"workflow_run_id": receipt.WorkflowRunID,
		"runtime_class":   routing.RuntimeClass,
		"backend":         effectiveBackend,
	}
	if resolvedProvider != "" {
		dispatchedEventData["provider"] = resolvedProvider
	}
	if resolvedModel != "" {
		dispatchedEventData["model"] = resolvedModel
	}
	if acpPolicy != "" {
		dispatchedEventData["acp_policy"] = acpPolicy
	}
	if delegatedBy != "" {
		dispatchedEventData["delegated_by"] = delegatedBy
	}
	dispatchedEvent := TaskEvent{
		Seq:   1,
		Event: "dispatched",
		Time:  now.Format(time.RFC3339Nano),
		Data:  dispatchedEventData,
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
		"provider":                 resolvedProvider,
		"model":                    resolvedModel,
		"acp_policy":               acpPolicy,
		"delegated_by":             delegatedBy,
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

	flowID := stringArg(args, "flow_id")
	parentWSID := stringArg(args, "parent_workstream_id")
	currentStage := stringArg(args, "current_stage")
	goalID := stringArg(args, "goal_id")
	storyID := stringArg(args, "story_id")

	var ws domain.Workstream
	err = s.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		ws, txErr = repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:                 workstreamID,
			Project:            project,
			PlanKey:            planKey,
			Kind:               string(wc.DeliverableAdapter),
			Status:             normStatus,
			Repository:         repo,
			Branch:             branch,
			WorkerHost:         receipt.WorkerHost,
			SessionID:          receipt.SessionID,
			FlowID:             flowID,
			ParentWorkstreamID: parentWSID,
			CurrentStage:       currentStage,
			GoalID:             goalID,
			StoryID:            storyID,
			Metadata:           metaDoc,
		})
		if txErr != nil {
			return txErr
		}
		attemptStatus := domain.ExecutionAttemptQueued
		if normStatus == domain.WorkstreamStatusRunning {
			attemptStatus = domain.ExecutionAttemptRunning
		}
		_, txErr = repos.Execution.CreateExecutionAttempt(ctx, domain.ExecutionAttempt{
			WorkstreamID:   workstreamID,
			StoryID:        storyID,
			SessionID:      receipt.SessionID,
			AttemptNumber:  1,
			Status:         attemptStatus,
			WorkflowRunID:  receipt.WorkflowRunID,
			WorkerID:       receipt.WorkerHost,
			SandboxRuntime: effectiveBackend,
			WorkClass:      wc.ID,
			StartedAt:      now,
			Metadata: map[string]any{
				"workclass_id":  wc.ID,
				"backend":       effectiveBackend,
				"current_stage": currentStage,
				"provider":      resolvedProvider,
				"model":         resolvedModel,
				"acp_policy":    acpPolicy,
				"delegated_by":  delegatedBy,
			},
		})
		return txErr
	})
	if err != nil {
		return nil, err
	}

	s.PublishEventForTenant(tenantID, taskID, dispatchedEvent)
	spanAttrs := map[string]any{
		"workstream.id":           workstreamID,
		"workclass.id":            wc.ID,
		"routing.runtime_class":   routing.RuntimeClass,
		"routing.backend":         effectiveBackend,
		"routing.nested":          nested,
		"routing.requires_kvm":    requiresKVM,
		"hatchet.workflow_run_id": receipt.WorkflowRunID,
		"deploy.env":              deployEnv,
	}
	if resolvedProvider != "" {
		spanAttrs["gen_ai.provider.name"] = resolvedProvider
	}
	if resolvedModel != "" {
		spanAttrs["gen_ai.request.model"] = resolvedModel
	}
	if delegatedBy != "" {
		spanAttrs["subagent.delegated_by"] = delegatedBy
	}
	s.emitSpan(ctx, "remote_mcp.dispatch_task", trace, start, spanAttrs, true, "")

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
					s.PublishEventForTenant(tenantID, ws.ID, *statusEv)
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
			slog.Error("remote task cancel failed", slog.String("workstream_id", ws.ID), slog.String("error", s.redactor.Scrub(err.Error())))
			return nil, &RemoteTaskError{
				Status:  http.StatusBadGateway,
				Code:    "cancel_failed",
				Message: "upstream cancellation service unavailable",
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

	s.PublishEventForTenant(tenantID, ws.ID, cancelEv)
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
// Store loading, projection, and shared helpers
// ---------------------------------------------------------------------------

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
		"provider":         stringMeta(meta, "provider"),
		"model":            stringMeta(meta, "model"),
		"acp_policy":       stringMeta(meta, "acp_policy"),
		"delegated_by":     stringMeta(meta, "delegated_by"),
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
