package intake

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

const (
	// DefaultMaxRecords caps tracked intake records in memory.
	DefaultMaxRecords = 10_000
	// DefaultCallbackTimeout bounds outbound thread status callback HTTP calls.
	DefaultCallbackTimeout = 10 * time.Second
)

// RouterConfig configures the WorkClass intake router.
type RouterConfig struct {
	// Policy evaluates WorkClass trigger, gate, path, and concurrency rules
	// loaded from workclasses.json. When nil, Catalog is used if set; if both
	// are nil, every request fails closed.
	Policy *workclass.PolicyEvaluator
	// Catalog is an optional shortcut when Policy is nil.
	Catalog *workclass.Catalog
	// Submitter submits policy-approved workstreams into Hatchet.
	Submitter workstream.WorkstreamSubmitter
	// Emitter is adapted via workstream.EventWorkstreamSubmitter when Submitter is nil.
	Emitter workstream.HatchetEventEmitter
	// DefaultWorkClass is used when an inbound request omits WorkClassID.
	// Still validated against Policy fail-closed.
	DefaultWorkClass string
	// DeployEnv is stamped onto CorrelationMeta and submission metadata.
	DeployEnv string
	// DedupeTTL optionally keeps per-thread deduplication active after a
	// terminal status for this duration. Active (submitted/running) workstreams
	// on a thread are always deduplicated regardless of DedupeTTL.
	DedupeTTL time.Duration
	// MaxRecords caps tracked workstream records in memory (default 10,000).
	MaxRecords int
	// CallbackTimeout bounds thread callback delivery (default 10s).
	CallbackTimeout time.Duration
	// PostRejectionCallbacks posts a status callback back to the originating
	// thread when a request is rejected by WorkClass policy (default true).
	PostRejectionCallbacks *bool
	// Now overrides the clock for deterministic tests.
	Now func() time.Time
	// Logger receives structured logs.
	Logger *slog.Logger
}

// Router evaluates inbound requests and authenticated MCP intake calls against
// workclasses.json, deduplicates per thread, submits durable Hatchet
// workstreams, tracks status, and dispatches thread status callbacks.
type Router struct {
	submitter          workstream.WorkstreamSubmitter
	defaultWorkClass   string
	deployEnv          string
	dedupeTTL          time.Duration
	maxRecords         int
	callbackTimeout    time.Duration
	postRejectCallback bool
	nowFn              func() time.Time
	log                *slog.Logger
	redactor           *secretRedactor

	policyMu sync.RWMutex
	policy   *workclass.PolicyEvaluator

	connMu     sync.RWMutex
	connectors map[string]IntakeConnector
	bySource   map[Source]IntakeConnector

	mu          sync.Mutex
	records     map[string]*IntakeRecord // workstream_id -> record
	order       []string                 // insertion order of workstream_ids
	byThread    map[string]string        // thread_key -> active/latest workstream_id
	inFlight    map[string]chan struct{} // thread_key currently being submitted
	activeByWC  map[string]int           // workclass_id -> active run count
	inFlightWC  map[string]int           // workclass_id -> in-flight submission count
	externalIDs map[string]string        // source:external_event_id -> workstream_id
	extKeyByWS  map[string]string        // workstream_id -> source:external_event_id
}

// NewRouter constructs a Router from cfg.
func NewRouter(cfg RouterConfig) *Router {
	policy := cfg.Policy
	if policy == nil && cfg.Catalog != nil {
		policy = workclass.NewPolicyEvaluator(cfg.Catalog)
	}
	submitter := cfg.Submitter
	if submitter == nil && cfg.Emitter != nil {
		submitter = workstream.EventWorkstreamSubmitter{Emitter: cfg.Emitter}
	}
	maxRecs := cfg.MaxRecords
	if maxRecs <= 0 {
		maxRecs = DefaultMaxRecords
	}
	cbTimeout := cfg.CallbackTimeout
	if cbTimeout <= 0 {
		cbTimeout = DefaultCallbackTimeout
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	postReject := true
	if cfg.PostRejectionCallbacks != nil {
		postReject = *cfg.PostRejectionCallbacks
	}

	var secrets []string
	if hc, ok := submitter.(interface{ SecretValues() []string }); ok {
		secrets = append(secrets, hc.SecretValues()...)
	}
	if hc, ok := cfg.Emitter.(interface{ SecretValues() []string }); ok {
		secrets = append(secrets, hc.SecretValues()...)
	}

	return &Router{
		policy:             policy,
		submitter:          submitter,
		defaultWorkClass:   strings.TrimSpace(cfg.DefaultWorkClass),
		deployEnv:          strings.TrimSpace(cfg.DeployEnv),
		dedupeTTL:          cfg.DedupeTTL,
		maxRecords:         maxRecs,
		callbackTimeout:    cbTimeout,
		postRejectCallback: postReject,
		nowFn:              nowFn,
		log:                log,
		redactor:           newSecretRedactor(secrets...),
		connectors:         make(map[string]IntakeConnector),
		bySource:           make(map[Source]IntakeConnector),
		records:            make(map[string]*IntakeRecord),
		byThread:           make(map[string]string),
		inFlight:           make(map[string]chan struct{}),
		activeByWC:         make(map[string]int),
		inFlightWC:         make(map[string]int),
		externalIDs:        make(map[string]string),
		extKeyByWS:         make(map[string]string),
	}
}

// SetPolicy atomically replaces the active PolicyEvaluator (for SIGHUP reload).
func (r *Router) SetPolicy(policy *workclass.PolicyEvaluator) {
	r.policyMu.Lock()
	r.policy = policy
	r.policyMu.Unlock()
}

// Policy returns the active PolicyEvaluator.
func (r *Router) Policy() *workclass.PolicyEvaluator {
	r.policyMu.RLock()
	defer r.policyMu.RUnlock()
	return r.policy
}

// RegisterConnector registers conn for outbound thread status callbacks.
func (r *Router) RegisterConnector(conn IntakeConnector) {
	if r == nil || conn == nil {
		return
	}
	r.connMu.Lock()
	defer r.connMu.Unlock()
	name := strings.TrimSpace(conn.Name())
	if name != "" {
		r.connectors[name] = conn
	}
	if conn.Source().Valid() {
		if _, exists := r.bySource[conn.Source()]; !exists {
			r.bySource[conn.Source()] = conn
		}
	}
}

// Route validates req against workclasses.json, enforces per-thread
// deduplication, submits a durable Hatchet workstream, and posts a thread
// status callback.
func (r *Router) Route(ctx context.Context, req InboundRequest) (IntakeResult, error) {
	if r == nil {
		return IntakeResult{}, newIntakeError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "intake router is not initialized")
	}

	policy := r.Policy()
	if policy == nil || policy.Catalog() == nil {
		ie := newIntakeError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "workclasses.json policy catalog is not loaded; refusing intake fail-closed")
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}
	if r.submitter == nil {
		ie := newIntakeError(http.StatusServiceUnavailable, ErrCodeSubmitFailed, "hatchet workstream submitter is not configured")
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	now := r.nowFn().UTC()
	if !req.ReceivedAt.IsZero() {
		req.ReceivedAt = req.ReceivedAt.UTC()
	} else {
		req.ReceivedAt = now
	}

	// Normalize request fields.
	if !req.Source.Valid() {
		if req.Thread.Source.Valid() {
			req.Source = req.Thread.Source
		} else {
			return IntakeResult{}, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported intake source %q", req.Source))
		}
	}
	if !req.Thread.Source.Valid() {
		req.Thread.Source = req.Source
	}

	wcID := strings.TrimSpace(req.WorkClassID)
	if wcID == "" {
		wcID = r.defaultWorkClass
	}
	if wcID == "" {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "workclass_id is required")
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}
	req.WorkClassID = wcID

	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = summarizeTitle(firstNonEmpty(req.Description, req.Body))
	}
	if title == "" {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "title or message body is required")
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}
	req.Title = title
	req.Repo = strings.TrimSpace(req.Repo)
	req.Description = strings.TrimSpace(firstNonEmpty(req.Description, req.Body))
	if math.IsNaN(req.EstimatedUSD) || math.IsInf(req.EstimatedUSD, 0) || req.EstimatedUSD < 0 {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "estimated_usd must be finite and >= 0")
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	// Reject privileged internal triggers from external intake channels
	// fail-closed: human_signed requires verified signed Git commits, and
	// spawned requires an authorized parent workstream via spawn_workstream.
	if req.Trigger == workclass.TriggerHumanSigned {
		ie := &IntakeError{
			Code:         ErrCodeTriggerNotAllowed,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("workclass %q: trigger %q requires verified signed Git approval and cannot be asserted via %s intake", wcID, req.Trigger, req.Source),
			WorkClassID:  wcID,
			DenialReason: workclass.ReasonSignedApprovalReq,
		}
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}
	if req.Trigger == workclass.TriggerSpawned {
		ie := &IntakeError{
			Code:         ErrCodeTriggerNotAllowed,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("workclass %q: trigger %q requires an authorized parent workstream and cannot be asserted via %s intake", wcID, req.Trigger, req.Source),
			WorkClassID:  wcID,
			DenialReason: workclass.ReasonTriggerNotAllowed,
		}
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	// 1. Evaluate WorkClass catalog + Trigger + Repo scope fail-closed.
	wc, ok := policy.Catalog().Get(wcID)
	if !ok {
		ie := &IntakeError{
			Code:         ErrCodeUnknownWorkClass,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("unknown workclass %q", wcID),
			WorkClassID:  wcID,
			DenialReason: workclass.ReasonUnknownWorkClass,
		}
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	trigDec := policy.CheckTrigger(workclass.TriggerRequest{
		WorkClassID: wcID,
		Trigger:     req.Trigger,
		Repo:        req.Repo,
	})
	if !trigDec.Allowed {
		code := ErrCodeTriggerNotAllowed
		if trigDec.Reason == workclass.ReasonRepoOutOfScope {
			code = ErrCodeRepoOutOfScope
		}
		ie := &IntakeError{
			Code:         code,
			HTTPStatus:   http.StatusForbidden,
			Message:      trigDec.Message,
			WorkClassID:  wcID,
			DenialReason: trigDec.Reason,
			Escalation:   trigDec.Escalation,
		}
		r.log.Info("intake policy denied trigger",
			slog.String("source", string(req.Source)),
			slog.String("workclass", wcID),
			slog.String("trigger", string(req.Trigger)),
			slog.String("reason", string(trigDec.Reason)))
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	// 2. Enforce pre_execute hard-deny / arch-boundary invariants fail-closed.
	if wc.Gates.PreExecute == workclass.GateDeny {
		ie := &IntakeError{
			Code:         ErrCodeGateDenied,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("workclass %q: pre_execute gate is set to deny", wcID),
			WorkClassID:  wcID,
			DenialReason: workclass.ReasonGateDenied,
			Escalation:   wc.Escalation.OnPolicyDenial,
		}
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}
	if wcID == workclass.PresetArchBoundary {
		ie := &IntakeError{
			Code:         ErrCodeGateDenied,
			HTTPStatus:   http.StatusForbidden,
			Message:      fmt.Sprintf("workclass %q requires signed Git approval and cannot be initiated via intake", wcID),
			WorkClassID:  wcID,
			DenialReason: workclass.ReasonSignedApprovalReq,
			Escalation:   wc.Escalation.OnPolicyDenial,
		}
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	// 3. Validate optional target_paths against protected_paths fail-closed.
	if len(req.TargetPaths) > 0 {
		entries := make([]workclass.DiffEntry, 0, len(req.TargetPaths))
		for _, p := range req.TargetPaths {
			entries = append(entries, workclass.DiffEntry{Operation: workclass.DiffModify, Path: p})
		}
		pathDec := policy.CheckPaths(workclass.PathCheckRequest{
			WorkClassID: wcID,
			Repo:        req.Repo,
			Entries:     entries,
		})
		if !pathDec.Allowed {
			code := ErrCodePathViolation
			if pathDec.Reason == workclass.ReasonRepoOutOfScope {
				code = ErrCodeRepoOutOfScope
			}
			ie := &IntakeError{
				Code:         code,
				HTTPStatus:   http.StatusForbidden,
				Message:      pathDec.Message,
				WorkClassID:  wcID,
				DenialReason: pathDec.Reason,
				Escalation:   pathDec.Escalation,
				Violations:   pathDec.Violations,
			}
			r.maybePostRejection(ctx, req, ie)
			return IntakeResult{}, ie
		}
	}

	wfName := strings.TrimSpace(req.WorkflowName)
	if wfName == "" {
		wfName = string(wc.DeliverableAdapter)
	} else if wfName != string(wc.DeliverableAdapter) && wfName != wc.ID {
		ie := newIntakeError(http.StatusForbidden, ErrCodeGateDenied, fmt.Sprintf("workflow_name %q is not bound to workclass %q", wfName, wc.ID))
		ie.WorkClassID = wc.ID
		r.maybePostRejection(ctx, req, ie)
		return IntakeResult{}, ie
	}

	threadKey := req.Thread.Key()
	extKey := ""
	if id := strings.TrimSpace(req.ExternalEventID); id != "" {
		extKey = string(req.Source) + ":" + id
	}

	// 4. Atomically check per-thread & external-event deduplication and
	//    WorkClass concurrency/budget caps before submitting to Hatchet.
	existing, isDup, reserveErr := r.reserve(ctx, policy, wcID, req.Repo, req.EstimatedUSD, threadKey, extKey, now)
	if reserveErr != nil {
		if reserveErr.HTTPStatus != http.StatusRequestTimeout {
			r.maybePostRejection(ctx, req, reserveErr)
		}
		return IntakeResult{}, reserveErr
	}
	if isDup {
		res := IntakeResult{
			Status:             StatusDeduplicated,
			Deduplicated:       true,
			WorkstreamID:       existing.WorkstreamID,
			WorkflowRunID:      existing.WorkflowRunID,
			WorkflowName:       existing.WorkflowName,
			WorkClassID:        existing.WorkClassID,
			DeliverableAdapter: existing.DeliverableAdapter,
			ThreadKey:          threadKey,
			CorrelationID:      existing.CorrelationID,
			Trigger:            existing.Trigger,
			Message:            fmt.Sprintf("Deduplicated onto active workstream %s.", existing.WorkstreamID),
			CreatedAt:          existing.CreatedAt,
			UpdatedAt:          now,
		}
		cb := StatusCallback{
			WorkstreamID:       existing.WorkstreamID,
			WorkflowRunID:      existing.WorkflowRunID,
			WorkClassID:        existing.WorkClassID,
			DeliverableAdapter: existing.DeliverableAdapter,
			Status:             StatusDeduplicated,
			Deduplicated:       true,
			Message:            FormatStatusMessage(StatusCallback{WorkstreamID: existing.WorkstreamID, WorkClassID: existing.WorkClassID, Status: StatusDeduplicated}),
			CorrelationID:      existing.CorrelationID,
			Thread:             req.Thread,
			UpdatedAt:          now,
		}
		posted, cbErr := r.postCallback(ctx, req.Connector, req.Source, cb)
		res.CallbackPosted = posted
		res.CallbackError = cbErr
		r.log.Info("intake request deduplicated",
			slog.String("source", string(req.Source)),
			slog.String("thread_key", threadKey),
			slog.String("workstream_id", existing.WorkstreamID),
			slog.Int("duplicate_count", existing.DuplicateCount))
		return res, nil
	}

	committed := false
	defer func() {
		if !committed {
			r.rollback(wcID, threadKey)
		}
	}()

	wsID := "ws-intake-" + wcID + "-" + randomID()
	corrID := firstNonEmpty(req.CorrelationID, "corr-"+randomID())

	meta := make(map[string]string, len(req.Metadata)+12)
	maps.Copy(meta, req.Metadata)
	meta["workstream.id"] = wsID
	meta["workstream.workclass"] = wc.ID
	meta["workclass_id"] = wc.ID
	meta["workstream.deliverable_adapter"] = string(wc.DeliverableAdapter)
	meta["workstream.trigger"] = string(req.Trigger)
	meta["workstream.pre_execute_gate"] = string(wc.Gates.PreExecute)
	meta["workstream.ship_gate"] = string(wc.Gates.Ship)
	meta["intake.source"] = string(req.Source)
	if req.Connector != "" {
		meta["intake.connector"] = req.Connector
	}
	if threadKey != "" {
		meta["intake.thread_key"] = threadKey
	}
	if req.Thread.ChannelID != "" {
		meta["intake.channel_id"] = req.Thread.ChannelID
	}
	if req.Thread.ThreadID != "" {
		meta["intake.thread_id"] = req.Thread.ThreadID
	}
	if req.ActorID != "" {
		meta["intake.actor_id"] = req.ActorID
	}
	meta["correlation_id"] = corrID
	if r.deployEnv != "" {
		meta["deploy_env"] = r.deployEnv
	}

	inputMap := make(map[string]any, len(req.Input)+4)
	maps.Copy(inputMap, req.Input)
	inputMap["intake_source"] = string(req.Source)
	inputMap["thread"] = req.Thread
	if req.ActorID != "" || req.ActorName != "" {
		inputMap["actor"] = map[string]string{
			"id":   req.ActorID,
			"name": req.ActorName,
		}
	}
	if req.Body != "" {
		inputMap["raw_body"] = req.Body
	}

	sub := workstream.ChildWorkstreamSubmission{
		WorkstreamID:       wsID,
		ParentWorkstreamID: "",
		SpawnDepth:         0,
		WorkClassID:        wc.ID,
		DeliverableAdapter: string(wc.DeliverableAdapter),
		WorkflowName:       wfName,
		Trigger:            req.Trigger,
		Title:              req.Title,
		Description:        req.Description,
		Repo:               req.Repo,
		TargetPaths:        slices.Clone(req.TargetPaths),
		EstimatedUSD:       req.EstimatedUSD,
		Correlation: workstream.CorrelationMeta{
			CorrelationID: corrID,
			Source:        string(req.Source),
			Fingerprint:   firstNonEmpty(threadKey, wsID),
			DeliveryID:    req.ExternalEventID,
			DeployEnv:     r.deployEnv,
			WorkstreamID:  wsID,
			Repo:          req.Repo,
		},
		Metadata:    meta,
		Input:       inputMap,
		SubmittedAt: now,
	}

	receipt, err := r.submitter.SubmitWorkstream(ctx, sub)
	if err != nil {
		msg := r.redactor.scrub("failed to submit workstream to Hatchet: " + err.Error())
		r.log.Warn("intake hatchet submission failed",
			slog.String("source", string(req.Source)),
			slog.String("workclass", wc.ID),
			slog.String("thread_key", threadKey),
			slog.String("error", msg))
		return IntakeResult{}, newIntakeError(http.StatusBadGateway, ErrCodeSubmitFailed, msg)
	}

	rec := &IntakeRecord{
		WorkstreamID:       wsID,
		WorkflowRunID:      receipt.WorkflowRunID,
		WorkflowName:       firstNonEmpty(receipt.WorkflowName, wfName),
		WorkClassID:        wc.ID,
		DeliverableAdapter: string(wc.DeliverableAdapter),
		Source:             req.Source,
		Connector:          req.Connector,
		Trigger:            req.Trigger,
		Title:              req.Title,
		Repo:               req.Repo,
		ActorID:            req.ActorID,
		ActorName:          req.ActorName,
		Thread:             req.Thread,
		ThreadKey:          threadKey,
		CorrelationID:      corrID,
		Status:             StatusSubmitted,
		Message:            FormatStatusMessage(StatusCallback{WorkstreamID: wsID, WorkflowRunID: receipt.WorkflowRunID, WorkClassID: wc.ID, Status: StatusSubmitted}),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	r.commit(rec, wc.ID, threadKey, extKey)
	committed = true

	cb := StatusCallback{
		WorkstreamID:       rec.WorkstreamID,
		WorkflowRunID:      rec.WorkflowRunID,
		WorkClassID:        rec.WorkClassID,
		DeliverableAdapter: rec.DeliverableAdapter,
		Status:             StatusSubmitted,
		Message:            rec.Message,
		CorrelationID:      rec.CorrelationID,
		Thread:             rec.Thread,
		UpdatedAt:          now,
	}
	posted, cbErr := r.postCallback(ctx, req.Connector, req.Source, cb)

	r.log.Info("intake workstream submitted",
		slog.String("source", string(req.Source)),
		slog.String("connector", req.Connector),
		slog.String("workclass", wc.ID),
		slog.String("workstream_id", rec.WorkstreamID),
		slog.String("workflow_run_id", rec.WorkflowRunID),
		slog.String("thread_key", threadKey),
		slog.Bool("callback_posted", posted))

	return IntakeResult{
		Status:             StatusSubmitted,
		Deduplicated:       false,
		WorkstreamID:       rec.WorkstreamID,
		WorkflowRunID:      rec.WorkflowRunID,
		WorkflowName:       rec.WorkflowName,
		WorkClassID:        rec.WorkClassID,
		DeliverableAdapter: rec.DeliverableAdapter,
		ThreadKey:          threadKey,
		CorrelationID:      rec.CorrelationID,
		Trigger:            rec.Trigger,
		Message:            rec.Message,
		CallbackPosted:     posted,
		CallbackError:      cbErr,
		CreatedAt:          rec.CreatedAt,
		UpdatedAt:          rec.UpdatedAt,
	}, nil
}

// UpdateStatus updates a tracked workstream's lifecycle status, releases
// active concurrency when terminal, and posts a status callback back to the
// originating thread.
func (r *Router) UpdateStatus(ctx context.Context, workstreamID string, status WorkstreamStatus, message string) (IntakeRecord, error) {
	if r == nil {
		return IntakeRecord{}, newIntakeError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "intake router is not initialized")
	}
	if !status.Valid() {
		return IntakeRecord{}, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unsupported workstream status %q", status))
	}
	id := strings.TrimSpace(workstreamID)
	if id == "" {
		return IntakeRecord{}, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "workstream_id is required")
	}

	now := r.nowFn().UTC()

	r.mu.Lock()
	rec, ok := r.records[id]
	if !ok {
		r.mu.Unlock()
		return IntakeRecord{}, newIntakeError(http.StatusNotFound, ErrCodeNotFound, fmt.Sprintf("workstream %q not found", id))
	}
	wasTerminal := rec.Status.Terminal()
	rec.Status = status
	rec.UpdatedAt = now
	if msg := strings.TrimSpace(message); msg != "" {
		rec.Message = msg
	} else {
		rec.Message = FormatStatusMessage(StatusCallback{
			WorkstreamID:  rec.WorkstreamID,
			WorkflowRunID: rec.WorkflowRunID,
			WorkClassID:   rec.WorkClassID,
			Status:        status,
		})
	}
	if !wasTerminal && status.Terminal() {
		if r.activeByWC[rec.WorkClassID] > 0 {
			r.activeByWC[rec.WorkClassID]--
		}
	}
	snapshot := *rec
	r.mu.Unlock()

	cb := StatusCallback{
		WorkstreamID:       snapshot.WorkstreamID,
		WorkflowRunID:      snapshot.WorkflowRunID,
		WorkClassID:        snapshot.WorkClassID,
		DeliverableAdapter: snapshot.DeliverableAdapter,
		Status:             snapshot.Status,
		Message:            snapshot.Message,
		CorrelationID:      snapshot.CorrelationID,
		Thread:             snapshot.Thread,
		UpdatedAt:          snapshot.UpdatedAt,
	}
	_, _ = r.postCallback(ctx, snapshot.Connector, snapshot.Source, cb)
	return snapshot, nil
}

// GetStatus returns the tracked IntakeRecord for workstreamID.
func (r *Router) GetStatus(workstreamID string) (IntakeRecord, bool) {
	if r == nil {
		return IntakeRecord{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.records[strings.TrimSpace(workstreamID)]
	if !ok {
		return IntakeRecord{}, false
	}
	return *rec, true
}

// GetStatusByThread returns the tracked IntakeRecord associated with threadKey.
func (r *Router) GetStatusByThread(threadKey string) (IntakeRecord, bool) {
	if r == nil {
		return IntakeRecord{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	wsID, ok := r.byThread[strings.TrimSpace(threadKey)]
	if !ok {
		return IntakeRecord{}, false
	}
	rec, ok := r.records[wsID]
	if !ok {
		return IntakeRecord{}, false
	}
	return *rec, true
}

// ListRecords returns up to limit recent IntakeRecords (most recent first).
func (r *Router) ListRecords(limit int) []IntakeRecord {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.order)
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]IntakeRecord, 0, n)
	for i := len(r.order) - 1; i >= 0 && len(out) < n; i-- {
		if rec, ok := r.records[r.order[i]]; ok {
			out = append(out, *rec)
		}
	}
	return out
}

func (r *Router) reserve(ctx context.Context, policy *workclass.PolicyEvaluator, wcID, repo string, estUSD float64, threadKey, extKey string, now time.Time) (IntakeRecord, bool, *IntakeError) {
	for {
		r.mu.Lock()

		// Exact external event ID deduplication.
		if extKey != "" {
			if wsID, exists := r.externalIDs[extKey]; exists {
				if rec, ok := r.records[wsID]; ok {
					rec.DuplicateCount++
					rec.UpdatedAt = now
					snap := *rec
					r.mu.Unlock()
					return snap, true, nil
				}
			}
		}

		// Per-thread deduplication.
		if threadKey != "" {
			if waitCh, exists := r.inFlight[threadKey]; exists {
				r.mu.Unlock()
				select {
				case <-waitCh:
					now = r.nowFn().UTC()
					continue
				case <-ctx.Done():
					return IntakeRecord{}, false, newIntakeError(http.StatusRequestTimeout, ErrCodeSubmitFailed, "canceled while awaiting in-flight thread submission")
				}
			}
			if wsID, exists := r.byThread[threadKey]; exists {
				if rec, ok := r.records[wsID]; ok {
					active := !rec.Status.Terminal()
					withinTTL := r.dedupeTTL > 0 && now.Sub(rec.UpdatedAt) < r.dedupeTTL
					if active || withinTTL {
						rec.DuplicateCount++
						rec.UpdatedAt = now
						snap := *rec
						r.mu.Unlock()
						return snap, true, nil
					}
				}
			}
		}

		// Check WorkClass concurrency / budget caps before reserving.
		effectiveActive := r.activeByWC[wcID] + r.inFlightWC[wcID]
		spawnDec := policy.CheckSpawn(workclass.SpawnRequest{
			WorkClassID:  wcID,
			ActiveRuns:   effectiveActive,
			EstimatedUSD: estUSD,
			Repo:         repo,
		})
		if !spawnDec.Allowed {
			r.mu.Unlock()
			status := http.StatusForbidden
			code := ErrCodeLimitExceeded
			switch spawnDec.Reason {
			case workclass.ReasonConcurrencyExceeded, workclass.ReasonBudgetExceeded, workclass.ReasonOpenPRsExceeded:
				status = http.StatusTooManyRequests
			case workclass.ReasonRepoOutOfScope:
				code = ErrCodeRepoOutOfScope
			}
			return IntakeRecord{}, false, &IntakeError{
				Code:         code,
				HTTPStatus:   status,
				Message:      spawnDec.Message,
				WorkClassID:  wcID,
				DenialReason: spawnDec.Reason,
				Escalation:   spawnDec.Escalation,
			}
		}

		if threadKey != "" {
			r.inFlight[threadKey] = make(chan struct{})
		}
		r.inFlightWC[wcID]++
		r.mu.Unlock()
		return IntakeRecord{}, false, nil
	}
}

func (r *Router) commit(rec *IntakeRecord, wcID, threadKey, extKey string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if threadKey != "" {
		if ch, ok := r.inFlight[threadKey]; ok {
			delete(r.inFlight, threadKey)
			close(ch)
		}
		r.byThread[threadKey] = rec.WorkstreamID
	}
	if extKey != "" {
		r.externalIDs[extKey] = rec.WorkstreamID
		r.extKeyByWS[rec.WorkstreamID] = extKey
	}
	if r.inFlightWC[wcID] > 0 {
		r.inFlightWC[wcID]--
	}
	r.activeByWC[wcID]++

	if len(r.records) >= r.maxRecords {
		r.evictOldestTerminalLocked()
	}
	stored := *rec
	r.records[stored.WorkstreamID] = &stored
	r.order = append(r.order, stored.WorkstreamID)
}

func (r *Router) rollback(wcID, threadKey string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if threadKey != "" {
		if ch, ok := r.inFlight[threadKey]; ok {
			delete(r.inFlight, threadKey)
			close(ch)
		}
	}
	if r.inFlightWC[wcID] > 0 {
		r.inFlightWC[wcID]--
	}
}

func (r *Router) evictOldestTerminalLocked() {
	for i, id := range r.order {
		rec, ok := r.records[id]
		if !ok {
			continue
		}
		if !rec.Status.Terminal() {
			continue
		}
		delete(r.records, id)
		if rec.ThreadKey != "" && r.byThread[rec.ThreadKey] == id {
			delete(r.byThread, rec.ThreadKey)
		}
		if extKey, hasExt := r.extKeyByWS[id]; hasExt {
			if r.externalIDs[extKey] == id {
				delete(r.externalIDs, extKey)
			}
			delete(r.extKeyByWS, id)
		}
		r.order = slices.Delete(r.order, i, i+1)
		return
	}
}

func (r *Router) maybePostRejection(ctx context.Context, req InboundRequest, ie *IntakeError) {
	if !r.postRejectCallback || ie == nil {
		return
	}
	if req.Thread.ChannelID == "" && req.Thread.ThreadID == "" {
		return
	}
	cb := StatusCallback{
		WorkClassID:   req.WorkClassID,
		Status:        StatusRejected,
		Message:       "Workstream request rejected: " + ie.Message,
		Reason:        string(ie.Code),
		CorrelationID: req.CorrelationID,
		Thread:        req.Thread,
		UpdatedAt:     r.nowFn().UTC(),
	}
	_, _ = r.postCallback(ctx, req.Connector, req.Source, cb)
}

func (r *Router) postCallback(ctx context.Context, connectorName string, source Source, cb StatusCallback) (bool, string) {
	conn := r.lookupConnector(connectorName, source)
	if conn == nil {
		return false, ""
	}
	cbCtx, cancel := context.WithTimeout(ctx, r.callbackTimeout)
	defer cancel()
	if err := conn.PostStatus(cbCtx, cb); err != nil {
		scrubbed := r.redactor.scrub(err.Error())
		r.log.Warn("intake status callback failed",
			slog.String("connector", conn.Name()),
			slog.String("source", string(source)),
			slog.String("workstream_id", cb.WorkstreamID),
			slog.String("error", scrubbed))
		return false, scrubbed
	}
	return true, ""
}

func (r *Router) lookupConnector(name string, source Source) IntakeConnector {
	r.connMu.RLock()
	defer r.connMu.RUnlock()
	if trimmed := strings.TrimSpace(name); trimmed != "" {
		if conn, ok := r.connectors[trimmed]; ok {
			return conn
		}
	}
	if conn, ok := r.bySource[source]; ok {
		return conn
	}
	return nil
}
