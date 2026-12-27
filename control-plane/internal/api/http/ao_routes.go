package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

var allowedWorkstreamCommandOps = []string{"steer", "prompt", "permit", "interrupt", "handback", "state"}

// AOStore is the tenant-scoped Unit-of-Work persistence interface required by
// `/api/ao/*` operator routes, satisfied directly by *store.Store.
type AOStore interface {
	store.TenantTxRunner
}

// WorkstreamRelay abstracts live acp-broker event streaming and steering command
// forwarding for `/api/ao/workstreams/{id}/{events,commands}`.
type WorkstreamRelay interface {
	StreamEvents(ctx context.Context, ws domain.Workstream, lastEventID string, emit func(TaskEvent) error) error
	SendCommand(ctx context.Context, ws domain.Workstream, cmd map[string]any, caller domain.Principal) (statusCode int, body map[string]any, err error)
}

// AORouteDeps groups dependencies for RegisterAORoutes.
type AORouteDeps struct {
	Store                  AOStore
	Relay                  WorkstreamRelay
	RemoteTasks            *RemoteTaskService
	RequireMFAForApprovals bool
	RequireReasonOnReject  bool
	OnGateResolved         func(ctx context.Context, res store.GateResolution)
	Redactor               *SecretRedactor
	SSEHeartbeat           time.Duration
	Logger                 *slog.Logger
}

// RegisterAORoutes mounts the `/api/ao/*` operator control endpoints on mux.
// Redundant `/api/ao/inbox` is intentionally omitted (operators use `/api/v1/inbox`).
func RegisterAORoutes(mux *http.ServeMux, auth *Authenticator, deps AORouteDeps) {
	redactor := deps.Redactor
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	hb := deps.SSEHeartbeat
	if hb <= 0 {
		hb = defaultSSEHeartbeat
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &aoHandler{
		store:                 deps.Store,
		relay:                 deps.Relay,
		remoteTasks:           deps.RemoteTasks,
		requireMFA:            deps.RequireMFAForApprovals,
		requireReasonOnReject: deps.RequireReasonOnReject,
		onGateResolved:        deps.OnGateResolved,
		redactor:              redactor,
		sseHeartbeat:          hb,
		log:                   log,
	}

	mux.Handle("GET /api/ao/goals", auth.RequireOperator(http.HandlerFunc(h.handleListGoals)))
	mux.Handle("POST /api/ao/goals", auth.RequireOrigin(auth.RequirePlanner(http.HandlerFunc(h.handleCreateGoal))))
	mux.Handle("GET /api/ao/goals/{id}", auth.RequireOperator(http.HandlerFunc(h.handleGetGoal)))
	mux.Handle("POST /api/ao/goals/{id}/pause", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handlePauseGoal))))
	mux.Handle("POST /api/ao/goals/{id}/resume", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handleResumeGoal))))
	mux.Handle("POST /api/ao/goals/{id}/reprioritize", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handleReprioritizeGoal))))
	mux.Handle("POST /api/ao/gates/{id}/decision", auth.RequireOrigin(auth.RequireApprover(deps.RequireMFAForApprovals)(http.HandlerFunc(h.handleGateDecision))))
	mux.Handle("GET /api/ao/workstreams/{id}/events", auth.RequireOperator(http.HandlerFunc(h.handleWorkstreamEvents)))
	mux.Handle("POST /api/ao/workstreams/{id}/commands", auth.RequireOrigin(auth.RequireOperator(http.HandlerFunc(h.handleWorkstreamCommand))))
}

type aoHandler struct {
	store                 AOStore
	relay                 WorkstreamRelay
	remoteTasks           *RemoteTaskService
	requireMFA            bool
	requireReasonOnReject bool
	onGateResolved        func(ctx context.Context, res store.GateResolution)
	redactor              *SecretRedactor
	sseHeartbeat          time.Duration
	log                   *slog.Logger
}

type goalDTO struct {
	ID           string            `json:"id"`
	Title        string            `json:"title"`
	Description  string            `json:"description"`
	Status       domain.GoalStatus `json:"status"`
	Priority     int               `json:"priority"`
	Project      string            `json:"project"`
	Tags         []string          `json:"tags"`
	CreatedBy    string            `json:"created_by"`
	CreatedAt    float64           `json:"created_at"`
	UpdatedAt    float64           `json:"updated_at"`
	StatusReason string            `json:"status_reason"`
}

func toAOGoalDTO(g domain.Goal) goalDTO {
	tags := g.Tags
	if tags == nil {
		tags = []string{}
	}
	return goalDTO{
		ID:           g.ID,
		Title:        g.Title,
		Description:  g.Description,
		Status:       g.Status,
		Priority:     g.Priority,
		Project:      g.Project,
		Tags:         tags,
		CreatedBy:    g.CreatedBy,
		CreatedAt:    timeToEpochFloat(g.CreatedAt),
		UpdatedAt:    timeToEpochFloat(g.UpdatedAt),
		StatusReason: g.StatusReason,
	}
}

type attentionItemDTO struct {
	ID               string                   `json:"id"`
	Kind             domain.AttentionKind     `json:"kind"`
	Category         domain.AttentionCategory `json:"category"`
	Source           string                   `json:"source"`
	Severity         domain.AttentionSeverity `json:"severity"`
	Title            string                   `json:"title"`
	Summary          string                   `json:"summary"`
	Status           domain.AttentionStatus   `json:"status"`
	DecisionMode     domain.DecisionMode      `json:"decision_mode"`
	DecisionCommand  string                   `json:"decision_command"`
	WorkstreamID     string                   `json:"workstream_id"`
	GateID           string                   `json:"gate_id"`
	Project          string                   `json:"project"`
	Environment      string                   `json:"environment"`
	URL              string                   `json:"url"`
	DedupKey         string                   `json:"dedup_key"`
	Metadata         map[string]any           `json:"metadata"`
	CreatedAt        float64                  `json:"created_at"`
	UpdatedAt        float64                  `json:"updated_at"`
	ResolvedAt       *float64                 `json:"resolved_at"`
	ResolvedBy       *string                  `json:"resolved_by"`
	Resolution       *string                  `json:"resolution"`
	ResolutionReason *string                  `json:"resolution_reason"`
}

func toAOAttentionItemDTO(it domain.AttentionItem) attentionItemDTO {
	meta := it.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	var resolvedAt *float64
	if it.ResolvedAt != nil {
		v := timeToEpochFloat(*it.ResolvedAt)
		resolvedAt = &v
	}
	var resolvedBy, resolution, resolutionReason *string
	if it.ResolvedBy != "" {
		v := it.ResolvedBy
		resolvedBy = &v
	}
	if it.Resolution != "" {
		v := it.Resolution
		resolution = &v
	}
	if it.ResolutionReason != "" {
		v := it.ResolutionReason
		resolutionReason = &v
	}
	return attentionItemDTO{
		ID:               it.ID,
		Kind:             it.Kind,
		Category:         it.Category,
		Source:           it.Source,
		Severity:         it.Severity,
		Title:            it.Title,
		Summary:          it.Summary,
		Status:           it.Status,
		DecisionMode:     it.DecisionMode,
		DecisionCommand:  it.DecisionCommand,
		WorkstreamID:     it.WorkstreamID.String(),
		GateID:           it.GateID,
		Project:          it.Project,
		Environment:      it.Environment,
		URL:              it.URL,
		DedupKey:         it.DedupKey,
		Metadata:         meta,
		CreatedAt:        timeToEpochFloat(it.CreatedAt),
		UpdatedAt:        timeToEpochFloat(it.UpdatedAt),
		ResolvedAt:       resolvedAt,
		ResolvedBy:       resolvedBy,
		Resolution:       resolution,
		ResolutionReason: resolutionReason,
	}
}

func timeToEpochFloat(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

// ---------------------------------------------------------------------------
// Goals
// ---------------------------------------------------------------------------

func (h *aoHandler) handleListGoals(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	var statusFilter domain.GoalStatus
	if rawStatus := strings.TrimSpace(q.Get("status")); rawStatus != "" {
		statusFilter = domain.GoalStatus(strings.ToLower(rawStatus))
		if !domain.IsValidGoalStatus(statusFilter) {
			writeError(w, http.StatusBadRequest, "validation_error", fmt.Sprintf("invalid goal status %q", rawStatus))
			return
		}
	}
	var goals []domain.Goal
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var listErr error
		goals, listErr = repos.Execution.ListGoals(r.Context(), store.GoalFilter{
			Status:  statusFilter,
			Project: strings.TrimSpace(q.Get("project")),
		})
		return listErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	dtos := make([]goalDTO, len(goals))
	for i, g := range goals {
		dtos[i] = toAOGoalDTO(g)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"goals": dtos,
		"total": len(dtos),
	})
}

func (h *aoHandler) handleGetGoal(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "goal id is required")
		return
	}
	var goal domain.Goal
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var getErr error
		goal, getErr = repos.Execution.GetGoal(r.Context(), id)
		return getErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"goal": toAOGoalDTO(goal)})
}

func (h *aoHandler) handleCreateGoal(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read goal payload")
		return
	}
	var req struct {
		ID          string   `json:"id"`
		Title       string   `json:"title"`
		Description string   `json:"description"`
		Priority    *int     `json:"priority"`
		Project     string   `json:"project"`
		Tags        []string `json:"tags"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON payload")
		return
	}
	priority := 50
	if req.Priority != nil {
		priority = *req.Priority
	}
	actor := firstNonEmpty(principal.DisplayName(), principal.Email, principal.Key())
	var goal domain.Goal
	err = h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		goal, txErr = repos.Execution.CreateGoal(r.Context(), domain.Goal{
			ID:          strings.TrimSpace(req.ID),
			Title:       req.Title,
			Description: req.Description,
			Priority:    priority,
			Project:     req.Project,
			Tags:        req.Tags,
			CreatedBy:   actor,
		})
		return txErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	h.log.Info("ao goal created",
		slog.String("goal_id", goal.ID),
		slog.Int("priority", goal.Priority),
		slog.String("actor", principal.Key()))
	writeJSON(w, http.StatusCreated, map[string]any{"goal": toAOGoalDTO(goal)})
}

func (h *aoHandler) handlePauseGoal(w http.ResponseWriter, r *http.Request) {
	h.handleGoalStatusChange(w, r, domain.GoalStatusPaused)
}

func (h *aoHandler) handleResumeGoal(w http.ResponseWriter, r *http.Request) {
	h.handleGoalStatusChange(w, r, domain.GoalStatusActive)
}

func (h *aoHandler) handleGoalStatusChange(w http.ResponseWriter, r *http.Request, target domain.GoalStatus) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "goal id is required")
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
	reason := ""
	if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
		var body struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(trimmed), &body); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON payload")
			return
		}
		reason = body.Reason
	}
	var goal domain.Goal
	err = h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		goal, txErr = repos.Execution.UpdateGoalStatus(r.Context(), id, target, reason)
		return txErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	h.log.Info("ao goal status updated",
		slog.String("goal_id", goal.ID),
		slog.String("status", string(target)),
		slog.String("actor", principal.Key()))
	writeJSON(w, http.StatusOK, map[string]any{"goal": toAOGoalDTO(goal)})
}

func (h *aoHandler) handleReprioritizeGoal(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "goal id is required")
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
	var body struct {
		Priority *int   `json:"priority"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON payload")
		return
	}
	if body.Priority == nil {
		writeError(w, http.StatusBadRequest, "validation_error", "priority is required")
		return
	}
	var goal domain.Goal
	err = h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		goal, txErr = repos.Execution.ReprioritizeGoal(r.Context(), id, *body.Priority, body.Reason)
		return txErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	h.log.Info("ao goal reprioritized",
		slog.String("goal_id", goal.ID),
		slog.Int("priority", goal.Priority),
		slog.String("actor", principal.Key()))
	writeJSON(w, http.StatusOK, map[string]any{"goal": toAOGoalDTO(goal)})
}

// ---------------------------------------------------------------------------
// HITL Gate Decisions (approver RBAC + ao_gate_audit + approval_audit)
// ---------------------------------------------------------------------------

func (h *aoHandler) handleGateDecision(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	gateID := strings.TrimSpace(r.PathValue("id"))
	if gateID == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "gate id is required")
		return
	}
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read gate decision payload")
		return
	}
	var body struct {
		Decision string `json:"decision"`
		Reason   string `json:"reason"`
		Comment  string `json:"comment"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "invalid JSON payload")
		return
	}
	action := domain.ApprovalDecision(strings.ToLower(strings.TrimSpace(body.Decision)))
	if action != domain.DecisionApprove && action != domain.DecisionReject {
		writeError(w, http.StatusBadRequest, "invalid_decision", "decision must be 'approve' or 'reject'")
		return
	}

	var (
		res          store.GateResolution
		directHITL   bool
		hitlApproval domain.HITLApproval
		hitlRec      domain.ApprovalRecord
	)
	policy := store.ApprovalPolicy{
		RequireMFA:            h.requireMFA,
		RequireReasonOnReject: h.requireReasonOnReject,
	}
	err = h.store.WithTx(r.Context(), tenantID, func(repos store.Repos) error {
		var txErr error
		res, txErr = repos.Approvals.ResolveGate(r.Context(), gateID, principal, action, body.Reason, body.Comment, policy)
		if txErr == nil {
			return nil
		}
		if domain.IsCode(txErr, domain.ErrCodeNotFound) {
			hItem, rec, hitlErr := repos.Approvals.ResolveHITLApproval(r.Context(), gateID, principal, action, body.Reason, policy)
			if hitlErr == nil {
				directHITL = true
				hitlApproval = hItem
				hitlRec = rec
				return nil
			}
			if !domain.IsCode(hitlErr, domain.ErrCodeNotFound) {
				return hitlErr
			}
		}
		return txErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}

	if directHITL {
		if h.onGateResolved != nil {
			h.onGateResolved(ContextWithTenantID(r.Context(), tenantID), store.GateResolution{
				ApprovalAuditID: hitlRec.ID,
				GateID:          hitlApproval.ID,
				ItemID:          hitlApproval.ID,
				Decision:        action,
				Approval:        hitlRec,
				HITLSettled:     true,
			})
		}
		resolvedEpoch := timeToEpochFloat(hitlRec.CreatedAt)
		if hitlApproval.ResolvedAt != nil {
			resolvedEpoch = timeToEpochFloat(*hitlApproval.ResolvedAt)
		}
		h.log.Info("ao hitl approval resolved",
			slog.String("gate_id", hitlApproval.ID),
			slog.String("decision", string(action)),
			slog.Int64("approval_audit_id", hitlRec.ID),
			slog.String("actor", principal.Key()))
		writeJSON(w, http.StatusOK, map[string]any{
			"status":            "resolved",
			"audit_id":          hitlRec.ID,
			"approval_audit_id": hitlRec.ID,
			"gate_id":           hitlApproval.ID,
			"item_id":           hitlApproval.ID,
			"decision":          string(action),
			"actor": map[string]string{
				"key":  principal.Key(),
				"name": principal.DisplayName(),
			},
			"reason":        strings.TrimSpace(body.Reason),
			"comment":       strings.TrimSpace(body.Comment),
			"resolved_at":   resolvedEpoch,
			"hitl_approval": hitlApproval,
		})
		return
	}

	hitlSettled := res.HITLSettled
	if h.onGateResolved != nil {
		h.onGateResolved(ContextWithTenantID(r.Context(), tenantID), res)
	}

	h.log.Info("ao gate resolved",
		slog.String("gate_id", res.GateID),
		slog.String("item_id", res.ItemID),
		slog.String("decision", string(res.Decision)),
		slog.Int64("audit_id", res.GateAuditID),
		slog.Int64("approval_audit_id", res.ApprovalAuditID),
		slog.Bool("hitl_settled", hitlSettled),
		slog.String("actor", principal.Key()))

	resolvedEpoch := timeToEpochFloat(res.Approval.CreatedAt)
	if res.Item.ResolvedAt != nil {
		resolvedEpoch = timeToEpochFloat(*res.Item.ResolvedAt)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":            "resolved",
		"audit_id":          res.GateAuditID,
		"approval_audit_id": res.ApprovalAuditID,
		"gate_id":           res.GateID,
		"item_id":           res.ItemID,
		"decision":          string(res.Decision),
		"actor": map[string]string{
			"key":  res.Approval.PrincipalKey,
			"name": res.Approval.PrincipalName,
		},
		"reason":       strings.TrimSpace(body.Reason),
		"comment":      strings.TrimSpace(body.Comment),
		"resolved_at":  resolvedEpoch,
		"hitl_settled": hitlSettled,
		"item":         toAOAttentionItemDTO(res.Item),
	})
}

// ---------------------------------------------------------------------------
// Workstream Live Events SSE & Steering Commands
// ---------------------------------------------------------------------------

func (h *aoHandler) handleWorkstreamEvents(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	_, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	wsID := strings.TrimSpace(r.PathValue("id"))
	if wsID == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "workstream id is required")
		return
	}
	var ws domain.Workstream
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var getErr error
		ws, getErr = repos.Execution.GetWorkstream(r.Context(), wsID)
		return getErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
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
		evType := strings.TrimSpace(h.redactor.Scrub(ev.Event))
		if evType == "" {
			evType = "message"
		}
		payload := map[string]any{}
		if ev.Data != nil {
			if scrubbed, ok := h.redactor.ScrubValue(ev.Data).(map[string]any); ok {
				payload = scrubbed
			}
		}
		dataBytes, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if ev.Seq > 0 {
			if _, err := fmt.Fprintf(w, "id: %d\n", ev.Seq); err != nil {
				return err
			}
		} else if ev.ID != "" {
			if _, err := fmt.Fprintf(w, "id: %s\n", h.redactor.Scrub(ev.ID)); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evType, string(dataBytes)); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	lastEventID := firstNonEmpty(r.Header.Get("Last-Event-ID"), r.URL.Query().Get("last_event_id"))
	if h.relay != nil {
		emitted := false
		if err := h.relay.StreamEvents(r.Context(), ws, lastEventID, func(ev TaskEvent) error {
			emitted = true
			return writeSSE(ev)
		}); err == nil || emitted || r.Context().Err() != nil {
			return
		}
	}

	var sinceSeq *int64
	if lastEventID != "" {
		if v, err := strconv.ParseInt(lastEventID, 10, 64); err == nil {
			sinceSeq = &v
		}
	}

	follow := true
	if rawFollow := strings.TrimSpace(r.URL.Query().Get("follow")); rawFollow != "" {
		if b, err := strconv.ParseBool(rawFollow); err == nil {
			follow = b
		}
	}

	var subCh chan TaskEvent
	var unsub func()
	if follow && h.remoteTasks != nil && !domain.IsTerminalWorkstreamStatus(ws.Status) {
		subCh, unsub = h.remoteTasks.subscribe(tenantID, ws.ID.String())
		defer unsub()
	}

	var lastSentSeq int64
	if sinceSeq != nil {
		lastSentSeq = *sinceSeq
	}
	rawBuf, _ := ws.Metadata["buffered_events"].([]any)
	for _, item := range rawBuf {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		ev := mapToEvent(m)
		if sinceSeq != nil && ev.Seq > 0 && ev.Seq <= *sinceSeq {
			continue
		}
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

	ticker := time.NewTicker(h.sseHeartbeat)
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

func (h *aoHandler) handleWorkstreamCommand(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeError(w, http.StatusServiceUnavailable, "store_unavailable", "execution store is not configured")
		return
	}
	principal, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	if h.relay == nil {
		writeError(w, http.StatusNotImplemented, "workstream_relay_unconfigured", "workstream command relay is not configured")
		return
	}
	wsID := strings.TrimSpace(r.PathValue("id"))
	if wsID == "" {
		writeError(w, http.StatusBadRequest, "validation_error", "workstream id is required")
		return
	}
	var ws domain.Workstream
	err := h.store.Read(r.Context(), tenantID, func(repos store.Repos) error {
		var getErr error
		ws, getErr = repos.Execution.GetWorkstream(r.Context(), wsID)
		return getErr
	})
	if err != nil {
		writeDomainErrorWithRedactor(w, err, h.redactor)
		return
	}
	raw, err := readLimitedBody(w, r, maxJSONBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read workstream command")
		return
	}
	var cmd map[string]any
	if err := json.Unmarshal(raw, &cmd); err != nil || cmd == nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "command body must be a JSON object")
		return
	}
	op := strings.ToLower(strings.TrimSpace(stringArg(cmd, "op")))
	if !slices.Contains(allowedWorkstreamCommandOps, op) {
		writeError(w, http.StatusBadRequest, "invalid_command", fmt.Sprintf("op must be one of %s", strings.Join(allowedWorkstreamCommandOps, ", ")))
		return
	}
	statusCode, respBody, err := h.relay.SendCommand(r.Context(), ws, cmd, principal)
	if err != nil {
		slog.Error("workstream command relay failed", slog.String("error", h.redactor.Scrub(err.Error())))
		writeError(w, http.StatusBadGateway, "relay_error", "failed to relay workstream command")
		return
	}
	if statusCode < 100 || statusCode > 599 {
		statusCode = http.StatusOK
	}
	if respBody == nil {
		respBody = map[string]any{"ok": true}
	}
	h.log.Info("ao workstream command sent",
		slog.String("workstream_id", ws.ID.String()),
		slog.String("op", op),
		slog.String("actor", principal.Key()))
	writeJSON(w, statusCode, h.redactor.ScrubValue(respBody))
}
