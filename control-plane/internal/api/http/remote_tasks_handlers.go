package apihttp

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	defaultSSEHeartbeat = 15 * time.Second
	maxBufferedEvents   = 200
)

// RegisterRemoteTaskRoutes registers the 5 `/api/v1/remote-tasks*` REST + SSE
// endpoints on mux with authentication, RBAC, and CSRF/Origin protection.
func RegisterRemoteTaskRoutes(mux *http.ServeMux, auth *Authenticator, svc *RemoteTaskService) {
	h := &remoteTaskHandler{svc: svc}
	tr := NewTypedRouter(mux, auth)
	tr.HandleTenantFunc("POST /api/v1/remote-tasks", RouteSecurity{Role: domain.RoleOperator, AuditAction: "remote_task.dispatch"}, h.handleDispatch)
	tr.HandleTenantFunc("GET /api/v1/remote-tasks", RouteSecurity{Role: domain.RoleOperator, AuditAction: "remote_task.list"}, h.handleList)
	tr.HandleTenantFunc("GET /api/v1/remote-tasks/{task_id}", RouteSecurity{Role: domain.RoleOperator, AuditAction: "remote_task.get"}, h.handleGet)
	tr.HandleTenantFunc("GET /api/v1/remote-tasks/{task_id}/events", RouteSecurity{Role: domain.RoleOperator, AuditAction: "remote_task.events"}, h.handleEvents)
	tr.HandleTenantFunc("POST /api/v1/remote-tasks/{task_id}/cancel", RouteSecurity{Role: domain.RoleOperator, AuditAction: "remote_task.cancel"}, h.handleCancel)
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
	tenantID, err := h.svc.tenantIDFromCtx(r.Context())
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
		return h.writeRedactedSSE(w, flusher, ev)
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
		err := h.svc.events.StreamEvents(r.Context(), taskID, ws.SessionID.String(), brokerURL, lastID, trace, func(ev TaskEvent) error {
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
		subCh, unsub = h.svc.subscribe(tenantID, taskID)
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

func (h *remoteTaskHandler) writeRedactedSSE(w http.ResponseWriter, flusher http.Flusher, ev TaskEvent) error {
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
		if status >= http.StatusInternalServerError {
			slog.Error("api_http remote task 5xx error",
				slog.Int("status", status),
				slog.String("code", rte.Code),
				slog.String("error", h.svc.redactor.Scrub(rte.Message)),
			)
			code := rte.Code
			if code == "" {
				code = "internal_error"
			}
			writeError(w, status, code, clientSafe5xxMessage(status))
			return
		}
		writeJSON(w, status, map[string]any{
			"error": rte.AsMap(h.svc.redactor),
		})
		return
	}
	writeDomainErrorWithRedactor(w, err, h.svc.redactor)
}

// ---------------------------------------------------------------------------
// Event buffering and redaction helpers
// ---------------------------------------------------------------------------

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
