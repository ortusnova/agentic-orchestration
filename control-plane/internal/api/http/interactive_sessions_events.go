package apihttp

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// Escalate records a runtime escalation from acp-broker, worker-daemon, or an
// operator, appending a session event and persisting a runtime AttentionItem.
func (m *InteractiveSessionManager) Escalate(ctx context.Context, sessionID string, req SessionEscalationRequest) (SessionEscalationResponse, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return SessionEscalationResponse{}, newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return SessionEscalationResponse{}, mapPolicyOrStoreErr(err)
	}
	kind := strings.TrimSpace(req.Kind)
	msg := strings.TrimSpace(req.Message)
	if kind == "" && msg == "" {
		return SessionEscalationResponse{}, newSessionError(http.StatusBadRequest, "invalid_escalation", "kind or message is required")
	}
	if kind == "" {
		kind = "escalation"
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = firstNonEmpty(msg, kind)
	}
	source := firstNonEmpty(req.Source, "acp-broker")
	severity := domain.NormalizeSeverity(req.Severity)
	if strings.TrimSpace(req.Severity) == "" && strings.EqualFold(kind, "permission") {
		severity = domain.SeverityHigh
	}
	decisionMode := domain.DecisionMode(strings.TrimSpace(req.DecisionMode))
	if !domain.IsValidDecisionMode(decisionMode) {
		decisionMode = domain.DecisionModeRuntimeHITL
	}

	var (
		sess    domain.Session
		ev      domain.SessionEvent
		resp    SessionEscalationResponse
		sameEsc = m.escalations != nil && any(m.escalations) == any(m.store)
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		sess, txErr = repos.Sessions.GetSession(ctx, sid)
		if txErr != nil {
			return txErr
		}
		ev, txErr = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "escalation", map[string]any{
			"type":          "escalation",
			"sessionId":     sess.ACPSessionID,
			"kind":          kind,
			"source":        source,
			"severity":      string(severity),
			"title":         title,
			"message":       msg,
			"url":           strings.TrimSpace(req.URL),
			"decision_mode": string(decisionMode),
		})
		if txErr != nil {
			return txErr
		}
		resp = SessionEscalationResponse{
			Escalated: true,
			SessionID: sess.ID.String(),
			EventSeq:  ev.Seq,
		}
		if sameEsc {
			attID := fmt.Sprintf("esc-%s-%d", sess.ID, ev.Seq)
			item, created, aerr := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
				ID:           attID,
				Kind:         domain.AttentionKindEscalation,
				Category:     domain.AttentionCategoryRuntime,
				Source:       source,
				Severity:     severity,
				Title:        title,
				Summary:      msg,
				Status:       domain.AttentionStatusPending,
				DecisionMode: decisionMode,
				WorkstreamID: domain.WorkstreamID(firstNonEmpty(req.WorkstreamID, sess.ID.String())),
				URL:          strings.TrimSpace(req.URL),
				Metadata: map[string]any{
					"session_id": sess.ID.String(),
					"kind":       kind,
					"url":        strings.TrimSpace(req.URL),
					"principal":  sess.OwnerPrincipal,
				},
			})
			if aerr != nil {
				m.log.Warn("interactive session escalation failed to persist attention item",
					slog.String("session_id", sess.ID.String()),
					slog.String("error", aerr.Error()),
				)
			} else {
				resp.AttentionItemID = item.ID
				resp.Deduplicated = !created
			}
		}
		return nil
	})
	if err != nil {
		return SessionEscalationResponse{}, mapPolicyOrStoreErr(err)
	}
	m.broadcastEvent(sess.ID.String(), ev)

	if m.escalations != nil && !sameEsc {
		attID := fmt.Sprintf("esc-%s-%d", sess.ID, ev.Seq)
		var (
			item    domain.AttentionItem
			created bool
		)
		aerr := m.escalations.WithTx(ctx, tenantID, func(repos store.Repos) error {
			var txErr error
			item, created, txErr = repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
				ID:           attID,
				Kind:         domain.AttentionKindEscalation,
				Category:     domain.AttentionCategoryRuntime,
				Source:       source,
				Severity:     severity,
				Title:        title,
				Summary:      msg,
				Status:       domain.AttentionStatusPending,
				DecisionMode: decisionMode,
				WorkstreamID: domain.WorkstreamID(firstNonEmpty(req.WorkstreamID, sess.ID.String())),
				URL:          strings.TrimSpace(req.URL),
				Metadata: map[string]any{
					"session_id": sess.ID.String(),
					"kind":       kind,
					"url":        strings.TrimSpace(req.URL),
					"principal":  sess.OwnerPrincipal,
				},
			})
			return txErr
		})
		if aerr != nil {
			m.log.Warn("interactive session escalation failed to persist attention item",
				slog.String("session_id", sess.ID.String()),
				slog.String("error", aerr.Error()),
			)
		} else {
			resp.AttentionItemID = item.ID
			resp.Deduplicated = !created
		}
	}
	return resp, nil
}

// SubscribeEvents replays session events with seq > afterSeq and (when follow
// is true) streams live events until ctx is cancelled or an "ended" event arrives.
func (m *InteractiveSessionManager) SubscribeEvents(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	afterSeq int64,
	follow bool,
) (<-chan domain.SessionEvent, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}

	var liveCh chan domain.SessionEvent
	if follow {
		liveCh = make(chan domain.SessionEvent, subscriberChannelBuffer)
		m.addSubscriber(sess.ID.String(), liveCh)
	}

	var history []domain.SessionEvent
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		history, listErr = repos.Sessions.ListSessionEvents(ctx, sess.ID.String(), afterSeq, 2000)
		return listErr
	})
	if err != nil {
		if liveCh != nil {
			m.removeSubscriber(sess.ID.String(), liveCh)
		}
		return nil, mapPolicyOrStoreErr(err)
	}

	out := make(chan domain.SessionEvent, 64)
	go func() {
		defer close(out)
		if liveCh != nil {
			defer m.removeSubscriber(sess.ID.String(), liveCh)
		}

		seenSeq := afterSeq
		for _, ev := range history {
			if ev.Seq <= seenSeq {
				continue
			}
			seenSeq = ev.Seq
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
		if !follow {
			return
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-liveCh:
				if !ok {
					return
				}
				if ev.Seq <= seenSeq {
					continue
				}
				seenSeq = ev.Seq
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
				if ev.EventType == "ended" {
					return
				}
			}
		}
	}()
	return out, nil
}

// ListHistoryEvents returns historical events for sessionID with seq > afterSeq.
func (m *InteractiveSessionManager) ListHistoryEvents(ctx context.Context, principal domain.Principal, sessionID string, afterSeq int64) ([]domain.SessionEvent, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	var events []domain.SessionEvent
	err = m.store.Read(ctx, tenantID, func(repos store.Repos) error {
		var listErr error
		events, listErr = repos.Sessions.ListSessionEvents(ctx, sess.ID.String(), afterSeq, 2000)
		return listErr
	})
	return events, err
}

func (m *InteractiveSessionManager) emitEvent(ctx context.Context, tenantID domain.TenantID, sessionID, eventType string, payload map[string]any) {
	var ev domain.SessionEvent
	err := m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		ev, txErr = repos.Sessions.AppendSessionEvent(ctx, sessionID, eventType, payload)
		return txErr
	})
	if err != nil {
		m.log.Warn("interactive session failed to append event",
			slog.String("session_id", sessionID),
			slog.String("event_type", eventType),
			slog.String("error", err.Error()),
		)
		return
	}
	m.broadcastEvent(sessionID, ev)
}

func (m *InteractiveSessionManager) broadcastEvent(sessionID string, ev domain.SessionEvent) {
	m.subMu.RLock()
	subs := m.subscribers[sessionID]
	targets := make([]chan domain.SessionEvent, 0, len(subs))
	for ch := range subs {
		targets = append(targets, ch)
	}
	m.subMu.RUnlock()

	for _, ch := range targets {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *InteractiveSessionManager) addSubscriber(sessionID string, ch chan domain.SessionEvent) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if m.subscribers[sessionID] == nil {
		m.subscribers[sessionID] = make(map[chan domain.SessionEvent]struct{})
	}
	m.subscribers[sessionID][ch] = struct{}{}
}

func (m *InteractiveSessionManager) removeSubscriber(sessionID string, ch chan domain.SessionEvent) {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if subs, ok := m.subscribers[sessionID]; ok {
		delete(subs, ch)
		if len(subs) == 0 {
			delete(m.subscribers, sessionID)
		}
	}
}

func (m *InteractiveSessionManager) dropSubscribers(sessionID string) {
	m.subMu.Lock()
	subs := m.subscribers[sessionID]
	delete(m.subscribers, sessionID)
	m.subMu.Unlock()
	for ch := range subs {
		close(ch)
	}
}
