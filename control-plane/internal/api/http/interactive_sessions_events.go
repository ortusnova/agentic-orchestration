package apihttp

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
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

	outcome, err := m.svc.RecordEscalation(ctx, tenantID, sid, service.SessionEscalationInput{
		WorkstreamID: req.WorkstreamID,
		Kind:         kind,
		Source:       source,
		Severity:     severity,
		Title:        title,
		Message:      msg,
		URL:          req.URL,
		DecisionMode: decisionMode,
	})
	if err != nil {
		return SessionEscalationResponse{}, mapPolicyOrStoreErr(err)
	}
	m.broadcastEvent(tenantID, outcome.Session.ID.String(), outcome.Event)
	return SessionEscalationResponse{
		Escalated:       true,
		SessionID:       outcome.Session.ID.String(),
		EventSeq:        outcome.Event.Seq,
		AttentionItemID: outcome.AttentionItemID,
		Deduplicated:    outcome.Deduplicated,
	}, nil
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
		m.addSubscriber(tenantID, sess.ID.String(), liveCh)
	}

	history, err := m.svc.ListSessionEvents(ctx, tenantID, sess.ID.String(), afterSeq, 2000)
	if err != nil {
		if liveCh != nil {
			m.removeSubscriber(tenantID, sess.ID.String(), liveCh)
		}
		return nil, mapPolicyOrStoreErr(err)
	}

	out := make(chan domain.SessionEvent, 64)
	go func() {
		defer close(out)
		if liveCh != nil {
			defer m.removeSubscriber(tenantID, sess.ID.String(), liveCh)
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
	return m.svc.ListSessionEvents(ctx, tenantID, sess.ID.String(), afterSeq, 2000)
}

func (m *InteractiveSessionManager) emitEvent(ctx context.Context, tenantID domain.TenantID, sessionID, eventType string, payload map[string]any) {
	ev, err := m.svc.AppendSessionEvent(ctx, tenantID, sessionID, eventType, payload)
	if err != nil {
		m.log.Warn("interactive session failed to append event",
			slog.String("session_id", sessionID),
			slog.String("event_type", eventType),
			slog.String("error", err.Error()),
		)
		return
	}
	m.broadcastEvent(tenantID, sessionID, ev)
}

func (m *InteractiveSessionManager) broadcastEvent(tenantID domain.TenantID, sessionID string, ev domain.SessionEvent) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.subMu.RLock()
	subs := m.subscribers[key]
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

func (m *InteractiveSessionManager) addSubscriber(tenantID domain.TenantID, sessionID string, ch chan domain.SessionEvent) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if m.subscribers[key] == nil {
		m.subscribers[key] = make(map[chan domain.SessionEvent]struct{})
	}
	m.subscribers[key][ch] = struct{}{}
}

func (m *InteractiveSessionManager) removeSubscriber(tenantID domain.TenantID, sessionID string, ch chan domain.SessionEvent) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.subMu.Lock()
	defer m.subMu.Unlock()
	if subs, ok := m.subscribers[key]; ok {
		delete(subs, ch)
		if len(subs) == 0 {
			delete(m.subscribers, key)
		}
	}
}

func (m *InteractiveSessionManager) dropSubscribers(tenantID domain.TenantID, sessionID string) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.subMu.Lock()
	subs := m.subscribers[key]
	delete(m.subscribers, key)
	m.subMu.Unlock()
	for ch := range subs {
		close(ch)
	}
}
