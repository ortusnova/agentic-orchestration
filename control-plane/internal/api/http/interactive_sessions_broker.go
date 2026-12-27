package apihttp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// RecordCommand handles human-first acp-broker commands (state, prompt, steer,
// interrupt, cancel, takeover, permit).
func (m *InteractiveSessionManager) RecordCommand(ctx context.Context, principal domain.Principal, sessionID string, cmd BrokerCommandRequest) (map[string]any, error) {
	op := strings.ToLower(strings.TrimSpace(cmd.Op))
	if op == "" {
		return nil, newSessionError(http.StatusBadRequest, "invalid_command", "command op is required")
	}
	switch op {
	case "state":
		sess, _, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"status":      string(sess.Status),
			"backend":     sess.Backend,
		}, nil

	case "prompt":
		res, err := m.ExecutePrompt(ctx, principal, sessionID, PromptRequest{
			PromptText:   cmd.Text,
			ToolRequests: cmd.ToolRequests,
		}, nil)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":   "result",
			"op":     "prompt",
			"result": res,
		}, nil

	case "steer":
		text := strings.TrimSpace(cmd.Text)
		if text == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_command", "steer requires text")
		}
		tenantID, err := tenantIDFromPrincipal(principal)
		if err != nil {
			return nil, mapPolicyOrStoreErr(err)
		}
		sess, resumed, err := m.Resume(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		var steerEv domain.SessionEvent
		_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			_, _ = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{TouchActivity: true})
			steerEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "steer", map[string]any{
				"type":      "steer",
				"sessionId": sess.ACPSessionID,
				"text":      text,
			})
			return nil
		})
		if steerEv.Seq > 0 {
			m.broadcastEvent(sess.ID.String(), steerEv)
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
			"resumed":     resumed,
		}, nil

	case "interrupt", "cancel", "takeover":
		if _, err := m.CancelPrompt(ctx, principal, sessionID); err != nil {
			return nil, err
		}
		sess, _, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":        "state",
			"floor":       "human",
			"sessionId":   sess.ACPSessionID,
			"sessionMode": SessionModeInteractive,
		}, nil

	case "permit":
		sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
		if err != nil {
			return nil, err
		}
		reqID := strings.TrimSpace(cmd.ID)
		opt := strings.TrimSpace(cmd.Option)
		if reqID == "" || opt == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_command", "permit requires id and option")
		}
		var permEv domain.SessionEvent
		_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
			_, _ = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{TouchActivity: true})
			permEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "permission_resolved", map[string]any{
				"type":       "permission_resolved",
				"id":         reqID,
				"option":     opt,
				"resolvedBy": principal.CanonicalID(),
			})
			return nil
		})
		if permEv.Seq > 0 {
			m.broadcastEvent(sess.ID.String(), permEv)
		}
		return map[string]any{
			"type":      "permission_resolved",
			"id":        reqID,
			"option":    opt,
			"sessionId": sess.ACPSessionID,
		}, nil

	default:
		return nil, newSessionError(http.StatusBadRequest, "unknown_command", fmt.Sprintf("unsupported command op %q", op))
	}
}

// ExecutePrompt runs one interactive prompt turn, transparently resuming a
// hibernated session, enforcing capability policy on requested tool actions,
// and streaming ACP session/update notifications.
func (m *InteractiveSessionManager) ExecutePrompt(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	req PromptRequest,
	onUpdate func(map[string]any),
) (map[string]any, error) {
	cleanText := strings.TrimSpace(req.PromptText)
	if cleanText == "" {
		return nil, newSessionError(http.StatusBadRequest, "empty_prompt", "prompt text is required")
	}
	tenantID, err := tenantIDFromPrincipal(principal)
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}

	sess, resumed, err := m.Resume(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		var txErr error
		sess, txErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{TouchActivity: true})
		return txErr
	})
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}

	startTime := m.clock().UTC()
	turnCtx, turnCancel := context.WithCancel(ctx)
	turn := &activePromptTurn{cancel: turnCancel}
	m.setActiveTurn(sess.ID.String(), turn)
	defer func() {
		turnCancel()
		m.clearActiveTurn(sess.ID.String(), turn)
	}()

	emitUpdate := func(updateObj map[string]any) {
		m.emitEvent(ctx, tenantID, sess.ID.String(), "update", map[string]any{
			"type":      "update",
			"sessionId": sess.ACPSessionID,
			"update":    updateObj,
		})
		if onUpdate != nil {
			onUpdate(updateObj)
		}
	}

	var denied []map[string]any
	var allowed []map[string]any
	capCtx := ContextWithTenantID(ctx, tenantID)
	for idx, treq := range req.ToolRequests {
		toolName := firstNonEmpty(asString(treq["tool"]), "workspace_tool")
		toolPath := asString(treq["path"])
		extScope := asString(treq["external_scope"])
		callID := firstNonEmpty(asString(treq["call_id"]), fmt.Sprintf("call-%d", idx+1))

		ok, reason := m.CheckCapability(capCtx, sess, toolName, toolPath, extScope)
		entry := map[string]any{
			"call_id":        callID,
			"tool":           toolName,
			"path":           toolPath,
			"external_scope": extScope,
			"reason":         reason,
		}
		if !ok {
			denied = append(denied, entry)
			emitUpdate(map[string]any{
				"sessionUpdate": "tool_call_update",
				"toolCallId":    callID,
				"title":         toolName,
				"status":        "failed",
				"content":       []map[string]any{{"type": "content", "content": map[string]any{"type": "text", "text": "denied: " + reason}}},
			})
		} else {
			allowed = append(allowed, entry)
			emitUpdate(map[string]any{
				"sessionUpdate": "tool_call_update",
				"toolCallId":    callID,
				"title":         toolName,
				"status":        "completed",
				"content":       []map[string]any{{"type": "content", "content": map[string]any{"type": "text", "text": reason}}},
			})
		}
	}

	if len(denied) > 0 {
		m.emitSpan(ctx, OTLPSpan{
			Name:        "interactive.turn.denied",
			SessionID:   sess.ID.String(),
			Principal:   principal.CanonicalID(),
			Profile:     sess.Profile,
			Backend:     sess.Backend,
			Model:       sess.Model,
			StartTime:   startTime,
			EndTime:     m.clock().UTC(),
			StatusError: asString(denied[0]["reason"]),
			ExtraAttrs: map[string]any{
				"ao.resumed":      resumed,
				"ao.denied_count": len(denied),
			},
		})
		return map[string]any{
			"stopReason":  "refusal",
			"resumed":     resumed,
			"denied":      denied,
			"allowed":     allowed,
			"sessionMode": SessionModeInteractive,
		}, nil
	}

	if turnCtx.Err() != nil {
		return map[string]any{"stopReason": "cancelled", "resumed": resumed, "sessionMode": SessionModeInteractive}, nil
	}

	var result map[string]any
	switch {
	case m.promptRunner != nil:
		r, rerr := m.promptRunner(turnCtx, sess, cleanText, emitUpdate)
		if rerr != nil {
			if errors.Is(rerr, context.Canceled) || turnCtx.Err() != nil {
				result = map[string]any{"stopReason": "cancelled"}
			} else {
				return nil, mapPolicyOrStoreErr(rerr)
			}
		} else {
			result = maps.Clone(r)
		}
	case strings.TrimSpace(sess.BrokerURL) != "":
		r, rerr := m.ForwardPromptToBroker(turnCtx, sess, cleanText, emitUpdate)
		if rerr != nil {
			if errors.Is(rerr, context.Canceled) || turnCtx.Err() != nil {
				result = map[string]any{"stopReason": "cancelled"}
			} else {
				return nil, rerr
			}
		} else {
			result = r
		}
	case m.disableEchoFallback:
		return nil, newSessionError(http.StatusServiceUnavailable, "interactive_backend_unavailable", "no live interactive prompt backend or sandbox broker is available for this session")
	default:
		replyText := fmt.Sprintf("[%s:%s] %s", sess.Backend, sess.Profile, cleanText)
		emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": replyText},
		})
		stopReason := "end_turn"
		if turnCtx.Err() != nil {
			stopReason = "cancelled"
		}
		result = map[string]any{
			"stopReason": stopReason,
			"output":     replyText,
			"usage": map[string]any{
				"inputTokens":  max(1, len(strings.Fields(cleanText))),
				"outputTokens": max(1, len(strings.Fields(replyText))),
			},
		}
	}

	if result == nil {
		result = map[string]any{}
	}
	if turnCtx.Err() != nil {
		result["stopReason"] = "cancelled"
	}

	var resultEv domain.SessionEvent
	_ = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		_, _ = repos.Sessions.UpdateSession(ctx, sess.ID.String(), store.InteractiveSessionUpdate{TouchActivity: true})
		resultEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "result", map[string]any{
			"type":      "result",
			"op":        "prompt",
			"sessionId": sess.ACPSessionID,
			"result":    result,
		})
		return nil
	})
	if resultEv.Seq > 0 {
		m.broadcastEvent(sess.ID.String(), resultEv)
	}
	m.emitSpan(ctx, OTLPSpan{
		Name:      "interactive.turn",
		SessionID: sess.ID.String(),
		Principal: principal.CanonicalID(),
		Profile:   sess.Profile,
		Backend:   sess.Backend,
		Model:     sess.Model,
		StartTime: startTime,
		EndTime:   m.clock().UTC(),
		ExtraAttrs: map[string]any{
			"ao.resumed":           resumed,
			"acp.turn.stop_reason": firstNonEmpty(asString(result["stopReason"]), "end_turn"),
		},
	})

	result["resumed"] = resumed
	result["allowed"] = allowed
	result["sessionMode"] = SessionModeInteractive
	return result, nil
}

// CancelPrompt cancels any in-flight prompt turn for sessionID and notifies the
// sandbox broker if running.
func (m *InteractiveSessionManager) CancelPrompt(ctx context.Context, principal domain.Principal, sessionID string) (map[string]any, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return nil, err
	}
	m.cancelActiveTurn(sess.ID.String())
	if strings.TrimSpace(sess.BrokerURL) != "" && sess.Status == domain.SessionStatusRunning {
		bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = m.postBrokerCommand(bctx, sess.ID.String(), sess.BrokerURL, map[string]any{"op": "interrupt"})
	}
	m.emitEvent(ctx, tenantID, sess.ID.String(), "cancelled", map[string]any{
		"type":      "cancelled",
		"sessionId": sess.ACPSessionID,
	})
	return map[string]any{"cancelled": true, "session_id": sess.ID.String()}, nil
}

// HandleBrokerCallback processes acp-broker sessionclient registrations and
// worker-daemon interactive lease lifecycle updates.
func (m *InteractiveSessionManager) HandleBrokerCallback(ctx context.Context, sessionID string, cb BrokerCallbackRequest) (BrokerCallbackResponse, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return BrokerCallbackResponse{}, newSessionError(http.StatusBadRequest, "missing_session_id", "session_id is required")
	}
	tenantID, err := tenantIDFromContext(ctx)
	if err != nil {
		return BrokerCallbackResponse{}, mapPolicyOrStoreErr(err)
	}
	brokerURL := firstNonEmpty(cb.BrokerURL, cb.HTTPURL)
	if brokerURL != "" {
		if _, uerr := parseStrictHTTPURL(brokerURL); uerr != nil {
			return BrokerCallbackResponse{}, newSessionError(http.StatusBadRequest, "invalid_broker_url", "broker http_url must be a valid http(s) URL without embedded credentials")
		}
	}

	state := strings.ToLower(strings.TrimSpace(cb.State))
	var (
		updated  domain.Session
		brokerEv domain.SessionEvent
		clearTok bool
		setTok   string
	)
	err = m.store.WithTx(ctx, tenantID, func(repos store.Repos) error {
		sess, getErr := repos.Sessions.GetSession(ctx, sid)
		if getErr != nil {
			return getErr
		}
		patch := store.InteractiveSessionUpdate{
			TouchActivity: true,
			Metadata:      map[string]any{},
		}
		if brokerURL != "" {
			patch.BrokerURL = &brokerURL
		}
		if w := strings.TrimSpace(cb.WorkerID); w != "" {
			patch.WorkerID = &w
		}
		if sb := strings.TrimSpace(cb.SandboxID); sb != "" {
			patch.SandboxID = &sb
		}
		if b := strings.TrimSpace(cb.Backend); b != "" {
			patch.Backend = &b
		}
		if ckpt := strings.TrimSpace(cb.CheckpointRef); ckpt != "" {
			patch.CheckpointRef = &ckpt
		}
		if wsID := strings.TrimSpace(cb.WorkstreamID); wsID != "" {
			patch.Metadata["workstream_id"] = wsID
		}
		if tok := strings.TrimSpace(cb.ViewerToken); tok != "" {
			// Record only presence in Postgres metadata; keep ephemeral viewer token strictly in memory.
			patch.Metadata["viewer_token_configured"] = true
			setTok = tok
		}
		if reason := strings.TrimSpace(cb.Reason); reason != "" {
			patch.Metadata["lease_reason"] = reason
		}
		switch state {
		case "running", "hibernated", "stopped", "failed":
			target := domain.SessionStatus(state)
			if domain.CanTransitionSessionStatus(sess.Status, target) {
				patch.Status = &target
				if target == domain.SessionStatusHibernated || target == domain.SessionStatusStopped || target == domain.SessionStatusFailed {
					clearTok = true
					if target != domain.SessionStatusFailed {
						empty := ""
						patch.SandboxID = &empty
						patch.BrokerURL = &empty
					}
				}
			}
		}
		var updErr error
		updated, updErr = repos.Sessions.UpdateSession(ctx, sess.ID.String(), patch)
		if updErr != nil {
			return updErr
		}
		brokerEv, _ = repos.Sessions.AppendSessionEvent(ctx, sess.ID.String(), "broker", map[string]any{
			"type":          "broker",
			"sessionId":     updated.ACPSessionID,
			"workerId":      updated.WorkerID,
			"sandboxId":     updated.SandboxID,
			"backend":       updated.Backend,
			"brokerUrl":     updated.BrokerURL,
			"checkpointRef": updated.CheckpointRef,
			"state":         firstNonEmpty(state, string(updated.Status)),
		})
		return nil
	})
	if err != nil {
		return BrokerCallbackResponse{}, mapPolicyOrStoreErr(err)
	}
	if setTok != "" {
		m.setBrokerToken(updated.ID.String(), setTok)
	}
	if clearTok {
		m.deleteBrokerToken(updated.ID.String())
	}
	if brokerEv.Seq > 0 {
		m.broadcastEvent(updated.ID.String(), brokerEv)
	}
	m.log.Info("interactive session broker callback recorded",
		slog.String("session_id", updated.ID.String()),
		slog.String("worker_id", updated.WorkerID),
		slog.String("state", firstNonEmpty(state, string(updated.Status))),
	)
	return BrokerCallbackResponse{
		Recorded: true,
		Session:  sessionToDTO(updated, nil),
	}, nil
}

// ForwardPromptToBroker delivers a prompt turn to the session's registered
// acp-broker endpoint (authenticated with the in-memory ephemeral viewer token
// when present), streaming live session/update events from GET /events SSE
// until the prompt result arrives (or handling synchronous mock responses).
func (m *InteractiveSessionManager) ForwardPromptToBroker(
	ctx context.Context,
	sess domain.Session,
	text string,
	emitUpdate func(map[string]any),
) (map[string]any, error) {
	base := strings.TrimRight(strings.TrimSpace(sess.BrokerURL), "/")
	tok := m.getBrokerToken(sess.ID.String())

	// Best-effort attach to GET /events SSE before posting /commands so fast
	// updates and prompt results from a real acp-broker are never missed.
	var sseResp *http.Response
	var sseScanner *bufio.Scanner
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()
	if evReq, evErr := http.NewRequestWithContext(sseCtx, http.MethodGet, base+"/events", nil); evErr == nil { // #nosec G704 -- broker URL validated on registration
		evReq.Header.Set("Accept", "text/event-stream")
		if tok != "" {
			evReq.Header.Set("Authorization", "Bearer "+tok)
		}
		streamClient := &http.Client{Transport: m.brokerClient.Transport}
		if r, rerr := streamClient.Do(evReq); rerr == nil { // #nosec G704 -- broker URL validated on registration
			if r.StatusCode == http.StatusOK && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "text/event-stream") {
				sseResp = r
				sseScanner = bufio.NewScanner(r.Body)
				sseScanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
				// Wait for the initial ": connected" comment line so the viewer is attached.
				_ = sseScanner.Scan()
			} else {
				_ = r.Body.Close()
			}
		}
	}
	if sseResp != nil {
		defer func() { _ = sseResp.Body.Close() }()
	}

	endpoint := base + "/commands"
	raw, err := json.Marshal(map[string]any{"op": "prompt", "text": text})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- broker URL validated on registration
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- broker URL validated on registration
	if err != nil {
		slog.Error("acp-broker prompt request failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		return nil, newSessionError(http.StatusBadGateway, "broker_unreachable", "acp-broker unreachable")
	}
	defer func() { _ = resp.Body.Close() }()
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxBrokerResponseBytes))
	if err != nil {
		slog.Error("acp-broker response read failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		return nil, newSessionError(http.StatusBadGateway, "broker_read_error", "failed reading acp-broker response")
	}
	if resp.StatusCode >= 400 {
		slog.Error("acp-broker rejected prompt",
			slog.Int("status", resp.StatusCode),
			slog.String("body", defaultErrorRedactor.Scrub(strings.TrimSpace(string(bodyBytes)))),
		)
		return nil, newSessionError(http.StatusBadGateway, "broker_error", "acp-broker rejected prompt")
	}
	var body map[string]any
	if len(bytes.TrimSpace(bodyBytes)) > 0 {
		_ = json.Unmarshal(bodyBytes, &body)
	}
	if ctx.Err() != nil {
		return map[string]any{"stopReason": "cancelled"}, nil
	}
	if msg := asString(body["message"]); msg != "" {
		emitUpdate(map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": msg},
		})
		return map[string]any{"stopReason": "end_turn", "output": msg, "broker_state": body}, nil
	}
	if sseScanner == nil {
		return map[string]any{"stopReason": "end_turn", "broker_state": body}, nil
	}

	// Stream real acp-broker SSE events until the prompt result arrives.
	var outChunks []string
	var lastUsage map[string]any
	for sseScanner.Scan() {
		line := sseScanner.Text()
		after, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		payload := strings.TrimSpace(after)
		if payload == "" {
			continue
		}
		var ev map[string]any
		if json.Unmarshal([]byte(payload), &ev) != nil {
			continue
		}
		switch asString(ev["type"]) {
		case "update":
			updMap, _ := ev["update"].(map[string]any)
			if inner, ok := updMap["update"].(map[string]any); ok {
				updMap = inner
			}
			if updMap != nil {
				emitUpdate(updMap)
				if asString(updMap["sessionUpdate"]) == "agent_message_chunk" {
					if content, ok := updMap["content"].(map[string]any); ok {
						if txt := asString(content["text"]); txt != "" {
							outChunks = append(outChunks, txt)
						}
					}
					if u, ok := updMap["usage"].(map[string]any); ok && len(u) > 0 {
						lastUsage = u
					}
				}
			}
		case "result":
			if asString(ev["op"]) != "prompt" {
				continue
			}
			if errObj := ev["error"]; errObj != nil {
				slog.Error("acp-broker prompt returned error", slog.String("error", defaultErrorRedactor.Scrub(fmt.Sprint(errObj))))
				return nil, newSessionError(http.StatusBadGateway, "broker_prompt_failed", "acp-broker prompt execution failed")
			}
			resMap, _ := ev["result"].(map[string]any)
			stopReason := firstNonEmpty(asString(resMap["stopReason"]), "end_turn")
			out := map[string]any{
				"stopReason":   stopReason,
				"output":       strings.Join(outChunks, ""),
				"broker_state": body,
			}
			if u, ok := resMap["usage"].(map[string]any); ok && len(u) > 0 {
				out["usage"] = u
			} else if len(lastUsage) > 0 {
				out["usage"] = lastUsage
			}
			return out, nil
		}
	}
	if ctx.Err() != nil {
		return map[string]any{"stopReason": "cancelled"}, nil
	}
	return map[string]any{
		"stopReason":   "end_turn",
		"output":       strings.Join(outChunks, ""),
		"broker_state": body,
	}, nil
}

func (m *InteractiveSessionManager) postBrokerCommand(ctx context.Context, sessionID, brokerURL string, payload map[string]any) error {
	endpoint := strings.TrimRight(strings.TrimSpace(brokerURL), "/") + "/commands"
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := m.getBrokerToken(sessionID); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (m *InteractiveSessionManager) setBrokerToken(sessionID, token string) {
	m.brokerTokensMu.Lock()
	m.brokerTokens[sessionID] = token
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) getBrokerToken(sessionID string) string {
	m.brokerTokensMu.RLock()
	tok := m.brokerTokens[sessionID]
	m.brokerTokensMu.RUnlock()
	return tok
}

func (m *InteractiveSessionManager) deleteBrokerToken(sessionID string) {
	m.brokerTokensMu.Lock()
	delete(m.brokerTokens, sessionID)
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) setActiveTurn(sessionID string, turn *activePromptTurn) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if prev, ok := m.activeTurns[sessionID]; ok && prev != nil {
		prev.cancel()
	}
	m.activeTurns[sessionID] = turn
}

func (m *InteractiveSessionManager) clearActiveTurn(sessionID string, turn *activePromptTurn) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if cur, ok := m.activeTurns[sessionID]; ok && cur == turn {
		delete(m.activeTurns, sessionID)
	}
}

func (m *InteractiveSessionManager) cancelActiveTurn(sessionID string) {
	m.turnMu.Lock()
	turn := m.activeTurns[sessionID]
	delete(m.activeTurns, sessionID)
	m.turnMu.Unlock()
	if turn != nil {
		turn.cancel()
	}
}
