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
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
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
		steerEv, evErr := m.svc.TouchActivityAndAppendEvent(ctx, tenantID, sess.ID.String(), "steer", map[string]any{
			"type":      "steer",
			"sessionId": sess.ACPSessionID,
			"text":      text,
		})
		if evErr != nil {
			m.log.Warn("interactive session failed to record steer event",
				slog.String("session_id", sess.ID.String()),
				slog.String("error", evErr.Error()),
			)
		} else if steerEv.Seq > 0 {
			m.broadcastEvent(tenantID, sess.ID.String(), steerEv)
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
		reqID := strings.TrimSpace(cmd.ID)
		opt := strings.TrimSpace(cmd.Option)
		if reqID == "" || opt == "" {
			return nil, newSessionError(http.StatusBadRequest, "invalid_command", "permit requires id and option")
		}
		outcome := "selected"
		optionID := opt
		if strings.EqualFold(opt, "cancel") || strings.EqualFold(opt, "cancelled") {
			outcome = "cancelled"
			optionID = ""
		}
		res, err := m.ResolvePermission(ctx, principal, sessionID, ResolvePermissionRequest{
			RequestID: reqID,
			Outcome:   outcome,
			OptionID:  optionID,
			Source:    "session_commands",
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"type":            "permission_resolved",
			"id":              res.RequestID,
			"outcome":         res.Outcome,
			"option":          opt,
			"decision":        res.Decision,
			"approvalAuditId": res.ApprovalAuditID,
			"forwarded":       res.Forwarded,
			"sessionId":       res.ACPSessionID,
		}, nil

	default:
		return nil, newSessionError(http.StatusBadRequest, "unknown_command", fmt.Sprintf("unsupported command op %q", op))
	}
}

type acpPermissionHandlerKey struct{}

func withPermissionHandler(ctx context.Context, fn func(reqID string, params map[string]any)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, acpPermissionHandlerKey{}, fn)
}

func permissionHandlerFromContext(ctx context.Context) func(reqID string, params map[string]any) {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(acpPermissionHandlerKey{}).(func(reqID string, params map[string]any))
	return fn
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
	sess, err = m.svc.TouchActivity(ctx, tenantID, sess.ID.String())
	if err != nil {
		return nil, mapPolicyOrStoreErr(err)
	}
	// Auto-populate a concise human-readable title from the first prompt when
	// no explicit title was supplied on session creation.
	if existingTitle := strings.TrimSpace(asString(sess.Metadata["title"])); existingTitle == "" {
		if derived := deriveSessionTitleFromPrompt(cleanText); derived != "" {
			if updated, uerr := m.svc.UpdateSessionMetadata(ctx, tenantID, sess.ID.String(), map[string]any{"title": derived}); uerr == nil {
				sess = updated
			}
		}
	}
	// Record the user prompt in session history so session/load replays both
	// user and agent turns without altering live prompt streaming frames.
	m.emitEvent(ctx, tenantID, sess.ID.String(), "user_prompt", map[string]any{
		"type":      "user_prompt",
		"sessionId": sess.ACPSessionID,
		"text":      cleanText,
	})

	startTime := m.clock().UTC()
	turnCtx, turnCancel := context.WithCancel(withPermissionHandler(ctx, req.OnPermission))
	turn := &activePromptTurn{cancel: turnCancel}
	m.setActiveTurn(tenantID, sess.ID.String(), turn)
	defer func() {
		turnCancel()
		m.clearActiveTurn(tenantID, sess.ID.String(), turn)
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
		r, rerr := m.forwardPromptToBroker(turnCtx, tenantID, sess, cleanText, emitUpdate, req.OnPermission)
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

	resultEv, evErr := m.svc.TouchActivityAndAppendEvent(ctx, tenantID, sess.ID.String(), "result", map[string]any{
		"type":      "result",
		"op":        "prompt",
		"sessionId": sess.ACPSessionID,
		"result":    result,
	})
	if evErr != nil {
		m.log.Warn("interactive session failed to record prompt result event",
			slog.String("session_id", sess.ID.String()),
			slog.String("error", evErr.Error()),
		)
	} else if resultEv.Seq > 0 {
		m.broadcastEvent(tenantID, sess.ID.String(), resultEv)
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
	m.cancelActiveTurn(tenantID, sess.ID.String())
	m.clearPendingPermissions(tenantID, sess.ID.String())
	if strings.TrimSpace(sess.BrokerURL) != "" && sess.Status == domain.SessionStatusRunning {
		bctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = m.postBrokerCommand(bctx, tenantID, sess.ID.String(), sess.BrokerURL, map[string]any{"op": "interrupt"})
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
	setTok := strings.TrimSpace(cb.ViewerToken)
	if setTok != "" && !isSafeHeaderToken(setTok) {
		return BrokerCallbackResponse{}, newSessionError(http.StatusBadRequest, "invalid_viewer_token", "viewer_token contains invalid control characters")
	}
	outcome, err := m.svc.RecordBrokerCallback(ctx, tenantID, sid, service.BrokerCallbackInput{
		BrokerURL:      brokerURL,
		WorkerID:       cb.WorkerID,
		SandboxID:      cb.SandboxID,
		Backend:        cb.Backend,
		CheckpointRef:  cb.CheckpointRef,
		WorkstreamID:   cb.WorkstreamID,
		Reason:         cb.Reason,
		State:          state,
		HasViewerToken: setTok != "",
	})
	if err != nil {
		return BrokerCallbackResponse{}, mapPolicyOrStoreErr(err)
	}
	updated := outcome.Session
	if setTok != "" {
		m.setBrokerToken(tenantID, updated.ID.String(), secret.New(setTok))
	}
	if outcome.ClearViewerToken {
		m.deleteBrokerToken(tenantID, updated.ID.String())
		m.clearPendingPermissions(tenantID, updated.ID.String())
	}
	if outcome.Event.Seq > 0 {
		m.broadcastEvent(tenantID, updated.ID.String(), outcome.Event)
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

// ResolvePermission enforces session ACLs and fail-closed protected-path
// approver policy, atomically persists an immutable ApprovalRecord + session
// event via InteractiveSessionService, and forwards the decision to the live
// sandbox acp-broker when attached.
func (m *InteractiveSessionManager) ResolvePermission(
	ctx context.Context,
	principal domain.Principal,
	sessionID string,
	req ResolvePermissionRequest,
) (ResolvePermissionResult, error) {
	sess, tenantID, err := m.requireAccess(ctx, principal, sessionID)
	if err != nil {
		return ResolvePermissionResult{}, err
	}
	reqID := strings.TrimSpace(req.RequestID)
	if reqID == "" {
		return ResolvePermissionResult{}, newSessionError(http.StatusBadRequest, "invalid_permission_request", "permission request id is required")
	}
	outcome := strings.ToLower(strings.TrimSpace(req.Outcome))
	optID := strings.TrimSpace(req.OptionID)
	optKind := strings.ToLower(strings.TrimSpace(req.OptionKind))
	toolTitle := strings.TrimSpace(req.ToolTitle)
	toolKind := strings.TrimSpace(req.ToolKind)
	toolPaths := req.ToolPaths
	toolScopes := req.ToolScopes
	source := firstNonEmpty(strings.TrimSpace(req.Source), "acp_ws")
	switch outcome {
	case "selected":
		if optID == "" {
			return ResolvePermissionResult{}, newSessionError(http.StatusBadRequest, "invalid_permission_outcome", "optionId is required when outcome is selected")
		}
	case "cancelled":
		// Cancelled outcomes do not require an optionId.
	default:
		return ResolvePermissionResult{}, newSessionError(http.StatusBadRequest, "invalid_permission_outcome", fmt.Sprintf("invalid permission outcome %q (want selected or cancelled)", req.Outcome))
	}

	// Authoritative pending-permission enforcement:
	// For session_commands (POST /api/v1/sessions/{id}/commands op:"permit"),
	// look up the pending broker permission so non-approvers cannot bypass
	// protected-path/external-scope guards or replay already-resolved reqIDs.
	pending, hadPending := m.popPendingPermission(tenantID, sess.ID.String(), reqID)
	if !hadPending && source == "session_commands" {
		if histParams, found := m.findUnresolvedPermissionInHistory(ctx, tenantID, sess.ID.String(), reqID); found {
			pending = pendingBrokerPermission{requestID: reqID, params: histParams}
			hadPending = true
		}
	}
	if hadPending && pending.params != nil {
		if outcome == "selected" {
			matchedOptID, matchedKind, okOpt := matchAdvertisedPermissionOption(optID, pending.params)
			if !okOpt {
				m.restorePendingPermission(tenantID, sess.ID.String(), pending)
				return ResolvePermissionResult{}, newSessionError(
					http.StatusBadRequest,
					"invalid_permission_option",
					fmt.Sprintf("permission optionId %q was not advertised in request options", optID),
				)
			}
			optID = matchedOptID
			if matchedKind != "" {
				optKind = strings.ToLower(matchedKind)
			}
		}
		pTitle, pKind, pPaths, pScopes := extractACPPermissionToolInfo(pending.params)
		if toolTitle == "" {
			toolTitle = pTitle
		}
		if toolKind == "" {
			toolKind = pKind
		}
		if len(toolPaths) == 0 {
			toolPaths = pPaths
		}
		if len(toolScopes) == 0 {
			toolScopes = pScopes
		}
	} else if source == "session_commands" && m.hasRecordedPermissionEvents(ctx, tenantID, sess.ID.String()) {
		// Fail closed when permission prompts were recorded for this session
		// and reqID is unknown or already resolved.
		return ResolvePermissionResult{}, newSessionError(
			http.StatusConflict,
			"permission_not_pending",
			fmt.Sprintf("permission request %q is unknown or already resolved", reqID),
		)
	}

	// Authoritative allow classification: when optKind is present, only
	// reject*/deny* kinds bypass the approver guard (ignoring optionId names
	// so an upstream option {optionId: "deny_override", kind: "allow_once"}
	// cannot spoof a rejection).
	isAllow := false
	if outcome == "selected" {
		if optKind != "" {
			isAllow = !strings.HasPrefix(optKind, "reject") && !strings.HasPrefix(optKind, "deny")
		} else {
			lowerOpt := strings.ToLower(optID)
			isAllow = !strings.HasPrefix(lowerOpt, "reject") && !strings.HasPrefix(lowerOpt, "deny")
		}
	}

	// Fail-closed governance guard: if an allow decision targets a protected
	// path or disallowed external scope outside the session's active capability
	// grant, require the approver RBAC role.
	if isAllow && !principal.CanApprove() {
		capCtx := ContextWithTenantID(ctx, tenantID)
		toolName := firstNonEmpty(toolKind, toolTitle, "workspace_tool")
		for _, p := range toolPaths {
			cleanPath := strings.TrimSpace(p)
			if cleanPath == "" {
				continue
			}
			checkPath := normalizeACPPermissionPath(cleanPath)
			if ok, reason := m.CheckCapability(capCtx, sess, toolName, checkPath, ""); !ok {
				if hadPending {
					m.restorePendingPermission(tenantID, sess.ID.String(), pending)
				}
				return ResolvePermissionResult{}, newSessionError(
					http.StatusForbidden,
					"approver_required",
					fmt.Sprintf("approving permission for protected path %q requires the approver role (%s)", cleanPath, reason),
				)
			}
		}
		for _, sc := range toolScopes {
			cleanScope := strings.TrimSpace(sc)
			if cleanScope == "" {
				continue
			}
			if ok, reason := m.CheckCapability(capCtx, sess, toolName, "", cleanScope); !ok {
				if hadPending {
					m.restorePendingPermission(tenantID, sess.ID.String(), pending)
				}
				return ResolvePermissionResult{}, newSessionError(
					http.StatusForbidden,
					"approver_required",
					fmt.Sprintf("approving permission for external scope %q requires the approver role (%s)", cleanScope, reason),
				)
			}
		}
	}

	committed, err := m.svc.RecordPermissionDecision(ctx, tenantID, service.PermissionDecisionInput{
		SessionID:  sess.ID.String(),
		RequestID:  reqID,
		Outcome:    outcome,
		OptionID:   optID,
		OptionKind: optKind,
		ToolTitle:  toolTitle,
		ToolKind:   toolKind,
		Source:     source,
		Principal:  principal,
		Now:        m.clock().UTC(),
	})
	if err != nil {
		if hadPending {
			m.restorePendingPermission(tenantID, sess.ID.String(), pending)
		}
		return ResolvePermissionResult{}, mapPolicyOrStoreErr(err)
	}
	if committed.Event.Seq > 0 {
		m.broadcastEvent(tenantID, sess.ID.String(), committed.Event)
	}

	forwarded := false
	if !req.SkipForward && strings.TrimSpace(sess.BrokerURL) != "" {
		brokerOpt := optID
		if outcome == "cancelled" {
			brokerOpt = "cancel"
		}
		bctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if perr := m.postBrokerCommandStrict(bctx, tenantID, sess.ID.String(), sess.BrokerURL, map[string]any{
			"op":     "permit",
			"id":     reqID,
			"option": brokerOpt,
		}); perr != nil {
			slog.Error("acp-broker permit forward failed",
				slog.String("session_id", sess.ID.String()),
				slog.String("request_id", reqID),
				slog.String("error", defaultErrorRedactor.Scrub(perr.Error())),
			)
			return ResolvePermissionResult{}, newSessionError(http.StatusBadGateway, "broker_permit_failed", "failed forwarding permission decision to sandbox broker")
		}
		forwarded = true
	}

	return ResolvePermissionResult{
		SessionID:       sess.ID.String(),
		ACPSessionID:    sess.ACPSessionID,
		RequestID:       reqID,
		Outcome:         outcome,
		OptionID:        optID,
		Decision:        string(committed.Approval.Decision),
		ApprovalAuditID: committed.Approval.ID,
		Forwarded:       forwarded,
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
	tid, _ := tenantIDFromContext(ctx)
	return m.forwardPromptToBroker(ctx, tid, sess, text, emitUpdate, permissionHandlerFromContext(ctx))
}

func (m *InteractiveSessionManager) forwardPromptToBroker(
	ctx context.Context,
	tenantID domain.TenantID,
	sess domain.Session,
	text string,
	emitUpdate func(map[string]any),
	onPermission func(reqID string, params map[string]any),
) (map[string]any, error) {
	base := strings.TrimRight(strings.TrimSpace(sess.BrokerURL), "/")
	tok := m.getBrokerToken(tenantID, sess.ID.String())
	lastSeq := m.getBrokerLastSeq(tenantID, sess.ID.String())

	// Best-effort attach to GET /events SSE before posting /commands so fast
	// updates and prompt results from a real acp-broker are never missed.
	// Passing Last-Event-ID skips replaying prior turns' buffered updates and
	// results so multi-turn conversations stream only the new turn.
	var sseResp *http.Response
	var sseScanner *bufio.Scanner
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()
	if evReq, evErr := http.NewRequestWithContext(sseCtx, http.MethodGet, base+"/events", nil); evErr == nil { // #nosec G704 -- broker URL validated on registration
		evReq.Header.Set("Accept", "text/event-stream")
		if rawTok := tok.Expose(); rawTok != "" {
			evReq.Header.Set("Authorization", "Bearer "+rawTok)
		}
		if lastSeq > 0 {
			evReq.Header.Set("Last-Event-ID", strconv.FormatInt(lastSeq, 10))
		}
		checkRedirect := m.brokerClient.CheckRedirect
		if checkRedirect == nil {
			checkRedirect = httpx.RejectRedirect
		}
		streamClient := &http.Client{
			Transport:     m.brokerClient.Transport,
			CheckRedirect: checkRedirect,
		}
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
	if rawTok := tok.Expose(); rawTok != "" {
		req.Header.Set("Authorization", "Bearer "+rawTok)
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
	var curEventID int64
	highSeq := lastSeq
	for sseScanner.Scan() {
		line := sseScanner.Text()
		if line == "" {
			curEventID = 0
			continue
		}
		if idRaw, ok := strings.CutPrefix(line, "id:"); ok {
			if n, perr := strconv.ParseInt(strings.TrimSpace(idRaw), 10, 64); perr == nil && n > 0 {
				curEventID = n
			}
			continue
		}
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
		evSeq := curEventID
		if s, ok := parseIntAny(ev["seq"]); ok && int64(s) > evSeq {
			evSeq = int64(s)
		}
		if evSeq > highSeq {
			highSeq = evSeq
			m.setBrokerLastSeq(tenantID, sess.ID.String(), highSeq)
		}
		// Defense-in-depth: skip any replayed frame from an earlier turn even
		// if an upstream broker did not honor Last-Event-ID.
		if evSeq > 0 && evSeq <= lastSeq {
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
		case "permission":
			reqID := firstNonEmpty(strings.TrimSpace(asString(ev["id"])), strconv.FormatInt(evSeq, 10))
			reqParams, _ := ev["request"].(map[string]any)
			if reqParams == nil {
				reqParams = map[string]any{}
			} else {
				reqParams = maps.Clone(reqParams)
			}
			if extractRPCParamSessionID(reqParams) == "" {
				reqParams["sessionId"] = firstNonEmpty(sess.ACPSessionID, sess.ID.String())
			}
			if !tenantID.IsEmpty() {
				m.recordPendingPermission(tenantID, sess.ID.String(), reqID, reqParams)
				m.emitEvent(ctx, tenantID, sess.ID.String(), "permission", map[string]any{
					"type":      "permission",
					"sessionId": firstNonEmpty(sess.ACPSessionID, sess.ID.String()),
					"id":        reqID,
					"request":   reqParams,
				})
			}
			if onPermission != nil {
				onPermission(reqID, reqParams)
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

func (m *InteractiveSessionManager) postBrokerCommand(ctx context.Context, tenantID domain.TenantID, sessionID, brokerURL string, payload map[string]any) error {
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
	if rawTok := m.getBrokerToken(tenantID, sessionID).Expose(); rawTok != "" {
		req.Header.Set("Authorization", "Bearer "+rawTok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (m *InteractiveSessionManager) postBrokerCommandStrict(ctx context.Context, tenantID domain.TenantID, sessionID, brokerURL string, payload map[string]any) error {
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
	if rawTok := m.getBrokerToken(tenantID, sessionID).Expose(); rawTok != "" {
		req.Header.Set("Authorization", "Bearer "+rawTok)
	}
	resp, err := m.brokerClient.Do(req) // #nosec G704 -- validated broker URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= http.StatusBadRequest {
		return fmt.Errorf("acp-broker returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func isSafeHeaderToken(tok string) bool {
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return tok != ""
}

func matchAdvertisedPermissionOption(optionID string, reqParams map[string]any) (matchedID, matchedKind string, ok bool) {
	opts, hasOpts := reqParams["options"].([]any)
	if !hasOpts || len(opts) == 0 {
		return optionID, "", true
	}
	for _, item := range opts {
		om, isMap := item.(map[string]any)
		if !isMap {
			continue
		}
		candID := strings.TrimSpace(asString(om["optionId"]))
		candKind := strings.TrimSpace(asString(om["kind"]))
		if optionID == candID || (candKind != "" && optionID == candKind) {
			if candID != "" {
				return candID, candKind, true
			}
			return optionID, candKind, true
		}
	}
	return "", "", false
}

func (m *InteractiveSessionManager) recordPendingPermission(tenantID domain.TenantID, sessionID, reqID string, params map[string]any) {
	if tenantID.IsEmpty() || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(reqID) == "" {
		return
	}
	key := makeTenantSessionKey(tenantID, sessionID)
	m.pendingPermsMu.Lock()
	defer m.pendingPermsMu.Unlock()
	if m.pendingPerms[key] == nil {
		m.pendingPerms[key] = make(map[string]pendingBrokerPermission)
	}
	if len(m.pendingPerms[key]) >= maxPendingSessionPermissions {
		return
	}
	m.pendingPerms[key][reqID] = pendingBrokerPermission{
		requestID: reqID,
		params:    maps.Clone(params),
	}
}

func (m *InteractiveSessionManager) popPendingPermission(tenantID domain.TenantID, sessionID, reqID string) (pendingBrokerPermission, bool) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.pendingPermsMu.Lock()
	defer m.pendingPermsMu.Unlock()
	byID := m.pendingPerms[key]
	if byID == nil {
		return pendingBrokerPermission{}, false
	}
	p, ok := byID[reqID]
	if ok {
		delete(byID, reqID)
		if len(byID) == 0 {
			delete(m.pendingPerms, key)
		}
	}
	return p, ok
}

func (m *InteractiveSessionManager) restorePendingPermission(tenantID domain.TenantID, sessionID string, p pendingBrokerPermission) {
	if strings.TrimSpace(p.requestID) == "" {
		return
	}
	m.recordPendingPermission(tenantID, sessionID, p.requestID, p.params)
}

func (m *InteractiveSessionManager) clearPendingPermissions(tenantID domain.TenantID, sessionID string) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.pendingPermsMu.Lock()
	delete(m.pendingPerms, key)
	m.pendingPermsMu.Unlock()
}

func (m *InteractiveSessionManager) hasRecordedPermissionEvents(ctx context.Context, tenantID domain.TenantID, sessionID string) bool {
	events, err := m.svc.ListSessionEvents(ctx, tenantID, sessionID, 0, 2000)
	if err != nil {
		return false
	}
	for _, ev := range events {
		if ev.EventType == "permission" || ev.EventType == "permission_resolved" {
			return true
		}
	}
	return false
}

func (m *InteractiveSessionManager) findUnresolvedPermissionInHistory(ctx context.Context, tenantID domain.TenantID, sessionID, reqID string) (map[string]any, bool) {
	events, err := m.svc.ListSessionEvents(ctx, tenantID, sessionID, 0, 2000)
	if err != nil {
		return nil, false
	}
	var foundParams map[string]any
	resolved := false
	for _, ev := range events {
		evID := strings.TrimSpace(asString(ev.Payload["id"]))
		if evID != reqID {
			continue
		}
		switch ev.EventType {
		case "permission":
			if rp, ok := ev.Payload["request"].(map[string]any); ok {
				foundParams = maps.Clone(rp)
			} else {
				foundParams = map[string]any{}
			}
			resolved = false
		case "permission_resolved":
			resolved = true
		}
	}
	if foundParams == nil || resolved {
		return nil, false
	}
	return foundParams, true
}

func normalizeACPPermissionPath(raw string) string {
	clean := strings.TrimSpace(raw)
	if clean == "" || strings.HasPrefix(clean, "/") || strings.Contains(clean, "\\") {
		return clean
	}
	for seg := range strings.SplitSeq(clean, "/") {
		if seg == ".." {
			return clean
		}
	}
	return path.Join(filespolicy.DefaultMountPath, clean)
}

func deriveSessionTitleFromPrompt(prompt string) string {
	line := strings.TrimSpace(prompt)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	line = strings.Join(strings.Fields(line), " ")
	if line == "" {
		return ""
	}
	const maxRunes = 80
	runes := []rune(line)
	if len(runes) <= maxRunes {
		return line
	}
	return strings.TrimSpace(string(runes[:maxRunes-1])) + "…"
}

func (m *InteractiveSessionManager) setBrokerToken(tenantID domain.TenantID, sessionID string, token secret.Secret) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.brokerTokensMu.Lock()
	m.brokerTokens[key] = token
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) getBrokerToken(tenantID domain.TenantID, sessionID string) secret.Secret {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.brokerTokensMu.RLock()
	tok := m.brokerTokens[key]
	m.brokerTokensMu.RUnlock()
	return tok
}

func (m *InteractiveSessionManager) deleteBrokerToken(tenantID domain.TenantID, sessionID string) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.brokerTokensMu.Lock()
	delete(m.brokerTokens, key)
	delete(m.brokerLastSeq, key)
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) getBrokerLastSeq(tenantID domain.TenantID, sessionID string) int64 {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.brokerTokensMu.RLock()
	seq := m.brokerLastSeq[key]
	m.brokerTokensMu.RUnlock()
	return seq
}

func (m *InteractiveSessionManager) setBrokerLastSeq(tenantID domain.TenantID, sessionID string, seq int64) {
	if seq <= 0 {
		return
	}
	key := makeTenantSessionKey(tenantID, sessionID)
	m.brokerTokensMu.Lock()
	if seq > m.brokerLastSeq[key] {
		m.brokerLastSeq[key] = seq
	}
	m.brokerTokensMu.Unlock()
}

func (m *InteractiveSessionManager) setActiveTurn(tenantID domain.TenantID, sessionID string, turn *activePromptTurn) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if prev, ok := m.activeTurns[key]; ok && prev != nil {
		prev.cancel()
	}
	m.activeTurns[key] = turn
}

func (m *InteractiveSessionManager) clearActiveTurn(tenantID domain.TenantID, sessionID string, turn *activePromptTurn) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if cur, ok := m.activeTurns[key]; ok && cur == turn {
		delete(m.activeTurns, key)
	}
}

func (m *InteractiveSessionManager) cancelActiveTurn(tenantID domain.TenantID, sessionID string) {
	key := makeTenantSessionKey(tenantID, sessionID)
	m.turnMu.Lock()
	turn := m.activeTurns[key]
	delete(m.activeTurns, key)
	m.turnMu.Unlock()
	if turn != nil {
		turn.cancel()
	}
}
