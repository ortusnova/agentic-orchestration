package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var reEchoStubPrefix = regexp.MustCompile(`^\[[a-z0-9_-]+:[a-z0-9_-]+\]\s`)

func isEchoStubReply(text string) bool {
	return reEchoStubPrefix.MatchString(strings.TrimSpace(text))
}

func probeInteractiveACPSessionAndProxy(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	actor, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	var beforeLLMCount int
	if r.HasCapability("fake-fixtures") {
		reqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		beforeLLMCount = len(reqs)
	}
	beforeUsageReqs, beforeUsageToks, err := r.usageSnapshot(ctx, actor)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("baseline ao usage snapshot: %w", err)
	}

	// 1. Verify WS /api/v1/acp rejects cross-origin browser upgrades fail-closed.
	wsURL, err := deriveACPWSURL(r.cfg.ControlURL)
	if err != nil {
		return ProbeResult{}, err
	}
	badHdrs := http.Header{}
	badHdrs.Set("Origin", "https://untrusted.example")
	if actor.Cookie != "" {
		badHdrs.Set("Cookie", "workbench_session="+actor.Cookie)
	}
	if badWS, dialErr := dialWS(ctx, wsURL, badHdrs, 10*time.Second); dialErr == nil {
		_ = badWS.Close()
		return ProbeResult{}, errors.New("WS /api/v1/acp accepted cross-origin upgrade from https://untrusted.example")
	} else {
		var stErr *wsStatusError
		if errors.As(dialErr, &stErr) && stErr.StatusCode != http.StatusForbidden && stErr.StatusCode != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("cross-origin WS /api/v1/acp expected HTTP 403/401, got %d", stErr.StatusCode)
		}
	}

	// 2. Create interactive session via `ao session create`.
	workspaceURI := "scratch://" + r.runID
	var outBuf, errBuf bytes.Buffer
	createArgs := append([]string{
		"session", "create",
		"--profile", r.cfg.SessionProfile,
		"--workspace", workspaceURI,
		"--url", r.cfg.ControlURL,
		"--json",
	}, actor.aoAuthArgs()...)
	var sessionID string
	if code := r.runAO(ctx, createArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var sdoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &sdoc) == nil {
			if inner, ok := sdoc["session"].(map[string]any); ok {
				sessionID = asString(inner["id"])
			} else {
				sessionID = asString(sdoc["id"])
			}
		}
	}
	if sessionID == "" {
		st, sdoc, sraw, serr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions", actor, nil, map[string]any{
			"profile":       r.cfg.SessionProfile,
			"workspace_uri": workspaceURI,
		})
		if serr != nil {
			return ProbeResult{}, fmt.Errorf("create interactive session: %w", serr)
		}
		if st != http.StatusCreated && st != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions returned HTTP %d: %s", st, truncateStr(string(sraw), 200))
		}
		if inner, ok := sdoc["session"].(map[string]any); ok {
			sessionID = asString(inner["id"])
		} else {
			sessionID = asString(sdoc["id"])
		}
	}
	if sessionID == "" {
		return ProbeResult{}, errors.New("session create response missing session.id")
	}

	deleted := false
	defer func() {
		if !deleted {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/stop", actor, nil, map[string]any{
				"reason": "e2e cleanup " + r.runID,
			})
			_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), actor, nil, nil)
		}
	}()

	// 3. Drive real streamed turn through `ao acp-proxy` over WS /api/v1/acp.
	promptText := fmt.Sprintf("[%s] Write /workspace/e2e_turn.txt using workspace tools and reply with confirmation.", r.runID)
	replyText, updateCount, err := r.runACPProxyTurn(ctx, actor, sessionID, promptText)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("ao acp-proxy interactive turn: %w", err)
	}
	if isEchoStubReply(replyText) {
		return ProbeResult{}, fmt.Errorf("interactive session returned forbidden echo-stub reply: %q", truncateStr(replyText, 120))
	}

	// 4. Prove live LLM routing (zero echo-stub fallback) via fake-llm receipt AND ao usage delta > 0.
	if r.HasCapability("fake-fixtures") {
		afterReqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		if len(afterReqs) <= beforeLLMCount {
			return ProbeResult{}, fmt.Errorf("fake-llm received zero requests during interactive turn (before=%d after=%d) — possible echo-stub fallback", beforeLLMCount, len(afterReqs))
		}
	}
	afterUsageReqs, afterUsageToks, err := r.usageSnapshot(ctx, actor)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("post-turn ao usage snapshot: %w", err)
	}
	if afterUsageReqs <= beforeUsageReqs && afterUsageToks <= beforeUsageToks {
		return ProbeResult{}, fmt.Errorf("ao usage delta is zero after interactive turn (requests %d->%d, tokens %d->%d) — possible echo-stub fallback",
			beforeUsageReqs, afterUsageReqs, beforeUsageToks, afterUsageToks)
	}

	// 5. Checkpoint, stop, and delete the interactive session.
	ckSt, _, ckRaw, ckErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/checkpoint", actor, nil, map[string]any{"hibernate": false})
	if ckErr != nil || (ckSt != http.StatusOK && ckSt != http.StatusCreated) {
		return ProbeResult{}, fmt.Errorf("checkpoint session %s failed (HTTP %d): %v %s", sessionID, ckSt, ckErr, truncateStr(string(ckRaw), 200))
	}
	stopSt, _, stopRaw, stopErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/stop", actor, nil, map[string]any{"reason": "e2e complete"})
	if stopErr != nil || stopSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("stop session %s failed (HTTP %d): %v %s", sessionID, stopSt, stopErr, truncateStr(string(stopRaw), 200))
	}
	delSt, _, delRaw, delErr := r.doJSON(ctx, http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), actor, nil, nil)
	if delErr != nil || (delSt != http.StatusOK && delSt != http.StatusNoContent) {
		return ProbeResult{}, fmt.Errorf("delete session %s failed (HTTP %d): %v %s", sessionID, delSt, delErr, truncateStr(string(delRaw), 200))
	}
	deleted = true

	return ProbeResult{
		Detail: fmt.Sprintf("session=%s updates=%d usage_delta_reqs=%d usage_delta_tokens=%d",
			sessionID, updateCount, afterUsageReqs-beforeUsageReqs, afterUsageToks-beforeUsageToks),
		Artifacts: map[string]any{
			"session_id":         sessionID,
			"updates":            updateCount,
			"usage_delta_reqs":   afterUsageReqs - beforeUsageReqs,
			"usage_delta_tokens": afterUsageToks - beforeUsageToks,
		},
	}, nil
}

func (r *Runner) runACPProxyTurn(ctx context.Context, actor *ActorAuth, sessionID, promptText string) (reply string, updates int, err error) {
	frames := []map[string]any{
		{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}},
		{"jsonrpc": "2.0", "id": 2, "method": "session/load", "params": map[string]any{"sessionId": sessionID}},
		{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []map[string]any{{"type": "text", "text": promptText}},
		}},
	}
	var stdinBuf bytes.Buffer
	for _, f := range frames {
		b, _ := json.Marshal(f)
		stdinBuf.Write(b)
		stdinBuf.WriteByte('\n')
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	proxyArgs := []string{"acp-proxy", "--url", r.cfg.ControlURL}
	proxyArgs = append(proxyArgs, actor.aoAuthArgs()...)
	if actor.Origin != "" && actor.Cookie == "" {
		proxyArgs = append(proxyArgs, "--header", "Origin:"+actor.Origin)
	}

	if r.cfg.RunAO != nil || r.cfg.AOBinary != "" {
		code := r.runAO(ctx, proxyArgs, &stdinBuf, &stdoutBuf, &stderrBuf)
		if code != 0 {
			return "", 0, fmt.Errorf("ao acp-proxy exited %d: %s", code, truncateStr(stderrBuf.String(), 300))
		}
		return parseACPProxyOutput(&stdoutBuf)
	}

	// Direct WebSocket fallback when Runner is invoked programmatically without RunAO.
	wsURL, derr := deriveACPWSURL(r.cfg.ControlURL)
	if derr != nil {
		return "", 0, derr
	}
	hdrs := http.Header{}
	if actor.Origin != "" {
		hdrs.Set("Origin", actor.Origin)
	}
	if actor.BearerToken != "" {
		hdrs.Set("Authorization", "Bearer "+actor.BearerToken)
	}
	if actor.Cookie != "" {
		hdrs.Set("Cookie", "workbench_session="+actor.Cookie)
	}
	ws, derr := dialWS(ctx, wsURL, hdrs, 15*time.Second)
	if derr != nil {
		return "", 0, derr
	}
	defer func() { _ = ws.Close() }()
	for _, f := range frames {
		b, _ := json.Marshal(f)
		if serr := ws.SendText(string(b)); serr != nil {
			return "", 0, serr
		}
	}
	deadline, hasDL := ctx.Deadline()
	if !hasDL {
		deadline = time.Now().Add(45 * time.Second)
	}
	for {
		line, rerr := ws.RecvText(deadline)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return "", 0, rerr
		}
		stdoutBuf.WriteString(line + "\n")
		var msg map[string]any
		if json.Unmarshal([]byte(line), &msg) == nil {
			if idFloat, ok := msg["id"].(float64); ok && int(idFloat) == 3 {
				break
			}
		}
	}
	return parseACPProxyOutput(&stdoutBuf)
}

func parseACPProxyOutput(r io.Reader) (string, int, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4<<20)
	var (
		gotInit   bool
		gotLoad   bool
		gotPrompt bool
		updates   int
		chunks    strings.Builder
	)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg map[string]any
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			continue
		}
		if errObj, ok := msg["error"].(map[string]any); ok {
			return "", updates, fmt.Errorf("ACP JSON-RPC error %v: %s", errObj["code"], asString(errObj["message"]))
		}
		if asString(msg["method"]) == "session/update" {
			updates++
			if params, ok := msg["params"].(map[string]any); ok {
				if upd, ok := params["update"].(map[string]any); ok {
					if content, ok := upd["content"].(map[string]any); ok {
						if txt := asString(content["text"]); txt != "" {
							chunks.WriteString(txt)
						}
					}
					if txt := asString(upd["text"]); txt != "" {
						chunks.WriteString(txt)
					}
				}
			}
		}
		if idFloat, ok := msg["id"].(float64); ok {
			switch int(idFloat) {
			case 1:
				gotInit = true
			case 2:
				gotLoad = true
			case 3:
				gotPrompt = true
				if res, ok := msg["result"].(map[string]any); ok {
					if txt := firstNonEmptyStr(asString(res["text"]), asString(res["reply"]), asString(res["output"])); txt != "" && chunks.Len() == 0 {
						chunks.WriteString(txt)
					}
				}
			}
		}
	}
	if !gotInit || !gotLoad || !gotPrompt {
		return "", updates, fmt.Errorf("incomplete ACP exchange (init=%v load=%v prompt=%v)", gotInit, gotLoad, gotPrompt)
	}
	return strings.TrimSpace(chunks.String()), updates, nil
}

func probeEgressProviderFailover429(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	actor, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	var beforeLLMCount int
	if r.HasCapability("fake-fixtures") {
		reqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		beforeLLMCount = len(reqs)
	}

	// Create an interactive session pinned to the deterministic fault-injection model alias.
	workspaceURI := "scratch://" + r.runID + "-failover"
	st, sdoc, sraw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions", actor, nil, map[string]any{
		"profile":       r.cfg.SessionProfile,
		"workspace_uri": workspaceURI,
		"model":         r.cfg.FaultModel,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("create failover test session: %w", err)
	}
	if st != http.StatusCreated && st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions (model=%s) returned HTTP %d: %s", r.cfg.FaultModel, st, truncateStr(string(sraw), 200))
	}
	sessionID := ""
	if inner, ok := sdoc["session"].(map[string]any); ok {
		sessionID = asString(inner["id"])
	} else {
		sessionID = asString(sdoc["id"])
	}
	if sessionID == "" {
		return ProbeResult{}, errors.New("failover session missing id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/stop", actor, nil, map[string]any{
			"reason": "e2e cleanup " + r.runID,
		})
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), actor, nil, nil)
	}()

	// Turn 1: hits fault-primary -> deterministic 429/401 -> fallback provider succeeds.
	reply1, _, err := r.runACPProxyTurn(ctx, actor, sessionID, fmt.Sprintf("[%s-failover] Trigger deterministic 429 fallback and write /workspace/failover_state.txt", r.runID))
	if err != nil {
		return ProbeResult{}, fmt.Errorf("failover turn 1 failed: %w", err)
	}
	if isEchoStubReply(reply1) {
		return ProbeResult{}, fmt.Errorf("failover turn 1 returned echo stub: %q", truncateStr(reply1, 120))
	}

	// Turn 2: confirm session workspace remains healthy on the same session after failover.
	reply2, _, err := r.runACPProxyTurn(ctx, actor, sessionID, fmt.Sprintf("[%s-failover] Confirm /workspace/failover_state.txt still exists after failover.", r.runID))
	if err != nil {
		return ProbeResult{}, fmt.Errorf("failover turn 2 failed: %w", err)
	}
	if isEchoStubReply(reply2) {
		return ProbeResult{}, fmt.Errorf("failover turn 2 returned echo stub: %q", truncateStr(reply2, 120))
	}

	// Confirm egress/ACP status endpoint remains healthy and fake-llm saw the failover traffic.
	uSt, _, uRaw, uErr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/egress/usage", actor, nil, nil)
	if uErr != nil || uSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/egress/usage after failover failed (HTTP %d): %v %s", uSt, uErr, truncateStr(string(uRaw), 200))
	}

	llmDelta := 0
	if r.HasCapability("fake-fixtures") {
		afterReqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		llmDelta = len(afterReqs) - beforeLLMCount
		if llmDelta < 2 {
			return ProbeResult{}, fmt.Errorf("expected >=2 fake-llm requests across 429 failover + follow-up turn, observed delta=%d", llmDelta)
		}
	}

	return ProbeResult{
		Detail: fmt.Sprintf("429 provider failover preserved session %s across 2 turns (fake_llm_delta=%d)", sessionID, llmDelta),
		Artifacts: map[string]any{
			"session_id":     sessionID,
			"fault_model":    r.cfg.FaultModel,
			"fake_llm_delta": llmDelta,
		},
	}, nil
}
