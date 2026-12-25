package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

func probeMCPStdioDispatchAndReadonlySecurity(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	controlActor, err := r.ResolveActor(ctx, "control")
	if err != nil {
		controlActor = operator
	}

	// 1. Exercise `ao mcp-serve --transport stdio` -> POST /mcp/remote:
	//    initialize -> tools/list (+ dispatch_task -> task_status -> cancel_task
	//    when k8s-sandbox execution workers are active).
	dispatchEnabled := r.HasCapability("k8s-sandbox")
	taskID, toolNames, err := r.exerciseMCPStdio(ctx, operator, dispatchEnabled)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("ao mcp-serve stdio /mcp/remote: %w", err)
	}

	// 2. Verify fail-closed HTTP 401 on unauthenticated /mcp/ro/* endpoints.
	initReq := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-06-18"},
	}
	for _, roPath := range []string{"/mcp/ro/factory-state", "/mcp/ro/cluster-ro"} {
		st, _, _, uerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+roPath, nil, nil, initReq)
		if uerr != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", roPath, uerr)
		}
		if st != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", roPath, st)
		}
	}

	// 3. Call live authenticated read-only MCPs: factory-state & cluster-ro.
	if err := r.callROMCPTool(ctx, controlActor, "/mcp/ro/factory-state", "get_goals", map[string]any{}); err != nil {
		return ProbeResult{}, fmt.Errorf("romcp factory-state get_goals: %w", err)
	}
	if err := r.callROMCPTool(ctx, controlActor, "/mcp/ro/cluster-ro", "list_pods", map[string]any{}); err != nil {
		return ProbeResult{}, fmt.Errorf("romcp cluster-ro list_pods: %w", err)
	}

	detail := fmt.Sprintf("mcp-serve stdio dispatched task=%s (tools=%d); /mcp/ro/* 401 fail-closed + factory-state & cluster-ro ok", taskID, len(toolNames))
	artifacts := map[string]any{
		"task_id": taskID,
		"tools":   toolNames,
	}
	if !dispatchEnabled {
		detail = fmt.Sprintf("mcp-serve stdio initialize+tools/list ok (tools=%d; dispatch_task skipped without k8s-sandbox); /mcp/ro/* 401 fail-closed + factory-state & cluster-ro ok", len(toolNames))
		artifacts["dispatch_skipped"] = true
	}

	return ProbeResult{
		Detail:    detail,
		Artifacts: artifacts,
	}, nil
}

func (r *Runner) exerciseMCPStdio(ctx context.Context, actor *ActorAuth, dispatchEnabled bool) (string, []string, error) {
	// Step 1: initialize + tools/list (+ dispatch_task when k8s-sandbox is active) through `ao mcp-serve --transport stdio`.
	step1 := []map[string]any{
		{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": "2025-06-18"}},
		{"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": map[string]any{}},
	}
	if dispatchEnabled {
		step1 = append(step1, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{
			"name": "dispatch_task",
			"arguments": map[string]any{
				"workclass": "research-spike",
				"title":     fmt.Sprintf("[%s] mcp-serve stdio dispatch", r.runID),
				"repo":      r.cfg.TargetRepo,
				"prompt":    "Synthetic E2E MCP stdio dispatch verification",
			},
		}})
	}
	resps1, err := r.runMCPStdioBatch(ctx, actor, step1)
	if err != nil {
		return "", nil, err
	}
	wantCount := len(step1)
	if len(resps1) < wantCount {
		return "", nil, fmt.Errorf("expected %d JSON-RPC responses from mcp-serve, got %d", wantCount, len(resps1))
	}
	if errObj, ok := resps1[0]["error"].(map[string]any); ok {
		return "", nil, fmt.Errorf("MCP initialize error: %s", asString(errObj["message"]))
	}
	if errObj, ok := resps1[1]["error"].(map[string]any); ok {
		return "", nil, fmt.Errorf("MCP tools/list error: %s", asString(errObj["message"]))
	}
	listRes, _ := resps1[1]["result"].(map[string]any)
	var toolNames []string
	for _, t := range toMapList(listRes["tools"]) {
		if n := asString(t["name"]); n != "" {
			toolNames = append(toolNames, n)
		}
	}
	if !dispatchEnabled {
		return "", toolNames, nil
	}
	if errObj, ok := resps1[2]["error"].(map[string]any); ok {
		return "", toolNames, fmt.Errorf("MCP dispatch_task error: %s", asString(errObj["message"]))
	}
	dispRes, _ := resps1[2]["result"].(map[string]any)
	sc, _ := dispRes["structuredContent"].(map[string]any)
	taskID := firstNonEmptyStr(asString(sc["task_id"]), asString(sc["workstream_id"]), asString(sc["id"]))
	if taskID == "" {
		return "", toolNames, errors.New("MCP dispatch_task response missing structuredContent.task_id")
	}

	// Step 2: query task_status and cancel synthetic task via `ao mcp-serve --transport stdio`.
	step2 := []map[string]any{
		{"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": map[string]any{
			"name":      "task_status",
			"arguments": map[string]any{"task_id": taskID, "refresh": false},
		}},
		{"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": map[string]any{
			"name":      "cancel_task",
			"arguments": map[string]any{"task_id": taskID, "reason": "e2e cleanup " + r.runID},
		}},
	}
	resps2, err := r.runMCPStdioBatch(ctx, actor, step2)
	if err != nil {
		return taskID, toolNames, err
	}
	if len(resps2) < 1 {
		return taskID, toolNames, errors.New("MCP task_status returned no response")
	}
	if errObj, ok := resps2[0]["error"].(map[string]any); ok {
		return taskID, toolNames, fmt.Errorf("MCP task_status error: %s", asString(errObj["message"]))
	}
	return taskID, toolNames, nil
}

func (r *Runner) runMCPStdioBatch(ctx context.Context, actor *ActorAuth, msgs []map[string]any) ([]map[string]any, error) {
	if r.cfg.RunAO != nil || r.cfg.AOBinary != "" {
		var stdinBuf, stdoutBuf, stderrBuf bytes.Buffer
		for _, m := range msgs {
			b, _ := json.Marshal(m)
			stdinBuf.Write(b)
			stdinBuf.WriteByte('\n')
		}
		args := []string{"mcp-serve", "--transport", "stdio", "--url", r.cfg.ControlURL}
		args = append(args, actor.aoAuthArgs()...)
		code := r.runAO(ctx, args, &stdinBuf, &stdoutBuf, &stderrBuf)
		if code != 0 {
			return nil, fmt.Errorf("ao mcp-serve exited %d: %s", code, truncateStr(stderrBuf.String(), 300))
		}
		var out []map[string]any
		sc := bufio.NewScanner(&stdoutBuf)
		sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var parsed map[string]any
			if err := json.Unmarshal([]byte(line), &parsed); err == nil {
				out = append(out, parsed)
			}
		}
		return out, nil
	}

	// Direct HTTP fallback when invoked without RunAO.
	out := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/mcp/remote", actor, nil, m)
		if err != nil {
			return nil, err
		}
		if st >= 400 && doc["error"] == nil {
			return nil, fmt.Errorf("POST /mcp/remote HTTP %d: %s", st, truncateStr(string(raw), 200))
		}
		out = append(out, doc)
	}
	return out, nil
}

func (r *Runner) callROMCPTool(ctx context.Context, actor *ActorAuth, path, toolName string, args map[string]any) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": args,
		},
	}
	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+path, actor, nil, payload)
	if err != nil {
		return err
	}
	// In multi-tenant mode, unscoped static control tokens are refused 403 on
	// /mcp/ro/*; fall back cleanly to a minted tenant-scoped attempt token.
	if st == http.StatusForbidden && strings.TrimSpace(r.controlToken) != "" {
		approver, _ := r.ResolveActor(ctx, "approver")
		tenantID := firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")
		if tok, merr := r.mintTenantToken(ctx, tenantID, "romcp-"+r.runID, "ops-triage", []string{"cluster-ro", "factory-state"}); merr == nil {
			scopedActor := &ActorAuth{Role: "romcp-worker", BearerToken: tok}
			st, doc, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+path, scopedActor, map[string]string{
				"X-Sortie-Worker-Identity": "e2e-romcp",
			}, payload)
			if err != nil {
				return err
			}
		}
	}
	if st != http.StatusOK {
		return fmt.Errorf("POST %s returned HTTP %d: %s", path, st, truncateStr(string(raw), 200))
	}
	if errObj, ok := doc["error"].(map[string]any); ok {
		return fmt.Errorf("JSON-RPC error %v: %s", errObj["code"], asString(errObj["message"]))
	}
	res, ok := doc["result"].(map[string]any)
	if !ok {
		return fmt.Errorf("missing JSON-RPC result in response: %s", truncateStr(string(raw), 200))
	}
	if isErr, _ := res["isError"].(bool); isErr {
		return fmt.Errorf("tool %s returned isError=true: %s", toolName, truncateStr(string(raw), 200))
	}
	return nil
}

func probeHITLEscalationSSEAndBudgetOverride(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Create a run-scoped interactive session to attach escalation + SSE stream.
	st, sdoc, sraw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions", operator, nil, map[string]any{
		"profile":       r.cfg.SessionProfile,
		"workspace_uri": "scratch://" + r.runID + "-hitl",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("create session for HITL probe: %w", err)
	}
	if st != http.StatusCreated && st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions returned HTTP %d: %s", st, truncateStr(string(sraw), 200))
	}
	sessionID := ""
	if inner, ok := sdoc["session"].(map[string]any); ok {
		sessionID = asString(inner["id"])
	} else {
		sessionID = asString(sdoc["id"])
	}
	if sessionID == "" {
		return ProbeResult{}, errors.New("HITL probe session missing id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/stop", operator, nil, map[string]any{
			"reason": "e2e cleanup " + r.runID,
		})
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), operator, nil, nil)
	}()

	// 2. Raise a HITL escalation on the session.
	escTitle := fmt.Sprintf("[%s] HITL escalation gate", r.runID)
	est, edoc, eraw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/escalate", operator, nil, map[string]any{
		"kind":     "hitl_gate",
		"severity": "medium",
		"title":    escTitle,
		"message":  "Synthetic E2E escalation verifying ao inbox, SSE attach, and ao approve",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions/%s/escalate: %w", sessionID, err)
	}
	if est != http.StatusCreated && est != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("session escalate returned HTTP %d: %s", est, truncateStr(string(eraw), 200))
	}
	itemID := asString(edoc["attention_item_id"])

	// 3. Verify escalation appears in `ao inbox --json`.
	var inboxItems []map[string]any
	var outBuf, errBuf bytes.Buffer
	inboxArgs := append([]string{"inbox", "--url", r.cfg.ControlURL, "--json"}, approver.aoAuthArgs()...)
	if code := r.runAO(ctx, inboxArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var idoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &idoc) == nil {
			inboxItems = toMapList(idoc["items"])
		}
	}
	if inboxItems == nil {
		ist, idoc, iraw, ierr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/inbox", approver, nil, nil)
		if ierr != nil || ist != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("list inbox failed (HTTP %d): %v %s", ist, ierr, truncateStr(string(iraw), 200))
		}
		inboxItems = toMapList(idoc["items"])
	}
	var gateID string
	for _, it := range inboxItems {
		if (itemID != "" && asString(it["id"]) == itemID) || strings.Contains(asString(it["title"]), r.runID) {
			gateID = firstNonEmptyStr(asString(it["gate_id"]), asString(it["id"]))
			break
		}
	}
	if gateID == "" {
		return ProbeResult{}, fmt.Errorf("escalation %q not found in ao inbox (items=%d)", escTitle, len(inboxItems))
	}

	// 4. Verify SSE event streaming (`GET /api/v1/sessions/{sid}/events?follow=false`).
	sseURL := r.cfg.ControlURL + "/api/v1/sessions/" + url.PathEscape(sessionID) + "/events?follow=false"
	sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, sseURL, http.NoBody)
	if err != nil {
		return ProbeResult{}, err
	}
	sseHdrs := map[string]string{"Accept": "text/event-stream"}
	operator.applyHeaders(sseHdrs, http.MethodGet)
	for k, v := range sseHdrs {
		sseReq.Header.Set(k, v)
	}
	sseResp, err := r.client.Do(sseReq) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return ProbeResult{}, fmt.Errorf("SSE session events stream: %w", err)
	}
	sseCT := strings.ToLower(sseResp.Header.Get("Content-Type"))
	sseEvents, sseErr := readSSEEvents(sseResp.Body, 20)
	_ = sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK || !strings.Contains(sseCT, "text/event-stream") {
		return ProbeResult{}, fmt.Errorf("SSE endpoint returned HTTP %d content-type=%q", sseResp.StatusCode, sseCT)
	}
	if sseErr != nil {
		return ProbeResult{}, fmt.Errorf("parse session SSE events: %w", sseErr)
	}
	if len(sseEvents) == 0 {
		return ProbeResult{}, errors.New("session SSE stream returned zero events after escalation")
	}

	// 5. Resolve HITL gate via `ao approve --gate`.
	outBuf.Reset()
	errBuf.Reset()
	appArgs := append([]string{
		"approve", "--gate", gateID,
		"--reason", "e2e hitl approval",
		"--url", r.cfg.ControlURL,
		"--json",
	}, approver.aoAuthArgs()...)
	var auditID int64
	if code := r.runAO(ctx, appArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var rdoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &rdoc) == nil {
			auditID = asInt64(rdoc["audit_id"])
		}
	}
	if auditID <= 0 {
		gst, gdoc, graw, gerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/gates/"+url.PathEscape(gateID)+"/decision", approver, nil, map[string]any{
			"decision": "approve",
			"reason":   "e2e hitl approval",
		})
		if gerr != nil || gst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("resolve HITL gate %s failed (HTTP %d): %v %s", gateID, gst, gerr, truncateStr(string(graw), 200))
		}
		auditID = asInt64(gdoc["audit_id"])
	}
	if auditID <= 0 {
		return ProbeResult{}, fmt.Errorf("HITL gate %s resolution missing positive audit_id", gateID)
	}

	// 6. Exercise approver egress budget override (`POST /api/egress/budget-override`).
	budgetWS := r.runID + "-budget"
	bst, bdoc, braw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/egress/budget-override", approver, nil, map[string]any{
		"workstream_id": budgetWS,
		"add_usd":       1.0,
		"reason":        "e2e budget override check",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/egress/budget-override: %w", err)
	}
	if bst != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/egress/budget-override returned HTTP %d: %s", bst, truncateStr(string(braw), 200))
	}
	if okVal, _ := bdoc["ok"].(bool); !okVal {
		return ProbeResult{}, fmt.Errorf("budget override response missing ok=true: %s", truncateStr(string(braw), 200))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("escalation gate=%s resolved (audit=%d, sse_events=%d) + budget override ok", gateID, auditID, len(sseEvents)),
		Artifacts: map[string]any{
			"session_id": sessionID,
			"gate_id":    gateID,
			"audit_id":   auditID,
			"sse_events": len(sseEvents),
			"budget_ws":  budgetWS,
		},
	}, nil
}
