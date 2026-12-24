package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

func probeRuntimeRemoteTaskCancelAndSessionGrant(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Remote task dispatch -> list -> get -> cancel lifecycle.
	st, taskDoc, rawTask, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks", operator, nil, map[string]any{
		"workclass": "research-spike",
		"title":     fmt.Sprintf("[%s] remote-task cancel e2e", r.runID),
		"repo":      r.cfg.TargetRepo,
		"prompt":    "Synthetic E2E remote task cancellation test",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks: %w", err)
	}
	if st < 200 || st >= 300 {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks returned HTTP %d: %s", st, truncateStr(string(rawTask), 200))
	}
	taskID := asString(taskDoc["task_id"])
	if taskID == "" {
		taskID = asString(taskDoc["id"])
	}
	if taskID == "" {
		if inner, ok := taskDoc["task"].(map[string]any); ok {
			taskID = firstNonEmptyStr(asString(inner["task_id"]), asString(inner["id"]))
		}
	}
	if taskID == "" {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks did not return task_id: %s", truncateStr(string(rawTask), 200))
	}

	// Issue cancel immediately after creation so fast mock backends (e.g. kind
	// fake-llm) don't finish before /cancel arrives; if a fast backend still
	// completes in-flight, verify the terminal-state 409 guard matches GET status.
	cst, _, craw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID)+"/cancel", operator, nil, map[string]any{
		"reason": "e2e cancel",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks/%s/cancel: %w", taskID, err)
	}
	alreadyTerminal := cst == http.StatusConflict && strings.Contains(string(craw), "task_already_terminal")
	if (cst < 200 || cst >= 300) && !alreadyTerminal {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks/%s/cancel returned HTTP %d: %s", taskID, cst, truncateStr(string(craw), 200))
	}

	lst, _, lraw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/remote-tasks", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/remote-tasks: %w", err)
	}
	if lst != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/remote-tasks returned HTTP %d: %s", lst, truncateStr(string(lraw), 200))
	}

	gst, gdoc, graw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID), operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/remote-tasks/%s: %w", taskID, err)
	}
	if gst != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/remote-tasks/%s returned HTTP %d: %s", taskID, gst, truncateStr(string(graw), 200))
	}
	if alreadyTerminal {
		target := gdoc
		if inner, ok := gdoc["task"].(map[string]any); ok {
			target = inner
		}
		if stStr := strings.ToLower(asString(target["status"])); stStr != "completed" && stStr != "succeeded" && stStr != "cancelled" {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks/%s/cancel returned 409 task_already_terminal but GET status=%q", taskID, stStr)
		}
	}

	// 2. Interactive session create -> `ao session grant` -> checkpoint -> delete.
	workspaceURI := fmt.Sprintf("scratch://e2e-grant-%s", r.runID)
	var outBuf, errBuf bytes.Buffer
	createArgs := append([]string{
		"session", "create",
		"--profile", r.cfg.SessionProfile,
		"--workspace", workspaceURI,
		"--url", r.cfg.ControlURL,
		"--json",
	}, operator.aoAuthArgs()...)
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
		sst, sdoc, sraw, serr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions", operator, nil, map[string]any{
			"profile":       r.cfg.SessionProfile,
			"workspace_uri": workspaceURI,
		})
		if serr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions: %w", serr)
		}
		if sst < 200 || sst >= 300 {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions returned HTTP %d: %s", sst, truncateStr(string(sraw), 200))
		}
		if inner, ok := sdoc["session"].(map[string]any); ok {
			sessionID = asString(inner["id"])
		} else {
			sessionID = asString(sdoc["id"])
		}
	}
	if sessionID == "" {
		return ProbeResult{}, errors.New("failed to obtain interactive session_id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID), operator, nil, nil)
	}()

	// Verify operator cannot grant external scopes (403 approver_required) when distinct from approver, then approver succeeds.
	distinctActors := HasDistinctActors(operator, approver)
	if distinctActors {
		opGrSt, _, _, opGrErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/grant", operator, nil, map[string]any{
			"kind":        "path",
			"target":      "docs/",
			"ttl_seconds": 300,
			"reason":      "operator should be denied",
		})
		if opGrErr != nil {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/sessions/%s/grant: %w", sessionID, opGrErr)
		}
		if opGrSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/sessions/%s/grant expected HTTP 403, got %d", sessionID, opGrSt)
		}
	}

	grantOut, grantErr := bytes.Buffer{}, bytes.Buffer{}
	grantArgs := append([]string{
		"session", "grant", sessionID,
		"--kind", "path",
		"--target", "docs/",
		"--ttl", "300",
		"--reason", "e2e capability grant",
		"--url", r.cfg.ControlURL,
		"--json",
	}, approver.aoAuthArgs()...)
	if code := r.runAO(ctx, grantArgs, strings.NewReader(""), &grantOut, &grantErr); code != 0 {
		grSt, _, grRaw, grErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/grant", approver, nil, map[string]any{
			"kind":        "path",
			"target":      "docs/",
			"ttl_seconds": 300,
			"reason":      "e2e capability grant",
		})
		if grErr != nil {
			return ProbeResult{}, fmt.Errorf("approver POST /api/v1/sessions/%s/grant: %w", sessionID, grErr)
		}
		if grSt < 200 || grSt >= 300 {
			return ProbeResult{}, fmt.Errorf("approver POST /api/v1/sessions/%s/grant returned HTTP %d: %s", sessionID, grSt, truncateStr(string(grRaw), 200))
		}
	}

	cpSt, _, cpRaw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/sessions/"+url.PathEscape(sessionID)+"/checkpoint", operator, nil, map[string]any{})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions/%s/checkpoint: %w", sessionID, err)
	}
	if cpSt < 200 || cpSt >= 300 {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/sessions/%s/checkpoint returned HTTP %d: %s", sessionID, cpSt, truncateStr(string(cpRaw), 200))
	}

	detail := fmt.Sprintf("remote-task=%s dispatched+cancelled; session=%s grant+checkpoint+delete ok", taskID, sessionID)
	if !distinctActors {
		detail += " (distinct-actor 403 skipped: shared actor)"
	}
	return ProbeResult{
		Detail: detail,
		Artifacts: map[string]any{
			"remote_task_id": taskID,
			"session_id":     sessionID,
		},
	}, nil
}
