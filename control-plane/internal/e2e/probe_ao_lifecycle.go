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

func probeAOGoalStoryLifecycleAndCommands(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	planner, err := r.ResolveActor(ctx, "planner")
	if err != nil {
		return ProbeResult{}, err
	}
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Create a goal via `ao goal add` (planner role).
	goalTitle := fmt.Sprintf("[%s] lifecycle goal", r.runID)
	goalID, err := r.createGoalForLifecycle(ctx, planner, goalTitle)
	if err != nil {
		return ProbeResult{}, err
	}

	// 2. Pause -> verify paused -> Resume -> verify active -> Reprioritize -> verify priority.
	if err := r.runGoalMutation(ctx, operator, goalID, "pause", []string{"goal", "pause", goalID, "--reason", "e2e pause", "--url", r.cfg.ControlURL, "--json"},
		"/api/ao/goals/"+url.PathEscape(goalID)+"/pause", map[string]any{"reason": "e2e pause"}); err != nil {
		return ProbeResult{}, err
	}
	if statusVal, _, err := r.getGoalState(ctx, operator, goalID); err != nil {
		return ProbeResult{}, err
	} else if !strings.Contains(strings.ToLower(statusVal), "pause") {
		return ProbeResult{}, fmt.Errorf("expected paused goal status after pause, got %q", statusVal)
	}

	if err := r.runGoalMutation(ctx, operator, goalID, "resume", []string{"goal", "resume", goalID, "--reason", "e2e resume", "--url", r.cfg.ControlURL, "--json"},
		"/api/ao/goals/"+url.PathEscape(goalID)+"/resume", map[string]any{"reason": "e2e resume"}); err != nil {
		return ProbeResult{}, err
	}
	if statusVal, _, err := r.getGoalState(ctx, operator, goalID); err != nil {
		return ProbeResult{}, err
	} else if strings.Contains(strings.ToLower(statusVal), "pause") {
		return ProbeResult{}, fmt.Errorf("expected non-paused goal status after resume, got %q", statusVal)
	}

	if err := r.runGoalMutation(ctx, operator, goalID, "reprioritize", []string{"goal", "reprioritize", goalID, "--priority", "15", "--reason", "e2e prio", "--url", r.cfg.ControlURL, "--json"},
		"/api/ao/goals/"+url.PathEscape(goalID)+"/reprioritize", map[string]any{"priority": 15, "reason": "e2e prio"}); err != nil {
		return ProbeResult{}, err
	}
	if _, prio, err := r.getGoalState(ctx, operator, goalID); err != nil {
		return ProbeResult{}, err
	} else if prio != 15 {
		return ProbeResult{}, fmt.Errorf("expected reprioritized priority 15, got %v", prio)
	}

	// 3. Story reject RBAC + lifecycle: operator gets 403 (when distinct from approver), approver succeeds.
	distinctActors := HasDistinctActors(operator, approver)
	rejectStoryID, err := r.createSyntheticStory(ctx, planner, goalID, fmt.Sprintf("[%s] reject-story", r.runID))
	if err != nil {
		return ProbeResult{}, fmt.Errorf("create reject story: %w", err)
	}
	if distinctActors {
		opRejSt, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(rejectStoryID)+"/reject", operator, nil, map[string]any{
			"reason": "operator should be forbidden",
		})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("operator reject story: %w", err)
		}
		if opRejSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/stories/{id}/reject expected HTTP 403, got %d", opRejSt)
		}
	}
	appRejSt, _, rawRej, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(rejectStoryID)+"/reject", approver, nil, map[string]any{
		"reason": "e2e rejection",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver reject story: %w", err)
	}
	if appRejSt < 200 || appRejSt >= 300 {
		return ProbeResult{}, fmt.Errorf("approver reject story returned HTTP %d: %s", appRejSt, truncateStr(string(rawRej), 200))
	}

	// 4. Story cancel lifecycle.
	cancelStoryID, err := r.createSyntheticStory(ctx, planner, goalID, fmt.Sprintf("[%s] cancel-story", r.runID))
	if err != nil {
		return ProbeResult{}, fmt.Errorf("create cancel story: %w", err)
	}
	canSt, _, rawCan, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(cancelStoryID)+"/cancel", approver, nil, map[string]any{
		"reason": "e2e cancellation",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver cancel story: %w", err)
	}
	if canSt < 200 || canSt >= 300 {
		return ProbeResult{}, fmt.Errorf("approver cancel story returned HTTP %d: %s", canSt, truncateStr(string(rawCan), 200))
	}

	// 5. Workstream listing & fail-closed command validation.
	wsSt, _, rawWS, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/workstreams", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/workstreams: %w", err)
	}
	if wsSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/workstreams returned HTTP %d: %s", wsSt, truncateStr(string(rawWS), 200))
	}
	unauthCmdSt, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/workstreams/missing-ws/commands", nil, nil, map[string]any{"op": "steer"})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated workstream command: %w", err)
	}
	if unauthCmdSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated workstream command expected HTTP 401, got %d", unauthCmdSt)
	}

	rejectNote := "403/200"
	if !distinctActors {
		rejectNote = "200; distinct-actor 403 skipped"
	}
	return ProbeResult{
		Detail: fmt.Sprintf("goal=%s pause/resume/reprioritize(15); story reject(%s)=%s cancel=%s; workstreams ok", goalID, rejectNote, rejectStoryID, cancelStoryID),
		Artifacts: map[string]any{
			"goal_id":         goalID,
			"reject_story_id": rejectStoryID,
			"cancel_story_id": cancelStoryID,
		},
	}, nil
}

func (r *Runner) createGoalForLifecycle(ctx context.Context, actor *ActorAuth, title string) (string, error) {
	var outBuf, errBuf bytes.Buffer
	args := append([]string{
		"goal", "add",
		"--title", title,
		"--priority", "30",
		"--tag", "e2e",
		"--url", r.cfg.ControlURL,
		"--json",
	}, actor.aoAuthArgs()...)
	if code := r.runAO(ctx, args, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var doc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &doc) == nil {
			if id := asString(doc["id"]); id != "" {
				return id, nil
			}
			if inner, ok := doc["goal"].(map[string]any); ok {
				if id := asString(inner["id"]); id != "" {
					return id, nil
				}
			}
		}
	}
	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/goals", actor, nil, map[string]any{
		"title":    title,
		"priority": 30,
		"tags":     []string{"e2e"},
	})
	if err != nil {
		return "", err
	}
	if st < 200 || st >= 300 {
		return "", fmt.Errorf("POST /api/ao/goals returned HTTP %d: %s", st, truncateStr(string(raw), 200))
	}
	if id := asString(doc["id"]); id != "" {
		return id, nil
	}
	if inner, ok := doc["goal"].(map[string]any); ok {
		if id := asString(inner["id"]); id != "" {
			return id, nil
		}
	}
	return "", errors.New("POST /api/ao/goals did not return goal id")
}

func (r *Runner) runGoalMutation(ctx context.Context, actor *ActorAuth, goalID, action string, cliBaseArgs []string, httpPath string, payload map[string]any) error {
	var outBuf, errBuf bytes.Buffer
	args := append(append([]string(nil), cliBaseArgs...), actor.aoAuthArgs()...)
	if code := r.runAO(ctx, args, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		return nil
	}
	st, _, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+httpPath, actor, nil, payload)
	if err != nil {
		return fmt.Errorf("goal %s %s: %w", action, goalID, err)
	}
	if st < 200 || st >= 300 {
		return fmt.Errorf("goal %s %s returned HTTP %d: %s", action, goalID, st, truncateStr(string(raw), 200))
	}
	return nil
}

func (r *Runner) getGoalState(ctx context.Context, actor *ActorAuth, goalID string) (string, int, error) {
	st, doc, raw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/ao/goals/"+url.PathEscape(goalID), actor, nil, nil)
	if err != nil {
		return "", 0, err
	}
	if st != http.StatusOK {
		return "", 0, fmt.Errorf("GET /api/ao/goals/%s returned HTTP %d: %s", goalID, st, truncateStr(string(raw), 200))
	}
	goal, _ := doc["goal"].(map[string]any)
	if goal == nil {
		goal = doc
	}
	prio := 0
	if v, ok := goal["priority"].(float64); ok {
		prio = int(v)
	}
	return asString(goal["status"]), prio, nil
}

func (r *Runner) createSyntheticStory(ctx context.Context, planner *ActorAuth, goalID, title string) (string, error) {
	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", planner, nil, map[string]any{
		"goal_id":   goalID,
		"title":     title,
		"workclass": "research-spike",
		"repo":      r.cfg.TargetRepo,
		"prompt":    "Synthetic E2E story lifecycle test",
	})
	if err != nil {
		return "", err
	}
	if st < 200 || st >= 300 {
		return "", fmt.Errorf("POST /api/v1/stories returned HTTP %d: %s", st, truncateStr(string(raw), 200))
	}
	if id := asString(doc["id"]); id != "" {
		return id, nil
	}
	if inner, ok := doc["story"].(map[string]any); ok {
		if id := asString(inner["id"]); id != "" {
			return id, nil
		}
	}
	return "", errors.New("POST /api/v1/stories did not return story id")
}
