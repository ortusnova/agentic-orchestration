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
	"time"
)

func probeWorkstreamGoalApproveEngineeringPR(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}
	controlActor, _ := r.ResolveActor(ctx, "control")

	var beforeLLMCount int
	if r.HasCapability("fake-fixtures") {
		reqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		beforeLLMCount = len(reqs)
	}

	// 1. Create a run-scoped goal via `ao goal add`.
	goalTitle := fmt.Sprintf("[%s] autonomous engineering PR e2e", r.runID)
	var outBuf, errBuf bytes.Buffer
	goalArgs := append([]string{
		"goal", "add", goalTitle,
		"--url", r.cfg.ControlURL,
		"--description", "Synthetic E2E goal verifying approve -> dispatch -> engineering -> PR -> forge_sync",
		"--priority", "40",
		"--tag", "e2e",
		"--json",
	}, approver.aoAuthArgs()...)
	var goalID string
	if code := r.runAO(ctx, goalArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var gdoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &gdoc) == nil {
			goalID = asString(gdoc["id"])
		}
	}
	if goalID == "" {
		st, gdoc, raw, gerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/goals", approver, nil, map[string]any{
			"title":       goalTitle,
			"description": "Synthetic E2E goal",
			"priority":    40,
			"tags":        []string{"e2e"},
		})
		if gerr != nil {
			return ProbeResult{}, fmt.Errorf("create goal: %w", gerr)
		}
		if st != http.StatusOK && st != http.StatusCreated {
			return ProbeResult{}, fmt.Errorf("create goal HTTP %d: %s", st, truncateStr(string(raw), 200))
		}
		if inner, ok := gdoc["goal"].(map[string]any); ok {
			goalID = asString(inner["id"])
		} else {
			goalID = asString(gdoc["id"])
		}
	}
	if goalID != "" {
		defer func() {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/ao/goals/"+url.PathEscape(goalID)+"/pause", approver, nil, map[string]any{
				"reason": "e2e cleanup " + r.runID,
			})
		}()
	}

	// 2. Create a run-scoped engineering story targeting demo/sample-app.
	storyTitle := fmt.Sprintf("[%s] add e2e marker file and pass tests", r.runID)
	stStatus, stDoc, rawSt, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", approver, nil, map[string]any{
		"change_name":      r.runID,
		"story_key":        "engineering-pr",
		"title":            storyTitle,
		"body":             fmt.Sprintf("Run ID %s: add a harmless E2E note in README.md and verify tests pass.", r.runID),
		"deliverable_kind": "story",
		"repository":       r.cfg.TargetRepo,
		"review_mode":      "criteria",
		"metadata": map[string]any{
			"e2e_run_id": r.runID,
			"goal_id":    goalID,
		},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/stories: %w", err)
	}
	if stStatus != http.StatusCreated && stStatus != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/stories HTTP %d: %s", stStatus, truncateStr(string(rawSt), 200))
	}
	storyObj, _ := stDoc["story"].(map[string]any)
	storyID := asString(storyObj["id"])
	if storyID == "" {
		return ProbeResult{}, errors.New("story creation response missing story.id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/cancel", approver, nil, map[string]any{
			"reason": "e2e cleanup " + r.runID,
		})
	}()

	// 3. Approve the story via `ao approve --story`.
	outBuf.Reset()
	errBuf.Reset()
	appArgs := append([]string{
		"approve", "--story", storyID,
		"--reason", "e2e engineering dispatch",
		"--url", r.cfg.ControlURL,
		"--json",
	}, approver.aoAuthArgs()...)
	if code := r.runAO(ctx, appArgs, strings.NewReader(""), &outBuf, &errBuf); code != 0 {
		// Fallback to direct HTTP if CLI runner returned non-zero in custom test harness.
		ast, _, araw, aerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", approver, nil, map[string]any{
			"reason": "e2e engineering dispatch",
		})
		if aerr != nil || ast != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("approve story %s failed (cli exit=%d stderr=%s http=%d body=%s)",
				storyID, code, truncateStr(errBuf.String(), 200), ast, truncateStr(string(araw), 200))
		}
	}

	// 4. Nudge the story dispatcher (best-effort) so dispatch happens promptly.
	if controlActor != nil {
		_, _, _, _ = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/dispatcher/tick", controlActor, nil, map[string]any{})
	}

	// 5. Wait for a spawned workstream for this story/runID to reach completed and open a PR.
	var (
		taskID string
		prRef  string
	)
	defer func() {
		if taskID != "" {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID)+"/cancel", approver, nil, map[string]any{
				"reason": "e2e cleanup " + r.runID,
			})
		}
	}()

	err = pollUntil(ctx, 2*time.Second, func(pctx context.Context) (bool, error) {
		// Check remote-tasks list first (covers synthetic/mocked remote-task backends).
		st, doc, _, lerr := r.doJSON(pctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/remote-tasks?limit=50", approver, nil, nil)
		if lerr == nil && st == http.StatusOK {
			tasks := toMapList(doc["tasks"])
			if tasks == nil {
				tasks = toMapList(doc["workstreams"])
			}
			for _, task := range tasks {
				title := asString(task["title"])
				planKey := asString(task["plan_key"])
				if !strings.Contains(title, r.runID) && !strings.Contains(planKey, r.runID) && asString(task["story_id"]) != storyID {
					continue
				}
				taskID = firstNonEmptyStr(asString(task["task_id"]), asString(task["id"]), asString(task["workstream_id"]))
				tStatus := strings.ToLower(asString(task["status"]))
				if ref := firstNonEmptyStr(asString(task["pr_ref"]), asString(task["pr_url"])); ref != "" {
					prRef = ref
				}
				switch tStatus {
				case "completed", "succeeded":
					return true, nil
				case "failed", "cancelled":
					return false, fmt.Errorf("engineering workstream %s ended with status %q (error=%s)", taskID, tStatus, asString(task["error"]))
				}
			}
		}

		// Story dispatcher dispatches directly to Hatchet engineering workflow;
		// inspect Hatchet workflow runs matching story_id so we complete or fail fast.
		if r.cfg.HatchetURL != "" && r.cfg.HatchetTenant != "" && r.hatchetToken != "" {
			since := time.Now().UTC().Add(-15 * time.Minute).Format(time.RFC3339)
			hURL := fmt.Sprintf("%s/api/v1/stable/tenants/%s/workflow-runs?only_tasks=false&limit=25&since=%s",
				r.cfg.HatchetURL, url.PathEscape(r.cfg.HatchetTenant), url.QueryEscape(since))
			hActor := &ActorAuth{BearerToken: r.hatchetToken}
			hst, hdoc, _, herr := r.doJSON(pctx, http.MethodGet, hURL, hActor, nil, nil)
			if herr == nil && hst == http.StatusOK {
				for _, row := range toMapList(hdoc["rows"]) {
					meta, _ := row["additionalMetadata"].(map[string]any)
					if asString(meta["story_id"]) != storyID {
						continue
					}
					if rmeta, ok := row["metadata"].(map[string]any); ok {
						if id := asString(rmeta["id"]); id != "" {
							taskID = id
						}
					}
					hStatus := strings.ToUpper(asString(row["status"]))
					switch hStatus {
					case "COMPLETED", "SUCCEEDED":
						return true, nil
					case "FAILED", "CANCELLED":
						return false, fmt.Errorf("hatchet engineering run %s for story %s ended with status %s (%s)",
							taskID, storyID, hStatus, asString(row["errorMessage"]))
					}
				}
			}
		}

		// Also check story status in control-plane ledger.
		sst, sdoc, _, serr := r.doJSON(pctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID), approver, nil, nil)
		if serr == nil && sst == http.StatusOK {
			if sObj, ok := sdoc["story"].(map[string]any); ok {
				switch strings.ToLower(asString(sObj["status"])) {
				case "done", "completed", "merged":
					if taskID == "" {
						taskID = storyID
					}
					return true, nil
				case "failed", "canceled", "cancelled":
					return false, fmt.Errorf("story %s ended with status %q", storyID, asString(sObj["status"]))
				}
			}
		}
		return false, nil
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("wait for engineering workstream completion (story=%s task=%s): %w", storyID, taskID, err)
	}

	// 6. Verify PR exists in fake-git when fake-fixtures is active.
	var prNumber int64
	if r.HasCapability("fake-fixtures") {
		pullsURL := fmt.Sprintf("%s/repos/%s/pulls?state=all", r.cfg.FakeGitURL, r.cfg.TargetRepo)
		pst, pdoc, praw, perr := r.doJSON(ctx, http.MethodGet, pullsURL, nil, nil, nil)
		if perr != nil {
			return ProbeResult{}, fmt.Errorf("list fake-git PRs: %w", perr)
		}
		if pst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("fake-git pulls returned HTTP %d: %s", pst, truncateStr(string(praw), 200))
		}
		pulls := toMapList(pdoc["data"])
		if pulls == nil {
			pulls = toMapList(pdoc["pulls"])
		}
		for _, pr := range pulls {
			title := asString(pr["title"])
			body := asString(pr["body"])
			head, _ := pr["head"].(map[string]any)
			headRef := asString(head["ref"])
			if strings.Contains(title, r.runID) || strings.Contains(body, r.runID) ||
				(taskID != "" && (strings.Contains(headRef, taskID) || strings.Contains(body, taskID))) {
				prNumber = asInt64(pr["number"])
				if prRef == "" {
					prRef = firstNonEmptyStr(asString(pr["html_url"]), fmt.Sprintf("#%d", prNumber))
				}
				break
			}
		}
		if prNumber == 0 && prRef == "" {
			return ProbeResult{}, fmt.Errorf("no PR opened in fake-git %s matching run %s (total pulls=%d)", r.cfg.TargetRepo, r.runID, len(pulls))
		}

		// Verify fake-llm actually handled requests through ao-egress -> nono.
		afterReqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		if len(afterReqs) <= beforeLLMCount {
			return ProbeResult{}, fmt.Errorf("fake-llm request count did not increase during engineering flow (before=%d after=%d)", beforeLLMCount, len(afterReqs))
		}
	}

	// 7. Trigger forge_sync reconciliation and verify story view succeeds.
	_, _, _, _ = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/forge/sync", approver, nil, map[string]any{})
	gs, _, rawG, gerr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID), approver, nil, nil)
	if gerr != nil || gs != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("verify story after forge_sync (HTTP %d): %v %s", gs, gerr, truncateStr(string(rawG), 200))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("goal=%s story=%s workstream=%s pr=%s", goalID, storyID, taskID, firstNonEmptyStr(prRef, fmt.Sprintf("#%d", prNumber))),
		Artifacts: map[string]any{
			"goal_id":       goalID,
			"story_id":      storyID,
			"workstream_id": taskID,
			"pr_ref":        prRef,
			"pr_number":     prNumber,
		},
	}, nil
}

func probeWorkstreamResearchSpikeHydration(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	actor, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks", actor, nil, map[string]any{
		"workclass": "research-spike",
		"title":     fmt.Sprintf("[%s] research-spike workspace hydration check", r.runID),
		"repo":      r.cfg.TargetRepo,
		"prompt":    fmt.Sprintf("Run ID %s: inspect /workspace files and summarize README.md without modifying the repository.", r.runID),
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks (research-spike): %w", err)
	}
	if st != http.StatusOK && st != http.StatusCreated && st != http.StatusAccepted {
		return ProbeResult{}, fmt.Errorf("dispatch research-spike returned HTTP %d: %s", st, truncateStr(string(raw), 200))
	}
	taskID := firstNonEmptyStr(asString(doc["task_id"]), asString(doc["workstream_id"]), asString(doc["id"]))
	if taskID == "" {
		if inner, ok := doc["task"].(map[string]any); ok {
			taskID = firstNonEmptyStr(asString(inner["task_id"]), asString(inner["id"]))
		}
	}
	if taskID == "" {
		return ProbeResult{}, errors.New("research-spike dispatch response missing task_id")
	}

	var terminalDoc map[string]any
	defer func() {
		if terminalDoc == nil {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID)+"/cancel", actor, nil, map[string]any{
				"reason": "e2e cleanup " + r.runID,
			})
		}
	}()

	err = pollUntil(ctx, 2*time.Second, func(pctx context.Context) (bool, error) {
		gst, gdoc, _, gerr := r.doJSON(pctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID), actor, nil, nil)
		if gerr != nil || gst != http.StatusOK {
			return false, nil
		}
		target := gdoc
		if inner, ok := gdoc["task"].(map[string]any); ok {
			target = inner
		}
		curStatus := strings.ToLower(asString(target["status"]))
		switch curStatus {
		case "completed", "succeeded":
			terminalDoc = target
			return true, nil
		case "failed", "cancelled":
			return false, fmt.Errorf("research-spike task %s ended with status %q (error=%s)", taskID, curStatus, asString(target["error"]))
		}
		return false, nil
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("wait for research-spike %s: %w", taskID, err)
	}

	// Verify non-empty hydrated workspace / transcript output from task status or events.
	hasEvidence := false
	for _, key := range []string{"output", "transcript", "summary", "report"} {
		if v, ok := terminalDoc[key]; ok && v != nil {
			encoded, _ := json.Marshal(v)
			s := strings.TrimSpace(string(encoded))
			if s != "" && s != "null" && s != `""` && s != "{}" && s != "[]" {
				hasEvidence = true
				break
			}
		}
	}
	if !hasEvidence {
		est, edoc, _, eerr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/remote-tasks/"+url.PathEscape(taskID)+"/events", actor, nil, nil)
		if eerr == nil && est == http.StatusOK {
			events := toMapList(edoc["events"])
			if len(events) > 0 {
				hasEvidence = true
			}
		}
	}
	if !hasEvidence {
		return ProbeResult{}, fmt.Errorf("research-spike task %s completed with empty output and zero events (possible unhydrated workspace)", taskID)
	}

	return ProbeResult{
		Detail: fmt.Sprintf("research-spike %s completed with hydrated workspace transcript", taskID),
		Artifacts: map[string]any{
			"task_id": taskID,
		},
	}, nil
}
