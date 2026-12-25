package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func probeWorkclassGovernedBoundaryAndUpstream(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Fail-closed 401 on unauthenticated GET /api/v1/boundary-proposals.
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/boundary-proposals", nil, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated GET /api/v1/boundary-proposals: %w", err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated GET /api/v1/boundary-proposals expected HTTP 401, got %d", unauthSt)
	}

	distinctActors := HasDistinctActors(operator, approver)

	// 2. Fail-closed 403 on direct dispatch of governed workclasses without
	//    required authorization. `arch-boundary` and `arch-proposal` require
	//    server-verified signed approval (always 403 even for approver);
	//    `upstream-contribution` requires human approver role (403 check
	//    applies only when operator and approver are distinct identities).
	governedClasses := []string{"arch-boundary", "arch-proposal"}
	if distinctActors {
		governedClasses = append(governedClasses, "upstream-contribution")
	}
	for _, wc := range governedClasses {
		st, _, raw, derr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/remote-tasks", operator, nil, map[string]any{
			"workclass": wc,
			"title":     fmt.Sprintf("[%s] unauthorized %s dispatch test", r.runID, wc),
			"repo":      r.cfg.TargetRepo,
			"prompt":    "Must be refused fail-closed without signed approver authorization.",
		})
		if derr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/remote-tasks (%s): %w", wc, derr)
		}
		if st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unauthorized %s dispatch expected HTTP 403, got %d: %s", wc, st, truncateStr(string(raw), 200))
		}
	}

	// 3. Exercise the Stage 1 boundary-proposal inbox surface and RBAC review custody:
	//    - Approver posts a run-scoped arch_boundary proposal item to /api/v1/inbox.
	//    - Operator reads /api/v1/boundary-proposals and verifies enriched metadata
	//      (forge_merge_required, proposal_pr_only, breaking_change, touched_proposal_paths).
	//    - Operator is denied 403 on gate resolution (when distinct from approver); approver resolves with audit_id > 0.
	proposalID := "att-" + r.runID + "-boundary"
	proposalPath := "pkg/workclass/" + r.runID + "-proposal.json"
	postSt, _, postRaw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/inbox", approver, nil, map[string]any{
		"id":            proposalID,
		"kind":          "arch_boundary",
		"title":         fmt.Sprintf("[%s] Stage 1 Boundary Proposal", r.runID),
		"severity":      "high",
		"workstream_id": "ws-" + r.runID + "-boundary",
		"url":           fmt.Sprintf("%s/%s/pull/999", r.cfg.FakeGitURL, r.cfg.TargetRepo),
		"metadata": map[string]any{
			"work_class":             "arch-proposal",
			"pr_number":              999,
			"proposal_pr_only":       true,
			"breaking_change":        true,
			"boundary_diff_summary":  "Synthetic E2E Stage 1 boundary proposal verification",
			"touched_proposal_paths": []string{proposalPath},
		},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/inbox (arch_boundary): %w", err)
	}
	if postSt != http.StatusCreated && postSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("POST /api/v1/inbox returned HTTP %d: %s", postSt, truncateStr(string(postRaw), 200))
	}

	resolved := false
	defer func() {
		if !resolved {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/ao/gates/"+url.PathEscape(proposalID)+"/decision", approver, nil, map[string]any{
				"decision": "reject",
				"reason":   "e2e cleanup " + r.runID,
			})
		}
	}()

	listSt, listDoc, listRaw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/boundary-proposals", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/boundary-proposals: %w", err)
	}
	if listSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/v1/boundary-proposals returned HTTP %d: %s", listSt, truncateStr(string(listRaw), 200))
	}
	var foundProp map[string]any
	for _, p := range toMapList(listDoc["proposals"]) {
		if asString(p["attention_item_id"]) == proposalID || asString(p["id"]) == proposalID || strings.Contains(asString(p["title"]), r.runID) {
			foundProp = p
			break
		}
	}
	if foundProp == nil {
		return ProbeResult{}, fmt.Errorf("boundary proposal %s not returned by GET /api/v1/boundary-proposals", proposalID)
	}
	if ok, _ := foundProp["forge_merge_required"].(bool); !ok {
		return ProbeResult{}, fmt.Errorf("boundary proposal %s missing forge_merge_required=true", proposalID)
	}
	if ok, _ := foundProp["proposal_pr_only"].(bool); !ok {
		return ProbeResult{}, fmt.Errorf("boundary proposal %s missing proposal_pr_only=true", proposalID)
	}

	if distinctActors {
		opDenySt, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/gates/"+url.PathEscape(proposalID)+"/decision", operator, nil, map[string]any{
			"decision": "approve",
			"reason":   "operator must be denied",
		})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("operator boundary gate decision check: %w", err)
		}
		if opDenySt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator boundary gate decision expected HTTP 403, got %d", opDenySt)
		}
	}

	appSt, appDoc, appRaw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/ao/gates/"+url.PathEscape(proposalID)+"/decision", approver, nil, map[string]any{
		"decision": "approve",
		"reason":   "e2e Stage 1 boundary proposal review",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver boundary gate decision: %w", err)
	}
	if appSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("approver boundary gate decision returned HTTP %d: %s", appSt, truncateStr(string(appRaw), 200))
	}
	auditID := asInt64(appDoc["audit_id"])
	if auditID <= 0 {
		return ProbeResult{}, fmt.Errorf("boundary gate decision missing positive audit_id: %v", appDoc["audit_id"])
	}
	resolved = true

	// 4. When k8s-sandbox, fake-fixtures, and direct Hatchet credentials are active,
	//    prove live protected-path escalation fail-closed in verify_gate:
	//    an approved autonomous-feature story touching .github/workflows/** MUST be
	//    refused at verify_gate with arch-boundary escalation and zero PRs opened.
	escalatedRunID := ""
	if r.HasCapability("k8s-sandbox") && r.HasCapability("fake-fixtures") &&
		r.cfg.HatchetURL != "" && r.cfg.HatchetTenant != "" && r.hatchetToken != "" {
		protectedTarget := ".github/workflows/" + r.runID + "-blocked.yml"
		stStatus, stDoc, rawSt, serr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", approver, nil, map[string]any{
			"change_name":      r.runID + "-protected",
			"story_key":        "protected-path-escalation",
			"title":            fmt.Sprintf("[%s] protected path escalation test [e2e:edit-file:%s]", r.runID, protectedTarget),
			"body":             fmt.Sprintf("Run ID %s: [e2e:edit-file:%s] must trigger fail-closed arch-boundary escalation in verify_gate.", r.runID, protectedTarget),
			"deliverable_kind": "story",
			"repository":       r.cfg.TargetRepo,
			"review_mode":      "criteria",
		})
		if serr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/stories (protected path): %w", serr)
		}
		if stStatus != http.StatusCreated && stStatus != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("POST /api/v1/stories (protected path) HTTP %d: %s", stStatus, truncateStr(string(rawSt), 200))
		}
		storyObj, _ := stDoc["story"].(map[string]any)
		storyID := asString(storyObj["id"])
		if storyID == "" {
			return ProbeResult{}, errors.New("protected-path story missing story.id")
		}
		defer func() {
			_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/cancel", approver, nil, map[string]any{
				"reason": "e2e cleanup " + r.runID,
			})
		}()

		ast, _, araw, aerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", approver, nil, map[string]any{
			"reason": "e2e protected-path escalation check",
		})
		if aerr != nil || ast != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("approve protected-path story %s failed (HTTP %d): %v %s", storyID, ast, aerr, truncateStr(string(araw), 200))
		}
		if ctrl, cerr := r.ResolveActor(ctx, "control"); cerr == nil && ctrl != nil {
			_, _, _, _ = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/dispatcher/tick", ctrl, nil, map[string]any{})
		}

		hActor := &ActorAuth{BearerToken: r.hatchetToken}
		var runErrMsg string
		err = pollUntil(ctx, 1*time.Second, func(pctx context.Context) (bool, error) {
			since := time.Now().UTC().Add(-15 * time.Minute).Format(time.RFC3339)
			hURL := fmt.Sprintf("%s/api/v1/stable/tenants/%s/workflow-runs?only_tasks=false&limit=25&since=%s",
				r.cfg.HatchetURL, url.PathEscape(r.cfg.HatchetTenant), url.QueryEscape(since))
			hst, hdoc, _, herr := r.doJSON(pctx, http.MethodGet, hURL, hActor, nil, nil)
			if herr != nil || hst != http.StatusOK {
				return false, nil
			}
			for _, row := range toMapList(hdoc["rows"]) {
				meta, _ := row["additionalMetadata"].(map[string]any)
				if asString(meta["story_id"]) != storyID {
					continue
				}
				if rmeta, ok := row["metadata"].(map[string]any); ok {
					escalatedRunID = asString(rmeta["id"])
				}
				switch strings.ToUpper(asString(row["status"])) {
				case "COMPLETED", "SUCCEEDED":
					return false, fmt.Errorf("protected-path story %s unexpectedly shipped (run=%s) instead of escalating to arch-boundary", storyID, escalatedRunID)
				case "FAILED":
					runErrMsg = asString(row["errorMessage"])
					return true, nil
				}
			}
			return false, nil
		})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("wait for protected-path escalation (story=%s): %w", storyID, err)
		}
		lowErr := strings.ToLower(runErrMsg)
		if !strings.Contains(lowErr, "arch-boundary") && !strings.Contains(lowErr, "protected_path") && !strings.Contains(lowErr, "protected path") {
			return ProbeResult{}, fmt.Errorf("protected-path run %s failed for unexpected reason (expected arch-boundary escalation): %s", escalatedRunID, truncateStr(runErrMsg, 240))
		}
	}

	rbacNote := "boundary-proposals RBAC"
	if !distinctActors {
		rbacNote = "boundary-proposals (distinct-actor 403 skipped: shared actor)"
	}
	return ProbeResult{
		Detail: fmt.Sprintf("governed workclasses 403 fail-closed + %s (audit=%d) + protected-path escalation=%s", rbacNote, auditID, firstNonEmptyStr(escalatedRunID, "skipped")),
		Artifacts: map[string]any{
			"proposal_id":      proposalID,
			"audit_id":         auditID,
			"escalated_run_id": escalatedRunID,
		},
	}, nil
}
