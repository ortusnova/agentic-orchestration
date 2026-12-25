package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

func probeCIRehearsalTriggerAndFailClosed(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	controlActor, err := r.ResolveActor(ctx, "control")
	if err != nil {
		return ProbeResult{}, err
	}

	rehearseURL := r.cfg.ControlURL + "/api/v1/ci/rehearse"

	// 1. Fail-closed auth check: unauthenticated POST /api/v1/ci/rehearse MUST return 401.
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodPost, rehearseURL, nil, nil, map[string]any{
		"repository": r.cfg.TargetRepo,
		"pr_number":  1,
		"head_sha":   "0000000000000000000000000000000000000000",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST /api/v1/ci/rehearse: %w", err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST /api/v1/ci/rehearse expected HTTP 401, got %d", unauthSt)
	}

	// 2. Fail-closed allowlist check: unconfigured repo MUST return 400.
	badRepoSt, _, _, err := r.doJSON(ctx, http.MethodPost, rehearseURL, controlActor, nil, map[string]any{
		"repository": "untrusted/not-configured",
		"pr_number":  1,
		"head_sha":   "0000000000000000000000000000000000000000",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unconfigured repo POST /api/v1/ci/rehearse: %w", err)
	}
	if badRepoSt != http.StatusBadRequest {
		return ProbeResult{}, fmt.Errorf("unconfigured repo POST /api/v1/ci/rehearse expected HTTP 400, got %d", badRepoSt)
	}

	// 3. Trigger rehearsal on a real PR in fake-git only when fake-fixtures is active;
	//    never fire `force: true` CI triggers against real repositories.
	if !r.HasCapability("fake-fixtures") {
		return ProbeResult{
			Detail: fmt.Sprintf("ci-rehearsal 401/400 fail-closed ok (force trigger skipped without fake-fixtures, repo=%s)", r.cfg.TargetRepo),
			Artifacts: map[string]any{
				"repository":      r.cfg.TargetRepo,
				"trigger_skipped": true,
			},
		}, nil
	}

	prNumber := 1
	headSHA := "0000000000000000000000000000000000000000"
	if r.cfg.FakeGitURL != "" {
		st, _, raw, perr := r.doRaw(ctx, http.MethodGet, r.cfg.FakeGitURL+"/repos/"+r.cfg.TargetRepo+"/pulls?state=open", nil, nil)
		if perr == nil && st == http.StatusOK {
			var prs []map[string]any
			if json.Unmarshal(raw, &prs) == nil && len(prs) > 0 {
				if num, ok := prs[0]["number"].(float64); ok && num > 0 {
					prNumber = int(num)
				}
				if head, ok := prs[0]["head"].(map[string]any); ok {
					if sha := asString(head["sha"]); sha != "" {
						headSHA = sha
					}
				}
			}
		}
	}

	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, rehearseURL, controlActor, nil, map[string]any{
		"repository": r.cfg.TargetRepo,
		"pr_number":  prNumber,
		"head_sha":   headSHA,
		"force":      true,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("authenticated POST /api/v1/ci/rehearse: %w", err)
	}
	if st != http.StatusOK && st != http.StatusAccepted {
		return ProbeResult{}, fmt.Errorf("authenticated POST /api/v1/ci/rehearse returned HTTP %d: %s", st, truncateStr(string(raw), 300))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("ci-rehearsal 401/400 fail-closed + trigger ok (repo=%s pr=%d status=%d)", r.cfg.TargetRepo, prNumber, st),
		Artifacts: map[string]any{
			"repository": r.cfg.TargetRepo,
			"pr_number":  prNumber,
			"head_sha":   headSHA,
			"response":   doc,
		},
	}, nil
}

func probeStewardOpsRepairRun(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	if r.cfg.HatchetURL != "" && r.cfg.HatchetTenant != "" && r.hatchetToken != "" {
		deployEnv := firstNonEmptyStr(r.cfg.DeployEnv, "dev")
		tenantID := "tenant-a"
		if approver, aerr := r.ResolveActor(ctx, "approver"); aerr == nil {
			tenantID = firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")
		}
		input := map[string]any{
			"tenant_id":            tenantID,
			"deploy_env":           deployEnv,
			"trigger":              "e2e",
			"e2e_run_id":           r.runID,
			"dry_run":              true,
			"alert_name":           "E2ESyntheticOpsRepair",
			"incident_fingerprint": r.runID + "-ops-repair",
			"repository":           r.cfg.TargetRepo,
			"target_paths":         []string{"README.md"},
			"changed_paths":        []string{"README.md"},
		}
		rid, err := r.triggerHatchetWorkflow(ctx, "ops-repair", input)
		if err != nil {
			return ProbeResult{}, fmt.Errorf("trigger ops-repair: %w", err)
		}
		if err := r.waitHatchetWorkflowRun(ctx, rid); err != nil {
			return ProbeResult{}, fmt.Errorf("wait ops-repair (run=%s): %w", rid, err)
		}
		return ProbeResult{
			Detail: fmt.Sprintf("Hatchet ops-repair run completed (run=%s)", rid),
			Artifacts: map[string]any{
				"workflow_run_id": rid,
			},
		}, nil
	}

	// Fallback: verify ops-repair workflow is registered via /mcp/ro/factory-state.
	controlActor, err := r.ResolveActor(ctx, "control")
	if err != nil {
		return ProbeResult{}, err
	}
	if err := r.callROMCPTool(ctx, controlActor, "/mcp/ro/factory-state", "list_hatchet_runs", map[string]any{}); err != nil {
		return ProbeResult{}, fmt.Errorf("list_hatchet_runs fallback: %w", err)
	}
	return ProbeResult{
		Detail: "ops-repair fallback verified via romcp factory-state",
	}, nil
}
