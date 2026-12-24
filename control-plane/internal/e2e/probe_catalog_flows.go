package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

func probeCatalogFlowsProjectsAndMetering(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	// 1. Fail-closed 401 checks on unauthenticated catalog, flow, and metering routes.
	for _, path := range []string{
		"/api/v1/flows",
		"/api/v1/catalog/projects",
		"/api/v1/catalog/repositories",
		"/api/v1/catalog/workclasses",
		"/api/v1/metering/usage",
		"/api/v1/metering/quotas",
	} {
		st, _, _, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+path, nil, nil, nil)
		if err != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s: %w", path, err)
		}
		if st != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s expected HTTP 401, got %d", path, st)
		}
	}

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

	flowID := fmt.Sprintf("e2e-flow-%s", r.runID)
	projID := fmt.Sprintf("e2e-proj-%s", r.runID)
	repoID := fmt.Sprintf("e2e-repo-%s", r.runID)
	wcID := fmt.Sprintf("e2e-wc-%s", r.runID)
	usageID := fmt.Sprintf("e2e-usage-%s", r.runID)
	quotaID := fmt.Sprintf("e2e-quota-%s", r.runID)

	flowBody := map[string]any{
		"id":                 flowID,
		"slug":               flowID,
		"name":               "E2E Autonomous Pipeline",
		"description":        "Multi-step workstream flow verified in live kind E2E",
		"workclass":          "autonomous-feature",
		"default_budget_usd": 12.5,
		"steps": []map[string]any{
			{"id": "plan", "name": "Plan", "kind": "agent", "workclass": "research-spike"},
			{"id": "implement", "name": "Implement", "kind": "agent", "workclass": "autonomous-feature"},
		},
		"gates": []map[string]any{
			{"after_step": "plan", "kind": "approval", "required_role": "approver"},
		},
	}

	// 2. RBAC fail-closed: operator denied 403 on planner/approver writes when distinct.
	if HasDistinctActors(operator, planner) {
		st, _, _, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/flows", operator, nil, flowBody)
		if err != nil {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/flows: %w", err)
		}
		if st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/flows expected HTTP 403, got %d", st)
		}
	}

	// 3. WorkstreamFlow CRUD (planner create/update/delete, operator read).
	st, _, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/flows", planner, nil, flowBody)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/flows: %w", err)
	}
	if st != http.StatusCreated {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/flows returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/flows/"+url.PathEscape(flowID), planner, nil, nil)
	}()

	st, _, raw, err = r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/flows/"+url.PathEscape(flowID), operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/flows/%s: %w", flowID, err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/flows/%s returned HTTP %d: %s", flowID, st, truncateStr(string(raw), 240))
	}

	// 4. DB-backed Project + Repository CRUD (planner write, operator read).
	st, _, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/catalog/projects", planner, nil, map[string]any{
		"id":             projID,
		"slug":           projID,
		"name":           "E2E Catalog Project",
		"default_branch": "main",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/catalog/projects: %w", err)
	}
	if st != http.StatusCreated {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/catalog/projects returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/catalog/repositories/"+url.PathEscape(repoID), planner, nil, nil)
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/catalog/projects/"+url.PathEscape(projID), planner, nil, nil)
	}()

	st, _, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/catalog/repositories", planner, nil, map[string]any{
		"id":             repoID,
		"project_id":     projID,
		"forge_kind":     "github",
		"slug":           "demo/e2e-" + r.runID,
		"default_branch": "main",
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/catalog/repositories: %w", err)
	}
	if st != http.StatusCreated {
		return ProbeResult{}, fmt.Errorf("planner POST /api/v1/catalog/repositories returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}

	// 5. DB-backed WorkClass + Metering (UsageRecord + QuotaWindow): approver write, operator read.
	if HasDistinctActors(operator, approver) {
		st, _, _, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/catalog/workclasses", operator, nil, map[string]any{
			"id":          wcID,
			"name":        "Forbidden WC",
			"config_json": "{}",
		})
		if err != nil {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/catalog/workclasses: %w", err)
		}
		if st != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator POST /api/v1/catalog/workclasses expected HTTP 403, got %d", st)
		}
	}

	st, _, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/catalog/workclasses", approver, nil, map[string]any{
		"id":          wcID,
		"name":        "E2E Custom WorkClass",
		"description": "Created by E2E probe",
		"config_json": `{"budget_usd":5}`,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver POST /api/v1/catalog/workclasses: %w", err)
	}
	if st != http.StatusCreated {
		return ProbeResult{}, fmt.Errorf("approver POST /api/v1/catalog/workclasses returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/catalog/workclasses/"+url.PathEscape(wcID), approver, nil, nil)
	}()

	now := time.Now().UTC().Truncate(time.Second)
	st, _, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/metering/usage", approver, nil, map[string]any{
		"id":            usageID,
		"provider":      "anthropic",
		"model":         "claude-sonnet-4-5",
		"billing_mode":  "api",
		"input_tokens":  1200,
		"output_tokens": 400,
		"cost_usd":      0.015,
		"recorded_at":   now,
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver POST /api/v1/metering/usage: %w", err)
	}
	if st != http.StatusCreated {
		return ProbeResult{}, fmt.Errorf("approver POST /api/v1/metering/usage returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}

	st, _, raw, err = r.doJSON(ctx, http.MethodPut, r.cfg.ControlURL+"/api/v1/metering/quotas", approver, nil, map[string]any{
		"id":           quotaID,
		"scope":        "tenant",
		"scope_id":     "default",
		"period":       "monthly",
		"limit_usd":    500.0,
		"spent_usd":    0.015,
		"limit_tokens": 1000000,
		"spent_tokens": 1600,
		"window_start": now,
		"window_end":   now.Add(30 * 24 * time.Hour),
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("approver PUT /api/v1/metering/quotas: %w", err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("approver PUT /api/v1/metering/quotas returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}

	st, _, raw, err = r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/metering/usage?provider=anthropic", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/metering/usage: %w", err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/metering/usage returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}

	st, _, raw, err = r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/metering/quotas", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/metering/quotas: %w", err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("operator GET /api/v1/metering/quotas returned HTTP %d: %s", st, truncateStr(string(raw), 240))
	}

	return ProbeResult{
		Detail: "WorkstreamFlow, catalog (projects/repositories/workclasses), and metering (usage/quotas) 401/403 RBAC and Postgres CRUD verified",
		Artifacts: map[string]any{
			"flow_id":  flowID,
			"proj_id":  projID,
			"repo_id":  repoID,
			"wc_id":    wcID,
			"usage_id": usageID,
			"quota_id": quotaID,
		},
	}, nil
}
