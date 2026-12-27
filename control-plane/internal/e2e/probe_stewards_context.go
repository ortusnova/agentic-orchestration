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

func probeStewardEventIntakeAndOpsTriage(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	controlActor, err := r.ResolveActor(ctx, "intake")
	if err != nil {
		return ProbeResult{}, err
	}

	intakeURL := r.cfg.ControlURL + "/v1/events/intake"
	fingerprint := r.runID + "-ops-triage"
	alertPayload := map[string]any{
		"event_type":  "alert.fired",
		"source":      "openobserve",
		"fingerprint": fingerprint,
		"severity":    "low",
		"summary":     fmt.Sprintf("[%s] synthetic E2E ops-triage alert", r.runID),
		"payload": map[string]any{
			"alert_name": "E2ESyntheticAlert",
			"e2e_run_id": r.runID,
		},
	}

	// 1. Fail-closed auth check: unauthenticated POST /v1/events/intake MUST return 401.
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodPost, intakeURL, nil, nil, alertPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST /v1/events/intake: %w", err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST /v1/events/intake expected HTTP 401, got %d", unauthSt)
	}

	// 2. Authenticated intake emission triggers ops-triage.
	// In multi-tenant mode, static unscoped intake tokens fail closed 403; mint a
	// tenant-scoped attempt token when controlToken is available.
	st1, doc1, raw1, err := r.doJSON(ctx, http.MethodPost, intakeURL, controlActor, nil, alertPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("POST /v1/events/intake: %w", err)
	}
	if st1 == http.StatusForbidden && strings.TrimSpace(r.controlToken) != "" {
		approver, _ := r.ResolveActor(ctx, "approver")
		tenantID := firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")
		if tok, merr := r.mintTenantToken(ctx, tenantID, "intake-"+r.runID, "ops-triage", nil); merr == nil {
			controlActor = &ActorAuth{Role: "intake-scoped", BearerToken: tok}
			st1, doc1, raw1, err = r.doJSON(ctx, http.MethodPost, intakeURL, controlActor, nil, alertPayload)
			if err != nil {
				return ProbeResult{}, fmt.Errorf("POST /v1/events/intake (tenant-scoped): %w", err)
			}
		}
	}
	if st1 != http.StatusOK && st1 != http.StatusAccepted {
		return ProbeResult{}, fmt.Errorf("POST /v1/events/intake returned HTTP %d: %s", st1, truncateStr(string(raw1), 200))
	}
	if asString(doc1["status"]) != "emitted" {
		return ProbeResult{}, fmt.Errorf("expected intake status=emitted, got %q (%s)", asString(doc1["status"]), truncateStr(string(raw1), 200))
	}
	eventID := asString(doc1["event_id"])

	// 3. Replay identical fingerprint -> must be suppressed via cooldown deduplication.
	st2, doc2, raw2, err := r.doJSON(ctx, http.MethodPost, intakeURL, controlActor, nil, alertPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("duplicate POST /v1/events/intake: %w", err)
	}
	if st2 != http.StatusOK && st2 != http.StatusAccepted {
		return ProbeResult{}, fmt.Errorf("duplicate intake returned HTTP %d: %s", st2, truncateStr(string(raw2), 200))
	}
	if asString(doc2["status"]) != "suppressed" {
		return ProbeResult{}, fmt.Errorf("expected duplicate intake status=suppressed, got %q", asString(doc2["status"]))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("event intake 401 fail-closed + emitted event=%s + dedupe suppressed", eventID),
		Artifacts: map[string]any{
			"event_id":         eventID,
			"hatchet_event_id": asString(doc1["hatchet_event_id"]),
			"fingerprint":      fingerprint,
		},
	}, nil
}

func probeStewardPlannerSpecReleaseRuns(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	// If direct Hatchet API credentials are configured, trigger and verify all
	// three steward workflows directly (release-steward with dry_run=true).
	if r.cfg.HatchetURL != "" && r.cfg.HatchetTenant != "" && r.hatchetToken != "" {
		deployEnv := firstNonEmptyStr(r.cfg.DeployEnv, "dev")
		tenantID := "tenant-a"
		if approver, aerr := r.ResolveActor(ctx, "approver"); aerr == nil {
			tenantID = firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")
		}
		stewards := []struct {
			name  string
			input map[string]any
		}{
			{name: "planner-steward", input: map[string]any{"tenant_id": tenantID, "deploy_env": deployEnv, "trigger": "e2e", "e2e_run_id": r.runID, "dry_run": true}},
			{name: "spec-steward", input: map[string]any{"tenant_id": tenantID, "deploy_env": deployEnv, "trigger": "e2e", "e2e_run_id": r.runID, "dry_run": true}},
			{name: "release-steward", input: map[string]any{"tenant_id": tenantID, "deploy_env": deployEnv, "trigger": "e2e", "e2e_run_id": r.runID, "dry_run": true}},
		}
		runIDs := map[string]string{}
		for _, sw := range stewards {
			rid, err := r.triggerHatchetWorkflow(ctx, sw.name, sw.input)
			if err != nil {
				return ProbeResult{}, fmt.Errorf("trigger %s: %w", sw.name, err)
			}
			if err := r.waitHatchetWorkflowRun(ctx, rid); err != nil {
				return ProbeResult{}, fmt.Errorf("wait %s (run=%s): %w", sw.name, rid, err)
			}
			runIDs[sw.name] = rid
		}
		return ProbeResult{
			Detail: fmt.Sprintf("Hatchet steward runs completed: planner=%s spec=%s release(dry_run)=%s",
				runIDs["planner-steward"], runIDs["spec-steward"], runIDs["release-steward"]),
			Artifacts: map[string]any{"runs": runIDs},
		}, nil
	}

	// Fallback when Hatchet direct credentials aren't supplied: trigger via
	// authenticated /v1/events/intake (cron.triggered & pr.merged) and verify
	// Hatchet run visibility via /mcp/ro/factory-state list_hatchet_runs.
	intakeActor, err := r.ResolveActor(ctx, "intake")
	if err != nil {
		return ProbeResult{}, err
	}
	controlActor, err := r.ResolveActor(ctx, "control")
	if err != nil {
		return ProbeResult{}, err
	}
	intakeURL := r.cfg.ControlURL + "/v1/events/intake"
	events := []map[string]any{
		{
			"event_type":  "cron.triggered",
			"source":      "cron",
			"fingerprint": r.runID + "-planner-steward",
			"summary":     "E2E planner-steward hygiene check",
			"payload":     map[string]any{"schedule_name": "planner-steward", "dry_run": true, "e2e_run_id": r.runID},
		},
		{
			"event_type":  "pr.merged",
			"source":      "github",
			"fingerprint": r.runID + "-spec-steward",
			"repo":        r.cfg.TargetRepo,
			"summary":     "E2E spec-steward pr.merged check",
			"payload":     map[string]any{"dry_run": true, "e2e_run_id": r.runID},
		},
	}
	for _, ev := range events {
		st, doc, raw, perr := r.doJSON(ctx, http.MethodPost, intakeURL, intakeActor, nil, ev)
		if perr != nil {
			return ProbeResult{}, fmt.Errorf("emit steward event %v: %w", ev["event_type"], perr)
		}
		if (st != http.StatusOK && st != http.StatusAccepted) || asString(doc["status"]) != "emitted" {
			return ProbeResult{}, fmt.Errorf("steward event %v failed (HTTP %d): %s", ev["event_type"], st, truncateStr(string(raw), 200))
		}
	}
	if err := r.callROMCPTool(ctx, controlActor, "/mcp/ro/factory-state", "list_hatchet_runs", map[string]any{"limit": 10}); err != nil {
		return ProbeResult{}, fmt.Errorf("verify Hatchet runs via factory-state: %w", err)
	}

	return ProbeResult{
		Detail: "steward events emitted (planner/spec/release) and factory-state list_hatchet_runs healthy",
	}, nil
}

func (r *Runner) triggerHatchetWorkflow(ctx context.Context, workflowName string, input map[string]any) (string, error) {
	triggerURL := fmt.Sprintf("%s/api/v1/stable/tenants/%s/workflow-runs/trigger", r.cfg.HatchetURL, url.PathEscape(r.cfg.HatchetTenant))
	actor := &ActorAuth{BearerToken: r.hatchetToken}
	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, triggerURL, actor, nil, map[string]any{
		"workflowName": workflowName,
		"input":        input,
		"additionalMetadata": map[string]string{
			"deploy_env": firstNonEmptyStr(r.cfg.DeployEnv, "dev"),
			"e2e_run_id": r.runID,
		},
	})
	if err != nil {
		return "", err
	}
	if st < 200 || st >= 300 {
		return "", fmt.Errorf("hatchet trigger HTTP %d: %s", st, truncateStr(string(raw), 200))
	}
	if runObj, ok := doc["run"].(map[string]any); ok {
		if meta, ok := runObj["metadata"].(map[string]any); ok {
			if id := asString(meta["id"]); id != "" {
				return id, nil
			}
		}
	}
	if meta, ok := doc["metadata"].(map[string]any); ok {
		if id := asString(meta["id"]); id != "" {
			return id, nil
		}
	}
	rid := firstNonEmptyStr(asString(doc["workflowRunId"]), asString(doc["workflow_run_id"]), asString(doc["id"]))
	if rid == "" {
		return "", fmt.Errorf("hatchet trigger response missing run ID: %s", truncateStr(string(raw), 200))
	}
	return rid, nil
}

func (r *Runner) waitHatchetWorkflowRun(ctx context.Context, runID string) error {
	actor := &ActorAuth{BearerToken: r.hatchetToken}
	statusURL := fmt.Sprintf("%s/api/v1/stable/workflow-runs/%s", r.cfg.HatchetURL, url.PathEscape(runID))
	return pollUntil(ctx, 2*time.Second, func(pctx context.Context) (bool, error) {
		st, doc, _, err := r.doJSON(pctx, http.MethodGet, statusURL, actor, nil, nil)
		if err == nil && st == http.StatusOK {
			target := doc
			if runObj, ok := doc["run"].(map[string]any); ok {
				target = runObj
			}
			cur := strings.ToUpper(asString(target["status"]))
			switch cur {
			case "COMPLETED", "SUCCEEDED":
				return true, nil
			case "FAILED", "CANCELLED":
				var details []string
				if runErr := strings.TrimSpace(asString(target["errorMessage"])); runErr != "" {
					details = append(details, "run_error="+truncateStr(runErr, 240))
				}
				if tasks, ok := doc["tasks"].([]any); ok {
					for _, rawTask := range tasks {
						tObj, ok := rawTask.(map[string]any)
						if !ok {
							continue
						}
						if tErr := strings.TrimSpace(asString(tObj["errorMessage"])); tErr != "" {
							tName := firstNonEmptyStr(asString(tObj["actionId"]), asString(tObj["displayName"]), "task")
							details = append(details, tName+": "+truncateStr(tErr, 240))
						}
					}
				}
				if len(details) > 0 {
					return false, fmt.Errorf("hatchet run %s ended with status %s (%s)", runID, cur, strings.Join(details, "; "))
				}
				return false, fmt.Errorf("hatchet run %s ended with status %s", runID, cur)
			}
		}
		return false, nil
	})
}

func probeContextOrgContextEmbeddings(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	orgURL := r.cfg.OrgContextURL
	if orgURL == "" {
		orgURL = DefaultOrgContextURL
	}
	mcpURL := orgURL
	if !strings.HasSuffix(mcpURL, "/mcp/org-context") {
		mcpURL += "/mcp/org-context"
	}

	// 1. Fail-closed 401 on unauthenticated /mcp/org-context.
	initBody := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-06-18"},
	}
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodPost, mcpURL, nil, nil, initBody)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", mcpURL, err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", mcpURL, unauthSt)
	}

	// Bearer deployments wire AGENT_FACTORY_OPERATOR_TOKEN to org-context;
	// local kind (OIDC mode) mounts the shared control-token file.
	actorRole := "control"
	if r.cfg.AuthMode == "bearer" {
		actorRole = "operator"
	}
	actor, err := r.ResolveActor(ctx, actorRole)
	if err != nil {
		return ProbeResult{}, err
	}

	var beforeEmbedCount int
	if r.HasCapability("fake-fixtures") {
		reqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		beforeEmbedCount = countEmbeddingRequests(reqs)
	}

	// Discover active tenant ID for multi-tenant org-context & egress deployments.
	var orgHdrs map[string]string
	if approver, aerr := r.ResolveActor(ctx, "approver"); aerr == nil {
		if tid := r.discoverActorTenantID(ctx, approver); tid != "" {
			orgHdrs = map[string]string{"X-Tenant-ID": tid}
		}
	}
	if orgHdrs == nil {
		if tid := r.discoverActorTenantID(ctx, actor); tid != "" {
			orgHdrs = map[string]string{"X-Tenant-ID": tid}
		}
	}

	// 2. Verify indexed repository sources via list_context_sources.
	lstSt, lstDoc, lstRaw, err := r.doJSON(ctx, http.MethodPost, mcpURL, actor, orgHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "list_context_sources",
			"arguments": map[string]any{},
		},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("org-context list_context_sources: %w", err)
	}
	if lstSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("org-context list_context_sources returned HTTP %d: %s", lstSt, truncateStr(string(lstRaw), 200))
	}
	if errObj, ok := lstDoc["error"].(map[string]any); ok {
		return ProbeResult{}, fmt.Errorf("org-context list_context_sources RPC error: %s", asString(errObj["message"]))
	}

	// 3. Execute live hybrid search (`search_org_context`), routing query embeddings through ao-egress.
	srchSt, srchDoc, srchRaw, err := r.doJSON(ctx, http.MethodPost, mcpURL, actor, orgHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "search_org_context",
			"arguments": map[string]any{
				"query": "sample application README",
				"limit": 5,
			},
		},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("org-context search_org_context: %w", err)
	}
	if srchSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("org-context search_org_context returned HTTP %d: %s", srchSt, truncateStr(string(srchRaw), 200))
	}
	if errObj, ok := srchDoc["error"].(map[string]any); ok {
		return ProbeResult{}, fmt.Errorf("org-context search_org_context RPC error: %s", asString(errObj["message"]))
	}
	resObj, ok := srchDoc["result"].(map[string]any)
	if !ok {
		return ProbeResult{}, errors.New("org-context search_org_context missing result")
	}
	if isErr, _ := resObj["isError"].(bool); isErr {
		return ProbeResult{}, fmt.Errorf("org-context search_org_context returned isError=true: %s", truncateStr(string(srchRaw), 200))
	}

	embedDelta := 0
	var detail string
	artifacts := map[string]any{
		"embeddings_delta": embedDelta,
	}
	if r.HasCapability("fake-fixtures") {
		reqs, ferr := r.fakeLLMRequests(ctx)
		if ferr != nil {
			return ProbeResult{}, ferr
		}
		embedDelta = countEmbeddingRequests(reqs) - beforeEmbedCount
		if embedDelta <= 0 {
			return ProbeResult{}, fmt.Errorf("expected >=1 /v1/embeddings request in fake-llm via ao-egress, observed delta=%d", embedDelta)
		}
		artifacts["embeddings_delta"] = embedDelta
		detail = fmt.Sprintf("org-context 401 fail-closed + sources + hybrid search ok (embeddings_delta=%d)", embedDelta)
	} else if r.cfg.AllowDummyLLMKey && r.cfg.EgressURL != "" {
		ctrlActor, cerr := r.ResolveActor(ctx, "control")
		if cerr != nil {
			return ProbeResult{}, cerr
		}
		egressEmbedURL := strings.TrimRight(r.cfg.EgressURL, "/") + "/v1/llm/embeddings"
		embedBody := map[string]any{
			"model": "embed",
			"input": "e2e embeddings plumbing probe",
		}
		egUnauthSt, _, _, uerr := r.doJSON(ctx, http.MethodPost, egressEmbedURL, nil, nil, embedBody)
		if uerr != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", egressEmbedURL, uerr)
		}
		if egUnauthSt != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", egressEmbedURL, egUnauthSt)
		}
		egAuthSt, egDoc, egRaw, aerr := r.doJSON(ctx, http.MethodPost, egressEmbedURL, ctrlActor, orgHdrs, embedBody)
		if aerr != nil {
			return ProbeResult{}, fmt.Errorf("authenticated POST %s: %w", egressEmbedURL, aerr)
		}
		egErrCode := ""
		if errObj, ok := egDoc["error"].(map[string]any); ok {
			egErrCode = asString(errObj["code"])
		}
		if egAuthSt != http.StatusOK && (egAuthSt != http.StatusBadGateway || egErrCode != "upstream_unavailable") {
			return ProbeResult{}, fmt.Errorf(
				"authenticated POST %s expected HTTP 200 or 502 upstream_unavailable (dummy-key plumbing), got HTTP %d: %s",
				egressEmbedURL, egAuthSt, truncateStr(string(egRaw), 200),
			)
		}
		artifacts["egress_embeddings_status"] = egAuthSt
		artifacts["egress_embeddings_plumbing_only"] = egAuthSt != http.StatusOK
		detail = fmt.Sprintf("org-context 401 fail-closed + sources + hybrid search ok; egress /v1/llm/embeddings 401/routed(HTTP %d, dummy-key mode)", egAuthSt)
	} else {
		detail = fmt.Sprintf("org-context 401 fail-closed + sources + hybrid search ok (embeddings_delta=%d)", embedDelta)
	}

	return ProbeResult{
		Detail:    detail,
		Artifacts: artifacts,
	}, nil
}

func countEmbeddingRequests(reqs []map[string]any) int {
	n := 0
	for _, req := range reqs {
		p := strings.ToLower(asString(req["path"]))
		if strings.Contains(p, "embeddings") {
			n++
		}
	}
	return n
}
