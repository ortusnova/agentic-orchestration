package e2e

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// discoverActorTenantID queries GET /api/me to discover the server-verified
// tenant_id for actor (returns "" if the endpoint omits tenant_id).
func (r *Runner) discoverActorTenantID(ctx context.Context, actor *ActorAuth) string {
	if actor == nil {
		return ""
	}
	st, doc, _, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/me", actor, nil, nil)
	if err != nil || st != http.StatusOK {
		return ""
	}
	return strings.TrimSpace(asString(doc["tenant_id"]))
}

// mintTenantToken mints a real short-lived tenant-scoped attempt token via
// POST /api/v1/tokens/mint using the configured control token.
func (r *Runner) mintTenantToken(ctx context.Context, tenantID, job, flow string, allowedMCP []string) (string, error) {
	if strings.TrimSpace(r.controlToken) == "" {
		return "", errors.New("control token required to mint tenant-scoped attempt token")
	}
	ctrlActor := &ActorAuth{Role: "control", BearerToken: r.controlToken, Origin: originOfURL(r.cfg.ControlURL)}
	body := map[string]any{
		"tenant_id":   tenantID,
		"job":         job,
		"attempt":     1,
		"flow":        flow,
		"ttl_seconds": 300,
	}
	if len(allowedMCP) > 0 {
		body["allowed_mcp"] = allowedMCP
	}
	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/tokens/mint", ctrlActor, nil, body)
	if err != nil {
		return "", fmt.Errorf("POST /api/v1/tokens/mint: %w", err)
	}
	if st != http.StatusOK && st != http.StatusCreated {
		return "", fmt.Errorf("POST /api/v1/tokens/mint (%s) returned HTTP %d: %s", tenantID, st, truncateStr(string(raw), 200))
	}
	tok := strings.TrimSpace(asString(doc["token"]))
	if tok == "" {
		return "", fmt.Errorf("POST /api/v1/tokens/mint response missing token: %s", truncateStr(string(raw), 200))
	}
	return tok, nil
}

// probeMultitenantCrossTenantIsolation verifies strict cross-tenant isolation
// across Dex OIDC, Postgres NOBYPASSRLS RLS (stories, flows, quotas, memberships),
// bundles, egress usage, romcp, and org-context.
func probeMultitenantCrossTenantIsolation(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	apprA, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, fmt.Errorf("resolve Tenant A approver: %w", err)
	}
	apprB, err := r.ResolveActor(ctx, "approver-b")
	if err != nil {
		return ProbeResult{}, fmt.Errorf("resolve Tenant B approver: %w", err)
	}
	if !HasDistinctActors(apprA, apprB) {
		return ProbeResult{}, errors.New("tenant A and Tenant B actors must be distinct authenticated principals")
	}

	tenantA := r.discoverActorTenantID(ctx, apprA)
	tenantB := r.discoverActorTenantID(ctx, apprB)
	if tenantA == "" || tenantB == "" {
		return ProbeResult{}, fmt.Errorf("expected non-empty verified tenant_id on /api/me for both tenants (tenantA=%q tenantB=%q)", tenantA, tenantB)
	}
	if tenantA == tenantB {
		return ProbeResult{}, fmt.Errorf("tenant A and Tenant B resolved to the same tenant_id %q", tenantA)
	}

	// 1. Create Tenant A entities (story, flow, quota window).
	storyTitle := fmt.Sprintf("[%s] Tenant A Secret Story", r.runID)
	st, storyDoc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", apprA, nil, map[string]any{
		"change_name":      r.runID + "-mt",
		"story_key":        "mt-isolation",
		"title":            storyTitle,
		"body":             "Tenant A confidential work item",
		"deliverable_kind": "story",
		"repository":       r.cfg.TargetRepo,
	})
	if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
		return ProbeResult{}, formatProbeHTTPError("tenant A POST /api/v1/stories", st, err, raw)
	}
	storyObj, _ := storyDoc["story"].(map[string]any)
	storyID := asString(storyObj["id"])
	if storyID == "" {
		return ProbeResult{}, errors.New("tenant A POST /api/v1/stories missing story.id")
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/cancel", apprA, nil, map[string]any{
			"reason": "e2e cleanup " + r.runID,
		})
	}()

	flowID := fmt.Sprintf("e2e-mt-flow-%s", r.runID)
	st, _, raw, err = r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/flows", apprA, nil, map[string]any{
		"id":                 flowID,
		"slug":               flowID,
		"name":               "Tenant A Isolated Flow",
		"workclass":          "autonomous-feature",
		"default_budget_usd": 10.0,
		"steps":              []map[string]any{{"id": "build", "name": "Build", "kind": "agent", "workclass": "autonomous-feature"}},
	})
	if err != nil || st != http.StatusCreated {
		return ProbeResult{}, formatProbeHTTPError("tenant A POST /api/v1/flows", st, err, raw)
	}
	defer func() {
		_, _, _, _ = r.doJSON(context.Background(), http.MethodDelete, r.cfg.ControlURL+"/api/v1/flows/"+url.PathEscape(flowID), apprA, nil, nil)
	}()

	quotaID := fmt.Sprintf("e2e-mt-quota-%s", r.runID)
	now := time.Now().UTC()
	st, _, raw, err = r.doJSON(ctx, http.MethodPut, r.cfg.ControlURL+"/api/v1/metering/quotas", apprA, nil, map[string]any{
		"id":           quotaID,
		"scope":        "tenant",
		"scope_id":     tenantA,
		"period":       "daily",
		"limit_usd":    25.0,
		"spent_usd":    0.0,
		"limit_tokens": 100000,
		"spent_tokens": 0,
		"window_start": now.Add(-time.Hour),
		"window_end":   now.Add(24 * time.Hour),
	})
	if err != nil || st != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("tenant A PUT /api/v1/metering/quotas", st, err, raw)
	}

	// 2. Assert Tenant B gets 404/403/empty across ao-control RLS endpoints.
	for _, checkPath := range []string{
		"/api/v1/stories/" + url.PathEscape(storyID),
		"/api/v1/flows/" + url.PathEscape(flowID),
	} {
		bSt, _, bRaw, bErr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+checkPath, apprB, nil, nil)
		if bErr != nil {
			return ProbeResult{}, fmt.Errorf("tenant B GET %s: %w", checkPath, bErr)
		}
		if bSt != http.StatusNotFound && bSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("cross-tenant leak: Tenant B GET %s returned HTTP %d: %s", checkPath, bSt, truncateStr(string(bRaw), 200))
		}
	}
	if bSt, _, _, bErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", apprB, nil, map[string]any{"reason": "cross-tenant"}); bErr != nil {
		return ProbeResult{}, fmt.Errorf("tenant B approve Tenant A story: %w", bErr)
	} else if bSt != http.StatusNotFound && bSt != http.StatusForbidden {
		return ProbeResult{}, fmt.Errorf("cross-tenant leak: Tenant B approve Tenant A story returned HTTP %d", bSt)
	}

	if bSt, _, bRaw, bErr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/metering/quotas", apprB, nil, nil); bErr != nil {
		return ProbeResult{}, fmt.Errorf("tenant B GET /api/v1/metering/quotas: %w", bErr)
	} else if bSt != http.StatusOK || strings.Contains(string(bRaw), quotaID) {
		return ProbeResult{}, fmt.Errorf("cross-tenant quota leak in Tenant B GET /api/v1/metering/quotas (HTTP %d): %s", bSt, truncateStr(string(bRaw), 200))
	}

	if bSt, _, _, bErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/tenants/"+url.PathEscape(tenantA)+"/memberships", apprB, nil, map[string]any{
		"issuer":  r.cfg.OIDCIssuer,
		"subject": "evil-cross-tenant",
		"roles":   []string{"approver"},
	}); bErr != nil {
		return ProbeResult{}, fmt.Errorf("tenant B cross-tenant membership mutation: %w", bErr)
	} else if bSt != http.StatusForbidden {
		return ProbeResult{}, fmt.Errorf("cross-tenant membership mutation expected HTTP 403, got %d", bSt)
	}

	// 3. Egress usage isolation: Tenant A budget override must NOT appear in Tenant B GET /api/egress/usage.
	jobA := "mt-job-" + r.runID
	if oSt, _, oRaw, oErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/egress/budget-override", apprA, nil, map[string]any{
		"job":     jobA,
		"add_usd": 5.0,
		"reason":  "e2e tenant-a override",
	}); oErr != nil || oSt != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("tenant A POST /api/egress/budget-override", oSt, oErr, oRaw)
	}
	if uSt, _, uRaw, uErr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/egress/usage", apprB, nil, nil); uErr != nil {
		return ProbeResult{}, fmt.Errorf("tenant B GET /api/egress/usage: %w", uErr)
	} else if uSt != http.StatusOK || strings.Contains(string(uRaw), jobA) {
		return ProbeResult{}, fmt.Errorf("cross-tenant egress usage leak for Tenant B (HTTP %d): %s", uSt, truncateStr(string(uRaw), 200))
	}

	// 4. Bundles & romcp isolation via real minted tenant-scoped tokens.
	bundlesChecked := false
	romcpChecked := false
	if strings.TrimSpace(r.controlToken) != "" {
		tokA, merr := r.mintTenantToken(ctx, tenantA, jobA, "engineering", []string{"cluster-ro", "factory-state"})
		if merr != nil {
			return ProbeResult{}, merr
		}
		tokB, merr := r.mintTenantToken(ctx, tenantB, "mt-job-b-"+r.runID, "engineering", []string{"cluster-ro", "factory-state"})
		if merr != nil {
			return ProbeResult{}, merr
		}

		// Bundles: unscoped static control token -> 403; Tenant A PUT -> 200/201; Tenant B GET -> 404.
		bundleURL := fmt.Sprintf("%s/api/v1/bundles/mt-%s/seed.bundle", r.cfg.ControlURL, r.runID)
		ctrlSt, _, _, cErr := r.doRaw(ctx, http.MethodPut, bundleURL, map[string]string{"Authorization": "Bearer " + r.controlToken}, []byte("unscoped"))
		if cErr != nil {
			return ProbeResult{}, fmt.Errorf("unscoped PUT bundle: %w", cErr)
		}
		if ctrlSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unscoped static token PUT bundle expected HTTP 403, got %d", ctrlSt)
		}
		putSt, _, putRaw, pErr := r.doRaw(ctx, http.MethodPut, bundleURL, map[string]string{"Authorization": "Bearer " + tokA}, []byte("tenant-a-bundle-payload"))
		if pErr != nil || (putSt != http.StatusOK && putSt != http.StatusCreated) {
			return ProbeResult{}, formatProbeHTTPError("tenant A PUT bundle", putSt, pErr, putRaw)
		}
		getBSt, _, _, gErr := r.doRaw(ctx, http.MethodGet, bundleURL, map[string]string{"Authorization": "Bearer " + tokB}, nil)
		if gErr != nil {
			return ProbeResult{}, fmt.Errorf("tenant B GET bundle: %w", gErr)
		}
		if getBSt != http.StatusNotFound && getBSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("cross-tenant bundle leak: Tenant B GET bundle returned HTTP %d, want 404", getBSt)
		}
		bundlesChecked = true

		// romcp: unscoped static control token -> 403; wrong flow ("engineering") -> 403;
		// Tenant B least-privilege flow="mcp" token succeeds strictly within Tenant B.
		roPayload := map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": "get_goals", "arguments": map[string]any{}},
		}
		ctrlActor := &ActorAuth{Role: "control", BearerToken: r.controlToken}
		roUnscopedSt, _, _, rErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/mcp/ro/factory-state", ctrlActor, nil, roPayload)
		if rErr != nil {
			return ProbeResult{}, fmt.Errorf("unscoped romcp check: %w", rErr)
		}
		if roUnscopedSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("unscoped static token POST /mcp/ro/factory-state expected HTTP 403 in multi-tenant mode, got %d", roUnscopedSt)
		}
		tokBWrongFlowActor := &ActorAuth{Role: "worker-b-eng", BearerToken: tokB}
		roWrongFlowSt, _, _, rErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/mcp/ro/factory-state", tokBWrongFlowActor, map[string]string{
			"X-AO-Worker-Identity": "e2e-mt-worker",
		}, roPayload)
		if rErr != nil {
			return ProbeResult{}, fmt.Errorf("wrong-flow romcp check: %w", rErr)
		}
		if roWrongFlowSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("engineering-flow token POST /mcp/ro/factory-state expected HTTP 403 (fail-closed flow scope), got %d", roWrongFlowSt)
		}
		tokBROMCP, merr := r.mintTenantToken(ctx, tenantB, "mt-romcp-b-"+r.runID, "mcp", []string{"cluster-ro", "factory-state"})
		if merr != nil {
			return ProbeResult{}, merr
		}
		tokBActor := &ActorAuth{Role: "worker-b", BearerToken: tokBROMCP}
		roBSt, _, roBRaw, rErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/mcp/ro/factory-state", tokBActor, map[string]string{
			"X-AO-Worker-Identity": "e2e-mt-worker",
		}, roPayload)
		if rErr != nil || roBSt != http.StatusOK {
			return ProbeResult{}, formatProbeHTTPError("tenant B romcp get_goals", roBSt, rErr, roBRaw)
		}
		if strings.Contains(string(roBRaw), storyTitle) {
			return ProbeResult{}, errors.New("cross-tenant romcp leak: Tenant B factory-state returned Tenant A data")
		}
		romcpChecked = true
	}

	// 5. org-context isolation when org-context capability is active.
	orgCtxChecked := false
	if r.HasCapability("org-context") && strings.TrimSpace(r.controlToken) != "" {
		orgURL := r.cfg.OrgContextURL
		if orgURL == "" {
			orgURL = DefaultOrgContextURL
		}
		mcpURL := orgURL
		if !strings.HasSuffix(mcpURL, "/mcp/org-context") {
			mcpURL += "/mcp/org-context"
		}
		ctrlActor := &ActorAuth{Role: "control", BearerToken: r.controlToken}
		listReq := map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": "list_context_sources", "arguments": map[string]any{}},
		}
		// 5a. Unauthenticated caller MUST fail closed (401).
		unauthSt, _, _, nErr := r.doJSON(ctx, http.MethodPost, mcpURL, nil, nil, listReq)
		if nErr != nil {
			return ProbeResult{}, fmt.Errorf("org-context unauthenticated check: %w", nErr)
		}
		if unauthSt != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("org-context unauthenticated expected HTTP 401, got %d", unauthSt)
		}
		// 5b. Tenant A's pinned operator token spoofing X-Tenant-ID=tenantB MUST fail closed (403).
		spoofSt, _, _, sErr := r.doJSON(ctx, http.MethodPost, mcpURL, ctrlActor, map[string]string{"X-Tenant-ID": tenantB}, listReq)
		if sErr != nil {
			return ProbeResult{}, fmt.Errorf("org-context operator token spoof check: %w", sErr)
		}
		if spoofSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("org-context tenant-pinned operator token spoofing %s expected HTTP 403, got %d", tenantB, spoofSt)
		}
		// 5c. Tenant B's real minted worker token must succeed scoped to Tenant B and never see Tenant A's demo-sample-app.
		tokBOrg, merr := r.mintTenantToken(ctx, tenantB, "mt-orgctx-b-"+r.runID, "mcp", []string{"org-context"})
		if merr != nil {
			return ProbeResult{}, merr
		}
		tokBOrgActor := &ActorAuth{Role: "worker-b", BearerToken: tokBOrg}
		bOrgSt, _, bOrgRaw, oErr := r.doJSON(ctx, http.MethodPost, mcpURL, tokBOrgActor, map[string]string{
			"X-AO-Worker-Identity": "e2e-mt-worker",
		}, listReq)
		if oErr != nil || bOrgSt != http.StatusOK {
			return ProbeResult{}, formatProbeHTTPError("tenant B org-context list_context_sources", bOrgSt, oErr, bOrgRaw)
		}
		if strings.Contains(string(bOrgRaw), "demo-sample-app") {
			return ProbeResult{}, fmt.Errorf("cross-tenant org-context leak: Tenant B saw Tenant A source demo-sample-app: %s", truncateStr(string(bOrgRaw), 200))
		}
		orgCtxChecked = true
	}

	return ProbeResult{
		Detail: fmt.Sprintf("cross-tenant isolation verified (%s vs %s): stories/flows/quotas/memberships/egress + bundles=%v romcp=%v org-context=%v",
			tenantA, tenantB, bundlesChecked, romcpChecked, orgCtxChecked),
		Artifacts: map[string]any{
			"tenant_a":       tenantA,
			"tenant_b":       tenantB,
			"bundles_tested": bundlesChecked,
			"romcp_tested":   romcpChecked,
			"orgctx_tested":  orgCtxChecked,
		},
	}, nil
}

// probeSandboxNetworkEgressIsolation verifies that sandbox egress enforces
// fail-closed authentication, allowlist denial for unauthorized targets, and
// routes authorized calls cleanly through ao-egress -> nono.
func probeSandboxNetworkEgressIsolation(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}
	tenantA := firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")

	// 1. Verify direct ao-egress enforcement when EgressURL is directly reachable.
	// In local/kind mode, fail closed when --egress-url is unset rather than
	// silently skipping direct egress enforcement checks.
	directChecked := false
	if strings.TrimSpace(r.cfg.EgressURL) == "" {
		if strings.EqualFold(strings.TrimSpace(r.cfg.Env), "local") {
			return ProbeResult{}, fmt.Errorf("sandbox egress isolation requires --egress-url in local env (fail-closed)")
		}
	} else {
		llmURL := strings.TrimRight(r.cfg.EgressURL, "/") + "/v1/llm/chat/completions"
		body := map[string]any{
			"model":    "default",
			"messages": []map[string]any{{"role": "user", "content": "egress isolation check"}},
		}
		// Unauthenticated request MUST fail closed 401.
		unauthSt, _, _, uErr := r.doJSON(ctx, http.MethodPost, llmURL, nil, nil, body)
		if uErr != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", llmURL, uErr)
		}
		if unauthSt != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", llmURL, unauthSt)
		}

		// Invalid bearer token MUST fail closed 401/403.
		badActor := &ActorAuth{BearerToken: "invalid-sandbox-attempt-token"}
		badSt, _, _, bErr := r.doJSON(ctx, http.MethodPost, llmURL, badActor, map[string]string{
			"X-AO-Worker-Identity": "sandbox-e2e",
		}, body)
		if bErr != nil {
			return ProbeResult{}, fmt.Errorf("invalid-token POST %s: %w", llmURL, bErr)
		}
		if badSt != http.StatusUnauthorized && badSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("invalid-token POST %s expected HTTP 401/403, got %d", llmURL, badSt)
		}

		// CONNECT to unapproved external host through ao-egress MUST fail closed (never 200).
		if strings.TrimSpace(r.controlToken) != "" {
			tok, merr := r.mintTenantToken(ctx, tenantA, "egress-iso-"+r.runID, "egress", nil)
			if merr != nil {
				return ProbeResult{}, merr
			}
			parsed, perr := url.Parse(r.cfg.EgressURL)
			if perr != nil || parsed.Host == "" {
				return ProbeResult{}, fmt.Errorf("invalid egress URL %q", r.cfg.EgressURL)
			}
			conn, derr := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", parsed.Host)
			if derr != nil {
				return ProbeResult{}, fmt.Errorf("dial egress proxy %s: %w", parsed.Host, derr)
			}
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_, werr := fmt.Fprintf(conn, "CONNECT pastebin.com:443 HTTP/1.1\r\nHost: pastebin.com:443\r\nProxy-Authorization: Bearer %s\r\nX-AO-Worker-Identity: sandbox-e2e\r\n\r\n", tok)
			if werr != nil {
				_ = conn.Close()
				return ProbeResult{}, fmt.Errorf("write CONNECT to egress: %w", werr)
			}
			statusLine, rerr := bufio.NewReader(conn).ReadString('\n')
			_ = conn.Close()
			if rerr != nil {
				return ProbeResult{}, fmt.Errorf("read CONNECT response from egress: %w", rerr)
			}
			if strings.Contains(statusLine, " 200 ") {
				return ProbeResult{}, fmt.Errorf("sandbox egress allowlist failed open: CONNECT pastebin.com:443 returned %q", strings.TrimSpace(statusLine))
			}
		}
		directChecked = true
	}

	// 2. Verify control-plane egress usage visibility + cluster-ro NetworkPolicy / pod isolation visibility.
	uSt, _, uRaw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/egress/usage", approver, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/egress/usage: %w", err)
	}
	if uSt != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/egress/usage returned HTTP %d: %s", uSt, truncateStr(string(uRaw), 200))
	}

	// Verify cluster-ro confirms agent-sandboxes pods are reachable to read-only inspection.
	controlActor, err := r.ResolveActor(ctx, "control")
	if err != nil {
		controlActor = approver
	}
	if err := r.callROMCPTool(ctx, controlActor, "/mcp/ro/cluster-ro", "list_pods", map[string]any{"namespace": "agent-sandboxes"}); err != nil {
		return ProbeResult{}, fmt.Errorf("cluster-ro list_pods(agent-sandboxes): %w", err)
	}

	return ProbeResult{
		Detail: fmt.Sprintf("sandbox egress isolation verified (direct_egress_checked=%v, usage=200, cluster-ro agent-sandboxes healthy)", directChecked),
		Artifacts: map[string]any{
			"direct_egress_checked": directChecked,
			"tenant_id":             tenantA,
		},
	}, nil
}

// probeObservabilityCorrelatedOTLPRelay verifies fail-closed authentication and
// server-side tenant.id enforcement on POST /api/v1/telemetry/otlp/v1/traces.
func probeObservabilityCorrelatedOTLPRelay(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	otlpURL := r.cfg.ControlURL + "/api/v1/telemetry/otlp/v1/traces"
	traceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	spoofPayload := map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{
					{"key": "tenant.id", "value": map[string]any{"stringValue": "spoofed-cross-tenant"}},
					{"key": "workstream.id", "value": map[string]any{"stringValue": "ws-" + r.runID}},
					{"key": "job.id", "value": map[string]any{"stringValue": "job-" + r.runID}},
					{"key": "attempt", "value": map[string]any{"intValue": "1"}},
				},
			},
			"scopeSpans": []map[string]any{},
		}},
	}

	// 1. Unauthenticated POST MUST fail closed (HTTP 401).
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodPost, otlpURL, nil, map[string]string{"traceparent": traceparent}, spoofPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", otlpURL, err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", otlpURL, unauthSt)
	}

	// 2. Invalid bearer token MUST fail closed (HTTP 401).
	badActor := &ActorAuth{BearerToken: "invalid-otlp-token-" + r.runID}
	badSt, _, _, err := r.doJSON(ctx, http.MethodPost, otlpURL, badActor, map[string]string{"traceparent": traceparent}, spoofPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("invalid-token POST %s: %w", otlpURL, err)
	}
	if badSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("invalid-token POST %s expected HTTP 401, got %d", otlpURL, badSt)
	}

	// 3. Authenticated worker attempt token (with spoofed tenant.id) -> HTTP 202 + authoritative tenant_id!
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}
	wantTenant := firstNonEmptyStr(r.discoverActorTenantID(ctx, approver), "tenant-a")

	var relayActor *ActorAuth
	extraHdrs := map[string]string{"traceparent": traceparent}
	if strings.TrimSpace(r.controlToken) != "" {
		tok, merr := r.mintTenantToken(ctx, wantTenant, "otlp-e2e-"+r.runID, "engineering", nil)
		if merr != nil {
			return ProbeResult{}, merr
		}
		relayActor = &ActorAuth{Role: "worker-otlp", BearerToken: tok}
	} else {
		ctrlActor, cerr := r.ResolveActor(ctx, "control")
		if cerr != nil {
			return ProbeResult{}, cerr
		}
		relayActor = ctrlActor
		extraHdrs["X-Tenant-ID"] = wantTenant
	}

	st, doc, raw, err := r.doJSON(ctx, http.MethodPost, otlpURL, relayActor, extraHdrs, spoofPayload)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("authenticated POST %s: %w", otlpURL, err)
	}
	if st != http.StatusAccepted {
		return ProbeResult{}, fmt.Errorf("authenticated POST %s expected HTTP 202, got %d: %s", otlpURL, st, truncateStr(string(raw), 240))
	}
	gotTenant := strings.TrimSpace(asString(doc["tenant_id"]))
	if gotTenant == "spoofed-cross-tenant" {
		return ProbeResult{}, errors.New("OTLP relay accepted caller-spoofed tenant.id instead of enforcing verified tenant")
	}
	if gotTenant != "" && gotTenant != wantTenant {
		return ProbeResult{}, fmt.Errorf("OTLP relay returned tenant_id=%q, want %q", gotTenant, wantTenant)
	}

	return ProbeResult{
		Detail: fmt.Sprintf("OTLP relay 401 fail-closed + 202 accepted with server-enforced tenant_id=%s", firstNonEmptyStr(gotTenant, wantTenant)),
		Artifacts: map[string]any{
			"tenant_id":   firstNonEmptyStr(gotTenant, wantTenant),
			"traceparent": traceparent,
		},
	}, nil
}

// probeGovernanceAuditImmutabilityAndApproverRBAC verifies approver RBAC on
// egress budget overrides and story approvals, and confirms append-only
// approval_audit immutability across subsequent lifecycle transitions.
func probeGovernanceAuditImmutabilityAndApproverRBAC(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}
	approver, err := r.ResolveActor(ctx, "approver")
	if err != nil {
		return ProbeResult{}, err
	}

	overrideURL := r.cfg.ControlURL + "/api/egress/budget-override"
	overrideBody := map[string]any{
		"job":     "gov-job-" + r.runID,
		"add_usd": 7.5,
		"reason":  "e2e governance rbac check",
	}

	// 1. Unauthenticated budget override MUST fail closed 401.
	unauthSt, _, _, err := r.doJSON(ctx, http.MethodPost, overrideURL, nil, nil, overrideBody)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s: %w", overrideURL, err)
	}
	if unauthSt != http.StatusUnauthorized {
		return ProbeResult{}, fmt.Errorf("unauthenticated POST %s expected HTTP 401, got %d", overrideURL, unauthSt)
	}

	// 2. Operator MUST be denied 403 on budget override when distinct from approver.
	if HasDistinctActors(operator, approver) {
		opSt, _, _, err := r.doJSON(ctx, http.MethodPost, overrideURL, operator, nil, overrideBody)
		if err != nil {
			return ProbeResult{}, fmt.Errorf("operator POST %s: %w", overrideURL, err)
		}
		if opSt != http.StatusForbidden {
			return ProbeResult{}, fmt.Errorf("operator POST %s expected HTTP 403, got %d", overrideURL, opSt)
		}
	}

	// 3. Approver succeeds 200 on budget override.
	appSt, _, appRaw, err := r.doJSON(ctx, http.MethodPost, overrideURL, approver, nil, overrideBody)
	if err != nil || appSt != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("approver POST "+overrideURL, appSt, err, appRaw)
	}

	// 4. Story approval audit append-only immutability across lifecycle transitions.
	st, created, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories", approver, nil, map[string]any{
		"change_name":      r.runID + "-gov",
		"story_key":        "audit-immutability",
		"title":            fmt.Sprintf("[%s] Governance Audit Immutability Check", r.runID),
		"body":             "Verifies append-only approval_audit preservation across transitions.",
		"deliverable_kind": "story",
		"repository":       r.cfg.TargetRepo,
	})
	if err != nil || (st != http.StatusCreated && st != http.StatusOK) {
		return ProbeResult{}, formatProbeHTTPError("POST /api/v1/stories", st, err, raw)
	}
	storyObj, _ := created["story"].(map[string]any)
	storyID := asString(storyObj["id"])
	if storyID == "" {
		return ProbeResult{}, errors.New("POST /api/v1/stories missing story.id")
	}

	// Approve story and record initial immutable audit ID.
	st, approveDoc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/approve", approver, nil, map[string]any{
		"reason": "e2e initial approval",
	})
	if err != nil || st != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("approver approve story", st, err, raw)
	}
	approveAuditID := asInt64(approveDoc["audit_id"])
	if approveAuditID <= 0 {
		return ProbeResult{}, fmt.Errorf("story approve missing positive audit_id: %v", approveDoc["audit_id"])
	}

	// Perform subsequent cancel transition -> original approve audit row MUST remain immutable and intact!
	st, cancelDoc, raw, err := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID)+"/cancel", approver, nil, map[string]any{
		"reason": "e2e post-approve cancel verifying append-only audit",
	})
	if err != nil || st != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("approver cancel story", st, err, raw)
	}
	cancelAuditID := asInt64(cancelDoc["audit_id"])

	st, storyAfter, raw, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/stories/"+url.PathEscape(storyID), approver, nil, nil)
	if err != nil || st != http.StatusOK {
		return ProbeResult{}, formatProbeHTTPError("GET /api/v1/stories/"+storyID, st, err, raw)
	}
	audits := toMapList(storyAfter["audit"])
	if len(audits) < 2 {
		return ProbeResult{}, fmt.Errorf("expected >=2 append-only audit records after approve+cancel, got %d", len(audits))
	}
	foundOriginal := false
	for _, a := range audits {
		if asInt64(a["id"]) == approveAuditID && asString(a["decision"]) == "approve" {
			foundOriginal = true
			break
		}
	}
	if !foundOriginal {
		return ProbeResult{}, fmt.Errorf("original immutable approve audit record (id=%d) missing or altered after cancel", approveAuditID)
	}

	return ProbeResult{
		Detail: fmt.Sprintf("budget-override RBAC (401/403/200) + append-only approval_audit preserved (approve=%d, cancel=%d, total=%d)", approveAuditID, cancelAuditID, len(audits)),
		Artifacts: map[string]any{
			"story_id":         storyID,
			"approve_audit_id": approveAuditID,
			"cancel_audit_id":  cancelAuditID,
			"audit_count":      len(audits),
		},
	}, nil
}
