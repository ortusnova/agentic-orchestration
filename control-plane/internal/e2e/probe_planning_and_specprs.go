package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

func probePlanningProjectsGraphSyncAndSpecPRs(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	operator, err := r.ResolveActor(ctx, "operator")
	if err != nil {
		return ProbeResult{}, err
	}

	// 1. Fail-closed auth check on /api/projects and /api/v1/spec-prs.
	for _, path := range []string{"/api/projects", "/api/v1/spec-prs", "/api/v1/plan/status"} {
		st, _, _, uerr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+path, nil, nil, nil)
		if uerr != nil {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s: %w", path, uerr)
		}
		if st != http.StatusUnauthorized {
			return ProbeResult{}, fmt.Errorf("unauthenticated GET %s expected HTTP 401, got %d", path, st)
		}
	}

	// 2. List projects and inspect detail, graph, validation, and sync/retry on first project if present.
	st, projDoc, rawProj, err := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/projects", operator, nil, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /api/projects: %w", err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /api/projects returned HTTP %d: %s", st, truncateStr(string(rawProj), 200))
	}
	var slugs []string
	if arr, ok := projDoc["projects"].([]any); ok {
		for _, item := range arr {
			if m, ok := item.(map[string]any); ok {
				if slug := asString(m["slug"]); slug != "" {
					slugs = append(slugs, slug)
				}
			}
		}
	}
	var inspectedSlug string
	if len(slugs) > 0 {
		inspectedSlug = slugs[0]
		esc := url.PathEscape(inspectedSlug)
		for _, sub := range []string{"", "/graph", "/validation"} {
			pst, _, praw, perr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/projects/"+esc+sub, operator, nil, nil)
			if perr != nil {
				return ProbeResult{}, fmt.Errorf("GET /api/projects/%s%s: %w", inspectedSlug, sub, perr)
			}
			if pst != http.StatusOK {
				return ProbeResult{}, fmt.Errorf("GET /api/projects/%s%s returned HTTP %d: %s", inspectedSlug, sub, pst, truncateStr(string(praw), 200))
			}
		}
		rst, _, rraw, rerr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/projects/"+esc+"/sync/retry", operator, nil, map[string]any{})
		if rerr != nil {
			return ProbeResult{}, fmt.Errorf("POST /api/projects/%s/sync/retry: %w", inspectedSlug, rerr)
		}
		if rst < 200 || rst >= 300 {
			return ProbeResult{}, fmt.Errorf("POST /api/projects/%s/sync/retry returned HTTP %d: %s", inspectedSlug, rst, truncateStr(string(rraw), 200))
		}
	}

	// 3. Planning store endpoints.
	for _, path := range []string{"/api/v1/plan/status", "/api/v1/deliveries", "/api/v1/backlog/next", "/api/v1/planning-store/snapshot"} {
		pst, _, praw, perr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+path, operator, nil, nil)
		if perr != nil {
			return ProbeResult{}, fmt.Errorf("GET %s: %w", path, perr)
		}
		if pst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("GET %s returned HTTP %d: %s", path, pst, truncateStr(string(praw), 200))
		}
	}

	// 4. Exercise `ao spec-prs --json` (and fallback HTTP GET /api/v1/spec-prs).
	var outBuf, errBuf bytes.Buffer
	specArgs := append([]string{"spec-prs", "--limit", "10", "--url", r.cfg.ControlURL, "--json"}, operator.aoAuthArgs()...)
	specPRCount := -1
	if code := r.runAO(ctx, specArgs, strings.NewReader(""), &outBuf, &errBuf); code == 0 {
		var sdoc map[string]any
		if json.Unmarshal(outBuf.Bytes(), &sdoc) == nil {
			if prs, ok := sdoc["prs"].([]any); ok {
				specPRCount = len(prs)
			} else if prs, ok := sdoc["pull_requests"].([]any); ok {
				specPRCount = len(prs)
			}
		}
	}
	specPROfflineForge := false
	if specPRCount < 0 {
		sst, sdoc, sraw, serr := r.doJSON(ctx, http.MethodGet, r.cfg.ControlURL+"/api/v1/spec-prs?limit=10", operator, nil, nil)
		if serr != nil {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/spec-prs: %w", serr)
		}
		errCode := ""
		if errObj, ok := sdoc["error"].(map[string]any); ok {
			errCode = asString(errObj["code"])
		}
		if sst == http.StatusBadGateway && r.cfg.AllowOfflineForge && errCode == "forge_error" {
			specPROfflineForge = true
			specPRCount = 0
		} else if sst != http.StatusOK {
			return ProbeResult{}, fmt.Errorf("GET /api/v1/spec-prs returned HTTP %d: %s", sst, truncateStr(string(sraw), 200))
		} else if prs, ok := sdoc["prs"].([]any); ok {
			specPRCount = len(prs)
		} else {
			specPRCount = 0
		}
	}

	detail := fmt.Sprintf("projects=%d (inspected=%q graph/validation/sync-retry ok); planning endpoints ok; spec-prs=%d", len(slugs), inspectedSlug, specPRCount)
	artifacts := map[string]any{
		"project_count":  len(slugs),
		"inspected_slug": inspectedSlug,
		"spec_pr_count":  specPRCount,
	}
	if specPROfflineForge {
		detail += " (offline-forge: typed 502 forge_error)"
		artifacts["spec_prs_offline_forge"] = true
	}

	return ProbeResult{
		Detail:    detail,
		Artifacts: artifacts,
	}, nil
}
