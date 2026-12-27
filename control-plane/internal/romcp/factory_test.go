package romcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type stubPlanningProvider struct {
	goalsFn      func(ctx context.Context, statusFilter string, limit int) (any, error)
	planStatusFn func(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error)
}

func (s *stubPlanningProvider) GetGoals(ctx context.Context, statusFilter string, limit int) (any, error) {
	return s.goalsFn(ctx, statusFilter, limit)
}

func (s *stubPlanningProvider) GetPlanStatus(ctx context.Context, changeFilter, storyFilter string, limit int) (any, error) {
	return s.planStatusFn(ctx, changeFilter, storyFilter, limit)
}

func TestFactoryState_AllSevenToolsWithFakeBackends(t *testing.T) {
	const (
		forgeToken   = "forgejo-secret-token-12345"
		zotToken     = "zot-registry-secret-67890"
		hatchetToken = "hatchet-bearer-secret-abcde"
		usageToken   = "egress-usage-control-secret"
	)

	// 1. In-process PlanningStateProvider (as wired in ao-control --role=all / --role=control).
	inProcPlanning := &stubPlanningProvider{
		goalsFn: func(_ context.Context, statusFilter string, limit int) (any, error) {
			return map[string]any{
				"goals": []map[string]any{
					{"id": "m1-kernel", "title": "M1: Workclass kernel live", "status": "active"},
					{"id": "m2-autonomy", "title": "M2: Autonomous loops", "status": "active"},
				},
				"total":         2,
				"status_filter": statusFilter,
				"limit":         limit,
			}, nil
		},
		planStatusFn: func(_ context.Context, changeFilter, storyFilter string, limit int) (any, error) {
			return map[string]any{
				"changes": []map[string]any{{"name": changeFilter}},
				"deliverables": []map[string]any{
					{"id": "readonly-mcps", "change": changeFilter, "title": "Read-only MCP servers", "story_filter": storyFilter},
				},
				"change_count":      1,
				"deliverable_count": 1,
				"limit":             limit,
			}, nil
		},
	}

	// 2. Fake Forgejo server (list_prs + get_ci_status)
	var forgeAuthSeen string
	fakeForgejo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forgeAuthSeen = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/repos/ortus/factory/pulls":
			_ = json.NewEncoder(w).Encode([]any{
				map[string]any{
					"number":    17,
					"title":     "feat(control-plane): add readonly mcps",
					"state":     "open",
					"draft":     false,
					"user":      map[string]any{"login": "ao-bot"},
					"head":      map[string]any{"ref": "ao/readonly-mcps"},
					"base":      map[string]any{"ref": "main"},
					"html_url":  "https://forgejo.example/ortus/factory/pulls/17",
					"mergeable": true,
				},
			})
		case "/api/v1/repos/ortus/factory/commits/abc123/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": "success",
				"statuses": []any{
					map[string]any{"context": "ci/test", "status": "success", "description": "all green"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeForgejo.Close()

	// 3. Fake zot OCI registry
	var zotAuthSeen string
	fakeZot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		zotAuthSeen = r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/_catalog":
			_ = json.NewEncoder(w).Encode(map[string]any{"repositories": []string{"ortus/control-plane", "ortus/worker"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/ortus/control-plane/tags/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "ortus/control-plane", "tags": []string{"v1.0.0", "sha-abc"}})
		case r.Method == http.MethodHead && r.URL.Path == "/v2/ortus/control-plane/manifests/v1.0.0":
			w.Header().Set("Docker-Content-Digest", "sha256:1111111111111111111111111111111111111111111111111111111111111111")
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Content-Length", "1234")
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodHead && r.URL.Path == "/v2/ortus/control-plane/manifests/sha-abc":
			w.Header().Set("Docker-Content-Digest", "sha256:2222222222222222222222222222222222222222222222222222222222222222")
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Content-Length", "5678")
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeZot.Close()

	// 4. Fake Hatchet API
	var hatchetAuthSeen string
	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hatchetAuthSeen = r.Header.Get("Authorization")
		if r.URL.Path == "/api/v1/stable/tenants/tenant-prod/workflow-runs" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rows": []any{
					map[string]any{
						"id":           "run-1",
						"workflowId":   "wf-deploy",
						"workflowName": "deploy-story",
						"status":       "COMPLETED",
						"error":        "none token=" + hatchetToken,
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeHatchet.Close()

	// 5. Fake Egress usage HTTP API
	var usageAuthSeen string
	fakeUsage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		usageAuthSeen = r.Header.Get("Authorization")
		if r.URL.Path == "/v1/usage" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"pricing_version": "2026-01",
				"jobs": map[string]any{
					"ONS-42": map[string]any{
						"input_tokens":  1200,
						"output_tokens": 450,
						"total_tokens":  1650,
						"cost_usd":      0.042,
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer fakeUsage.Close()

	auth := newTestAuth()
	router, err := NewRouter(Config{
		Authenticator: auth.authenticator(),
		FactoryState: FactoryStateConfig{
			PlanningProvider:  inProcPlanning,
			ForgeURL:          fakeForgejo.URL,
			ForgeKind:         "forgejo",
			ForgeDefaultRepo:  "ortus/factory",
			TenantRepos:       map[string][]string{"tenant-test": {"ortus/factory"}},
			ForgeToken:        secret.New(forgeToken),
			ZotURL:            fakeZot.URL,
			TenantZotPrefixes: map[string][]string{"tenant-test": {"ortus/"}},
			ZotToken:          secret.New(zotToken),
			HatchetURL:        fakeHatchet.URL,
			HatchetTenant:     "tenant-prod",
			TenantHatchetMap:  map[string]string{"tenant-test": "tenant-prod"},
			HatchetToken:      secret.New(hatchetToken),
			EgressUsageURL:    fakeUsage.URL,
			EgressUsageToken:  secret.New(usageToken),
			HTTPClient:        fakeForgejo.Client(),
		},
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	// Verify tools/list advertises all 7 factory-state tools and NOT retired list_pending_builds.
	rec, rpc := doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	if rec.Code != http.StatusOK || rpc.Error != nil {
		t.Fatalf("tools/list failed: status=%d err=%+v", rec.Code, rpc.Error)
	}
	gotTools := map[string]bool{}
	for _, item := range rpc.Result.(map[string]any)["tools"].([]any) {
		gotTools[item.(map[string]any)["name"].(string)] = true
	}
	for _, want := range []string{
		"get_goals", "get_plan_status", "list_prs", "get_ci_status",
		"list_zot_digests", "list_hatchet_runs", "get_egress_spend",
	} {
		if !gotTools[want] {
			t.Errorf("factory-state missing tool %q", want)
		}
	}
	if gotTools["list_pending_builds"] {
		t.Errorf("retired dead stub list_pending_builds must not be registered")
	}

	// 1. get_goals (in-process provider)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "get_goals", "arguments": map[string]any{"status": "active", "limit": 10}},
	})
	parsed, _, isErr := decodeToolResult(t, rpc)
	dataGoals, _ := parsed["data"].(map[string]any)
	if rec.Code != http.StatusOK || isErr || parsed["source"] != "in_process" || len(dataGoals["goals"].([]any)) != 2 {
		t.Fatalf("get_goals unexpected: status=%d isErr=%v parsed=%+v", rec.Code, isErr, parsed)
	}

	// 2. get_plan_status (in-process provider)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "get_plan_status", "arguments": map[string]any{"change": "kernel"}},
	})
	parsed, _, isErr = decodeToolResult(t, rpc)
	planObj, _ := parsed["plan"].(map[string]any)
	if rec.Code != http.StatusOK || isErr || parsed["source"] != "in_process" || len(planObj["deliverables"].([]any)) != 1 {
		t.Fatalf("get_plan_status unexpected: status=%d isErr=%v parsed=%+v", rec.Code, isErr, parsed)
	}

	// 3. list_prs (Forgejo)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "list_prs", "arguments": map[string]any{}},
	})
	parsed, rawText, isErr := decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || len(parsed["prs"].([]any)) != 1 {
		t.Fatalf("list_prs unexpected: status=%d isErr=%v body=%s", rec.Code, isErr, rawText)
	}
	if forgeAuthSeen != "token "+forgeToken {
		t.Errorf("forge auth = %q, want token header", forgeAuthSeen)
	}
	if strings.Contains(rawText, forgeToken) {
		t.Errorf("list_prs leaked forge token")
	}

	// 4. get_ci_status (Forgejo)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{"name": "get_ci_status", "arguments": map[string]any{"ref": "abc123"}},
	})
	parsed, _, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || parsed["state"] != "success" {
		t.Fatalf("get_ci_status unexpected: %+v", parsed)
	}

	// 5. list_zot_digests (catalog + repository digests)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state/mcp", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/call",
		"params": map[string]any{"name": "list_zot_digests", "arguments": map[string]any{}},
	})
	parsed, _, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || len(parsed["repositories"].([]any)) != 2 {
		t.Fatalf("list_zot_digests catalog unexpected: %+v", parsed)
	}

	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "tools/call",
		"params": map[string]any{"name": "list_zot_digests", "arguments": map[string]any{"repository": "ortus/control-plane"}},
	})
	parsed, rawText, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || len(parsed["digests"].([]any)) != 2 {
		t.Fatalf("list_zot_digests repo unexpected: %s", rawText)
	}
	if zotAuthSeen != "Bearer "+zotToken || strings.Contains(rawText, zotToken) {
		t.Errorf("zot auth mismatch or token leaked: auth=%q", zotAuthSeen)
	}

	// 6. list_hatchet_runs — verifies Hatchet token injected server-side & redacted from response
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 8, "method": "tools/call",
		"params": map[string]any{"name": "list_hatchet_runs", "arguments": map[string]any{}},
	})
	parsed, rawText, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || len(parsed["runs"].([]any)) != 1 {
		t.Fatalf("list_hatchet_runs unexpected: %s", rawText)
	}
	if hatchetAuthSeen != "Bearer "+hatchetToken {
		t.Errorf("hatchet auth = %q, want Bearer", hatchetAuthSeen)
	}
	if strings.Contains(rawText, hatchetToken) {
		t.Errorf("list_hatchet_runs leaked hatchet token: %s", rawText)
	}

	// 7. get_egress_spend — verifies numeric token counters are preserved (not redacted!)
	rec, rpc = doMCPRequest(t, router, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 9, "method": "tools/call",
		"params": map[string]any{"name": "get_egress_spend", "arguments": map[string]any{"job": "ONS-42"}},
	})
	parsed, rawText, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr {
		t.Fatalf("get_egress_spend unexpected: %s", rawText)
	}
	if usageAuthSeen != "Bearer "+usageToken || strings.Contains(rawText, usageToken) {
		t.Errorf("usage auth=%q leaked=%v", usageAuthSeen, strings.Contains(rawText, usageToken))
	}
	jobs := parsed["usage"].(map[string]any)["jobs"].(map[string]any)
	j42 := jobs["ONS-42"].(map[string]any)
	if j42["total_tokens"].(float64) != 1650 || j42["cost_usd"].(float64) != 0.042 {
		t.Errorf("numeric token/cost fields corrupted: %+v", j42)
	}
}

func TestFactoryState_GitHubHTTPPlanningStoreAndUnconfiguredDegradation(t *testing.T) {
	// GitHub-flavored fake forge + HTTP planning_store + in-process egress provider
	const ghToken = "ghp_1234567890abcdef1234567890"
	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ghToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/repos/ortus/core/pulls":
			_ = json.NewEncoder(w).Encode([]any{
				map[string]any{"number": 99, "title": "gh pr", "state": "open"},
			})
		case "/repos/ortus/core/commits/main/check-runs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"check_runs": []any{
					map[string]any{"name": "lint", "status": "completed", "conclusion": "success"},
				},
			})
		case "/repos/ortus/core/commits/main/status":
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeGH.Close()

	fakePlanHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/goals":
			_ = json.NewEncoder(w).Encode(map[string]any{"goals": []any{map[string]any{"id": "g1", "title": "Ship kernel"}}})
		case "/api/v1/plan/status":
			_ = json.NewEncoder(w).Encode(map[string]any{"changes": []any{"kernel"}, "ready": 2})
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakePlanHTTP.Close()

	auth := newTestAuth()
	srv, err := NewFactoryStateServer(FactoryStateConfig{
		PlanningStore:    fakePlanHTTP.URL,
		ForgeURL:         fakeGH.URL,
		ForgeKind:        "github",
		ForgeDefaultRepo: "ortus/core",
		TenantRepos:      map[string][]string{"tenant-test": {"ortus/core"}},
		ForgeToken:       secret.New(ghToken),
		EgressUsageProvider: func(_ context.Context, job, _ string) (any, error) {
			return map[string]any{"job": job, "total_tokens": 500, "cost_usd": 0.01}, nil
		},
		Authenticator: auth.authenticator(),
		HTTPClient:    fakeGH.Client(),
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}

	// HTTP planning_store goals & plan status
	for _, tool := range []string{"get_goals", "get_plan_status"} {
		rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": tool, "arguments": map[string]any{}},
		})
		parsed, _, isErr := decodeToolResult(t, rpc)
		if rec.Code != http.StatusOK || isErr || parsed["source"] != "http" {
			t.Errorf("%s unexpected: status=%d isErr=%v parsed=%+v", tool, rec.Code, isErr, parsed)
		}
	}

	// GitHub CI status derived from check-runs when commit status 404s
	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "get_ci_status", "arguments": map[string]any{"ref": "main"}},
	})
	parsed, _, isErr := decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || parsed["state"] != "success" {
		t.Errorf("github get_ci_status unexpected: %+v", parsed)
	}

	// In-process egress spend provider
	rec, rpc = doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{"name": "get_egress_spend", "arguments": map[string]any{"job": "ONS-1"}},
	})
	parsed, _, isErr = decodeToolResult(t, rpc)
	if rec.Code != http.StatusOK || isErr || parsed["source"] != "in_process" {
		t.Errorf("in-process get_egress_spend unexpected: %+v", parsed)
	}

	// Completely unconfigured factory-state degrades gracefully across all 7 tools!
	emptySrv, err := NewFactoryStateServer(FactoryStateConfig{
		Authenticator:     auth.authenticator(),
		TenantRepos:       map[string][]string{"tenant-test": {"a/b"}},
		TenantZotPrefixes: map[string][]string{"tenant-test": {"a/"}},
		TenantHatchetMap:  map[string]string{"tenant-test": "t1"},
	})
	if err != nil {
		t.Fatalf("empty NewFactoryStateServer: %v", err)
	}
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"get_goals", map[string]any{}},
		{"get_plan_status", map[string]any{}},
		{"list_prs", map[string]any{"repo": "a/b"}},
		{"get_ci_status", map[string]any{"repo": "a/b", "ref": "main"}},
		{"list_zot_digests", map[string]any{}},
		{"list_hatchet_runs", map[string]any{"tenant": "t1"}},
		{"get_egress_spend", map[string]any{}},
	} {
		rec, rpc := doMCPRequest(t, emptySrv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
			"jsonrpc": "2.0", "id": 10, "method": "tools/call",
			"params": map[string]any{"name": tc.tool, "arguments": tc.args},
		})
		parsed, _, isErr := decodeToolResult(t, rpc)
		if rec.Code != http.StatusOK || isErr || parsed["configured"] != false || parsed["available"] != false {
			t.Errorf("unconfigured %s = status=%d isErr=%v parsed=%+v, want configured=false", tc.tool, rec.Code, isErr, parsed)
		}
	}
}

func TestConfigLoadAndApplyEnv(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "romcp.json")
	if err := os.WriteFile(cfgPath, []byte(`{
  "route_prefix": "/mcp/ro",
  "timeout_seconds": 12,
  "max_response_bytes": 32768,
  "openobserve": {"base_url": "http://oo.internal:5080", "org": "prod"},
  "cluster": {"api_server_url": "https://k8s.internal:6443", "default_namespace": "factory"},
  "factory_state": {"forge_url": "https://forgejo.internal", "forge_kind": "forgejo"}
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.OpenObserve.Org != "prod" || cfg.Cluster.DefaultNamespace != "factory" || cfg.FactoryState.ForgeKind != "forgejo" {
		t.Errorf("unexpected loaded config: %+v", cfg)
	}

	env := map[string]string{
		"CP_READONLY_MCP_ENABLE":               "true",
		"CP_ZOT_URL":                           "http://zot.internal:5000",
		"CP_HATCHET_URL":                       "http://hatchet.internal:8080",
		"CP_HATCHET_TENANT":                    "t-prod",
		"CP_OPENOBSERVE_ORG":                   "should-not-override-existing",
		"CP_OPENOBSERVE_TENANT_ORGS":           "default=prod,staging",
		"CP_OPENOBSERVE_ENFORCE_TENANT_FILTER": "true",
		"CP_K8S_TENANT_NAMESPACES":             `{"default":["homelab","observability"]}`,
	}
	enabled, err := cfg.ApplyEnv(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("ApplyEnv: %v", err)
	}
	if !enabled {
		t.Error("expected enabled=true from CP_READONLY_MCP_ENABLE")
	}
	if cfg.OpenObserve.Org != "prod" {
		t.Errorf("ApplyEnv overwrote existing org: got %q", cfg.OpenObserve.Org)
	}
	if cfg.FactoryState.ZotURL != "http://zot.internal:5000" || cfg.FactoryState.HatchetTenant != "t-prod" {
		t.Errorf("ApplyEnv did not populate unset fields: %+v", cfg.FactoryState)
	}
	if !cfg.OpenObserve.EnforceTenantFilter || len(cfg.OpenObserve.TenantOrgs["default"]) != 2 {
		t.Errorf("ApplyEnv did not populate OpenObserve tenant scope: %+v", cfg.OpenObserve)
	}
	if got := cfg.Cluster.TenantNamespaces["default"]; len(got) != 2 || got[0] != "homelab" || got[1] != "observability" {
		t.Errorf("ApplyEnv did not populate Cluster.TenantNamespaces: %+v", cfg.Cluster.TenantNamespaces)
	}
}

func TestFactoryState_RetiredListPendingBuildsAndNonHTTPPlanningStoreRejected(t *testing.T) {
	auth := newTestAuth()

	// Local directory path is no longer accepted for PlanningStore (YAML parser retired).
	if _, err := NewFactoryStateServer(FactoryStateConfig{
		PlanningStore: "/tmp/some-local-specs",
		Authenticator: auth.authenticator(),
	}); err == nil {
		t.Fatal("expected error for non-HTTP planning_store path, got nil")
	}

	// Calling retired list_pending_builds returns an unknown-tool JSON-RPC error.
	srv, err := NewFactoryStateServer(FactoryStateConfig{Authenticator: auth.authenticator()})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}
	rec, rpc := doMCPRequest(t, srv, http.MethodPost, "/mcp/ro/factory-state", "p1", "valid-mcp-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      42,
		"method":  "tools/call",
		"params":  map[string]any{"name": "list_pending_builds", "arguments": map[string]any{}},
	})
	if rec.Code != http.StatusOK || rpc.Error == nil {
		t.Fatalf("expected JSON-RPC error for retired list_pending_builds, got status=%d err=%+v result=%+v", rec.Code, rpc.Error, rpc.Result)
	}
}
