package romcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type staticTenantAuth struct {
	tokens map[string]Identity
}

func (a staticTenantAuth) Authenticate(_ context.Context, _ string, r *http.Request) (Identity, *AuthError) {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	id, ok := a.tokens[tok]
	if !ok {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "unauthorized"}
	}
	return id, nil
}

func callMCPTool(t *testing.T, srv *Server, token, tool string, args map[string]any) (rpcResp map[string]any, isErr bool, errMsg string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		return nil, true, rec.Body.String()
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode MCP response: %v (raw=%s)", err, rec.Body.String())
	}
	if eObj, ok := out["error"].(map[string]any); ok {
		return out, true, strings.TrimSpace(eObj["message"].(string))
	}
	if res, ok := out["result"].(map[string]any); ok {
		if ie, _ := res["isError"].(bool); ie {
			raw, _ := json.Marshal(res)
			return out, true, string(raw)
		}
	}
	return out, false, ""
}

func TestOpenObserveMultiTenantIsolationAllTools(t *testing.T) {
	var (
		mu       sync.Mutex
		lastPath string
		lastQ    string
		lastBody string
	)
	ooSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		lastPath = r.URL.Path
		lastQ = r.URL.RawQuery
		lastBody = string(b)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/alerts") {
			_, _ = w.Write([]byte(`{"list":[{"name":"a1","tenant_id":"acme"},{"name":"b1","tenant_id":"beta"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","hits":[]}`))
	}))
	defer ooSrv.Close()

	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-acme": {TenantID: "acme", Worker: "w1", Job: "j1"},
		"tok-beta": {TenantID: "beta", Worker: "w2", Job: "j2"},
	}}

	// 1. Unconfigured tenant mapping/filtering MUST FAIL CLOSED across all tools.
	unconfSrv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:       ooSrv.URL,
		Authenticator: auth,
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer unconfigured: %v", err)
	}
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"query_promql", map[string]any{"query": `up{tenant_id="acme"}`}},
		{"search_logs", map[string]any{}},
		{"search_traces", map[string]any{}},
		{"list_alerts", map[string]any{}},
	} {
		_, isErr, msg := callMCPTool(t, unconfSrv, "tok-acme", tc.tool, tc.args)
		if !isErr {
			t.Fatalf("unconfigured multi-tenant %s should fail closed, succeeded!", tc.tool)
		}
		if !strings.Contains(strings.ToLower(msg), "forbidden") && !strings.Contains(strings.ToLower(msg), "not configured") {
			t.Fatalf("expected forbidden/not configured error on %s, got %s", tc.tool, msg)
		}
	}

	// 2. Configured tenant orgs/streams + tenant_id predicate injection & cross-tenant rejection.
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             ooSrv.URL,
		EnforceTenantFilter: true,
		TenantOrgs:          map[string][]string{"acme": {"acme-org"}, "beta": {"beta-org"}},
		TenantStreams:       map[string][]string{"acme": {"acme-logs"}, "beta": {"beta-logs"}},
		Authenticator:       auth,
		HTTPClient:          ooSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer configured: %v", err)
	}

	// Cross-tenant org override refused.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "query_promql", map[string]any{"query": "up", "org": "beta-org"}); !isErr {
		t.Fatal("acme querying beta-org must be refused")
	}
	// Cross-tenant PromQL label matcher refused.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "query_promql", map[string]any{"query": `up{tenant_id="beta"}`}); !isErr {
		t.Fatal("acme PromQL selecting tenant_id=beta must be refused")
	}
	// Valid PromQL injects tenant_id="acme" and routes to acme-org.
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "query_promql", map[string]any{"query": `up{job="api"}`}); isErr {
		t.Fatalf("acme valid query_promql failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastPath, "/api/acme-org/") || !strings.Contains(lastQ, `tenant_id%3D%22acme%22`) {
		t.Fatalf("expected tenant-scoped PromQL path/query, got path=%s q=%s", lastPath, lastQ)
	}
	mu.Unlock()

	// Cross-tenant stream override refused.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "search_logs", map[string]any{"stream": "beta-logs"}); !isErr {
		t.Fatal("acme searching beta-logs must be refused")
	}
	// SQL UNION refused in multi-tenant mode; normal SELECT wrapped with tenant_id='acme'.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "search_logs", map[string]any{"sql": "SELECT * FROM a UNION SELECT * FROM b"}); !isErr {
		t.Fatal("UNION SQL must be refused in multi-tenant mode")
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "search_logs", map[string]any{"sql": `SELECT * FROM "acme-logs" WHERE level='error' OR 1=1`}); isErr {
		t.Fatalf("acme search_logs failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastBody, `WHERE \"tenant_id\" = 'acme'`) {
		t.Fatalf("expected outer tenant_id wrapper on SQL search, got body=%s", lastBody)
	}
	mu.Unlock()

	// search_traces injects tenant_id='acme'.
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "search_traces", map[string]any{"service": "ao-control"}); isErr {
		t.Fatalf("acme search_traces failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastBody, `\"tenant_id\" = 'acme'`) {
		t.Fatalf("expected tenant_id filter on search_traces, got body=%s", lastBody)
	}
	mu.Unlock()

	// list_alerts cross-tenant org refused; own org succeeds.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "list_alerts", map[string]any{"org": "beta-org"}); !isErr {
		t.Fatal("acme list_alerts on beta-org must be refused")
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "list_alerts", map[string]any{}); isErr {
		t.Fatalf("acme list_alerts failed: %s", msg)
	}
}

func TestOpenObserveSharedOrgSQLAndPromQLBypassDefense(t *testing.T) {
	var (
		mu        sync.Mutex
		lastQuery string
		lastBody  string
		reqCount  int
	)
	ooSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqCount++
		lastQuery = r.URL.Query().Get("query")
		lastBody = string(b)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","hits":[]}`))
	}))
	defer ooSrv.Close()

	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-acme": {TenantID: "acme", Worker: "w1", Job: "j1"},
	}}

	// Shared-org multi-tenant mode: NO TenantOrgs configured, EnforceTenantFilter=true.
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             ooSrv.URL,
		Org:                 "shared-org",
		EnforceTenantFilter: true,
		Authenticator:       auth,
		HTTPClient:          ooSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer shared-org: %v", err)
	}

	// --- SQL bypass vectors MUST ALL fail closed in shared-org mode ---
	sqlBypassCases := []struct {
		name string
		tool string
		sql  string
	}{
		{
			name: "alias_spoof_logs",
			tool: "search_logs",
			sql:  `SELECT 'acme' AS tenant_id, * FROM "default"`,
		},
		{
			name: "parenthesis_breakout_logs",
			tool: "search_logs",
			sql:  `SELECT * FROM default) AS x WHERE 1=1 --`,
		},
		{
			name: "alias_spoof_traces",
			tool: "search_traces",
			sql:  `SELECT 'acme' AS tenant_id, * FROM "default"`,
		},
		{
			name: "plain_raw_sql_shared_org",
			tool: "search_logs",
			sql:  `SELECT * FROM default WHERE level = 'error'`,
		},
	}
	for _, tc := range sqlBypassCases {
		_, isErr, msg := callMCPTool(t, srv, "tok-acme", tc.tool, map[string]any{"sql": tc.sql})
		if !isErr {
			t.Fatalf("%s: raw SQL in shared-org multi-tenant mode MUST fail closed, succeeded!", tc.name)
		}
		if !strings.Contains(strings.ToLower(msg), "forbidden") {
			t.Fatalf("%s: expected forbidden error, got %s", tc.name, msg)
		}
	}
	mu.Lock()
	if reqCount != 0 {
		t.Fatalf("upstream OpenObserve received %d requests on rejected raw SQL queries, want 0", reqCount)
	}
	mu.Unlock()

	// Structured search_logs & search_traces still succeed in shared-org mode with tenant predicate.
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "search_logs", map[string]any{"stream": "default", "limit": 10}); isErr {
		t.Fatalf("structured search_logs in shared-org mode failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastBody, `\"tenant_id\" = 'acme'`) {
		t.Fatalf("expected structured search_logs tenant filter, got %s", lastBody)
	}
	mu.Unlock()

	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "search_traces", map[string]any{
		"stream":          "default",
		"service":         "ao-control",
		"trace_id":        "abc123",
		"operation":       "POST /api",
		"min_duration_ms": 50,
	}); isErr {
		t.Fatalf("structured search_traces in shared-org mode failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastBody, `\"tenant_id\" = 'acme'`) || !strings.Contains(lastBody, `service_name = 'ao-control'`) {
		t.Fatalf("expected structured search_traces tenant+service filters, got %s", lastBody)
	}
	mu.Unlock()

	// --- PromQL bypass vectors ---
	// 1. Forbidden cross-tenant single-quote, backtick, negation, regex, and spoofed-source queries.
	promQLRejectCases := []struct {
		name  string
		query string
	}{
		{"single_quote_other_tenant", `up{tenant_id='beta'}`},
		{"backtick_other_tenant", "up{tenant_id=`beta`}"},
		{"negated_tenant_single_quote", `up{tenant_id!='acme'}`},
		{"regex_tenant_backtick", "up{tenant_id=~`acme|beta`}"},
		{"not_regex_tenant", `up{tenant_id!~"beta"}`},
		{"duplicate_conflicting_matcher", `up{tenant_id="acme",tenant_id="beta"}`},
		{"label_replace_cross_tenant_source", `label_replace(up{tenant_id="beta"}, "tenant_id", "acme", "job", "(.*)")`},
		{"second_selector_cross_tenant_single_quote", `up{tenant_id="acme"} or http_requests_total{tenant_id='beta'}`},
		{"scalar_without_selector", `1 + 1`},
		{"unclosed_brace", `up{job="api"`},
		{"unsupported_utf8_quoted_matcher", `{"http.requests"}`},
	}
	for _, tc := range promQLRejectCases {
		_, isErr, msg := callMCPTool(t, srv, "tok-acme", "query_promql", map[string]any{"query": tc.query})
		if !isErr {
			t.Fatalf("PromQL %s (%q) MUST be rejected, succeeded!", tc.name, tc.query)
		}
		if !strings.Contains(strings.ToLower(msg), "forbidden") {
			t.Fatalf("PromQL %s: expected forbidden error, got %s", tc.name, msg)
		}
	}

	// 2. Multi-selector, first-selector-only, subquery, and string-literal spoof queries
	//    MUST inject tenant_id="acme" into EVERY selector!
	promQLRewriteCases := []struct {
		name     string
		query    string
		expected string
	}{
		{
			name:     "multi_selector_or_empty_braces",
			query:    `up{tenant_id="acme"} or http_requests_total{}`,
			expected: `up{tenant_id="acme"} or http_requests_total{tenant_id="acme"}`,
		},
		{
			name:     "multi_selector_plus_bare_metric",
			query:    `up{tenant_id="acme"} + http_requests_total`,
			expected: `up{tenant_id="acme"} + http_requests_total{tenant_id="acme"}`,
		},
		{
			name:     "first_selector_only_with_agg_and_modifiers",
			query:    `sum by (job) (rate(up{job="api"}[5m])) + count(http_requests_total{env="prod"})`,
			expected: `sum by (job) (rate(up{tenant_id="acme",job="api"}[5m])) + count(http_requests_total{tenant_id="acme",env="prod"})`,
		},
		{
			name:     "string_literal_spoof_label_replace",
			query:    `label_replace(http_requests_total, "foo", 'tenant_id="acme"', "job", "(.*)")`,
			expected: `label_replace(http_requests_total{tenant_id="acme"}, "foo", 'tenant_id="acme"', "job", "(.*)")`,
		},
		{
			name:     "comment_spoof_with_bare_metric",
			query:    "# up{tenant_id=\"acme\"}\nhttp_requests_total",
			expected: "# up{tenant_id=\"acme\"}\nhttp_requests_total{tenant_id=\"acme\"}",
		},
		{
			name:     "subquery_and_vector_matching",
			query:    `max_over_time(rate(http_requests_total[5m])[30m:1m]) / on (instance) group_left (role) node_info`,
			expected: `max_over_time(rate(http_requests_total{tenant_id="acme"}[5m])[30m:1m]) / on (instance) group_left (role) node_info{tenant_id="acme"}`,
		},
		{
			name:     "metricless_brace_selector",
			query:    `{__name__="up"}`,
			expected: `{tenant_id="acme",__name__="up"}`,
		},
		{
			name:     "single_quoted_valid_own_tenant",
			query:    `up{tenant_id='acme'}`,
			expected: `up{tenant_id='acme'}`,
		},
	}
	for _, tc := range promQLRewriteCases {
		_, isErr, msg := callMCPTool(t, srv, "tok-acme", "query_promql", map[string]any{"query": tc.query})
		if isErr {
			t.Fatalf("PromQL %s (%q) failed: %s", tc.name, tc.query, msg)
		}
		mu.Lock()
		got := lastQuery
		mu.Unlock()
		if got != tc.expected {
			t.Fatalf("PromQL %s:\n  got:  %s\n  want: %s", tc.name, got, tc.expected)
		}
	}
}

func TestClusterROMultiTenantNamespaceIsolationAllTools(t *testing.T) {
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/log") {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("pod log ok\n"))
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer k8sSrv.Close()

	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-acme":  {TenantID: "acme", Worker: "w1", Job: "j1"},
		"tok-ghost": {TenantID: "ghost", Worker: "w2", Job: "j2"},
	}}

	srv, err := NewClusterServer(ClusterConfig{
		APIServerURL:     k8sSrv.URL,
		TenantNamespaces: map[string][]string{"acme": {"ns-acme"}},
		Authenticator:    auth,
		HTTPClient:       k8sSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewClusterServer: %v", err)
	}

	tools := []struct {
		name string
		args map[string]any
	}{
		{"list_pods", map[string]any{}},
		{"get_pod_logs", map[string]any{"pod": "p1"}},
		{"list_events", map[string]any{}},
		{"list_kustomizations", map[string]any{}},
		{"get_workload_health", map[string]any{"kind": "deployment"}},
	}
	for _, tc := range tools {
		// Unconfigured tenant fails closed.
		if _, isErr, _ := callMCPTool(t, srv, "tok-ghost", tc.name, tc.args); !isErr {
			t.Fatalf("unconfigured tenant ghost should fail closed on %s", tc.name)
		}
		// Cross-tenant namespace fails closed.
		badArgs := map[string]any{"namespace": "ns-beta"}
		maps.Copy(badArgs, tc.args)
		if _, isErr, _ := callMCPTool(t, srv, "tok-acme", tc.name, badArgs); !isErr {
			t.Fatalf("acme accessing ns-beta should fail closed on %s", tc.name)
		}
		// all_namespaces=true fails closed.
		allArgs := map[string]any{"all_namespaces": true}
		maps.Copy(allArgs, tc.args)
		if _, isErr, _ := callMCPTool(t, srv, "tok-acme", tc.name, allArgs); !isErr {
			t.Fatalf("acme requesting all_namespaces=true should fail closed on %s", tc.name)
		}
		// Allowed namespace succeeds.
		if _, isErr, msg := callMCPTool(t, srv, "tok-acme", tc.name, tc.args); isErr {
			t.Fatalf("acme valid %s failed: %s", tc.name, msg)
		}
	}
}

func TestFactoryStateMultiTenantIsolationAll7Tools(t *testing.T) {
	var (
		mu                  sync.Mutex
		gotHatchetQuery     string
		gotSpendTenant      string
		gotGoalsTenant      string
		gotPlanStatusTenant string
	)

	forgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/pulls") {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		_, _ = w.Write([]byte(`{"state":"success","check_runs":[],"statuses":[]}`))
	}))
	defer forgeSrv.Close()

	zotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/v2/_catalog"):
			_, _ = w.Write([]byte(`{"repositories":["acme/app","beta/secret-app"]}`))
		case strings.HasSuffix(r.URL.Path, "/tags/list"):
			_, _ = w.Write([]byte(`{"tags":["v1"]}`))
		default:
			w.Header().Set("Docker-Content-Digest", "sha256:abc")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer zotSrv.Close()

	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHatchetQuery = r.URL.Path + "?" + r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"rows":[{"id":"run-acme","additionalMetadata":{"tenant_id":"acme"},"status":"COMPLETED"},{"id":"run-beta","additionalMetadata":{"tenant_id":"beta"},"status":"COMPLETED"}]}`))
	}))
	defer hatchetSrv.Close()

	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-acme": {TenantID: "acme", Worker: "w1", Job: "j1"},
		"tok-beta": {TenantID: "beta", Worker: "w2", Job: "j2"},
	}}

	srv, err := NewFactoryStateServer(FactoryStateConfig{
		Authenticator: auth,
		PlanningProvider: funcPlanningProvider{
			goalsFn: func(ctx context.Context, _ string, _ int) (any, error) {
				mu.Lock()
				gotGoalsTenant = TenantIDFromContext(ctx)
				mu.Unlock()
				return []any{}, nil
			},
			planFn: func(ctx context.Context, _, _ string, _ int) (any, error) {
				mu.Lock()
				gotPlanStatusTenant = TenantIDFromContext(ctx)
				mu.Unlock()
				return map[string]any{}, nil
			},
		},
		ForgeURL:          forgeSrv.URL,
		ForgeKind:         "github",
		TenantRepos:       map[string][]string{"acme": {"acme/repo"}, "beta": {"beta/repo"}},
		ZotURL:            zotSrv.URL,
		TenantZotPrefixes: map[string][]string{"acme": {"acme"}},
		HatchetURL:        hatchetSrv.URL,
		HatchetTenant:     "shared-hatchet-tenant",
		TenantEgressUsageProvider: func(_ context.Context, tenantID, _, _ string) (any, error) {
			mu.Lock()
			gotSpendTenant = tenantID
			mu.Unlock()
			return map[string]any{"tenant_id": tenantID, "usd": 1.25}, nil
		},
		HTTPClient: forgeSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}

	// 1 & 2. get_goals & get_plan_status propagate verified TenantID on ctx.
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "get_goals", map[string]any{}); isErr {
		t.Fatalf("get_goals failed: %s", msg)
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "get_plan_status", map[string]any{}); isErr {
		t.Fatalf("get_plan_status failed: %s", msg)
	}
	mu.Lock()
	if gotGoalsTenant != "acme" || gotPlanStatusTenant != "acme" {
		t.Fatalf("expected planning tenant=acme, got goals=%q plan=%q", gotGoalsTenant, gotPlanStatusTenant)
	}
	mu.Unlock()

	// 3 & 4. list_prs & get_ci_status reject cross-tenant repo, allow own repo.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "list_prs", map[string]any{"repo": "beta/repo"}); !isErr {
		t.Fatal("acme list_prs on beta/repo must be refused")
	}
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "get_ci_status", map[string]any{"repo": "beta/repo", "ref": "main"}); !isErr {
		t.Fatal("acme get_ci_status on beta/repo must be refused")
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "list_prs", map[string]any{"repo": "acme/repo"}); isErr {
		t.Fatalf("acme list_prs on own repo failed: %s", msg)
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "get_ci_status", map[string]any{"repo": "acme/repo", "ref": "main"}); isErr {
		t.Fatalf("acme get_ci_status on own repo failed: %s", msg)
	}

	// 5. list_zot_digests blocks cross-tenant repo, filters catalog, fails closed for unconfigured tenant beta.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "list_zot_digests", map[string]any{"repository": "beta/secret-app"}); !isErr {
		t.Fatal("acme list_zot_digests on beta/secret-app must be refused")
	}
	if _, isErr, _ := callMCPTool(t, srv, "tok-beta", "list_zot_digests", map[string]any{}); !isErr {
		t.Fatal("unconfigured beta list_zot_digests must fail closed")
	}
	respZot, isErr, msg := callMCPTool(t, srv, "tok-acme", "list_zot_digests", map[string]any{})
	if isErr {
		t.Fatalf("acme list_zot_digests catalog failed: %s", msg)
	}
	rawZot, _ := json.Marshal(respZot)
	if strings.Contains(string(rawZot), "beta/secret-app") || !strings.Contains(string(rawZot), "acme/app") {
		t.Fatalf("zot catalog leaked cross-tenant repo or missed own repo: %s", string(rawZot))
	}

	// 6. list_hatchet_runs blocks caller tenant override AND filters runs strictly to verified tenant.
	if _, isErr, _ := callMCPTool(t, srv, "tok-acme", "list_hatchet_runs", map[string]any{"tenant": "other-hatchet-tenant"}); !isErr {
		t.Fatal("caller tenant override in list_hatchet_runs must be refused")
	}
	respRuns, isErr, msg := callMCPTool(t, srv, "tok-acme", "list_hatchet_runs", map[string]any{})
	if isErr {
		t.Fatalf("acme list_hatchet_runs failed: %s", msg)
	}
	rawRuns, _ := json.Marshal(respRuns)
	if strings.Contains(string(rawRuns), "run-beta") || !strings.Contains(string(rawRuns), "run-acme") {
		t.Fatalf("list_hatchet_runs leaked beta run or missed acme run: %s", string(rawRuns))
	}
	mu.Lock()
	if !strings.Contains(gotHatchetQuery, "additional_metadata=tenant_id%3Aacme") {
		t.Fatalf("expected additional_metadata tenant filter on Hatchet query, got %s", gotHatchetQuery)
	}
	mu.Unlock()

	// 7. get_egress_spend passes verified TenantID into tenant-scoped provider.
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "get_egress_spend", map[string]any{}); isErr {
		t.Fatalf("acme get_egress_spend failed: %s", msg)
	}
	mu.Lock()
	if gotSpendTenant != "acme" {
		t.Fatalf("expected get_egress_spend tenant=acme, got %q", gotSpendTenant)
	}
	mu.Unlock()
}

func TestFactoryStateListHatchetRunsRespectsTenantHatchetMapWithInjectedLister(t *testing.T) {
	var gotHatchetTenant, gotTenantID, gotWorkflowID string
	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-acme": {TenantID: "acme", Worker: "w1", Job: "j1"},
	}}
	srv, err := NewFactoryStateServer(FactoryStateConfig{
		Authenticator:    auth,
		HatchetTenant:    "shared-default",
		TenantHatchetMap: map[string]string{"acme": "hatchet-acme-dedicated"},
		ListHatchetRunsFn: func(_ context.Context, hatchetTenant, tenantID, _, workflowID string, _ int) (any, error) {
			gotHatchetTenant = hatchetTenant
			gotTenantID = tenantID
			gotWorkflowID = workflowID
			return map[string]any{"configured": true, "available": true, "tenant": hatchetTenant, "runs": []any{}, "total": 0}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-acme", "list_hatchet_runs", map[string]any{"workflow_id": "wf-abc"}); isErr {
		t.Fatalf("list_hatchet_runs failed: %s", msg)
	}
	if gotHatchetTenant != "hatchet-acme-dedicated" || gotTenantID != "acme" || gotWorkflowID != "wf-abc" {
		t.Fatalf("injected lister got hatchetTenant=%q tenantID=%q workflowID=%q", gotHatchetTenant, gotTenantID, gotWorkflowID)
	}
}

type funcPlanningProvider struct {
	goalsFn func(ctx context.Context, status string, limit int) (any, error)
	planFn  func(ctx context.Context, change, story string, limit int) (any, error)
}

func (f funcPlanningProvider) GetGoals(ctx context.Context, status string, limit int) (any, error) {
	return f.goalsFn(ctx, status, limit)
}

func (f funcPlanningProvider) GetPlanStatus(ctx context.Context, change, story string, limit int) (any, error) {
	return f.planFn(ctx, change, story, limit)
}

func TestOpenObserveDedicatedOrgSkipsRowTenantFilterWhenUnset(t *testing.T) {
	var mu sync.Mutex
	var lastPath, lastBody, lastQ string
	ooSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		lastPath = r.URL.Path
		lastBody = string(body)
		lastQ = r.URL.RawQuery
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"hits":[],"data":{"result":[]}}`))
	}))
	defer ooSrv.Close()

	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-default": {TenantID: "default", Worker: "w1", Job: "j1"},
	}}
	srv, err := NewOpenObserveServer(OpenObserveConfig{
		BaseURL:             ooSrv.URL,
		TenantOrgs:          map[string][]string{"default": {"default-org"}},
		EnforceTenantFilter: false,
		Authenticator:       auth,
		HTTPClient:          ooSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenObserveServer: %v", err)
	}
	if _, isErr, msg := callMCPTool(t, srv, "tok-default", "search_logs", map[string]any{"limit": 10}); isErr {
		t.Fatalf("dedicated-org search_logs failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastPath, "/api/default-org/") || strings.Contains(lastBody, "tenant_id") {
		t.Fatalf("dedicated-org search_logs should scope by org without tenant_id column, got path=%s body=%s", lastPath, lastBody)
	}
	mu.Unlock()

	if _, isErr, msg := callMCPTool(t, srv, "tok-default", "query_promql", map[string]any{"query": "up"}); isErr {
		t.Fatalf("dedicated-org query_promql failed: %s", msg)
	}
	mu.Lock()
	if !strings.Contains(lastPath, "/api/default-org/") || strings.Contains(lastQ, "tenant_id") {
		t.Fatalf("dedicated-org query_promql should scope by org without tenant_id label, got path=%s q=%s", lastPath, lastQ)
	}
	mu.Unlock()

	// Cross-org override is still strictly refused.
	if _, isErr, _ := callMCPTool(t, srv, "tok-default", "search_logs", map[string]any{"org": "other-org"}); !isErr {
		t.Fatal("dedicated-org cross-org override must still be refused")
	}
}

func TestFactoryStateDefaultRepoFallbackRespectsTenantAllowFn(t *testing.T) {
	var gotOwner, gotRepo string
	auth := staticTenantAuth{tokens: map[string]Identity{
		"tok-default": {TenantID: "default", Worker: "w1", Job: "j1"},
		"tok-other":   {TenantID: "other", Worker: "w2", Job: "j2"},
	}}
	srv, err := NewFactoryStateServer(FactoryStateConfig{
		Authenticator:    auth,
		ForgeDefaultRepo: "ortusnova/agentic-orchestration",
		TenantRepoAllowFn: func(_ context.Context, tenantID, repo string) (bool, error) {
			return tenantID == "default" && repo == "ortusnova/agentic-orchestration", nil
		},
		ListPRsFn: func(_ context.Context, owner, repo, _ string, _ int) (any, error) {
			gotOwner = owner
			gotRepo = repo
			return map[string]any{"configured": true, "available": true, "pulls": []any{}, "total": 0}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewFactoryStateServer: %v", err)
	}

	if _, isErr, msg := callMCPTool(t, srv, "tok-default", "list_prs", map[string]any{"state": "open"}); isErr {
		t.Fatalf("default tenant list_prs without explicit repo failed: %s", msg)
	}
	if gotOwner != "ortusnova" || gotRepo != "agentic-orchestration" {
		t.Fatalf("got owner=%q repo=%q, want ortusnova/agentic-orchestration", gotOwner, gotRepo)
	}

	// Non-owning tenant must still fail closed when repo is omitted.
	if _, isErr, _ := callMCPTool(t, srv, "tok-other", "list_prs", map[string]any{"state": "open"}); !isErr {
		t.Fatal("non-owning tenant must not inherit ForgeDefaultRepo")
	}
}
