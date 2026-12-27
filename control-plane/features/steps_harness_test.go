package features_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cucumber/godog"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/admin"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/aocli"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	tenantstore "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/tenant"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type recordingSubmitter struct{}

func (recordingSubmitter) SubmitWorkstream(_ context.Context, sub workstream.ChildWorkstreamSubmission) (workstream.SpawnReceipt, error) {
	return workstream.SpawnReceipt{WorkflowRunID: "run-" + sub.WorkstreamID}, nil
}

type storeQuotaBudgetProvider struct {
	st *store.Store
}

func (p storeQuotaBudgetProvider) WorkstreamBudget(ctx context.Context, workstreamID, job string) (workstream.BudgetSnapshot, error) {
	tid := domain.TenantID(workstream.TenantIDFromContext(ctx)).Normalized()
	out := workstream.BudgetSnapshot{WorkstreamID: workstreamID}
	var windows []domain.QuotaWindow
	if err := p.st.Read(ctx, tid, func(repos store.Repos) error {
		var listErr error
		windows, listErr = repos.Metering.ListQuotaWindows(ctx, tenantstore.QuotaWindowFilter{})
		return listErr
	}); err != nil {
		return workstream.BudgetSnapshot{}, err
	}
	eval := domain.EvaluateQuotaWindows(windows, tid, workstreamID, job, time.Now().UTC())
	out.Blocked = eval.Blocked
	out.StopReason = eval.StopReason
	out.LimitUSD = eval.LimitUSD
	out.SpentUSD = eval.SpentUSD
	out.LimitTokens = eval.LimitTokens
	out.TotalTokens = eval.SpentTokens
	if out.LimitUSD > 0 {
		out.RemainingUSD = max(0, out.LimitUSD-out.SpentUSD)
	}
	return out, nil
}

// realHarness wires real store.Store, real apihttp.Authenticator, real
// apihttp.RegisterCatalogRoutes, real apihttp.ForgeSyncService, real
// apihttp.TenantWorkClassResolver, real workstream.Spawner, and real aocli.Run.
type realHarness struct {
	tmpDir      string
	st          *store.Store
	mux         *http.ServeMux
	forgeSrv    *httptest.Server
	forgeSync   *apihttp.ForgeSyncService
	wcResolver  *apihttp.TenantWorkClassResolver
	spawner     *workstream.Spawner
	egressGate  *egress.Gate
	egressSrv   *httptest.Server
	llmBackends []*httptest.Server
	llmHitsMu   sync.Mutex
	llmHits     map[string]string // backend -> last upstream model
	tokens      map[string]string
	projectIDs  map[string]string // "tenant:slug" -> id
	polledMu    sync.Mutex
	polledRepos []string

	// XDG ao CLI state
	xdgDir     string
	homeDir    string
	lastConfig map[string]any

	// Pre-HTTP install state
	installTarget installDBTarget

	// PostgreSQL / extended harness cleanup & dataplane components
	runtimePostgresURL string
	storeCleanup       func()
	ext                *extendedHarness
}

func newRealHarness() *realHarness {
	return &realHarness{
		tokens:     make(map[string]string),
		projectIDs: make(map[string]string),
	}
}

func (h *realHarness) cleanup() {
	if h.ext != nil {
		h.ext.cleanup()
		h.ext = nil
	}
	if h.egressSrv != nil {
		h.egressSrv.Close()
		h.egressSrv = nil
	}
	if h.egressGate != nil {
		h.egressGate.Close()
		h.egressGate = nil
	}
	for _, srv := range h.llmBackends {
		srv.Close()
	}
	h.llmBackends = nil
	if h.forgeSrv != nil {
		h.forgeSrv.Close()
		h.forgeSrv = nil
	}
	if h.st != nil {
		_ = h.st.Close()
		h.st = nil
	}
	if h.storeCleanup != nil {
		h.storeCleanup()
		h.storeCleanup = nil
	}
	if h.installTarget.cleanup != nil {
		h.installTarget.cleanup()
		h.installTarget.cleanup = nil
	}
	if h.tmpDir != "" {
		_ = os.RemoveAll(h.tmpDir)
		h.tmpDir = ""
	}
}

func (h *realHarness) setupMultiTenantControlPlane(ctx context.Context, tA, tB string) error {
	var err error
	h.tmpDir, err = os.MkdirTemp("", "ao-godog-*")
	if err != nil {
		return err
	}
	h.st, h.runtimePostgresURL, h.storeCleanup, err = provisionScenarioStore(ctx, h.tmpDir)
	if err != nil {
		return err
	}
	if err := h.st.System(ctx, func(sys system.Repos) error {
		for _, id := range []string{tA, tB} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     domain.TenantID(id),
				Slug:   id,
				Name:   id,
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	tokA := "tok-" + tA
	tokB := "tok-" + tB
	h.tokens[tA] = tokA
	h.tokens[tB] = tokB

	auth, err := apihttp.NewAuthenticator(apihttp.AuthConfig{
		MultiTenant:       true,
		SystemStore:       h.st,
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"127.0.0.1/32"},
		Proxy: apihttp.ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
			PlannerGroups:  []string{"planners"},
			OperatorGroups: []string{"operators"},
		},
		BearerTokens: []apihttp.BearerTokenConfig{
			{
				Token:    tokA,
				Username: "planner-" + tA,
				TenantID: domain.TenantID(tA),
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
			{
				Token:    tokB,
				Username: "planner-" + tB,
				TenantID: domain.TenantID(tB),
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		return err
	}

	baseCat, err := workclass.LoadPresets()
	if err != nil {
		return err
	}
	h.mux = http.NewServeMux()
	apihttp.RegisterCatalogRoutes(h.mux, auth, apihttp.CatalogRouteDeps{
		Store:            h.st,
		WorkClassCatalog: baseCat,
		RequireMFA:       false,
	})
	h.wcResolver = apihttp.NewTenantWorkClassResolver(h.st, baseCat)
	h.spawner = workstream.NewSpawner(workstream.SpawnerConfig{
		Policy: workclass.NewPolicyEvaluator(baseCat),
		WorkClassResolver: func(ctx context.Context, tenantID string) (*workclass.Catalog, error) {
			return h.wcResolver.ResolveCatalog(ctx, domain.TenantID(tenantID))
		},
		Budget:      storeQuotaBudgetProvider{st: h.st},
		Submitter:   recordingSubmitter{},
		MultiTenant: true,
	})

	// Real HTTP fake GitHub server recording which owner/repo paths ForgeSyncService actually polls.
	h.forgeSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/repos/") && strings.HasSuffix(r.URL.Path, "/pulls") {
			slug := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/repos/"), "/pulls")
			h.polledMu.Lock()
			h.polledRepos = append(h.polledRepos, slug)
			h.polledMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
			return
		}
		http.NotFound(w, r)
	}))

	fc, err := apihttp.NewHTTPForgeClient(domain.ForgeKindGitHub, h.forgeSrv.URL, "fake-forge-tok", h.forgeSrv.Client())
	if err != nil {
		return err
	}
	h.forgeSync, err = apihttp.NewForgeSyncService(apihttp.ForgeSyncConfig{
		Store:            h.st,
		Client:           fc,
		ForgeKind:        domain.ForgeKindGitHub,
		MultiTenant:      true,
		UseTenantCatalog: true,
	})
	if err != nil {
		return err
	}

	// Real egress.Gate wired to tenant-scoped DB provider_routes and two distinct
	// fake LLM upstream servers ("backend-a", "backend-b").
	h.llmHits = make(map[string]string)
	newLLMBackend := func(name string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			mdl, _ := body["model"].(string)
			h.llmHitsMu.Lock()
			h.llmHits[name] = mdl
			h.llmHitsMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"chat-1","model":"`+mdl+`","choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":4,"completion_tokens":2}}`)
		}))
		h.llmBackends = append(h.llmBackends, srv)
		return srv
	}
	beA := newLLMBackend("backend-a")
	beB := newLLMBackend("backend-b")
	gwCfg, err := egress.ParseLLMGatewayConfig([]byte(`{
	  "backends": {
	    "backend-a": {"base_url": "` + beA.URL + `/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"},
	    "backend-b": {"base_url": "` + beB.URL + `/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  }
	}`))
	if err != nil {
		return err
	}
	h.egressGate, err = egress.New(egress.Config{
		MultiTenant:  true,
		ControlToken: "godog-ctrl-tok",
		Nono:         "127.0.0.1:1",
		NonoPass:     "unused-direct",
		LLMGateway:   gwCfg,
		LLMMetering:  &egress.LLMMetering{},
		IntrospectFunc: func(_ context.Context, tok string) (*egress.Grant, error) {
			for tenantID, expected := range h.tokens {
				if tok == expected {
					return &egress.Grant{
						TenantID: tenantID,
						Job:      "job-" + tenantID,
						Attempt:  1,
						Flow:     egress.GatewayFlow,
					}, nil
				}
			}
			return nil, nil
		},
		ProviderRouteLookupFunc: func(ctx context.Context, tenantID, alias string) ([]egress.TenantProviderRoute, error) {
			var rows []domain.ProviderRoute
			if err := h.st.Read(ctx, domain.TenantID(tenantID), func(repos store.Repos) error {
				var listErr error
				rows, listErr = repos.Catalog.ListProviderRoutes(ctx, store.ProviderRouteFilter{
					Alias:       alias,
					EnabledOnly: true,
				})
				return listErr
			}); err != nil {
				return nil, err
			}
			out := make([]egress.TenantProviderRoute, 0, len(rows))
			for _, r := range rows {
				out = append(out, egress.TenantProviderRoute{
					Alias:         r.Alias,
					Provider:      r.Provider,
					Model:         r.Model,
					BillingMode:   r.BillingMode,
					Priority:      r.Priority,
					Enabled:       r.Enabled,
					FallbackAlias: r.FallbackAlias,
				})
			}
			return out, nil
		},
	}, nil)
	if err != nil {
		return err
	}
	h.egressSrv = httptest.NewServer(h.egressGate)
	if err := h.initExtendedComponents(ctx, auth, baseCat, tA, tB); err != nil {
		return err
	}
	return nil
}

func (h *realHarness) apiCall(method, path, tenant string, body any) (int, map[string]any, error) {
	var rdr *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(raw)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Authorization", "Bearer "+h.tokens[tenant])
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	var decoded map[string]any
	if rec.Body.Len() > 0 {
		_ = json.Unmarshal(rec.Body.Bytes(), &decoded)
	}
	return rec.Code, decoded, nil
}

func (h *realHarness) tenantCreatesProject(tenant, slug string) error {
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/catalog/projects", tenant, map[string]any{
		"slug":           slug,
		"name":           slug,
		"default_branch": "main",
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create project %s for %s: HTTP %d (%v)", slug, tenant, code, doc)
	}
	proj, _ := doc["project"].(map[string]any)
	id, _ := proj["id"].(string)
	if id == "" {
		return fmt.Errorf("create project %s returned empty id: %v", slug, doc)
	}
	h.projectIDs[tenant+":"+slug] = id
	return nil
}

func (h *realHarness) tenantRegistersRepository(tenant, repoSlug, projSlug string) error {
	pid := h.projectIDs[tenant+":"+projSlug]
	if pid == "" {
		return fmt.Errorf("unknown project %s for tenant %s", projSlug, tenant)
	}
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/catalog/repositories", tenant, map[string]any{
		"project_id":     pid,
		"forge_kind":     "github",
		"slug":           repoSlug,
		"default_branch": "main",
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create repo %s for %s: HTTP %d (%v)", repoSlug, tenant, code, doc)
	}
	return nil
}

func (h *realHarness) forgeSyncPollsTenant(ctx context.Context, tenant string) error {
	h.polledMu.Lock()
	h.polledRepos = nil
	h.polledMu.Unlock()
	tCtx := apihttp.ContextWithTenantID(ctx, domain.TenantID(tenant))
	_, err := h.forgeSync.PollAll(tCtx, nil)
	return err
}

func (h *realHarness) assertForgeSyncPolled(repoSlug string) error {
	h.polledMu.Lock()
	defer h.polledMu.Unlock()
	if !slices.Contains(h.polledRepos, repoSlug) {
		return fmt.Errorf("expected ForgeSync to poll %q, got %v", repoSlug, h.polledRepos)
	}
	return nil
}

func (h *realHarness) assertForgeSyncDidNotPoll(repoSlug string) error {
	h.polledMu.Lock()
	defer h.polledMu.Unlock()
	if slices.Contains(h.polledRepos, repoSlug) {
		return fmt.Errorf("expected ForgeSync NOT to poll %q, but it polled %v", repoSlug, h.polledRepos)
	}
	return nil
}

func (h *realHarness) tenantConfiguresWorkClassProtectedPath(tenant, wcName, protectedGlob string) error {
	cfgJSON, err := json.Marshal(map[string]any{
		"scope": map[string]any{
			"protected_paths": []string{protectedGlob},
		},
	})
	if err != nil {
		return err
	}
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/catalog/workclasses", tenant, map[string]any{
		"name":        wcName,
		"config_json": string(cfgJSON),
		"enabled":     true,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create workclass %s for %s: HTTP %d (%v)", wcName, tenant, code, doc)
	}
	return nil
}

func (h *realHarness) assertWorkClassBlocksPath(ctx context.Context, tenant, diffPath, wcName string) error {
	cat, err := h.wcResolver.ResolveCatalog(ctx, domain.TenantID(tenant))
	if err != nil {
		return err
	}
	res := workclass.NewPolicyEvaluator(cat).CheckPaths(workclass.PathCheckRequest{
		WorkClassID: wcName,
		Entries:     []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: diffPath}},
	})
	if res.Allowed {
		return fmt.Errorf("expected tenant %s workclass %s to block %q, but it was allowed", tenant, wcName, diffPath)
	}
	return nil
}

func (h *realHarness) assertWorkClassAllowsPath(ctx context.Context, tenant, diffPath, wcName string) error {
	cat, err := h.wcResolver.ResolveCatalog(ctx, domain.TenantID(tenant))
	if err != nil {
		return err
	}
	res := workclass.NewPolicyEvaluator(cat).CheckPaths(workclass.PathCheckRequest{
		WorkClassID: wcName,
		Entries:     []workclass.DiffEntry{{Operation: workclass.DiffModify, Path: diffPath}},
	})
	if !res.Allowed {
		return fmt.Errorf("expected tenant %s workclass %s to allow %q, but it was blocked (%+v)", tenant, wcName, diffPath, res.Violations)
	}
	return nil
}

func (h *realHarness) tenantSetsExhaustedMonthlyQuota(tenant string, limitUSD float64) error {
	code, doc, err := h.apiCall(http.MethodPut, "/api/v1/metering/quotas", tenant, map[string]any{
		"scope":     "tenant",
		"scope_id":  tenant,
		"period":    "monthly",
		"limit_usd": limitUSD,
		"spent_usd": limitUSD,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("set quota for %s: HTTP %d (%v)", tenant, code, doc)
	}
	return nil
}

func (h *realHarness) spawnForTenant(ctx context.Context, tenant string) (workstream.SpawnWorkstreamResponse, *workstream.TypedError) {
	caller := workstream.CallerIdentity{
		TenantID:     tenant,
		Worker:       "worker-1",
		Job:          "job-1",
		WorkstreamID: "ws-parent-" + tenant,
		WorkClass:    workclass.PresetPlannerSteward,
		SpawnDepth:   0,
	}
	req := workstream.SpawnWorkstreamRequest{
		WorkClass:    workclass.PresetAutonomousFeature,
		Title:        "Quota enforcement check",
		EstimatedUSD: 1.0,
	}
	return h.spawner.Spawn(ctx, caller, req)
}

func (h *realHarness) assertWorkstreamSpawnBlockedByQuota(ctx context.Context, tenant, wantReason string) error {
	resp, typedErr := h.spawnForTenant(ctx, tenant)
	if typedErr == nil {
		return fmt.Errorf("expected workstream spawn for %s to be blocked with reason %q, but it succeeded (%+v)", tenant, wantReason, resp)
	}
	if typedErr.Code != workstream.ErrCodeBudgetExceeded {
		return fmt.Errorf("expected error code %q for %s, got %q (%s)", workstream.ErrCodeBudgetExceeded, tenant, typedErr.Code, typedErr.Message)
	}
	gotReason, _ := typedErr.Details["stop_reason"].(string)
	if gotReason != wantReason {
		return fmt.Errorf("expected stop_reason %q for %s, got %q (details=%v)", wantReason, tenant, gotReason, typedErr.Details)
	}
	return nil
}

func (h *realHarness) assertWorkstreamSpawnAllowed(ctx context.Context, tenant string) error {
	resp, typedErr := h.spawnForTenant(ctx, tenant)
	if typedErr != nil {
		return fmt.Errorf("expected workstream spawn for %s to succeed, got %s: %s", tenant, typedErr.Code, typedErr.Message)
	}
	if resp.WorkflowRunID == "" {
		return fmt.Errorf("expected non-empty workflow_run_id for %s, got %+v", tenant, resp)
	}
	return nil
}

func (h *realHarness) assertListProjectsContains(tenant, slug string, wantPresent bool) error {
	code, doc, err := h.apiCall(http.MethodGet, "/api/v1/catalog/projects", tenant, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("list projects for %s: HTTP %d", tenant, code)
	}
	rawList, _ := doc["projects"].([]any)
	found := false
	for _, item := range rawList {
		m, _ := item.(map[string]any)
		if m["slug"] == slug {
			found = true
			break
		}
	}
	if found != wantPresent {
		return fmt.Errorf("tenant %s projects contains %q = %v, want %v (all=%v)", tenant, slug, found, wantPresent, rawList)
	}
	return nil
}

func (h *realHarness) tenantCreatesProviderRoute(tenant, alias, provider, model string) error {
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/catalog/provider-routes", tenant, map[string]any{
		"alias":        alias,
		"provider":     provider,
		"model":        model,
		"billing_mode": "local",
		"priority":     1,
		"enabled":      true,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create provider route for %s: HTTP %d (%v)", tenant, code, doc)
	}
	return nil
}

func (h *realHarness) assertEgressRoutesToBackend(ctx context.Context, alias, tenant, wantBackend, wantModel string) error {
	h.llmHitsMu.Lock()
	clear(h.llmHits)
	h.llmHitsMu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.egressSrv.URL+egress.GatewayChatPath,
		strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hello %s"}]}`, alias, tenant)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(egress.DefaultIdentityHeader, "worker-1")
	req.Header.Set("Authorization", "Bearer "+h.tokens[tenant])
	resp, err := h.egressSrv.Client().Do(req)
	if err != nil {
		return err
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("egress gateway request for %s alias %q returned HTTP %d: %s", tenant, alias, resp.StatusCode, string(raw))
	}
	h.llmHitsMu.Lock()
	gotModel := h.llmHits[wantBackend]
	allHits := fmt.Sprintf("%v", h.llmHits)
	h.llmHitsMu.Unlock()
	if gotModel != wantModel {
		return fmt.Errorf("tenant %s alias %q expected backend %q model %q, got hits %s", tenant, alias, wantBackend, wantModel, allHits)
	}
	return nil
}

// XDG ao config.yml steps

func (h *realHarness) givenXDGConfig(url, tenant, listen string) error {
	if h.tmpDir == "" {
		var err error
		h.tmpDir, err = os.MkdirTemp("", "ao-godog-cli-*")
		if err != nil {
			return err
		}
	}
	h.xdgDir = filepath.Join(h.tmpDir, "xdg")
	h.homeDir = filepath.Join(h.tmpDir, "home")
	if err := os.MkdirAll(filepath.Join(h.xdgDir, "ao"), 0o750); err != nil {
		return err
	}
	if err := os.MkdirAll(h.homeDir, 0o750); err != nil {
		return err
	}
	yamlCfg := fmt.Sprintf("control_plane_url: %s\ntenant: %s\ntelemetry:\n  listen: %s\n", url, tenant, listen)
	return os.WriteFile(filepath.Join(h.xdgDir, "ao", "config.yml"), []byte(yamlCfg), 0o600)
}

func (h *realHarness) runAOCommand(ctx context.Context, cmdLine, envKV string) error {
	parts := strings.Fields(cmdLine)
	if len(parts) == 0 || parts[0] != "ao" {
		return fmt.Errorf("expected command starting with 'ao', got %q", cmdLine)
	}
	envMap := map[string]string{
		"XDG_CONFIG_HOME": h.xdgDir,
		"HOME":            h.homeDir,
	}
	if envKV != "" {
		k, v, ok := strings.Cut(envKV, "=")
		if !ok {
			return fmt.Errorf("invalid env override %q", envKV)
		}
		envMap[k] = strings.Trim(v, `"`)
	}
	var stdout, stderr bytes.Buffer
	rc := aocli.Run(ctx, parts[1:], aocli.Options{
		Env:    func(k string) string { return envMap[k] },
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if rc != aocli.ExitOK {
		return fmt.Errorf("ao %v failed (rc=%d): stderr=%s", parts[1:], rc, stderr.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		return fmt.Errorf("decode ao output JSON: %w (out=%s)", err, stdout.String())
	}
	h.lastConfig = doc
	return nil
}

func (h *realHarness) assertResolvedField(key, want string) error {
	got, _ := h.lastConfig[key].(string)
	if got != want {
		return fmt.Errorf("resolved %s = %q, want %q (doc=%v)", key, got, want, h.lastConfig)
	}
	return nil
}

func (h *realHarness) assertResolvedTelemetryField(key, want string) error {
	tel, _ := h.lastConfig["telemetry"].(map[string]any)
	got, _ := tel[key].(string)
	if got != want {
		return fmt.Errorf("resolved telemetry.%s = %q, want %q (doc=%v)", key, got, want, h.lastConfig)
	}
	return nil
}

// Pre-HTTP in-process install steps

func (h *realHarness) givenFreshUnbootstrappedDB(ctx context.Context) error {
	if h.tmpDir == "" {
		var err error
		h.tmpDir, err = os.MkdirTemp("", "ao-godog-install-*")
		if err != nil {
			return err
		}
	}
	var err error
	h.installTarget, err = provisionFreshInstallTarget(ctx, h.tmpDir)
	return err
}

func (h *realHarness) assertBootstrapFailsClosed(ctx context.Context) error {
	st, err := store.Open(ctx, h.installTarget.storeConfig())
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	_, verifyErr := admin.VerifyBootstrapped(ctx, st)
	if !domain.IsCode(verifyErr, domain.ErrCodeFailedPrecondition) {
		return fmt.Errorf("expected ErrCodeFailedPrecondition on unbootstrapped DB, got %v", verifyErr)
	}
	return nil
}

func (h *realHarness) runInProcessInstall(ctx context.Context, tenantID, issuer, subject string) error {
	var stdout, stderr bytes.Buffer
	args := append(h.installTarget.installArgs(),
		"-tenant-id", tenantID,
		"-admin-issuer", issuer,
		"-admin-subject", subject,
		"-json",
	)
	return admin.RunInstall(ctx, args, &stdout, &stderr)
}

func (h *realHarness) assertBootstrapSucceeds(ctx context.Context, wantTenant string) error {
	st, err := store.Open(ctx, h.installTarget.storeConfig())
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	got, err := admin.VerifyBootstrapped(ctx, st)
	if err != nil {
		return fmt.Errorf("VerifyBootstrapped: %w", err)
	}
	if string(got.ID) != wantTenant || !got.IsPlatformAdmin || got.Status != domain.TenantStatusActive {
		return fmt.Errorf("unexpected platform admin tenant: %+v", got)
	}
	return nil
}

func (h *realHarness) assertSecondInstallConflicts(ctx context.Context, tenantID string) error {
	var stdout, stderr bytes.Buffer
	args := append(h.installTarget.installArgs(), "-tenant-id", tenantID)
	err := admin.RunInstall(ctx, args, &stdout, &stderr)
	if !domain.IsCode(err, domain.ErrCodeConflict) {
		return fmt.Errorf("expected ErrCodeConflict on second install, got %v", err)
	}
	return nil
}

func InitializeScenario(sc *godog.ScenarioContext) {
	h := newRealHarness()
	sc.After(func(ctx context.Context, _ *godog.Scenario, _ error) (context.Context, error) {
		h.cleanup()
		return ctx, nil
	})

	sc.Step(`^a real multi-tenant control plane with isolated tenants "([^"]*)" and "([^"]*)"$`, h.setupMultiTenantControlPlane)
	sc.Step(`^tenant "([^"]*)" creates project "([^"]*)" via the Control API$`, h.tenantCreatesProject)
	sc.Step(`^tenant "([^"]*)" registers repository "([^"]*)" in project "([^"]*)" via the Control API$`, h.tenantRegistersRepository)
	sc.Step(`^ForgeSync runs a live tenant-catalog poll for tenant "([^"]*)"$`, h.forgeSyncPollsTenant)
	sc.Step(`^ForgeSync polls repository "([^"]*)"$`, h.assertForgeSyncPolled)
	sc.Step(`^ForgeSync does not poll repository "([^"]*)"$`, h.assertForgeSyncDidNotPoll)
	sc.Step(`^tenant "([^"]*)" configures WorkClass "([^"]*)" with extra protected path "([^"]*)" via the Control API$`, h.tenantConfiguresWorkClassProtectedPath)
	sc.Step(`^live WorkClass policy evaluation for tenant "([^"]*)" blocks diff path "([^"]*)" on "([^"]*)"$`, h.assertWorkClassBlocksPath)
	sc.Step(`^live WorkClass policy evaluation for tenant "([^"]*)" allows diff path "([^"]*)" on "([^"]*)"$`, h.assertWorkClassAllowsPath)
	sc.Step(`^tenant "([^"]*)" sets an exhausted monthly quota of ([0-9.]+) USD via the Control API$`, h.tenantSetsExhaustedMonthlyQuota)
	sc.Step(`^listing projects via the Control API for tenant "([^"]*)" includes "([^"]*)"$`, func(tenant, slug string) error {
		return h.assertListProjectsContains(tenant, slug, true)
	})
	sc.Step(`^listing projects via the Control API for tenant "([^"]*)" does not include "([^"]*)"$`, func(tenant, slug string) error {
		return h.assertListProjectsContains(tenant, slug, false)
	})
	sc.Step(`^live workstream spawn admission for tenant "([^"]*)" is blocked with reason "([^"]*)"$`, h.assertWorkstreamSpawnBlockedByQuota)
	sc.Step(`^live workstream spawn admission for tenant "([^"]*)" is allowed$`, h.assertWorkstreamSpawnAllowed)
	sc.Step(`^tenant "([^"]*)" creates a provider route for alias "([^"]*)" targeting provider "([^"]*)" model "([^"]*)" via the Control API$`, h.tenantCreatesProviderRoute)
	sc.Step(`^live egress LLM routing for alias "([^"]*)" by tenant "([^"]*)" hits backend "([^"]*)" with model "([^"]*)"$`, h.assertEgressRoutesToBackend)

	sc.Step(`^an XDG ao config\.yml with control_plane_url "([^"]*)", tenant "([^"]*)", and telemetry listen "([^"]*)"$`, h.givenXDGConfig)
	sc.Step(`^I run "([^"]*)" with no URL or tenant flags$`, func(ctx context.Context, cmdLine string) error {
		return h.runAOCommand(ctx, cmdLine, "")
	})
	sc.Step(`^I run "([^"]*)" with env ([A-Z0-9_]+="[^"]*")$`, h.runAOCommand)
	sc.Step(`^the resolved ao config has control_plane_url "([^"]*)"$`, func(want string) error {
		return h.assertResolvedField("control_plane_url", want)
	})
	sc.Step(`^the resolved ao config has tenant "([^"]*)"$`, func(want string) error {
		return h.assertResolvedField("tenant", want)
	})
	sc.Step(`^the resolved ao config has telemetry proxy_url "([^"]*)"$`, func(want string) error {
		return h.assertResolvedTelemetryField("proxy_url", want)
	})

	sc.Step(`^a fresh unbootstrapped control-plane database$`, h.givenFreshUnbootstrappedDB)
	sc.Step(`^verifying control-plane bootstrap fails closed$`, h.assertBootstrapFailsClosed)
	sc.Step(`^I run in-process ao-control install for platform tenant "([^"]*)" with admin issuer "([^"]*)" and subject "([^"]*)"$`, h.runInProcessInstall)
	sc.Step(`^verifying control-plane bootstrap succeeds with platform admin tenant "([^"]*)"$`, h.assertBootstrapSucceeds)
	sc.Step(`^running in-process ao-control install again for tenant "([^"]*)" fails with conflict$`, h.assertSecondInstallConflicts)

	registerExtendedSteps(sc, h)
}
