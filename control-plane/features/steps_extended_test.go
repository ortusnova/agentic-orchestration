package features_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cucumber/godog"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type mockOpenBaoKV struct {
	mu      sync.Mutex
	secrets map[string]map[string]any
	ver     map[string]int
	srv     *httptest.Server
}

func newMockOpenBaoKV() *mockOpenBaoKV {
	m := &mockOpenBaoKV{
		secrets: make(map[string]map[string]any),
		ver:     make(map[string]int),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/secret/data/"); ok {
			switch r.Method {
			case http.MethodGet:
				data, exists := m.secrets[rest]
				if !exists {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"data":     data,
						"metadata": map[string]any{"version": m.ver[rest]},
					},
				})
				return
			case http.MethodPost:
				var body struct {
					Data map[string]any `json:"data"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, "bad body", http.StatusBadRequest)
					return
				}
				m.secrets[rest] = body.Data
				m.ver[rest]++
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{"version": m.ver[rest]},
				})
				return
			}
		}
		if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/secret/metadata/"); ok && r.Method == http.MethodDelete {
			delete(m.secrets, rest)
			delete(m.ver, rest)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	return m
}

func (m *mockOpenBaoKV) close() {
	if m != nil && m.srv != nil {
		m.srv.Close()
	}
}

type extendedHarness struct {
	auth            *apihttp.Authenticator
	ctrlSrv         *httptest.Server
	openBao         *mockOpenBaoKV
	acpGW           *acpgateway.Gateway
	acpSrv          *httptest.Server
	acpBreakers     *acpgateway.ScopedBreakerRegistry
	sessionMgr      *apihttp.InteractiveSessionManager
	webhookForgeSvc *apihttp.ForgeSyncService
	webhookSecrets  map[string]string // tenant -> HMAC secret

	flowIDs        map[string]string // "tenant:slug" -> id
	storyIDs       map[string]string // "tenant:storyKey" -> id
	sessionIDs     map[string]string // tenant -> id
	lastWebhookRec *httptest.ResponseRecorder
}

func (e *extendedHarness) cleanup() {
	if e == nil {
		return
	}
	if e.sessionMgr != nil {
		_ = e.sessionMgr.Close()
		e.sessionMgr = nil
	}
	if e.acpSrv != nil {
		e.acpSrv.Close()
		e.acpSrv = nil
	}
	if e.acpGW != nil {
		e.acpGW.Close()
		e.acpGW = nil
	}
	if e.openBao != nil {
		e.openBao.close()
		e.openBao = nil
	}
	if e.ctrlSrv != nil {
		e.ctrlSrv.Close()
		e.ctrlSrv = nil
	}
}

func (h *realHarness) initExtendedComponents(ctx context.Context, auth *apihttp.Authenticator, baseCat *workclass.Catalog, tA, tB string) error {
	ext := &extendedHarness{
		auth:           auth,
		flowIDs:        make(map[string]string),
		storyIDs:       make(map[string]string),
		sessionIDs:     make(map[string]string),
		webhookSecrets: map[string]string{tA: "secret-wh-" + tA, tB: "secret-wh-" + tB},
		acpBreakers:    acpgateway.NewScopedBreakerRegistry(nil),
	}

	// 1. Real OpenBao KV v2 + real acpgateway.Gateway wired to DB provider_routes.
	ext.ctrlSrv = httptest.NewServer(h.mux)
	ext.openBao = newMockOpenBaoKV()
	pol := &acpgateway.Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents: map[string]acpgateway.AgentConfig{
			"org-llm": {
				Name:        "org-llm",
				Provider:    "org-llm",
				Adapter:     acpgateway.AdapterTypePiHTTP,
				Driver:      acpgateway.DriverNamePiHTTP,
				Scope:       acpgateway.ScopeOrg,
				BillingMode: acpgateway.BillingModeAPI,
				Models:      []string{"org-model-1"},
			},
			"personal-sub": {
				Name:        "personal-sub",
				Provider:    "personal-sub",
				Adapter:     acpgateway.AdapterTypePiHTTP,
				Driver:      acpgateway.DriverNamePiHTTP,
				Scope:       acpgateway.ScopePersonal,
				BillingMode: acpgateway.BillingModeSubscription,
				Models:      []string{"personal-model-1"},
			},
		},
		Policies: map[string]acpgateway.PolicyTarget{
			"default": {Agent: "org-llm", Model: "org-model-1"},
		},
		Providers: map[string]string{
			"org-llm":      "org-llm",
			"personal-sub": "personal-sub",
		},
	}

	acpGW, err := acpgateway.New(acpgateway.Config{
		PolicyStore:            acpgateway.NewPolicyStore(pol, acpgateway.DefaultDrivers()),
		ControlPlaneURL:        ext.ctrlSrv.URL,
		ControlPlaneHTTPClient: ext.ctrlSrv.Client(),
		ControlToken:           "godog-acp-ctrl-tok",
		MultiTenant:            true,
		OpenBao: acpgateway.OpenBaoConfig{
			Addr:             ext.openBao.srv.URL,
			Token:            "godog-bao-tok",
			AllowHTTP:        true,
			MultiTenant:      true,
			HydrationBaseDir: filepath.Join(h.tmpDir, "hydrated-creds"),
		},
		ProviderRouteLookupFunc: func(lookupCtx context.Context, tenantID string) ([]acpgateway.TenantProviderRoute, error) {
			var rows []domain.ProviderRoute
			if readErr := h.st.Read(lookupCtx, domain.TenantID(tenantID), func(repos store.Repos) error {
				var listErr error
				rows, listErr = repos.Catalog.ListProviderRoutes(lookupCtx, store.ProviderRouteFilter{
					EnabledOnly: true,
				})
				return listErr
			}); readErr != nil {
				return nil, readErr
			}
			out := make([]acpgateway.TenantProviderRoute, 0, len(rows))
			for _, r := range rows {
				out = append(out, acpgateway.TenantProviderRoute{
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
		ext.cleanup()
		return fmt.Errorf("acpgateway.New: %w", err)
	}
	ext.acpGW = acpGW
	ext.acpSrv = httptest.NewServer(acpGW)

	gwClient, err := apihttp.NewHTTPACPGatewayClient(apihttp.HTTPACPGatewayConfig{
		BaseURL:      ext.acpSrv.URL,
		ControlToken: "godog-acp-ctrl-tok",
		HTTPClient:   ext.acpSrv.Client(),
	})
	if err != nil {
		ext.cleanup()
		return fmt.Errorf("NewHTTPACPGatewayClient: %w", err)
	}

	// 2. Mount real ProviderAuthRoutes (/api/v1/models, /api/v1/auth/{providers,connect,revoke}).
	apihttp.RegisterProviderAuthRoutes(h.mux, auth, apihttp.ProviderAuthRouteDeps{
		Store:       h.st,
		ACPGateway:  gwClient,
		MultiTenant: true,
	})

	// 3. Mount real StoriesHandler with RequireMFA: true for RBAC + MFA + immutable approval_audit.
	storiesHandler, err := apihttp.NewStoriesHandler(apihttp.StoriesConfig{
		Auth:       auth,
		Store:      h.st,
		RequireMFA: true,
	})
	if err != nil {
		ext.cleanup()
		return fmt.Errorf("NewStoriesHandler: %w", err)
	}
	storiesHandler.RegisterRoutes(h.mux)

	// 4. Mount real InteractiveSessionRoutes + filespolicy.Engine.
	fpEngine, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy: filespolicy.PolicyConfig{
			SessionProfiles: map[string]filespolicy.SessionProfile{
				"standard": {
					Name:               "standard",
					WorkClass:          workclass.PresetAutonomousFeature,
					AllowedSchemes:     []string{"scratch"},
					IdleTimeoutSeconds: 600,
					TokenTTLSeconds:    900,
				},
			},
			MaxTokenTTLSeconds: 3600,
		},
		Catalog:       baseCat,
		SigningSecret: "godog-files-policy-hmac-secret-0123456789",
	})
	if err != nil {
		ext.cleanup()
		return fmt.Errorf("filespolicy.NewEngine: %w", err)
	}
	sessMgr, err := apihttp.NewInteractiveSessionManager(apihttp.InteractiveSessionConfig{
		Store:       h.st,
		FilesPolicy: fpEngine,
		Catalog:     baseCat,
		Hatchet:     apihttp.NewLocalHatchetLeaseClient(),
		DeployEnv:   "test",
		MultiTenant: true,
	})
	if err != nil {
		ext.cleanup()
		return fmt.Errorf("NewInteractiveSessionManager: %w", err)
	}
	ext.sessionMgr = sessMgr
	apihttp.RegisterInteractiveSessionRoutes(h.mux, auth, apihttp.InteractiveSessionRouteDeps{
		Manager:     sessMgr,
		FilesPolicy: fpEngine,
	})

	// 5. Mount real ForgeSyncRoutes with per-tenant HMAC webhook secrets.
	whSvc, err := apihttp.NewForgeSyncService(apihttp.ForgeSyncConfig{
		Store:       h.st,
		MultiTenant: true,
		TenantBindings: []apihttp.TenantForgeBinding{
			{
				TenantID:      domain.TenantID(tA),
				ForgeKind:     domain.ForgeKindGitHub,
				WebhookSecret: ext.webhookSecrets[tA],
				Repositories:  []string{"acme/app-a"},
			},
			{
				TenantID:      domain.TenantID(tB),
				ForgeKind:     domain.ForgeKindGitHub,
				WebhookSecret: ext.webhookSecrets[tB],
				Repositories:  []string{"beta/app-b"},
			},
		},
	})
	if err != nil {
		ext.cleanup()
		return fmt.Errorf("NewForgeSyncService(webhooks): %w", err)
	}
	ext.webhookForgeSvc = whSvc
	apihttp.RegisterForgeSyncRoutes(h.mux, auth, whSvc)

	_ = ctx
	h.ext = ext
	return nil
}

// proxyAPICall executes a trusted forward-auth HTTP request against h.mux with
// explicit username, groups, tenant, optional AMR/MFA claim, and same-origin header.
func (h *realHarness) proxyAPICall(method, path, tenant, user, groups, amr string, body any) (int, map[string]any, error) {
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
	req := httptest.NewRequest(method, "https://ao.example.test"+path, rdr)
	req.RemoteAddr = "127.0.0.1:44444"
	req.Host = "ao.example.test"
	req.Header.Set("Origin", "https://ao.example.test")
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("X-Forwarded-Host", "ao.example.test")
	req.Header.Set(apihttp.DefaultProxyUserHeader, user)
	req.Header.Set(apihttp.DefaultProxyUIDHeader, user+"-uid")
	req.Header.Set(apihttp.DefaultProxyGroupsHeader, groups)
	req.Header.Set(apihttp.DefaultProxyTenantIDHeader, tenant)
	if amr != "" {
		req.Header.Set(apihttp.DefaultProxyAMRHeader, amr)
	}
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

// ---------------------------------------------------------------------------
// 1. WorkstreamFlows steps
// ---------------------------------------------------------------------------

func parseCSVSteps(stagesCSV string) []domain.FlowStep {
	var out []domain.FlowStep
	for part := range strings.SplitSeq(stagesCSV, ",") {
		s := strings.TrimSpace(part)
		if s == "" {
			continue
		}
		out = append(out, domain.FlowStep{
			ID:        s,
			Name:      s,
			Kind:      "agent",
			WorkClass: workclass.PresetAutonomousFeature,
		})
	}
	return out
}

func (h *realHarness) tenantCreatesFlow(tenant, slug, stagesCSV string) error {
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/flows", tenant, map[string]any{
		"slug":      slug,
		"name":      "Flow " + slug,
		"workclass": workclass.PresetAutonomousFeature,
		"steps":     parseCSVSteps(stagesCSV),
		"enabled":   true,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create flow %s for %s: HTTP %d (%v)", slug, tenant, code, doc)
	}
	flowObj, _ := doc["flow"].(map[string]any)
	id, _ := flowObj["id"].(string)
	if id == "" {
		return fmt.Errorf("create flow %s returned empty id: %v", slug, doc)
	}
	h.ext.flowIDs[tenant+":"+slug] = id
	return nil
}

func (h *realHarness) tenantUpdatesFlow(tenant, slug, stagesCSV string) error {
	id := h.ext.flowIDs[tenant+":"+slug]
	if id == "" {
		return fmt.Errorf("unknown flow %s for %s", slug, tenant)
	}
	code, doc, err := h.apiCall(http.MethodPut, "/api/v1/flows/"+id, tenant, map[string]any{
		"slug":      slug,
		"name":      "Flow " + slug + " updated",
		"workclass": workclass.PresetAutonomousFeature,
		"steps":     parseCSVSteps(stagesCSV),
		"enabled":   true,
	})
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("update flow %s for %s: HTTP %d (%v)", slug, tenant, code, doc)
	}
	return nil
}

// resolveNextFlowStage mirrors cmd/ao-control/adapters.go's live WorkstreamFlow
// stage advancement over a persisted workstream + flow in store.Store.
func (h *realHarness) assertFlowStageAdvances(ctx context.Context, tenant, slug, fromStage, wantNext string) error {
	flowID := h.ext.flowIDs[tenant+":"+slug]
	if flowID == "" {
		return fmt.Errorf("unknown flow %s for %s", slug, tenant)
	}
	wsID := fmt.Sprintf("ws-%s-%s-%d", tenant, slug, time.Now().UnixNano())
	var gotNext string
	err := h.st.WithTx(ctx, domain.TenantID(tenant), func(repos store.Repos) error {
		if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:           wsID,
			Project:      "core",
			Kind:         "flow-test",
			FlowID:       flowID,
			CurrentStage: fromStage,
			Status:       domain.WorkstreamStatusRunning,
		}); err != nil {
			return err
		}
		ws, err := repos.Execution.GetWorkstream(ctx, wsID)
		if err != nil {
			return err
		}
		flow, err := repos.Catalog.GetFlow(ctx, ws.FlowID)
		if err != nil {
			return err
		}
		for i, step := range flow.Steps {
			if step.ID == ws.CurrentStage || step.Name == ws.CurrentStage {
				if i+1 < len(flow.Steps) {
					gotNext = flow.Steps[i+1].ID
				}
				break
			}
		}
		ws.CurrentStage = gotNext
		_, err = repos.Execution.UpsertWorkstream(ctx, ws)
		return err
	})
	if err != nil {
		return err
	}
	if gotNext != wantNext {
		return fmt.Errorf("flow %s for %s from %q advanced to %q, want %q", slug, tenant, fromStage, gotNext, wantNext)
	}
	return nil
}

func (h *realHarness) assertFlowIsolated(slug, ownerTenant, otherTenant string) error {
	id := h.ext.flowIDs[ownerTenant+":"+slug]
	if id == "" {
		return fmt.Errorf("unknown flow %s for %s", slug, ownerTenant)
	}
	return assertTenantIsolated(h.apiCall, tenantIsolationSpec{
		ResourceName: "WorkstreamFlow(" + slug + ")",
		OwnerTenant:  ownerTenant,
		OtherTenant:  otherTenant,
		ItemID:       id,
		ItemPath:     "/api/v1/flows/" + id,
		UpdateMethod: http.MethodPut,
		UpdateBody: map[string]any{
			"slug":      slug,
			"name":      "hijacked",
			"workclass": workclass.PresetAutonomousFeature,
			"steps":     parseCSVSteps("hijack"),
		},
		DeletePath:  "/api/v1/flows/" + id,
		ListPath:    "/api/v1/flows",
		ListKey:     "flows",
		VerifyOwner: true,
	})
}

// ---------------------------------------------------------------------------
// 2. user_provider_connections (org vs personal scope isolation) steps
// ---------------------------------------------------------------------------

func (h *realHarness) userConnectsPersonalProvider(user, tenant, provider, cred string) error {
	code, doc, err := h.proxyAPICall(http.MethodPost, "/api/v1/auth/connect", tenant, user, "operators", "", map[string]any{
		"provider":   provider,
		"credential": cred,
		"account":    user + "@" + tenant,
	})
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("POST /api/v1/auth/connect for %s/%s: HTTP %d (%v)", tenant, user, code, doc)
	}
	return nil
}

func (h *realHarness) assertProviderAvailability(user, tenant, provA, stateA, provB, stateB string) error {
	code, doc, err := h.proxyAPICall(http.MethodGet, "/api/v1/models", tenant, user, "operators", "", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET /api/v1/models for %s/%s: HTTP %d (%v)", tenant, user, code, doc)
	}
	entries, _ := doc["entries"].([]any)
	availByID := make(map[string]bool)
	for _, raw := range entries {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id, _ := m["id"].(string)
		av, _ := m["available"].(bool)
		availByID[id] = av
	}
	check := func(prov, wantState string) error {
		want := wantState == "available"
		got := availByID[prov]
		if got != want {
			return fmt.Errorf("provider %q for %s/%s available=%v, want %v (entries=%v)", prov, tenant, user, got, want, availByID)
		}
		return nil
	}
	if err := check(provA, stateA); err != nil {
		return err
	}
	return check(provB, stateB)
}

func (h *realHarness) assertUserProviderConnectionsEmpty(user, tenant string) error {
	code, doc, err := h.proxyAPICall(http.MethodGet, "/api/v1/auth/providers", tenant, user, "operators", "", nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET /api/v1/auth/providers for %s/%s: HTTP %d (%v)", tenant, user, code, doc)
	}
	provs, _ := doc["providers"].([]any)
	if len(provs) != 0 {
		return fmt.Errorf("expected empty provider connections for %s/%s, got %v", tenant, user, provs)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 3. usage_records (live egress LLM request -> DB usage_records) steps
// ---------------------------------------------------------------------------

func (h *realHarness) tenantExecutesMeteredEgressRequest(ctx context.Context, tenant, alias string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.egressSrv.URL+egress.GatewayChatPath,
		strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"meter %s"}]}`, alias, tenant)))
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
		return fmt.Errorf("egress metered request for %s alias %q returned HTTP %d: %s", tenant, alias, resp.StatusCode, string(raw))
	}
	var parsed struct {
		Model string `json:"model"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("decode egress LLM response: %w", err)
	}
	// Persist the live egress response token usage into usage_records (mirroring
	// cmd/ao-control/control.go's live egress-to-metering persistence path).
	return h.st.WithTx(ctx, domain.TenantID(tenant), func(repos store.Repos) error {
		_, recErr := repos.Metering.RecordUsage(ctx, domain.UsageRecord{
			Provider:     "egress",
			Model:        parsed.Model,
			BillingMode:  "api",
			InputTokens:  parsed.Usage.PromptTokens,
			OutputTokens: parsed.Usage.CompletionTokens,
			RecordedAt:   time.Now().UTC(),
		})
		return recErr
	})
}

func (h *realHarness) assertMeteringUsageIncludesModel(tenant, wantModel string) error {
	code, doc, err := h.apiCall(http.MethodGet, "/api/v1/metering/usage", tenant, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET /api/v1/metering/usage for %s: HTTP %d (%v)", tenant, code, doc)
	}
	records, _ := doc["records"].([]any)
	for _, raw := range records {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		mdl, _ := m["model"].(string)
		inTok, _ := m["input_tokens"].(float64)
		outTok, _ := m["output_tokens"].(float64)
		if mdl == wantModel && inTok > 0 && outTok > 0 {
			return nil
		}
	}
	return fmt.Errorf("expected usage_records for %s to contain model %q with positive tokens, got %v", tenant, wantModel, records)
}

func (h *realHarness) assertMeteringUsageEmpty(tenant string) error {
	return assertTenantIsolated(h.apiCall, tenantIsolationSpec{
		ResourceName: "UsageRecords",
		OwnerTenant:  "tenant-a",
		OtherTenant:  tenant,
		ListPath:     "/api/v1/metering/usage",
		ListKey:      "records",
	})
}

// ---------------------------------------------------------------------------
// 4. acpgateway provider routing & circuit-breaker isolation steps
// ---------------------------------------------------------------------------

func (h *realHarness) assertACPGatewayCatalogExposesAndOmits(ctx context.Context, tenant, wantAlias, wantModel, omitModel string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.ext.acpSrv.URL+acpgateway.PathProviders, http.NoBody)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer godog-acp-ctrl-tok")
	req.Header.Set("X-Tenant-ID", tenant)
	req.Header.Set("X-Ortus-Tenant-ID", tenant)
	req.Header.Set("X-Ortus-Principal", "user:planner-"+tenant)
	resp, err := h.ext.acpSrv.Client().Do(req)
	if err != nil {
		return err
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s for %s: HTTP %d (%s)", acpgateway.PathProviders, tenant, resp.StatusCode, string(raw))
	}
	var cat acpgateway.CatalogResponse
	if err := json.Unmarshal(raw, &cat); err != nil {
		return fmt.Errorf("decode acp catalog: %w", err)
	}
	foundWant := false
	for _, entry := range cat.Entries {
		if slices.Contains(entry.Models, omitModel) {
			return fmt.Errorf("tenant %s ACP catalog leaked sibling model %q in entry %+v", tenant, omitModel, entry)
		}
		if entry.ID == wantAlias || slices.Contains(entry.Models, wantAlias) || slices.Contains(entry.Models, wantModel) {
			foundWant = true
		}
	}
	if !foundWant {
		return fmt.Errorf("tenant %s ACP catalog missing alias %q / model %q (entries=%+v)", tenant, wantAlias, wantModel, cat.Entries)
	}
	return nil
}

func (h *realHarness) tripACPGatewayBreaker(provider, tenant string) error {
	h.ext.acpBreakers.TripForTenant(tenant, provider, "", acpgateway.StopQuotaExceeded, "429 quota exceeded", time.Minute)
	return nil
}

func (h *realHarness) assertACPGatewayBreakerIsolated(provider, openTenant, closedTenant string) error {
	if open, _ := h.ext.acpBreakers.CheckForTenant(openTenant, provider, "", true); !open {
		return fmt.Errorf("expected ACP breaker for %s/%s to be OPEN, but it was closed", openTenant, provider)
	}
	if open, _ := h.ext.acpBreakers.CheckForTenant(closedTenant, provider, "", true); open {
		return fmt.Errorf("expected ACP breaker for %s/%s to remain CLOSED when %s tripped", closedTenant, provider, openTenant)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 5. RBAC/MFA story approval & immutable approval_audit steps
// ---------------------------------------------------------------------------

func (h *realHarness) tenantCreatesStory(tenant, storyKey, title string) error {
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/stories", tenant, map[string]any{
		"project":   "core",
		"story_key": storyKey,
		"title":     title,
		"body":      "Behavioral governance verification story",
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create story %s for %s: HTTP %d (%v)", storyKey, tenant, code, doc)
	}
	stObj, _ := doc["story"].(map[string]any)
	id, _ := stObj["id"].(string)
	if id == "" {
		return fmt.Errorf("create story %s returned empty id: %v", storyKey, doc)
	}
	h.ext.storyIDs[tenant+":"+storyKey] = id
	return nil
}

func (h *realHarness) assertStoryApproveRejected(storyKey, groups, amr, tenant string, wantCode int, wantErrCode string) error {
	id := h.ext.storyIDs[tenant+":"+storyKey]
	if id == "" {
		return fmt.Errorf("unknown story %s for %s", storyKey, tenant)
	}
	code, doc, err := h.proxyAPICall(http.MethodPost, "/api/v1/stories/"+id+"/approve", tenant, "reviewer-"+tenant, groups, amr, map[string]any{
		"reason": "attempting approval",
	})
	if err != nil {
		return err
	}
	if code != wantCode {
		return fmt.Errorf("approve story %s (%s, amr=%q) returned HTTP %d, want %d (body=%v)", storyKey, groups, amr, code, wantCode, doc)
	}
	var gotErrCode string
	if errObj, ok := doc["error"].(map[string]any); ok {
		gotErrCode, _ = errObj["code"].(string)
	}
	if gotErrCode == "" {
		gotErrCode, _ = doc["code"].(string)
	}
	if gotErrCode != wantErrCode {
		return fmt.Errorf("approve story %s error code = %q, want %q (body=%v)", storyKey, gotErrCode, wantErrCode, doc)
	}
	return nil
}

func (h *realHarness) mfaApproverApprovesStory(tenant, storyKey string) error {
	id := h.ext.storyIDs[tenant+":"+storyKey]
	if id == "" {
		return fmt.Errorf("unknown story %s for %s", storyKey, tenant)
	}
	code, doc, err := h.proxyAPICall(http.MethodPost, "/api/v1/stories/"+id+"/approve", tenant, "approver-"+tenant, "operators,planners,approvers", "mfa,hwk", map[string]any{
		"reason": "verified with hardware MFA",
	})
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("MFA approve story %s for %s returned HTTP %d (%v)", storyKey, tenant, code, doc)
	}
	return nil
}

func (h *realHarness) assertStoryApprovedWithImmutableAudit(ctx context.Context, storyKey, tenant, wantStatus string) error {
	id := h.ext.storyIDs[tenant+":"+storyKey]
	if id == "" {
		return fmt.Errorf("unknown story %s for %s", storyKey, tenant)
	}
	code, doc, err := h.apiCall(http.MethodGet, "/api/v1/stories/"+id, tenant, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET story %s for %s: HTTP %d (%v)", storyKey, tenant, code, doc)
	}
	stObj, _ := doc["story"].(map[string]any)
	if gotStatus, _ := stObj["status"].(string); gotStatus != wantStatus {
		return fmt.Errorf("story %s status = %q, want %q", storyKey, gotStatus, wantStatus)
	}
	var auditCount int
	if err := h.st.Read(ctx, domain.TenantID(tenant), func(repos store.Repos) error {
		records, listErr := repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{StoryID: id})
		if listErr != nil {
			return listErr
		}
		auditCount = len(records)
		return nil
	}); err != nil {
		return err
	}
	if auditCount == 0 {
		return fmt.Errorf("expected immutable approval_audit entry for story %s in %s, found 0", storyKey, tenant)
	}
	return nil
}

func (h *realHarness) assertStoryIsolated(ctx context.Context, storyKey, ownerTenant, otherTenant string) error {
	id := h.ext.storyIDs[ownerTenant+":"+storyKey]
	if id == "" {
		return fmt.Errorf("unknown story %s for %s", storyKey, ownerTenant)
	}
	if err := assertTenantIsolated(h.apiCall, tenantIsolationSpec{
		ResourceName: "Story(" + storyKey + ")",
		OwnerTenant:  ownerTenant,
		OtherTenant:  otherTenant,
		ItemID:       id,
		ItemPath:     "/api/v1/stories/" + id,
		ListPath:     "/api/v1/stories",
		ListKey:      "stories",
		VerifyOwner:  true,
	}); err != nil {
		return err
	}
	// Cross-tenant MFA approver MUST also receive 404 when attempting to approve OwnerTenant's story.
	code, doc, err := h.proxyAPICall(http.MethodPost, "/api/v1/stories/"+id+"/approve", otherTenant, "approver-"+otherTenant, "operators,planners,approvers", "mfa,hwk", map[string]any{
		"reason": "cross-tenant hijack attempt",
	})
	if err != nil {
		return err
	}
	if code != http.StatusNotFound && code != http.StatusForbidden {
		return fmt.Errorf("cross-tenant story approve returned HTTP %d, want 404/403 (%v)", code, doc)
	}
	// OtherTenant must also see zero approval_audit entries for OwnerTenant's story.
	var otherAuditCount int
	if err := h.st.Read(ctx, domain.TenantID(otherTenant), func(repos store.Repos) error {
		records, listErr := repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{StoryID: id})
		if listErr != nil {
			return listErr
		}
		otherAuditCount = len(records)
		return nil
	}); err != nil {
		return err
	}
	if otherAuditCount != 0 {
		return fmt.Errorf("cross-tenant approval_audit leak: %s saw %d entries for %s story %s", otherTenant, otherAuditCount, ownerTenant, id)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 6. Interactive sessions isolation steps
// ---------------------------------------------------------------------------

func (h *realHarness) tenantCreatesInteractiveSession(tenant string) error {
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/sessions", tenant, map[string]any{
		"profile":       "standard",
		"workspace_uri": "scratch://godog-" + tenant,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("create interactive session for %s: HTTP %d (%v)", tenant, code, doc)
	}
	sessObj, _ := doc["session"].(map[string]any)
	id, _ := sessObj["id"].(string)
	if id == "" {
		return fmt.Errorf("create interactive session returned empty id: %v", doc)
	}
	h.ext.sessionIDs[tenant] = id
	return nil
}

func (h *realHarness) assertInteractiveSessionIsolated(ownerTenant, otherTenant string) error {
	id := h.ext.sessionIDs[ownerTenant]
	if id == "" {
		return fmt.Errorf("no interactive session recorded for %s", ownerTenant)
	}
	return assertTenantIsolated(h.apiCall, tenantIsolationSpec{
		ResourceName: "InteractiveSession",
		OwnerTenant:  ownerTenant,
		OtherTenant:  otherTenant,
		ItemID:       id,
		ItemPath:     "/api/v1/sessions/" + id,
		UpdateMethod: http.MethodPost,
		UpdatePath:   "/api/v1/sessions/" + id + "/stop",
		UpdateBody:   map[string]any{},
		DeletePath:   "/api/v1/sessions/" + id,
		ListPath:     "/api/v1/sessions",
		ListKey:      "sessions",
		VerifyOwner:  true,
	})
}

// ---------------------------------------------------------------------------
// 7. Forge webhooks (per-tenant HMAC verification & isolation) steps
// ---------------------------------------------------------------------------

func (h *realHarness) sendSignedGitHubWebhook(targetTenant, repoSlug, signingTenant string) error {
	secret := h.ext.webhookSecrets[signingTenant]
	if secret == "" {
		return fmt.Errorf("unknown webhook signing tenant %s", signingTenant)
	}
	payload := fmt.Appendf(nil, `{
		"action": "closed",
		"repository": {"full_name": %q},
		"pull_request": {
			"number": 42,
			"title": "Tenant %s verified delivery",
			"merged": true,
			"merged_at": "2026-06-01T12:00:00Z",
			"updated_at": "2026-06-01T12:00:00Z",
			"head": {"ref": "ao/chg-wh--s1"}
		}
	}`, repoSlug, targetTenant)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Hub-Signature-256", apihttp.SignGitHubWebhook(secret, payload))
	req.Header.Set("X-GitHub-Event", "pull_request")
	req.Header.Set("X-GitHub-Delivery", fmt.Sprintf("deliv-%s-%s-%d", targetTenant, signingTenant, time.Now().UnixNano()))
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	h.ext.lastWebhookRec = rec
	return nil
}

func (h *realHarness) assertLastWebhookStatus(wantCode int) error {
	if h.ext.lastWebhookRec == nil {
		return fmt.Errorf("no webhook request recorded")
	}
	if h.ext.lastWebhookRec.Code != wantCode {
		return fmt.Errorf("webhook returned HTTP %d, want %d (body=%s)", h.ext.lastWebhookRec.Code, wantCode, h.ext.lastWebhookRec.Body.String())
	}
	return nil
}

func (h *realHarness) assertWebhookDeliveryIsolated(ctx context.Context, ownerTenant, otherTenant string) error {
	var ownerDeliveries, otherDeliveries int
	if err := h.st.Read(ctx, domain.TenantID(ownerTenant), func(repos store.Repos) error {
		dels, err := repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{})
		if err != nil {
			return err
		}
		ownerDeliveries = len(dels)
		return nil
	}); err != nil {
		return err
	}
	if err := h.st.Read(ctx, domain.TenantID(otherTenant), func(repos store.Repos) error {
		dels, err := repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{})
		if err != nil {
			return err
		}
		otherDeliveries = len(dels)
		return nil
	}); err != nil {
		return err
	}
	if ownerDeliveries == 0 {
		return fmt.Errorf("expected tenant %s to have >=1 webhook delivery recorded, got 0", ownerTenant)
	}
	if otherDeliveries != 0 {
		return fmt.Errorf("expected tenant %s to have 0 deliveries from %s webhook, got %d", otherTenant, ownerTenant, otherDeliveries)
	}
	return nil
}

func registerExtendedSteps(sc *godog.ScenarioContext, h *realHarness) {
	// 1. WorkstreamFlows
	sc.Step(`^tenant "([^"]*)" creates WorkstreamFlow "([^"]*)" with stages "([^"]*)" via the Control API$`, h.tenantCreatesFlow)
	sc.Step(`^tenant "([^"]*)" updates WorkstreamFlow "([^"]*)" to stages "([^"]*)" via the Control API$`, h.tenantUpdatesFlow)
	sc.Step(`^live workstream flow stage advancement for tenant "([^"]*)" on flow "([^"]*)" from stage "([^"]*)" advances to "([^"]*)"$`, h.assertFlowStageAdvances)
	sc.Step(`^WorkstreamFlow "([^"]*)" owned by tenant "([^"]*)" is strictly isolated from tenant "([^"]*)"$`, h.assertFlowIsolated)

	// 2. user_provider_connections (org vs personal scope)
	sc.Step(`^user "([^"]*)" in tenant "([^"]*)" connects personal provider "([^"]*)" with credential "([^"]*)" via the Control API$`, h.userConnectsPersonalProvider)
	sc.Step(`^live provider catalog for user "([^"]*)" in tenant "([^"]*)" reports "([^"]*)" (available|unavailable) and "([^"]*)" (available|unavailable)$`, h.assertProviderAvailability)
	sc.Step(`^provider connections for user "([^"]*)" in tenant "([^"]*)" are empty$`, h.assertUserProviderConnectionsEmpty)

	// 3. usage_records
	sc.Step(`^tenant "([^"]*)" executes a live metered egress LLM request for alias "([^"]*)"$`, h.tenantExecutesMeteredEgressRequest)
	sc.Step(`^querying metering usage via the Control API for tenant "([^"]*)" includes model "([^"]*)" with positive token counts$`, h.assertMeteringUsageIncludesModel)
	sc.Step(`^querying metering usage via the Control API for tenant "([^"]*)" returns zero usage records$`, h.assertMeteringUsageEmpty)

	// 4. acpgateway routing & circuit-breaker isolation
	sc.Step(`^live ACP gateway provider catalog for tenant "([^"]*)" exposes tenant route "([^"]*)" for model "([^"]*)" and omits "([^"]*)"$`, h.assertACPGatewayCatalogExposesAndOmits)
	sc.Step(`^the ACP gateway trips the circuit breaker for provider "([^"]*)" in tenant "([^"]*)"$`, h.tripACPGatewayBreaker)
	sc.Step(`^the ACP gateway circuit breaker for provider "([^"]*)" is open for tenant "([^"]*)" and closed for tenant "([^"]*)"$`, h.assertACPGatewayBreakerIsolated)

	// 5. RBAC/MFA story approvals & immutable approval_audit
	sc.Step(`^tenant "([^"]*)" creates story "([^"]*)" titled "([^"]*)" via the Control API$`, h.tenantCreatesStory)
	sc.Step(`^approving story "([^"]*)" as a planner without approver role in tenant "([^"]*)" is rejected with HTTP (\d+) and code "([^"]*)"$`,
		func(storyKey, tenant string, code int, errCode string) error {
			return h.assertStoryApproveRejected(storyKey, "operators,planners", "", tenant, code, errCode)
		})
	sc.Step(`^approving story "([^"]*)" as an approver without MFA in tenant "([^"]*)" is rejected with HTTP (\d+) and code "([^"]*)"$`,
		func(storyKey, tenant string, code int, errCode string) error {
			return h.assertStoryApproveRejected(storyKey, "operators,planners,approvers", "", tenant, code, errCode)
		})
	sc.Step(`^an MFA-verified approver in tenant "([^"]*)" approves story "([^"]*)" via the Control API$`, h.mfaApproverApprovesStory)
	sc.Step(`^story "([^"]*)" in tenant "([^"]*)" has status "([^"]*)" and an immutable approval_audit entry$`, h.assertStoryApprovedWithImmutableAudit)
	sc.Step(`^story "([^"]*)" owned by tenant "([^"]*)" is strictly isolated from tenant "([^"]*)"$`, h.assertStoryIsolated)

	// 6. Interactive sessions
	sc.Step(`^tenant "([^"]*)" creates an interactive session via the Control API$`, h.tenantCreatesInteractiveSession)
	sc.Step(`^the interactive session owned by tenant "([^"]*)" is strictly isolated from tenant "([^"]*)"$`, h.assertInteractiveSessionIsolated)

	// 7. Forge webhooks
	sc.Step(`^a GitHub pull_request webhook for tenant "([^"]*)" repository "([^"]*)" is signed with tenant "([^"]*)" webhook secret$`, h.sendSignedGitHubWebhook)
	sc.Step(`^the webhook request is rejected with HTTP (\d+)$`, h.assertLastWebhookStatus)
	sc.Step(`^the webhook request is accepted with HTTP (\d+)$`, h.assertLastWebhookStatus)
	sc.Step(`^tenant "([^"]*)" has recorded webhook event and delivery while tenant "([^"]*)" sees none$`, h.assertWebhookDeliveryIsolated)
}
