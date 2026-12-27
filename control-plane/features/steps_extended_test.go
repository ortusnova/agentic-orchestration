package features_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cucumber/godog"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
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
	acpEgressSrv    *httptest.Server
	acpSandboxSrv   *httptest.Server
	acpGW           *acpgateway.Gateway
	acpSrv          *httptest.Server
	acpDispatchSeq  atomic.Uint64
	sessionMgr      *apihttp.InteractiveSessionManager
	webhookForgeSvc *apihttp.ForgeSyncService
	webhookSecrets  map[string]string // tenant -> HMAC secret

	flowIDs            map[string]string // "tenant:slug" -> id
	storyIDs           map[string]string // "tenant:storyKey" -> id
	sessionIDs         map[string]string // tenant -> id
	lastGateAdvanceErr error
	lastWebhookRec     *httptest.ResponseRecorder
	lastWebhookID      string
	lastWebhookRepo    string
	lastWebhookBody    []byte
}

func (e *extendedHarness) cleanup() {
	e.cleanupContext(context.Background())
}

func (e *extendedHarness) cleanupContext(ctx context.Context) {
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
		e.acpGW.CloseContext(ctx)
		e.acpGW = nil
	}
	if e.acpSandboxSrv != nil {
		e.acpSandboxSrv.Close()
		e.acpSandboxSrv = nil
	}
	if e.acpEgressSrv != nil {
		e.acpEgressSrv.Close()
		e.acpEgressSrv = nil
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
	}

	// 1. Real OpenBao KV v2 + real acpgateway.Gateway wired to DB provider_routes
	//    and a live upstream LLM egress stub for real PiHTTPDriver breaker trips.
	ext.ctrlSrv = httptest.NewServer(h.mux)
	ext.openBao = newMockOpenBaoKV()
	ext.acpEgressSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		w.Header().Set("Content-Type", "application/json")
		if bytes.Contains(raw, []byte("trigger-429")) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded"}}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"chat-acp-1","model":"org-model-1","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"healthy-ok"}}],"usage":{"prompt_tokens":5,"completion_tokens":3}}`)
	}))
	ext.acpSandboxSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": "2024-11-05",
					"capabilities":    map[string]any{},
					"serverInfo":      map[string]any{"name": "godog-sandbox", "version": "1.0"},
				},
			})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"tools": []any{}},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{},
			})
		}
	}))

	pol := &acpgateway.Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents: map[string]acpgateway.AgentConfig{
			"org-llm": {
				Name:        "org-llm",
				Provider:    "org-llm",
				Adapter:     acpgateway.AdapterTypePiHTTP,
				Driver:      acpgateway.DriverNamePiHTTP,
				Protocol:    "openai-chat",
				Scope:       acpgateway.ScopeOrg,
				BillingMode: acpgateway.BillingModeAPI,
				Models:      []string{"org-model-1"},
			},
			"personal-sub": {
				Name:        "personal-sub",
				Provider:    "personal-sub",
				Adapter:     acpgateway.AdapterTypePiHTTP,
				Driver:      acpgateway.DriverNamePiHTTP,
				Protocol:    "openai-chat",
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

	acpGW, err := acpgateway.NewContext(ctx, acpgateway.Config{
		PolicyStore:             acpgateway.NewPolicyStore(pol, acpgateway.DefaultDrivers()),
		ControlPlaneURL:         ext.ctrlSrv.URL,
		ControlPlaneHTTPClient:  ext.ctrlSrv.Client(),
		ControlToken:            secret.New("godog-acp-ctrl-tok"),
		AllowLoopbackSandboxURL: true,
		EgressURL:               ext.acpEgressSrv.URL + "/v1/llm",
		EgressToken:             secret.New("godog-acp-egress-tok"),
		EgressHTTPClient:        ext.acpEgressSrv.Client(),
		OpenBao: acpgateway.OpenBaoConfig{
			Addr:             ext.openBao.srv.URL,
			Token:            secret.New("godog-bao-tok"),
			AllowHTTP:        true,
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
		ext.cleanupContext(ctx)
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
		ext.cleanupContext(ctx)
		return fmt.Errorf("NewHTTPACPGatewayClient: %w", err)
	}

	// 2. Mount real ProviderAuthRoutes (/api/v1/models, /api/v1/auth/{providers,connect,revoke}).
	apihttp.RegisterProviderAuthRoutes(h.mux, auth, apihttp.ProviderAuthRouteDeps{
		Store:      h.st,
		ACPGateway: gwClient,
	})

	// 3. Mount real StoriesHandler with RequireMFA: true for RBAC + MFA + immutable approval_audit.
	storiesHandler, err := apihttp.NewStoriesHandler(apihttp.StoriesConfig{
		Auth:       auth,
		Store:      h.st,
		RequireMFA: true,
	})
	if err != nil {
		ext.cleanupContext(ctx)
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
		ext.cleanupContext(ctx)
		return fmt.Errorf("filespolicy.NewEngine: %w", err)
	}
	sessMgr, err := apihttp.NewInteractiveSessionManager(apihttp.InteractiveSessionConfig{
		Store:       h.st,
		FilesPolicy: fpEngine,
		Catalog:     baseCat,
		Hatchet:     apihttp.NewLocalHatchetLeaseClient(),
		DeployEnv:   "test",
	})
	if err != nil {
		ext.cleanupContext(ctx)
		return fmt.Errorf("NewInteractiveSessionManager: %w", err)
	}
	ext.sessionMgr = sessMgr
	apihttp.RegisterInteractiveSessionRoutes(h.mux, auth, apihttp.InteractiveSessionRouteDeps{
		Manager:     sessMgr,
		FilesPolicy: fpEngine,
	})

	// 5. Mount real ForgeSyncRoutes with per-tenant HMAC webhook secrets.
	whSvc, err := apihttp.NewForgeSyncService(apihttp.ForgeSyncConfig{
		Store: h.st,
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
		ext.cleanupContext(ctx)
		return fmt.Errorf("NewForgeSyncService(webhooks): %w", err)
	}
	ext.webhookForgeSvc = whSvc
	apihttp.RegisterForgeSyncRoutes(h.mux, auth, whSvc)

	// 6. Mount real AORoutes (/api/ao/*) with GoalGateService and live
	//    OnGateResolved -> GoalGateService.AdvanceWorkstreamOnGateResolved wiring.
	goalGateSvc := service.NewGoalGateService(h.st)
	apihttp.RegisterAORoutes(h.mux, auth, apihttp.AORouteDeps{
		Store:                  h.st,
		GoalGateService:        goalGateSvc,
		RequireMFAForApprovals: true,
		OnGateResolved: func(cbCtx context.Context, res store.GateResolution) {
			p, ok := apihttp.PrincipalFromContext(cbCtx)
			if !ok || p.TenantID.IsEmpty() {
				ext.lastGateAdvanceErr = fmt.Errorf("missing verified principal tenant in OnGateResolved callback")
				return
			}
			ext.lastGateAdvanceErr = goalGateSvc.AdvanceWorkstreamOnGateResolved(cbCtx, p.TenantID, res)
		},
	})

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
// 1. WorkstreamFlows steps (real CatalogService CRUD + two-tenant RLS isolation)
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

func (h *realHarness) assertFlowStages(slug, tenant, wantStagesCSV string) error {
	id := h.ext.flowIDs[tenant+":"+slug]
	if id == "" {
		return fmt.Errorf("unknown flow %s for %s", slug, tenant)
	}
	code, doc, err := h.apiCall(http.MethodGet, "/api/v1/flows/"+id, tenant, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("GET /api/v1/flows/%s for %s: HTTP %d (%v)", id, tenant, code, doc)
	}
	flowObj, _ := doc["flow"].(map[string]any)
	rawSteps, _ := flowObj["steps"].([]any)
	got := make([]string, 0, len(rawSteps))
	for _, s := range rawSteps {
		m, _ := s.(map[string]any)
		if sid, _ := m["id"].(string); sid != "" {
			got = append(got, sid)
		}
	}
	if strings.Join(got, ",") != wantStagesCSV {
		return fmt.Errorf("flow %s for %s stages = %q, want %q", slug, tenant, strings.Join(got, ","), wantStagesCSV)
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

func (h *realHarness) seedFlowWorkstreamWithGate(ctx context.Context, tenant, wsID, flowSlug, stage, gateID string) error {
	flowID := h.ext.flowIDs[tenant+":"+flowSlug]
	if flowID == "" {
		return fmt.Errorf("unknown flow %s for %s", flowSlug, tenant)
	}
	return h.st.WithTx(ctx, domain.TenantID(tenant), func(repos store.Repos) error {
		if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:           domain.WorkstreamID(wsID),
			FlowID:       domain.FlowID(flowID),
			CurrentStage: stage,
			Status:       domain.WorkstreamStatusRunning,
			Project:      "core",
		}); err != nil {
			return err
		}
		_, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-" + gateID,
			Kind:         domain.AttentionKindHITLGate,
			Title:        "Gate for " + wsID,
			DecisionMode: domain.DecisionModeRuntimeHITL,
			GateID:       gateID,
			WorkstreamID: domain.WorkstreamID(wsID),
			Project:      "core",
		})
		return err
	})
}

func (h *realHarness) assertGateApprovalRejected(gateID, tenant string, wantCode int) error {
	code, doc, err := h.proxyAPICall(
		http.MethodPost,
		"/api/ao/gates/"+gateID+"/decision",
		tenant,
		"approver-"+tenant,
		"operators,approvers",
		"pwd,mfa",
		map[string]any{
			"decision": "approve",
			"reason":   "cross-tenant probe",
		},
	)
	if err != nil {
		return err
	}
	if code != wantCode {
		return fmt.Errorf("POST /api/ao/gates/%s/decision as %s returned HTTP %d, want %d (%v)", gateID, tenant, code, wantCode, doc)
	}
	return nil
}

func (h *realHarness) mfaApproverApprovesGate(tenant, gateID string) error {
	h.ext.lastGateAdvanceErr = nil
	code, doc, err := h.proxyAPICall(
		http.MethodPost,
		"/api/ao/gates/"+gateID+"/decision",
		tenant,
		"approver-"+tenant,
		"operators,approvers",
		"pwd,mfa",
		map[string]any{
			"decision": "approve",
			"reason":   "verified stage approval",
		},
	)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("POST /api/ao/gates/%s/decision for %s returned HTTP %d (%v)", gateID, tenant, code, doc)
	}
	if h.ext.lastGateAdvanceErr != nil {
		return fmt.Errorf("OnGateResolved failed for gate %s (%s): %w", gateID, tenant, h.ext.lastGateAdvanceErr)
	}
	return nil
}

func (h *realHarness) assertWorkstreamStageAndAttempts(ctx context.Context, wsID, tenant, wantStage, wantStatus string, wantMinAttempts int, exactAttempts bool) error {
	return h.st.Read(ctx, domain.TenantID(tenant), func(repos store.Repos) error {
		ws, err := repos.Execution.GetWorkstream(ctx, wsID)
		if err != nil {
			return err
		}
		if ws.CurrentStage != wantStage || string(ws.Status) != wantStatus {
			return fmt.Errorf("workstream %s (%s) = stage %q status %q, want stage %q status %q",
				wsID, tenant, ws.CurrentStage, ws.Status, wantStage, wantStatus)
		}
		attempts, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: wsID})
		if err != nil {
			return err
		}
		if exactAttempts {
			if len(attempts) != wantMinAttempts {
				return fmt.Errorf("workstream %s (%s) execution attempts = %d, want %d", wsID, tenant, len(attempts), wantMinAttempts)
			}
			return nil
		}
		if len(attempts) < wantMinAttempts {
			return fmt.Errorf("workstream %s (%s) execution attempts = %d, want >= %d", wsID, tenant, len(attempts), wantMinAttempts)
		}
		latest := attempts[0]
		for _, att := range attempts[1:] {
			if att.AttemptNumber > latest.AttemptNumber {
				latest = att
			}
		}
		if gotStage, _ := latest.Metadata["current_stage"].(string); gotStage != wantStage {
			return fmt.Errorf("workstream %s (%s) queued attempt current_stage = %q, want %q", wsID, tenant, gotStage, wantStage)
		}
		return nil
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
// 3. usage_records (real egress.Gate metering -> CatalogService.RecordUsage)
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

	// Read the tokens parsed and metered by real egress.Gate (zero response JSON
	// parsing in test code) and record them via the real Control API metering route.
	snap := h.egressGate.UsageSnapshotForTenant(tenant, "", "")
	jobUsage, ok := snap.Jobs["job-"+tenant]
	if !ok || jobUsage.TotalTokens == 0 {
		return fmt.Errorf("egress.Gate did not meter tokens for tenant %s (snapshot=%+v)", tenant, snap.Jobs)
	}
	h.llmHitsMu.Lock()
	var meteredModel string
	for _, mdl := range h.llmHits {
		if mdl != "" {
			meteredModel = mdl
			break
		}
	}
	h.llmHitsMu.Unlock()
	if meteredModel == "" {
		meteredModel = alias
	}
	code, doc, err := h.apiCall(http.MethodPost, "/api/v1/metering/usage", tenant, map[string]any{
		"provider":      "egress",
		"model":         meteredModel,
		"billing_mode":  "api",
		"input_tokens":  jobUsage.InputTokens,
		"output_tokens": jobUsage.OutputTokens,
	})
	if err != nil {
		return err
	}
	if code != http.StatusCreated && code != http.StatusOK {
		return fmt.Errorf("POST /api/v1/metering/usage for %s: HTTP %d (%v)", tenant, code, doc)
	}
	return nil
}

func (h *realHarness) assertLiveEgressMeteringIsolated(ownerTenant, otherTenant string) error {
	ownerSnap := h.egressGate.UsageSnapshotForTenant(ownerTenant, "", "")
	ownerJob := ownerSnap.Jobs["job-"+ownerTenant]
	if ownerJob.InputTokens <= 0 || ownerJob.OutputTokens <= 0 {
		return fmt.Errorf("expected positive egress.Gate metered tokens for %s, got %+v", ownerTenant, ownerSnap.Jobs)
	}
	otherSnap := h.egressGate.UsageSnapshotForTenant(otherTenant, "", "")
	if len(otherSnap.Jobs) != 0 {
		return fmt.Errorf("expected zero egress.Gate metered jobs for %s, got %+v", otherTenant, otherSnap.Jobs)
	}
	return nil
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

func (h *realHarness) assertMeteringUsageIsolated(otherTenant, ownerTenant string) error {
	return assertTenantIsolated(h.apiCall, tenantIsolationSpec{
		ResourceName: "UsageRecords",
		OwnerTenant:  ownerTenant,
		OtherTenant:  otherTenant,
		ListPath:     "/api/v1/metering/usage",
		ListKey:      "records",
	})
}

// ---------------------------------------------------------------------------
// 4. acpgateway provider routing & real circuit-breaker isolation steps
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

func (h *realHarness) registerACPSandbox(ctx context.Context, tenant string) (dispatchID, jobID string, err error) {
	seq := h.ext.acpDispatchSeq.Add(1)
	dispatchID = fmt.Sprintf("godog-disp-%s-%d", tenant, seq)
	jobID = fmt.Sprintf("JOB-%s-%d", tenant, seq)
	payload, err := json.Marshal(map[string]any{
		"dispatch_id":   dispatchID,
		"job_id":        jobID,
		"attempt":       1,
		"tenant_id":     tenant,
		"endpoint_url":  h.ext.acpSandboxSrv.URL,
		"sandbox_token": "sbx-tok-" + dispatchID,
		"ttl_seconds":   120,
	})
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.ext.acpSrv.URL+acpgateway.PathSandboxRegister, bytes.NewReader(payload))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Authorization", "Bearer godog-acp-ctrl-tok")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Tenant-ID", tenant)
	resp, err := h.ext.acpSrv.Client().Do(req)
	if err != nil {
		return "", "", err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", "", fmt.Errorf("POST %s for %s: HTTP %d (%s)", acpgateway.PathSandboxRegister, tenant, resp.StatusCode, string(body))
	}
	return dispatchID, jobID, nil
}

func writeACPRPC(conn *acpgateway.SessionConn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = conn.Conn.Write(append(b, '\n'))
	return err
}

func readACPRPCUntil(conn *acpgateway.SessionConn, match func(string) bool) (string, error) {
	var sb strings.Builder
	for {
		line, err := conn.Reader.ReadString('\n')
		if len(line) > 0 {
			sb.WriteString(line)
			if match(line) {
				return sb.String(), nil
			}
		}
		if err != nil {
			return sb.String(), err
		}
	}
}

func (h *realHarness) tripRealACPGatewayBreakerVia429(ctx context.Context, tenant, provider string) error {
	dispatchID, jobID, err := h.registerACPSandbox(ctx, tenant)
	if err != nil {
		return err
	}
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := acpgateway.DialSession(dialCtx, h.ext.acpSrv.URL+acpgateway.PathACPSession, http.Header{
		"Authorization":             {"Bearer godog-acp-ctrl-tok"},
		"X-Tenant-ID":               {tenant},
		acpgateway.HeaderDispatchID: {dispatchID},
		acpgateway.HeaderJobID:      {jobID},
		acpgateway.HeaderAttempt:    {"1"},
		acpgateway.HeaderPrincipal:  {"user:planner-" + tenant},
		acpgateway.HeaderProvider:   {provider},
	}, nil)
	if err != nil {
		return fmt.Errorf("DialSession(%s, %s): %w", tenant, provider, err)
	}
	defer func() { _ = conn.Close() }()

	if err := writeACPRPC(conn, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": 1},
	}); err != nil {
		return err
	}
	if _, err := readACPRPCUntil(conn, func(s string) bool { return strings.Contains(s, `"id":1`) }); err != nil {
		return fmt.Errorf("acp initialize(%s): %w", tenant, err)
	}
	if err := writeACPRPC(conn, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/new",
		"params": map[string]any{"cwd": acpgateway.GuestWorkspace},
	}); err != nil {
		return err
	}
	newOut, err := readACPRPCUntil(conn, func(s string) bool { return strings.Contains(s, `"id":2`) })
	if err != nil {
		return fmt.Errorf("acp session/new(%s): %w", tenant, err)
	}
	var newResp struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	for line := range strings.SplitSeq(strings.TrimSpace(newOut), "\n") {
		if strings.Contains(line, `"id":2`) {
			_ = json.Unmarshal([]byte(line), &newResp)
		}
	}
	if newResp.Result.SessionID == "" {
		return fmt.Errorf("acp session/new(%s) missing sessionId: %s", tenant, newOut)
	}

	// Send prompt triggering real HTTP 429 from acpEgressSrv -> PiHTTPDriver -> ErrQuotaExceeded -> internal breaker trip.
	if err := writeACPRPC(conn, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": newResp.Result.SessionID, "text": "please trigger-429"},
	}); err != nil {
		return err
	}
	fbOut, err := readACPRPCUntil(conn, func(s string) bool { return strings.Contains(s, `"gateway/fallback"`) })
	if err != nil && !strings.Contains(fbOut, `"gateway/fallback"`) {
		return fmt.Errorf("expected gateway/fallback notification on 429 for %s, got (%q, %v)", tenant, fbOut, err)
	}
	if !strings.Contains(fbOut, acpgateway.StopQuotaExceeded) {
		return fmt.Errorf("expected stop_cause %q in fallback notification for %s, got %s", acpgateway.StopQuotaExceeded, tenant, fbOut)
	}
	return nil
}

func (h *realHarness) fetchACPStatus(ctx context.Context, tenant string) (acpgateway.StatusResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.ext.acpSrv.URL+acpgateway.PathACPStatus+"?tenant_id="+tenant, http.NoBody)
	if err != nil {
		return acpgateway.StatusResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer godog-acp-ctrl-tok")
	resp, err := h.ext.acpSrv.Client().Do(req)
	if err != nil {
		return acpgateway.StatusResponse{}, err
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return acpgateway.StatusResponse{}, fmt.Errorf("GET %s?tenant_id=%s: HTTP %d (%s)", acpgateway.PathACPStatus, tenant, resp.StatusCode, string(raw))
	}
	var st acpgateway.StatusResponse
	if err := json.Unmarshal(raw, &st); err != nil {
		return acpgateway.StatusResponse{}, err
	}
	return st, nil
}

func (h *realHarness) assertLiveACPGatewayStatusBreakers(ctx context.Context, openTenant, closedTenant string) error {
	stOpen, err := h.fetchACPStatus(ctx, openTenant)
	if err != nil {
		return err
	}
	foundOpen := false
	for _, b := range stOpen.ScopedBreakers {
		if b.State == acpgateway.BreakerStateOpen && b.StopCause == acpgateway.StopQuotaExceeded {
			foundOpen = true
			break
		}
	}
	if !foundOpen {
		return fmt.Errorf("expected open quota_exceeded breaker in /v1/acp/status for %s, got %+v", openTenant, stOpen.ScopedBreakers)
	}

	stClosed, err := h.fetchACPStatus(ctx, closedTenant)
	if err != nil {
		return err
	}
	for k, b := range stClosed.ScopedBreakers {
		if b.State == acpgateway.BreakerStateOpen {
			return fmt.Errorf("expected zero open breakers in /v1/acp/status for %s, got %s=%+v", closedTenant, k, b)
		}
	}
	return nil
}

func (h *realHarness) assertLiveACPSessionFastFailAndSiblingSuccess(ctx context.Context, blockedTenant, healthyTenant string) error {
	// 1. Blocked tenant MUST fast-fail with HTTP 503 and X-ACP-Stop-Cause: quota_exceeded.
	dispA, jobA, err := h.registerACPSandbox(ctx, blockedTenant)
	if err != nil {
		return err
	}
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, dialErr := acpgateway.DialSession(dialCtx, h.ext.acpSrv.URL+acpgateway.PathACPSession, http.Header{
		"Authorization":             {"Bearer godog-acp-ctrl-tok"},
		"X-Tenant-ID":               {blockedTenant},
		acpgateway.HeaderDispatchID: {dispA},
		acpgateway.HeaderJobID:      {jobA},
		acpgateway.HeaderAttempt:    {"1"},
		acpgateway.HeaderPrincipal:  {"user:planner-" + blockedTenant},
		acpgateway.HeaderProvider:   {"org-llm"},
	}, nil)
	ref, ok := errors.AsType[*acpgateway.SessionRefusedError](dialErr)
	if !ok || ref.Status != http.StatusServiceUnavailable {
		return fmt.Errorf("expected 503 SessionRefusedError for %s with open breaker, got %v", blockedTenant, dialErr)
	}
	if ref.Headers.Get(acpgateway.HeaderStopCause) != acpgateway.StopQuotaExceeded {
		return fmt.Errorf("expected %s=%q on 503 fast-fail for %s, got %q",
			acpgateway.HeaderStopCause, acpgateway.StopQuotaExceeded, blockedTenant, ref.Headers.Get(acpgateway.HeaderStopCause))
	}

	// 2. Healthy sibling tenant MUST connect and complete a live prompt turn cleanly!
	dispB, jobB, err := h.registerACPSandbox(ctx, healthyTenant)
	if err != nil {
		return err
	}
	connB, err := acpgateway.DialSession(dialCtx, h.ext.acpSrv.URL+acpgateway.PathACPSession, http.Header{
		"Authorization":             {"Bearer godog-acp-ctrl-tok"},
		"X-Tenant-ID":               {healthyTenant},
		acpgateway.HeaderDispatchID: {dispB},
		acpgateway.HeaderJobID:      {jobB},
		acpgateway.HeaderAttempt:    {"1"},
		acpgateway.HeaderPrincipal:  {"user:planner-" + healthyTenant},
		acpgateway.HeaderProvider:   {"org-llm"},
	}, nil)
	if err != nil {
		return fmt.Errorf("expected healthy sibling %s DialSession to succeed, got %v", healthyTenant, err)
	}
	defer func() { _ = connB.Close() }()

	if err := writeACPRPC(connB, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": 1},
	}); err != nil {
		return err
	}
	if _, err := readACPRPCUntil(connB, func(s string) bool { return strings.Contains(s, `"id":1`) }); err != nil {
		return fmt.Errorf("healthy sibling %s initialize failed: %w", healthyTenant, err)
	}
	if err := writeACPRPC(connB, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/new",
		"params": map[string]any{"cwd": acpgateway.GuestWorkspace},
	}); err != nil {
		return err
	}
	newOutB, err := readACPRPCUntil(connB, func(s string) bool { return strings.Contains(s, `"id":2`) })
	if err != nil {
		return fmt.Errorf("healthy sibling %s session/new failed: %w", healthyTenant, err)
	}
	var newRespB struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
	}
	for line := range strings.SplitSeq(strings.TrimSpace(newOutB), "\n") {
		if strings.Contains(line, `"id":2`) {
			_ = json.Unmarshal([]byte(line), &newRespB)
		}
	}
	if err := writeACPRPC(connB, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": newRespB.Result.SessionID, "text": "hello healthy sibling"},
	}); err != nil {
		return err
	}
	promptOutB, err := readACPRPCUntil(connB, func(s string) bool { return strings.Contains(s, `"id":3`) })
	if err != nil || !strings.Contains(promptOutB, `"end_turn"`) {
		return fmt.Errorf("healthy sibling %s prompt failed: out=%q err=%v", healthyTenant, promptOutB, err)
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
	// In PostgreSQL mode, directly verify the append-only immutability trigger rejects UPDATE and DELETE.
	if err := verifyPostgresApprovalAuditImmutable(ctx, h.runtimePostgresURL, tenant, id); err != nil {
		return err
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
// 7. Forge webhooks (per-tenant HMAC verification, forge_webhook_events & isolation)
// ---------------------------------------------------------------------------

func (h *realHarness) sendSignedGitHubWebhook(targetTenant, repoSlug, signingTenant string) error {
	secret := h.ext.webhookSecrets[signingTenant]
	if secret == "" {
		return fmt.Errorf("unknown webhook signing tenant %s", signingTenant)
	}
	deliveryID := fmt.Sprintf("deliv-%s-%s-%d", targetTenant, signingTenant, time.Now().UnixNano())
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
	req.Header.Set("X-GitHub-Delivery", deliveryID)
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	h.ext.lastWebhookRec = rec
	h.ext.lastWebhookID = deliveryID
	h.ext.lastWebhookRepo = repoSlug
	h.ext.lastWebhookBody = payload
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
	var ownerLastDeliv string
	var otherSyncStates int
	if err := h.st.Read(ctx, domain.TenantID(ownerTenant), func(repos store.Repos) error {
		dels, err := repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{})
		if err != nil {
			return err
		}
		ownerDeliveries = len(dels)
		st, err := repos.Forge.GetForgeSyncState(ctx, domain.ForgeKindGitHub, h.ext.lastWebhookRepo)
		if err != nil {
			return err
		}
		ownerLastDeliv = st.LastDeliveryID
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
		states, err := repos.Forge.ListForgeSyncStates(ctx, domain.ForgeKindGitHub, "")
		if err != nil {
			return err
		}
		otherSyncStates = len(states)
		return nil
	}); err != nil {
		return err
	}
	if ownerDeliveries == 0 {
		return fmt.Errorf("expected tenant %s to have >=1 webhook delivery recorded, got 0", ownerTenant)
	}
	if ownerLastDeliv != h.ext.lastWebhookID {
		return fmt.Errorf("expected tenant %s forge_sync_state last_webhook_delivery_id=%q, got %q", ownerTenant, h.ext.lastWebhookID, ownerLastDeliv)
	}
	if otherDeliveries != 0 || otherSyncStates != 0 {
		return fmt.Errorf("expected tenant %s to have 0 deliveries and 0 sync states from %s webhook, got deliveries=%d states=%d",
			otherTenant, ownerTenant, otherDeliveries, otherSyncStates)
	}

	// Prove forge_webhook_events persisted the delivery for ownerTenant by replaying
	// the exact delivery ID (must return HTTP 200 with duplicate=true, created_count=0).
	dupReq := httptest.NewRequest(http.MethodPost, "/api/v1/webhooks/github", bytes.NewReader(h.ext.lastWebhookBody))
	dupReq.Header.Set("Content-Type", "application/json")
	dupReq.Header.Set("X-Hub-Signature-256", apihttp.SignGitHubWebhook(h.ext.webhookSecrets[ownerTenant], h.ext.lastWebhookBody))
	dupReq.Header.Set("X-GitHub-Event", "pull_request")
	dupReq.Header.Set("X-GitHub-Delivery", h.ext.lastWebhookID)
	dupRec := httptest.NewRecorder()
	h.mux.ServeHTTP(dupRec, dupReq)
	var dupDoc map[string]any
	_ = json.Unmarshal(dupRec.Body.Bytes(), &dupDoc)
	if dupRec.Code != http.StatusOK || dupDoc["replayed"] != true || dupDoc["status"] != "duplicate" {
		return fmt.Errorf("expected forge_webhook_events duplicate replay to return HTTP 200 replayed=true status=duplicate, got %d (%v)", dupRec.Code, dupDoc)
	}

	// In PostgreSQL mode, directly verify forge_webhook_events RLS row counts under NOSUPERUSER NOBYPASSRLS.
	if h.runtimePostgresURL != "" {
		ownerEvents, err := countPostgresWebhookEvents(ctx, h.runtimePostgresURL, ownerTenant)
		if err != nil {
			return err
		}
		otherEvents, err := countPostgresWebhookEvents(ctx, h.runtimePostgresURL, otherTenant)
		if err != nil {
			return err
		}
		if ownerEvents != 1 || otherEvents != 0 {
			return fmt.Errorf("postgres forge_webhook_events RLS counts: owner(%s)=%d want 1, other(%s)=%d want 0",
				ownerTenant, ownerEvents, otherTenant, otherEvents)
		}
	}
	return nil
}

func registerExtendedSteps(sc *godog.ScenarioContext, h *realHarness) {
	// 1. WorkstreamFlows
	sc.Step(`^tenant "([^"]*)" creates WorkstreamFlow "([^"]*)" with stages "([^"]*)" via the Control API$`, h.tenantCreatesFlow)
	sc.Step(`^tenant "([^"]*)" updates WorkstreamFlow "([^"]*)" to stages "([^"]*)" via the Control API$`, h.tenantUpdatesFlow)
	sc.Step(`^reading WorkstreamFlow "([^"]*)" for tenant "([^"]*)" returns stages "([^"]*)"$`, h.assertFlowStages)
	sc.Step(`^tenant "([^"]*)" has running workstream "([^"]*)" on WorkstreamFlow "([^"]*)" at stage "([^"]*)" with pending gate "([^"]*)"$`, h.seedFlowWorkstreamWithGate)
	sc.Step(`^approving gate "([^"]*)" as an MFA-verified approver in tenant "([^"]*)" is rejected with HTTP (\d+)$`, h.assertGateApprovalRejected)
	sc.Step(`^an MFA-verified approver in tenant "([^"]*)" approves gate "([^"]*)" via the Control API$`, h.mfaApproverApprovesGate)
	sc.Step(`^live workstream "([^"]*)" in tenant "([^"]*)" advances to stage "([^"]*)" with status "([^"]*)" and queues an execution attempt$`,
		func(ctx context.Context, wsID, tenant, wantStage, wantStatus string) error {
			return h.assertWorkstreamStageAndAttempts(ctx, wsID, tenant, wantStage, wantStatus, 1, false)
		})
	sc.Step(`^live workstream "([^"]*)" in tenant "([^"]*)" remains at stage "([^"]*)" with status "([^"]*)" and (\d+) execution attempts$`,
		func(ctx context.Context, wsID, tenant, wantStage, wantStatus string, count int) error {
			return h.assertWorkstreamStageAndAttempts(ctx, wsID, tenant, wantStage, wantStatus, count, true)
		})
	sc.Step(`^WorkstreamFlow "([^"]*)" owned by tenant "([^"]*)" is strictly isolated from tenant "([^"]*)"$`, h.assertFlowIsolated)

	// 2. user_provider_connections (org vs personal scope)
	sc.Step(`^user "([^"]*)" in tenant "([^"]*)" connects personal provider "([^"]*)" with credential "([^"]*)" via the Control API$`, h.userConnectsPersonalProvider)
	sc.Step(`^live provider catalog for user "([^"]*)" in tenant "([^"]*)" reports "([^"]*)" (available|unavailable) and "([^"]*)" (available|unavailable)$`, h.assertProviderAvailability)
	sc.Step(`^provider connections for user "([^"]*)" in tenant "([^"]*)" are empty$`, h.assertUserProviderConnectionsEmpty)

	// 3. usage_records
	sc.Step(`^tenant "([^"]*)" executes a live metered egress LLM request for alias "([^"]*)"$`, h.tenantExecutesMeteredEgressRequest)
	sc.Step(`^live egress metering for tenant "([^"]*)" records positive tokens while tenant "([^"]*)" remains at zero$`, h.assertLiveEgressMeteringIsolated)
	sc.Step(`^querying metering usage via the Control API for tenant "([^"]*)" includes model "([^"]*)" with positive token counts$`, h.assertMeteringUsageIncludesModel)
	sc.Step(`^querying metering usage via the Control API for tenant "([^"]*)" is strictly isolated from tenant "([^"]*)"$`, h.assertMeteringUsageIsolated)

	// 4. acpgateway routing & real circuit-breaker isolation
	sc.Step(`^live ACP gateway provider catalog for tenant "([^"]*)" exposes tenant route "([^"]*)" for model "([^"]*)" and omits "([^"]*)"$`, h.assertACPGatewayCatalogExposesAndOmits)
	sc.Step(`^a live ACP gateway session for tenant "([^"]*)" on provider "([^"]*)" hits an upstream 429 quota error$`, h.tripRealACPGatewayBreakerVia429)
	sc.Step(`^live ACP gateway status reports an open breaker for tenant "([^"]*)" and no open breaker for tenant "([^"]*)"$`, h.assertLiveACPGatewayStatusBreakers)
	sc.Step(`^a subsequent live ACP gateway session for tenant "([^"]*)" fast-fails with HTTP 503 while tenant "([^"]*)" succeeds$`, h.assertLiveACPSessionFastFailAndSiblingSuccess)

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
