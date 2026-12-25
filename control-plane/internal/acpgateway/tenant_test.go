package acpgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

func TestTokenIntrospector_TenantResolutionAndFailClosed(t *testing.T) {
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != tokenIntrospectPath {
			http.NotFound(w, r)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		switch req.Token {
		case "tok-tenant-a":
			_ = json.NewEncoder(w).Encode(TokenGrant{
				TenantID: "tenant-a",
				Job:      "ONS-1",
				Attempt:  1,
				Flow:     "acp",
			})
		case "tok-empty-tenant":
			_ = json.NewEncoder(w).Encode(TokenGrant{
				Job:     "ONS-2",
				Attempt: 1,
				Flow:    "acp",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(cp.Close)

	// 1. Single-tenant mode defaults empty tenant_id to "default".
	st, err := NewTokenIntrospector(cp.URL, "cp-secret", nil, cp.Client())
	if err != nil {
		t.Fatal(err)
	}
	grant, err := st.Introspect(t.Context(), "tok-empty-tenant")
	if err != nil || grant == nil || grant.TenantID != DefaultTenantID {
		t.Fatalf("single-tenant empty grant = (%+v, %v), want tenant %q", grant, err, DefaultTenantID)
	}
	grantA, err := st.Introspect(t.Context(), "tok-tenant-a")
	if err != nil || grantA == nil || grantA.TenantID != "tenant-a" {
		t.Fatalf("single-tenant explicit grant = (%+v, %v), want tenant-a", grantA, err)
	}

	// Custom DefaultTenantID when MultiTenant == false.
	st.SetTenantConfig(false, "custom-default")
	grantCustom, err := st.Introspect(t.Context(), "tok-empty-tenant")
	if err != nil || grantCustom == nil || grantCustom.TenantID != "custom-default" {
		t.Fatalf("custom default grant = (%+v, %v), want custom-default", grantCustom, err)
	}

	// 2. Multi-tenant mode fails closed on empty tenant_id and passes explicit tenant_id.
	mt, err := NewTokenIntrospector(cp.URL, "cp-secret", nil, cp.Client())
	if err != nil {
		t.Fatal(err)
	}
	mt.SetTenantConfig(true, DefaultTenantID)

	gotEmpty, err := mt.Introspect(t.Context(), "tok-empty-tenant")
	if !errors.Is(err, ErrMissingTenantID) || gotEmpty != nil {
		t.Fatalf("multi-tenant empty grant = (%+v, %v), want (nil, ErrMissingTenantID)", gotEmpty, err)
	}
	gotA, err := mt.Introspect(t.Context(), "tok-tenant-a")
	if err != nil || gotA == nil || gotA.TenantID != "tenant-a" {
		t.Fatalf("multi-tenant explicit grant = (%+v, %v), want tenant-a", gotA, err)
	}
}

type tenantCaptureDriver struct {
	mu               sync.Mutex
	seenPrincipal    PrincipalContext
	seenCtxTenantID  string
	startedCallCount int
}

func (d *tenantCaptureDriver) Name() string                    { return "tenant-capture" }
func (d *tenantCaptureDriver) ValidateAgent(AgentConfig) error { return nil }
func (d *tenantCaptureDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	d.mu.Lock()
	d.seenPrincipal = opts.Principal
	d.seenCtxTenantID = TenantIDFromContext(ctx)
	d.startedCallCount++
	d.mu.Unlock()
	return &tenantCaptureAgentSession{}, nil
}

type tenantCaptureAgentSession struct{}

func (s *tenantCaptureAgentSession) Initialize(context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion: 1,
		AgentCapabilities: acpclient.AgentCapabilities{
			MCPCapabilities: acpclient.MCPCapabilities{HTTP: true},
		},
	}, nil
}
func (s *tenantCaptureAgentSession) NewSession(context.Context, acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	return acpclient.SessionInfo{SessionID: "sess-tenant-1"}, nil
}
func (s *tenantCaptureAgentSession) SetModel(context.Context, string, string) error { return nil }
func (s *tenantCaptureAgentSession) SetConfigOption(context.Context, string, string, string) ([]acpclient.ConfigOption, error) {
	return nil, nil
}
func (s *tenantCaptureAgentSession) StartPrompt(context.Context, acpclient.PromptRequest, acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	ch := make(chan acpclient.PromptOutcome, 1)
	ch <- acpclient.PromptOutcome{Result: acpclient.PromptResult{StopReason: "end_turn"}}
	return ch, nil
}
func (s *tenantCaptureAgentSession) Prompt(context.Context, acpclient.PromptRequest, acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	return acpclient.PromptResult{StopReason: "end_turn"}, nil
}
func (s *tenantCaptureAgentSession) Cancel(string) error                        { return nil }
func (s *tenantCaptureAgentSession) CloseSession(context.Context, string) error { return nil }
func (s *tenantCaptureAgentSession) PID() int                                   { return 0 }
func (s *tenantCaptureAgentSession) DeniedRequests() int64                      { return 0 }
func (s *tenantCaptureAgentSession) AllowedRequests() int64                     { return 0 }
func (s *tenantCaptureAgentSession) Close() error                               { return nil }
func (s *tenantCaptureAgentSession) Stop() error                                { return nil }

func TestGateway_MultiTenantSandboxAndSessionPropagation(t *testing.T) {
	const controlToken = "ctrl-secret-mt"

	introspect := startMockTokenIntrospect(t, controlToken, map[string]TokenGrant{
		"tok-tenant-a": {
			TenantID: "tenant-a",
			Job:      "JOB-1",
			Attempt:  1,
			Flow:     "sandbox",
		},
		"tok-tenant-b": {
			TenantID: "tenant-b",
			Job:      "JOB-1",
			Attempt:  1,
			Flow:     "sandbox",
		},
		"tok-no-tenant": {
			Job:     "JOB-2",
			Attempt: 1,
			Flow:    "sandbox",
		},
	})

	drv := &tenantCaptureDriver{}
	drivers := DefaultDrivers()
	drivers.Register(drv)

	pol := &Policy{
		Version:       1,
		DefaultPolicy: "default",
		Agents: map[string]AgentConfig{
			"capture": {
				Provider:    "capture-prov",
				Adapter:     AdapterTypePiHTTP,
				Driver:      "tenant-capture",
				BillingMode: BillingModeAPI,
				Models:      []string{"m1"},
			},
		},
		Policies: map[string]PolicyTarget{
			"default": {Agent: "capture", Model: "m1"},
		},
	}

	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         introspect.URL,
		ControlToken:            controlToken,
		ControlPlaneHTTPClient:  introspect.Client(),
		AllowLoopbackSandboxURL: true,
		MultiTenant:             true,
	}, nil)
	if err != nil {
		t.Fatalf("New gateway: %v", err)
	}
	t.Cleanup(gw.Close)

	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)

	// 1. Sandbox register with token lacking tenant_id fails closed 403.
	regEmptyBody, _ := json.Marshal(registerSandboxRequest{
		DispatchID:   "disp-2",
		JobID:        "JOB-2",
		Attempt:      1,
		EndpointURL:  "http://127.0.0.1:47800/mcp",
		SandboxToken: "sbx-tok-2",
	})
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+PathSandboxRegister, bytes.NewReader(regEmptyBody))
	req.Header.Set("Authorization", "Bearer tok-no-tenant")
	req.Header.Set("Content-Type", "application/json")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("missing tenant sandbox register status = %d, want 403", resp.StatusCode)
	}

	// 2. Sandbox tunnel with token lacking tenant_id fails closed 403.
	tunReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+PathSandboxTunnel+"?dispatch_id=disp-2&job_id=JOB-2&attempt=1", nil)
	tunReq.Header.Set("Upgrade", TunnelProtocol)
	tunReq.Header.Set(DefaultIdentityHeader, "worker-1")
	tunReq.Header.Set(HeaderSandboxToken, "sbx-tok-2")
	tunReq.Header.Set("Authorization", "Bearer tok-no-tenant")
	tunResp, err := srv.Client().Do(tunReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = tunResp.Body.Close()
	if tunResp.StatusCode != http.StatusForbidden {
		t.Fatalf("missing tenant sandbox tunnel status = %d, want 403", tunResp.StatusCode)
	}

	// 3. Sandbox register with tenant-a token rejecting spoofed req.TenantID ("tenant-b") -> 403.
	spoofBody, _ := json.Marshal(registerSandboxRequest{
		TenantID:     "tenant-b",
		DispatchID:   "disp-1",
		JobID:        "JOB-1",
		Attempt:      1,
		EndpointURL:  "http://127.0.0.1:47800/mcp",
		SandboxToken: "sbx-tok-1",
	})
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+PathSandboxRegister, bytes.NewReader(spoofBody))
	req.Header.Set("Authorization", "Bearer tok-tenant-a")
	req.Header.Set("Content-Type", "application/json")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("spoofed tenant sandbox register status = %d, want 403", resp.StatusCode)
	}

	// 4. Valid sandbox register with tenant-a token succeeds (201) and binds tenant-a.
	regBody, _ := json.Marshal(registerSandboxRequest{
		DispatchID:   "disp-1",
		JobID:        "JOB-1",
		Attempt:      1,
		EndpointURL:  "http://127.0.0.1:47800/mcp",
		SandboxToken: "sbx-tok-1",
	})
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+PathSandboxRegister, bytes.NewReader(regBody))
	req.Header.Set("Authorization", "Bearer tok-tenant-a")
	req.Header.Set("Content-Type", "application/json")
	resp, err = srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var regRes map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&regRes)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || regRes["tenant_id"] != "tenant-a" {
		t.Fatalf("tenant-a sandbox register = %d %+v, want 201 tenant-a", resp.StatusCode, regRes)
	}

	// 5. Cross-tenant DELETE from tenant-b is refused 403 and leaves tenant-a's sandbox intact.
	delReq, _ := http.NewRequestWithContext(t.Context(), http.MethodDelete, srv.URL+PathSandboxRegister+"?dispatch_id=disp-1&job_id=JOB-1&attempt=1", nil)
	delReq.Header.Set("Authorization", "Bearer tok-tenant-b")
	delResp, err := srv.Client().Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant delete status = %d, want 403", delResp.StatusCode)
	}

	// 6. Cross-tenant /v1/acp/session header (tenant-b) against tenant-a's sandbox is refused 403
	//    and detaches the lease without purging tenant-a's sandbox.
	sessURL := srv.URL + PathACPSession + "?dispatch_id=disp-1&job_id=JOB-1&attempt=1"
	hdrB := http.Header{
		"Authorization": {"Bearer " + controlToken},
		HeaderTenantID:  {"tenant-b"},
	}
	_, err = DialSession(t.Context(), sessURL, hdrB, nil)
	var refused *SessionRefusedError
	if !errors.As(err, &refused) || refused.Status != http.StatusForbidden {
		t.Fatalf("cross-tenant session dial = %v, want 403 SessionRefusedError", err)
	}

	// 7. Opening /v1/acp/session with matching tenant-a (or inheriting from verified lease)
	//    succeeds and propagates tenant-a into DriverStartOptions.Principal.TenantID and ctx.
	hdrA := http.Header{
		"Authorization": {"Bearer " + controlToken},
	}
	sc, err := DialSession(t.Context(), sessURL, hdrA, nil)
	if err != nil {
		t.Fatalf("DialSession tenant-a: %v", err)
	}
	_, _ = sc.Conn.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize"}` + "\n"))
	line, err := sc.Reader.ReadString('\n')
	if err != nil || !strings.Contains(line, `"protocolVersion"`) {
		t.Fatalf("initialize response = %q err=%v", line, err)
	}
	_ = sc.Close()

	drv.mu.Lock()
	gotPrincipalTenant := drv.seenPrincipal.TenantID
	gotCtxTenant := drv.seenCtxTenantID
	drv.mu.Unlock()
	if gotPrincipalTenant != "tenant-a" || gotCtxTenant != "tenant-a" {
		t.Fatalf("session tenant propagation: principal=%q ctx=%q, want tenant-a", gotPrincipalTenant, gotCtxTenant)
	}

	// 8. OTLP event attributes carry tenant.id when TenantID is set.
	exp := &otlpExporter{deployEnv: "test"}
	attrs := exp.eventAttrs(OTLPEvent{TenantID: "tenant-a", WorkstreamID: "ws-1", JobID: "JOB-1", Attempt: 1})
	foundTenantAttr := false
	for _, a := range attrs {
		if a.Key == "tenant.id" && a.Value.StringValue != nil && *a.Value.StringValue == "tenant-a" {
			foundTenantAttr = true
			break
		}
	}
	if !foundTenantAttr {
		t.Fatalf("OTLP eventAttrs missing tenant.id=tenant-a: %+v", attrs)
	}
}

func TestPrincipalContext_TenantValidationAndQueryParamIgnored(t *testing.T) {
	// Untrusted ?tenant_id= query param must never populate PrincipalContext.TenantID.
	req := httptest.NewRequest(http.MethodGet, "/v1/acp/session?tenant_id=forged-tenant", nil)
	pc := parsePrincipalContextFromRequest(req)
	if pc.TenantID != "" {
		t.Fatalf("query param populated TenantID = %q, want empty", pc.TenantID)
	}

	// Trusted header populates TenantID; context takes precedence over header.
	req.Header.Set(HeaderTenantID, "tenant-hdr")
	pc = parsePrincipalContextFromRequest(req)
	if pc.TenantID != "tenant-hdr" {
		t.Fatalf("header TenantID = %q, want tenant-hdr", pc.TenantID)
	}
	req = req.WithContext(ContextWithTenantID(req.Context(), "tenant-ctx"))
	pc = parsePrincipalContextFromRequest(req)
	if pc.TenantID != "tenant-ctx" {
		t.Fatalf("context TenantID = %q, want tenant-ctx", pc.TenantID)
	}

	// Invalid tenant_id fails Validate().
	if err := (PrincipalContext{TenantID: "../escape"}).Validate(); err == nil {
		t.Fatal("expected Validate() error for path-traversal tenant_id")
	}
	if err := (PrincipalContext{TenantID: "acme_corp-1.0"}).Validate(); err != nil {
		t.Fatalf("unexpected Validate() error for valid tenant_id: %v", err)
	}
}

func TestPiHTTPBuildEgressRequestSetsCanonicalTenantHeader(t *testing.T) {
	var (
		mu             sync.Mutex
		seenCanonical  string
		seenLegacy     string
		seenAuthHeader string
	)
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenCanonical = r.Header.Get("X-Tenant-ID")
		seenLegacy = r.Header.Get(HeaderTenantID)
		seenAuthHeader = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"test-model","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer egressSrv.Close()

	sess := &piHTTPSession{
		egressURL: egressSrv.URL,
		opts: DriverStartOptions{
			EgressToken: "internal-egress-tok",
			Principal: PrincipalContext{
				TenantID: "tenant-a",
			},
		},
	}
	req, err := sess.buildEgressRequest(t.Context(), "/v1/llm/chat/completions", []byte(`{}`))
	if err != nil {
		t.Fatalf("buildEgressRequest: %v", err)
	}
	if got := req.Header.Get("X-Tenant-ID"); got != "tenant-a" {
		t.Fatalf("buildEgressRequest X-Tenant-ID = %q, want tenant-a", got)
	}
	if got := req.Header.Get(HeaderTenantID); got != "tenant-a" {
		t.Fatalf("buildEgressRequest %s = %q, want tenant-a", HeaderTenantID, got)
	}

	resp, err := egressSrv.Client().Do(req)
	if err != nil {
		t.Fatalf("send egress request: %v", err)
	}
	_ = resp.Body.Close()

	mu.Lock()
	defer mu.Unlock()
	if seenCanonical != "tenant-a" || seenLegacy != "tenant-a" || seenAuthHeader != "Bearer internal-egress-tok" {
		t.Fatalf("egress received canonical=%q legacy=%q auth=%q, want tenant-a / tenant-a / Bearer internal-egress-tok",
			seenCanonical, seenLegacy, seenAuthHeader)
	}
}
