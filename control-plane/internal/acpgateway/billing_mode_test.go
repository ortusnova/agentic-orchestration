package acpgateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type stubCustomDriver struct {
	name    string
	usageFn func(prompt acpclient.PromptRequest) (rawUpdate json.RawMessage, replyText string)
}

func (d stubCustomDriver) Name() string                    { return d.name }
func (d stubCustomDriver) ValidateAgent(AgentConfig) error { return nil }
func (d stubCustomDriver) Start(_ context.Context, _ DriverStartOptions) (ACPAgentSession, error) {
	return &stubAgentSession{usageFn: d.usageFn}, nil
}

type stubAgentSession struct {
	usageFn func(prompt acpclient.PromptRequest) (rawUpdate json.RawMessage, replyText string)
}

func (s *stubAgentSession) Initialize(context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion: 1,
		AgentInfo:       acpclient.AgentInfo{Name: "stub", Version: "1"},
		AgentCapabilities: acpclient.AgentCapabilities{
			MCPCapabilities: acpclient.MCPCapabilities{HTTP: true},
		},
	}, nil
}

func (s *stubAgentSession) NewSession(context.Context, acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	return acpclient.SessionInfo{SessionID: "stub-sess-1"}, nil
}

func (s *stubAgentSession) SetModel(context.Context, string, string) error { return nil }
func (s *stubAgentSession) SetConfigOption(context.Context, string, string, string) ([]acpclient.ConfigOption, error) {
	return nil, nil
}
func (s *stubAgentSession) Cancel(string) error                        { return nil }
func (s *stubAgentSession) CloseSession(context.Context, string) error { return nil }
func (s *stubAgentSession) PID() int                                   { return 0 }
func (s *stubAgentSession) DeniedRequests() int64                      { return 0 }
func (s *stubAgentSession) AllowedRequests() int64                     { return 0 }
func (s *stubAgentSession) Close() error                               { return nil }
func (s *stubAgentSession) Stop() error                                { return nil }

func (s *stubAgentSession) StartPrompt(_ context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	ch := make(chan acpclient.PromptOutcome, 1)
	go func() {
		if onUpdate != nil && s.usageFn != nil {
			rawUsage, replyText := s.usageFn(req)
			if replyText != "" {
				chunkRaw, _ := json.Marshal(map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": replyText},
				})
				onUpdate(acpclient.SessionUpdate{
					SessionID: req.SessionID,
					Kind:      "agent_message_chunk",
					Content:   &acpclient.ContentBlock{Type: "text", Text: replyText},
					Raw:       chunkRaw,
				})
			}
			if len(rawUsage) > 0 {
				onUpdate(acpclient.SessionUpdate{
					SessionID: req.SessionID,
					Kind:      "usage_update",
					Raw:       rawUsage,
				})
			}
		}
		ch <- acpclient.PromptOutcome{Result: acpclient.PromptResult{StopReason: "end_turn"}}
	}()
	return ch, nil
}

func (s *stubAgentSession) Prompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	ch, err := s.StartPrompt(ctx, req, onUpdate)
	if err != nil {
		return acpclient.PromptResult{}, err
	}
	out := <-ch
	return out.Result, out.Err
}

func TestPolicyBillingModeSchemaDefaultsAndValidation(t *testing.T) {
	drivers := DefaultDrivers()
	drivers.Register(stubCustomDriver{name: "custom-api"})

	raw := `{
		"default_policy": "agy-default",
		"agents": {
			"agy": {
				"driver": "agy",
				"subscription_window": "5h",
				"estimated_window_tokens": 1500000,
				"account": "work-agy"
			},
			"agy-bare": {
				"driver": "agy"
			},
			"api-agent": {
				"driver": "custom-api",
				"billing_mode": "metered",
				"account": "api-org"
			},
			"local-agent": {
				"driver": "custom-api",
				"billing_mode": "local"
			},
			"default-custom": {
				"driver": "custom-api"
			}
		},
		"policies": {
			"agy-default": {
				"agent": "agy",
				"model": "gemini-2.5-pro"
			},
			"agy-bare-policy": {
				"agent": "agy-bare",
				"model": "gemini-2.5-pro"
			},
			"agy-override-account": {
				"agent": "agy",
				"model": "claude-sonnet-4",
				"account": "personal-agy",
				"subscription_window": "2h",
				"estimated_window_tokens": 500000
			},
			"api-policy": {
				"agent": "api-agent",
				"model": "claude-sonnet-4"
			},
			"local-policy": {
				"agent": "local-agent",
				"model": "qwen3-coder"
			},
			"custom-default-policy": {
				"agent": "default-custom",
				"model": "gpt-4.1"
			}
		},
		"rules": [
			{
				"name": "rule-legacy-metered",
				"match": {"role": "auditor"},
				"policy": "agy-default",
				"billing_mode": "metered"
			},
			{
				"name": "rule-switch-to-local-agent",
				"match": {"role": "local-override"},
				"policy": "agy-default",
				"agent": "local-agent"
			},
			{
				"name": "rule-switch-to-api-agent",
				"match": {"role": "api-override"},
				"policy": "agy-default",
				"agent": "api-agent"
			}
		]
	}`

	pol, err := ParsePolicy([]byte(raw), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	// agy defaults to "subscription" even when billing_mode is omitted.
	resBare, err := pol.Resolve(SessionContext{Policy: "agy-bare-policy"})
	if err != nil {
		t.Fatalf("Resolve(agy-bare-policy): %v", err)
	}
	if resBare.BillingMode != BillingModeSubscription {
		t.Fatalf("agy bare billing_mode = %q, want subscription", resBare.BillingMode)
	}

	// agy policy inherits agent's subscription_window, estimated_window_tokens, and account.
	resAgy, err := pol.Resolve(SessionContext{Policy: "agy-default"})
	if err != nil {
		t.Fatalf("Resolve(agy-default): %v", err)
	}
	if resAgy.BillingMode != BillingModeSubscription || resAgy.SubscriptionWindow != 5*time.Hour ||
		resAgy.EstimatedWindowTokens != 1500000 || resAgy.Account != "work-agy" {
		t.Fatalf("resolved agy-default = %+v", resAgy)
	}

	// Policy-level overrides beat agent-level settings.
	resOverride, err := pol.Resolve(SessionContext{Policy: "agy-override-account"})
	if err != nil {
		t.Fatalf("Resolve(agy-override-account): %v", err)
	}
	if resOverride.Account != "personal-agy" || resOverride.SubscriptionWindow != 2*time.Hour || resOverride.EstimatedWindowTokens != 500000 {
		t.Fatalf("resolved agy-override-account = %+v", resOverride)
	}

	// Legacy "metered" normalizes to "api" on agents and rules; custom non-agy defaults to "api".
	resAPI, err := pol.Resolve(SessionContext{Policy: "api-policy"})
	if err != nil || resAPI.BillingMode != BillingModeAPI || resAPI.Account != "api-org" {
		t.Fatalf("resolved api-policy = %+v, err=%v", resAPI, err)
	}
	resCustomDef, err := pol.Resolve(SessionContext{Policy: "custom-default-policy"})
	if err != nil || resCustomDef.BillingMode != BillingModeAPI {
		t.Fatalf("resolved custom-default-policy = %+v, err=%v", resCustomDef, err)
	}
	resLocal, err := pol.Resolve(SessionContext{Policy: "local-policy"})
	if err != nil || resLocal.BillingMode != BillingModeLocal {
		t.Fatalf("resolved local-policy = %+v, err=%v", resLocal, err)
	}
	resRule, err := pol.Resolve(SessionContext{Role: "auditor"})
	if err != nil || resRule.BillingMode != BillingModeAPI {
		t.Fatalf("resolved rule-legacy-metered = %+v, err=%v", resRule, err)
	}
	resSwitchedLocal, err := pol.Resolve(SessionContext{Role: "local-override"})
	if err != nil || resSwitchedLocal.BillingMode != BillingModeLocal || resSwitchedLocal.Account != "" || resSwitchedLocal.SubscriptionWindow != 0 {
		t.Fatalf("resolved rule-switch-to-local-agent = %+v, err=%v", resSwitchedLocal, err)
	}
	resSwitchedAPI, err := pol.Resolve(SessionContext{Role: "api-override"})
	if err != nil || resSwitchedAPI.BillingMode != BillingModeAPI || resSwitchedAPI.Account != "api-org" || resSwitchedAPI.SubscriptionWindow != 0 {
		t.Fatalf("resolved rule-switch-to-api-agent = %+v, err=%v", resSwitchedAPI, err)
	}

	invalidCases := []struct {
		name    string
		raw     string
		wantSub string
	}{
		{
			name:    "invalid_agent_billing_mode",
			raw:     `{"agents":{"agy":{"driver":"agy","billing_mode":"credits"}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "billing_mode",
		},
		{
			name:    "invalid_policy_billing_mode",
			raw:     `{"agents":{"agy":{"driver":"agy"}},"policies":{"default":{"agent":"agy","model":"m","billing_mode":"free"}}}`,
			wantSub: "billing_mode",
		},
		{
			name:    "zero_subscription_window",
			raw:     `{"agents":{"agy":{"driver":"agy","subscription_window":"0s"}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "positive duration",
		},
		{
			name:    "negative_estimated_window_tokens",
			raw:     `{"agents":{"agy":{"driver":"agy","estimated_window_tokens":-1}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "non-negative",
		},
		{
			name:    "invalid_account_control_char",
			raw:     `{"agents":{"agy":{"driver":"agy","account":"bad\r\nlabel"}},"policies":{"default":{"agent":"agy","model":"m"}}}`,
			wantSub: "control characters",
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePolicy([]byte(tc.raw), drivers); err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got %v", tc.wantSub, err)
			}
		})
	}
}

func runStubSessionPrompt(t *testing.T, gwURL, controlToken, dispatchID, jobID string, attempt uint64, wsID, policyName, promptText string) {
	t.Helper()
	hdr := http.Header{
		"Authorization":    []string{"Bearer " + controlToken},
		HeaderTenantID:     []string{"tenant-test"},
		HeaderDispatchID:   []string{dispatchID},
		HeaderJobID:        []string{jobID},
		HeaderAttempt:      []string{strconvUint(attempt)},
		HeaderWorkstreamID: []string{wsID},
		HeaderPolicy:       []string{policyName},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sc, err := DialSession(ctx, gwURL+PathACPSession, hdr, nil)
	if err != nil {
		t.Fatalf("DialSession(%s): %v", policyName, err)
	}
	defer func() { _ = sc.Close() }()

	write := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		if _, err := sc.Conn.Write(b); err != nil {
			t.Fatalf("write rpc: %v", err)
		}
	}
	readUntilID := func(wantID int) {
		for {
			line, err := sc.Reader.ReadBytes('\n')
			if err != nil {
				t.Fatalf("read rpc (waiting id=%d): %v", wantID, err)
			}
			var msg struct {
				ID *int `json:"id"`
			}
			if json.Unmarshal(line, &msg) == nil && msg.ID != nil && *msg.ID == wantID {
				return
			}
		}
	}

	write(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	readUntilID(1)
	write(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	readUntilID(2)
	write(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"text": promptText}})
	readUntilID(3)
	write(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{}})
	readUntilID(4)
}

func strconvUint(v uint64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func registerDummyHTTPSandbox(t *testing.T, gw *Gateway, dispatchID, jobID string, attempt uint64) {
	t.Helper()
	err := gw.sandboxes.RegisterHTTP(SandboxKey{
		TenantID:   "tenant-test",
		DispatchID: dispatchID,
		JobID:      jobID,
		Attempt:    attempt,
	}, "http://127.0.0.1:1/mcp", "tok-"+dispatchID, time.Minute)
	if err != nil {
		t.Fatalf("RegisterHTTP(%s): %v", dispatchID, err)
	}
}

func TestGatewayBillingModesOTLPAndUsageTelemetry(t *testing.T) {
	const (
		controlToken = "ctrl-billing-test-token"
		secretPrompt = "SUPER_SECRET_ACP_PROMPT_XYZ_999"
		secretCred   = "Bearer ya29.secret-oauth-token-xyz"
	)

	var otlpMu sync.Mutex
	var metricPayloads, tracePayloads []string
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		if r.URL.Path == "/v1/metrics" {
			metricPayloads = append(metricPayloads, string(b))
		} else {
			tracePayloads = append(tracePayloads, string(b))
		}
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	drivers := NewDriverRegistry()
	drivers.Register(stubCustomDriver{
		name: "agy",
		usageFn: func(_ acpclient.PromptRequest) (json.RawMessage, string) {
			return json.RawMessage(`{"sessionUpdate":"usage_update","usage":{"input_tokens":10000,"output_tokens":2000,"cache_read_input_tokens":4000,"cache_creation_input_tokens":1000}}`), "done"
		},
	})

	pol, err := ParsePolicy([]byte(`{
		"default_policy": "sub-policy",
		"agents": {
			"agy": {
				"driver": "agy",
				"subscription_window": "5h",
				"estimated_window_tokens": 1000000,
				"account": "work-pro"
			}
		},
		"policies": {
			"sub-policy": {
				"agent": "agy",
				"model": "claude-sonnet-4"
			},
			"api-policy": {
				"agent": "agy",
				"model": "claude-sonnet-4",
				"billing_mode": "metered",
				"account": "api-org"
			},
			"local-policy": {
				"agent": "agy",
				"model": "qwen3-coder",
				"billing_mode": "local"
			}
		}
	}`), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	var logBuf strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		RequireStatusAuth:       true,
		AllowLoopbackSandboxURL: true,
		OTLPEndpoint:            otlpSrv.URL,
		DeployEnv:               "dev",
		Pricing:                 billing.DefaultPricing(),
	}, logger)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	registerDummyHTTPSandbox(t, gw, "d-api", "JOB-API", 1)
	registerDummyHTTPSandbox(t, gw, "d-sub", "JOB-SUB", 1)
	registerDummyHTTPSandbox(t, gw, "d-local", "JOB-LOCAL", 1)

	runStubSessionPrompt(t, gwSrv.URL, controlToken, "d-api", "JOB-API", 1, "ws-api", "api-policy", secretPrompt+" "+secretCred)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "d-sub", "JOB-SUB", 1, "ws-sub", "sub-policy", secretPrompt+" "+secretCred)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "d-local", "JOB-LOCAL", 1, "ws-local", "local-policy", secretPrompt+" "+secretCred)

	// Verify GET /v1/acp/status JSON reports nullable cost_usd accurately.
	stReq, err := http.NewRequest(http.MethodGet, gwSrv.URL+PathACPStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	stReq.Header.Set("Authorization", "Bearer "+controlToken)
	stReq.Header.Set(HeaderTenantID, "tenant-test")
	resp, err := http.DefaultClient.Do(stReq)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/acp/status status = %d, want 200", resp.StatusCode)
	}
	rawStatus, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var statusMap struct {
		Usage struct {
			Jobs                map[string]map[string]any         `json:"jobs"`
			SubscriptionWindows []billing.SubscriptionWindowUsage `json:"subscription_windows"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawStatus, &statusMap); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}

	// claude-sonnet-4: 10k in ($0.03) + 2k out ($0.03) + 4k cache_read ($0.0012) + 1k cache_write ($0.00375) = $0.06495.
	const wantAPICost = 0.06495
	apiJob := statusMap.Usage.Jobs["JOB-API"]
	if apiJob["billing_mode"] != "api" {
		t.Fatalf("JOB-API billing_mode = %v, want api", apiJob["billing_mode"])
	}
	if gotCost, ok := apiJob["cost_usd"].(float64); !ok || math.Abs(gotCost-wantAPICost) > 1e-9 {
		t.Fatalf("JOB-API cost_usd = %#v, want %f", apiJob["cost_usd"], wantAPICost)
	}

	for _, tc := range []struct {
		id   string
		mode string
	}{
		{"JOB-SUB", "subscription"},
		{"JOB-LOCAL", "local"},
	} {
		j := statusMap.Usage.Jobs[tc.id]
		if j["billing_mode"] != tc.mode {
			t.Fatalf("%s billing_mode = %v, want %s", tc.id, j["billing_mode"], tc.mode)
		}
		if v, exists := j["cost_usd"]; exists && v != nil {
			t.Fatalf("%s cost_usd = %#v, want omitted/null (never $0.0000)", tc.id, v)
		}
		if got := j["total_tokens"].(float64); got != 17000 {
			t.Fatalf("%s total_tokens = %v, want 17000", tc.id, got)
		}
	}

	if len(statusMap.Usage.SubscriptionWindows) != 1 {
		t.Fatalf("subscription_windows = %+v, want 1", statusMap.Usage.SubscriptionWindows)
	}
	if sw := statusMap.Usage.SubscriptionWindows[0]; sw.Provider != "agy" || sw.Account != "work-pro" || sw.Model != "claude-sonnet-4" || sw.TotalTokens != 17000 || sw.EstimatedWindowTokens != 1000000 {
		t.Fatalf("unexpected subscription window: %+v", sw)
	}

	gw.Close()

	// Assert OTLP metrics & traces per billing mode and zero secret/prompt leakage.
	otlpMu.Lock()
	metrics := append([]string(nil), metricPayloads...)
	traces := append([]string(nil), tracePayloads...)
	otlpMu.Unlock()

	checkOTLP := func(kind string, payloads []string) {
		var sawAPI, sawSub, sawLocal bool
		for _, p := range payloads {
			for _, forbidden := range []string{secretPrompt, secretCred, controlToken} {
				if strings.Contains(p, forbidden) {
					t.Errorf("%s OTLP leaked %q", kind, forbidden)
				}
			}
			switch {
			case strings.Contains(p, `"JOB-API"`):
				sawAPI = true
				if !strings.Contains(p, `"egress.llm.cost.usd"`) || !strings.Contains(p, `"api"`) {
					t.Errorf("JOB-API %s missing egress.llm.cost.usd or api:\n%s", kind, p)
				}
				if strings.Contains(p, `"metered"`) {
					t.Errorf("JOB-API %s emitted legacy metered instead of api:\n%s", kind, p)
				}
			case strings.Contains(p, `"JOB-SUB"`):
				sawSub = true
				if strings.Contains(p, `"egress.llm.cost.usd"`) {
					t.Errorf("JOB-SUB %s must omit egress.llm.cost.usd:\n%s", kind, p)
				}
				for _, want := range []string{`"subscription"`, `"work-pro"`, `"acp.subscription.window_tokens"`} {
					if !strings.Contains(p, want) {
						t.Errorf("JOB-SUB %s missing %s:\n%s", kind, want, p)
					}
				}
				if kind == "metrics" && !strings.Contains(p, `"gauge"`) {
					t.Errorf("JOB-SUB metrics should emit window_tokens as an OTLP gauge:\n%s", p)
				}
			case strings.Contains(p, `"JOB-LOCAL"`):
				sawLocal = true
				if strings.Contains(p, `"egress.llm.cost.usd"`) {
					t.Errorf("JOB-LOCAL %s must omit egress.llm.cost.usd:\n%s", kind, p)
				}
				if !strings.Contains(p, `"local"`) {
					t.Errorf("JOB-LOCAL %s missing local:\n%s", kind, p)
				}
			}
		}
		if !sawAPI || !sawSub || !sawLocal {
			t.Fatalf("%s missing payloads: api=%v sub=%v local=%v", kind, sawAPI, sawSub, sawLocal)
		}
	}
	checkOTLP("metrics", metrics)
	checkOTLP("traces", traces)

	for _, forbidden := range []string{secretPrompt, secretCred, controlToken} {
		if strings.Contains(logBuf.String(), forbidden) || strings.Contains(string(rawStatus), forbidden) {
			t.Errorf("logs or status leaked %q", forbidden)
		}
	}
}

func TestGatewaySubscriptionRollingWindowAccumulationAndReset(t *testing.T) {
	const controlToken = "ctrl-window-test"

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	drivers := NewDriverRegistry()
	drivers.Register(stubCustomDriver{
		name: "agy",
		usageFn: func(req acpclient.PromptRequest) (json.RawMessage, string) {
			if req.Text == "no-usage-fallback" {
				return nil, "estimated output body"
			}
			return json.RawMessage(`{"sessionUpdate":"usage_update","tokenUsage":{"inputTokens":600,"outputTokens":400}}`), "ok"
		},
	})

	pol, err := ParsePolicy([]byte(`{
		"default_policy": "team",
		"agents": {
			"agy": {
				"driver": "agy",
				"subscription_window": "2h",
				"estimated_window_tokens": 250000,
				"account": "team-sub"
			}
		},
		"policies": {
			"team": {"agent": "agy", "model": "gemini-2.5-pro"},
			"personal": {"agent": "agy", "model": "gemini-2.5-pro", "account": "personal-sub"}
		}
	}`), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
		Now:                     nowFn,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	// Turn 1 at T0 (1000 tokens).
	registerDummyHTTPSandbox(t, gw, "w1", "JOB-W", 1)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "w1", "JOB-W", 1, "ws-w", "team", "turn1")

	// Turn 2 at T0 + 45m (1000 tokens -> accumulates to 2000 in active window).
	advance(45 * time.Minute)
	registerDummyHTTPSandbox(t, gw, "w2", "JOB-W", 2)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "w2", "JOB-W", 2, "ws-w", "team", "turn2")

	// Turn on separate account "personal-sub" at T0 + 45m (no explicit usage -> conservative estimate).
	registerDummyHTTPSandbox(t, gw, "w3", "JOB-P", 1)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "w3", "JOB-P", 1, "ws-p", "personal", "no-usage-fallback")

	snap := gw.UsageSnapshot()
	if snap.Jobs["JOB-W"].CostUSD != nil || snap.Jobs["JOB-P"].CostUSD != nil {
		t.Fatalf("subscription jobs must have nil CostUSD: %+v", snap.Jobs)
	}
	if len(snap.SubscriptionWindows) != 2 {
		t.Fatalf("windows = %+v, want 2", snap.SubscriptionWindows)
	}
	// Sorted by (provider, account, model): personal-sub, team-sub.
	if personal := snap.SubscriptionWindows[0]; personal.Account != "personal-sub" || personal.TotalTokens <= 0 || !personal.Active {
		t.Fatalf("personal window = %+v, want active estimated tokens > 0", personal)
	}
	if team := snap.SubscriptionWindows[1]; team.Account != "team-sub" || team.TotalTokens != 2000 || team.Requests != 2 || !team.Active || team.EstimatedWindowTokens != 250000 {
		t.Fatalf("team window = %+v, want 2000 tokens / 2 requests / active", team)
	}

	// Advance clock past 2h window from T0 (T0 + 2h + 1s): team-sub resets, personal-sub stays active.
	advance(75*time.Minute + time.Second)
	expiredSnap := gw.UsageSnapshot()
	if !expiredSnap.SubscriptionWindows[0].Active {
		t.Fatalf("personal-sub should still be active: %+v", expiredSnap.SubscriptionWindows[0])
	}
	if team := expiredSnap.SubscriptionWindows[1]; team.TotalTokens != 0 || team.Requests != 0 || team.Active {
		t.Fatalf("team-sub should have reset after 2h window elapsed: %+v", team)
	}

	// Turn 3 at T0 + 2h + 2s starts a fresh window with only 1000 tokens.
	advance(time.Second)
	registerDummyHTTPSandbox(t, gw, "w4", "JOB-W", 3)
	runStubSessionPrompt(t, gwSrv.URL, controlToken, "w4", "JOB-W", 3, "ws-w", "team", "turn3")

	freshSnap := gw.UsageSnapshot()
	if team := freshSnap.SubscriptionWindows[1]; team.TotalTokens != 1000 || team.Requests != 1 || !team.Active {
		t.Fatalf("team-sub after reset = %+v, want fresh 1000 tokens / 1 request / active", team)
	}
}
