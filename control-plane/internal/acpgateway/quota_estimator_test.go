package acpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

type stubQuotaDriver struct {
	name     string
	promptFn func(req acpclient.PromptRequest) (rawUsage json.RawMessage, err error)
}

func (d stubQuotaDriver) Name() string                    { return d.name }
func (d stubQuotaDriver) ValidateAgent(AgentConfig) error { return nil }
func (d stubQuotaDriver) Start(_ context.Context, _ DriverStartOptions) (ACPAgentSession, error) {
	return &stubQuotaSession{promptFn: d.promptFn}, nil
}

type stubQuotaSession struct {
	stubAgentSession
	promptFn func(req acpclient.PromptRequest) (rawUsage json.RawMessage, err error)
}

func (s *stubQuotaSession) StartPrompt(_ context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	ch := make(chan acpclient.PromptOutcome, 1)
	go func() {
		rawUsage, err := s.promptFn(req)
		if err != nil {
			ch <- acpclient.PromptOutcome{Err: err}
			return
		}
		if onUpdate != nil && len(rawUsage) > 0 {
			onUpdate(acpclient.SessionUpdate{
				SessionID: req.SessionID,
				Kind:      "usage_update",
				Raw:       rawUsage,
			})
		}
		ch <- acpclient.PromptOutcome{Result: acpclient.PromptResult{StopReason: "end_turn"}}
	}()
	return ch, nil
}

func runQuotaSessionPrompt(
	t *testing.T,
	gwURL, token, dispatchID, jobID string,
	attempt uint64,
	workstream, policy, promptText string,
) (fallbackTriggered bool, refusedStatus int) {
	t.Helper()
	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer "+token)
	hdr.Set(HeaderTenantID, "tenant-test")
	hdr.Set(HeaderDispatchID, dispatchID)
	hdr.Set(HeaderJobID, jobID)
	hdr.Set(HeaderAttempt, fmt.Sprintf("%d", attempt))
	hdr.Set(HeaderWorkstreamID, workstream)
	hdr.Set(HeaderPolicy, policy)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sc, err := DialSession(ctx, gwURL+PathACPSession, hdr, nil)
	if err != nil {
		if ref, ok := errors.AsType[*SessionRefusedError](err); ok {
			return false, ref.Status
		}
		t.Fatalf("DialSession: %v", err)
	}
	defer func() { _ = sc.Close() }()

	writeReq := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		if _, werr := sc.Conn.Write(b); werr != nil {
			t.Fatalf("write rpc: %v", werr)
		}
	}
	readUntilID := func(wantID int) (sawFallback bool) {
		for {
			line, rerr := sc.Reader.ReadBytes('\n')
			if rerr != nil {
				t.Fatalf("read rpc: %v", rerr)
			}
			var env struct {
				ID     *int   `json:"id"`
				Method string `json:"method"`
				Error  *struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if uerr := json.Unmarshal(line, &env); uerr != nil {
				continue
			}
			if env.Method == "gateway/fallback" {
				sawFallback = true
				continue
			}
			if env.ID != nil && *env.ID == wantID {
				return sawFallback || env.Error != nil
			}
		}
	}

	writeReq(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}})
	readUntilID(1)
	writeReq(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	readUntilID(2)
	writeReq(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"text": promptText}})
	fb := readUntilID(3)
	if !fb {
		writeReq(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{}})
		readUntilID(4)
	}
	return fb, 0
}

func TestParseQuotaCooldown(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	const fallback = 15 * time.Minute

	rpcJSON := &acpclient.RPCError{
		Code:    429,
		Message: "RESOURCE_EXHAUSTED",
		Data:    json.RawMessage(`{"retry_after_seconds": 180}`),
	}
	if got := ParseQuotaCooldown(rpcJSON, now, fallback); got != 3*time.Minute {
		t.Fatalf("rpc json cooldown = %v, want 3m", got)
	}

	textErr := fmt.Errorf("%w: RESOURCE_EXHAUSTED, try again in 5m", acpclient.ErrQuotaExceeded)
	if got := ParseQuotaCooldown(textErr, now, fallback); got != 5*time.Minute {
		t.Fatalf("text cooldown = %v, want 5m", got)
	}

	plainErr := fmt.Errorf("%w: HTTP 429 too many requests", acpclient.ErrQuotaExceeded)
	if got := ParseQuotaCooldown(plainErr, now, fallback); got != fallback {
		t.Fatalf("fallback cooldown = %v, want %v", got, fallback)
	}

	subSecondJSON := &acpclient.RPCError{
		Code:    429,
		Message: "RESOURCE_EXHAUSTED",
		Data:    json.RawMessage(`{"cooldown": "500ms"}`),
	}
	if got := ParseQuotaCooldown(subSecondJSON, now, fallback); got != time.Second {
		t.Fatalf("sub-second json cooldown = %v, want 1s", got)
	}
}

func TestGatewayStatusUncalibratedSeedAndUnseededNullPct(t *testing.T) {
	const controlToken = "ctrl-uncal-test"

	drivers := NewDriverRegistry()
	drivers.Register(stubQuotaDriver{
		name: "agy",
		promptFn: func(_ acpclient.PromptRequest) (json.RawMessage, error) {
			return json.RawMessage(`{"sessionUpdate":"usage_update","usage":{"input_tokens":80000,"output_tokens":20000}}`), nil
		},
	})

	pol, err := ParsePolicy([]byte(`{
		"default_policy": "seeded",
		"agents": {
			"agy": {
				"driver": "agy",
				"subscription_window": "5h"
			}
		},
		"policies": {
			"seeded": {
				"agent": "agy",
				"model": "claude-sonnet-4",
				"account": "acct-seeded",
				"estimated_window_tokens": 500000
			},
			"unseeded": {
				"agent": "agy",
				"model": "claude-sonnet-4",
				"account": "acct-unseeded"
			}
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
		RequireStatusAuth:       true,
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	srv := httptest.NewServer(gw)
	defer srv.Close()

	registerDummyHTTPSandbox(t, gw, "d1", "JOB-SEEDED", 1)
	runQuotaSessionPrompt(t, srv.URL, controlToken, "d1", "JOB-SEEDED", 1, "ws-1", "seeded", "hello")
	registerDummyHTTPSandbox(t, gw, "d2", "JOB-UNSEEDED", 1)
	runQuotaSessionPrompt(t, srv.URL, controlToken, "d2", "JOB-UNSEEDED", 1, "ws-2", "unseeded", "hello")

	stReq, err := http.NewRequest(http.MethodGet, srv.URL+PathACPStatus, nil)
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
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var doc struct {
		SubscriptionQuotas []map[string]any `json:"subscription_quotas"`
		BillingModes       map[string]any   `json:"billing_modes"`
		Usage              struct {
			SubscriptionQuotas []SubscriptionQuotaStatus `json:"subscription_quotas"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal /v1/acp/status: %v", err)
	}
	if len(doc.SubscriptionQuotas) != 2 || len(doc.Usage.SubscriptionQuotas) != 2 {
		t.Fatalf("subscription_quotas count = %d / %d, want 2", len(doc.SubscriptionQuotas), len(doc.Usage.SubscriptionQuotas))
	}

	// Sorted by account: acct-seeded, acct-unseeded.
	seeded := doc.SubscriptionQuotas[0]
	if seeded["account"] != "acct-seeded" || seeded["confidence"] != "uncalibrated" || seeded["calibration_samples"].(float64) != 0 {
		t.Fatalf("seeded entry = %+v", seeded)
	}
	if seeded["estimated_window_capacity_tokens"].(float64) != 500000 {
		t.Fatalf("seeded capacity = %v, want 500000", seeded["estimated_window_capacity_tokens"])
	}
	if math.Abs(seeded["estimated_quota_used_pct"].(float64)-20.0) > 1e-6 {
		t.Fatalf("seeded pct = %v, want 20.0", seeded["estimated_quota_used_pct"])
	}

	unseeded := doc.SubscriptionQuotas[1]
	if unseeded["account"] != "acct-unseeded" || unseeded["confidence"] != "uncalibrated" || unseeded["calibration_samples"].(float64) != 0 {
		t.Fatalf("unseeded entry = %+v", unseeded)
	}
	if v, ok := unseeded["estimated_window_capacity_tokens"]; !ok || v != nil {
		t.Fatalf("unseeded capacity = (%v, ok=%v), want explicit null", v, ok)
	}
	if v, ok := unseeded["estimated_quota_used_pct"]; !ok || v != nil {
		t.Fatalf("unseeded pct = (%v, ok=%v), want explicit null", v, ok)
	}
}

func TestGatewayMultiWindow429CalibrationRestartPersistenceAndBillingSummary(t *testing.T) {
	const controlToken = "ctrl-cal-replay"

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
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
	drivers.Register(stubQuotaDriver{
		name: "agy",
		promptFn: func(req acpclient.PromptRequest) (json.RawMessage, error) {
			if strings.HasPrefix(req.Text, "TRIP:") {
				return nil, fmt.Errorf("%w: RESOURCE_EXHAUSTED retry after 10m", acpclient.ErrQuotaExceeded)
			}
			if strings.HasPrefix(req.Text, "TOKENS:") {
				var tok int64
				_, _ = fmt.Sscanf(req.Text, "TOKENS:%d", &tok)
				return json.RawMessage(fmt.Sprintf(`{"sessionUpdate":"usage_update","usage":{"input_tokens":%d,"output_tokens":0}}`, tok)), nil
			}
			return json.RawMessage(`{"sessionUpdate":"usage_update","usage":{"input_tokens":10000,"output_tokens":2000}}`), nil
		},
	})

	pol, err := ParsePolicy([]byte(`{
		"default_policy": "sub",
		"agents": {
			"agy": {
				"driver": "agy",
				"subscription_window": "5h",
				"estimated_window_tokens": 1000000,
				"account": "work-pro"
			}
		},
		"policies": {
			"sub": {"agent": "agy", "model": "claude-sonnet-4"},
			"api": {"agent": "agy", "model": "claude-sonnet-4", "billing_mode": "api"},
			"local": {"agent": "agy", "model": "qwen3-coder", "billing_mode": "local"}
		},
		"breaker": {
			"quota_cooldown": "15m"
		}
	}`), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	quotaFile := filepath.Join(t.TempDir(), "acp-quota-state.json")
	newGateway := func() (*Gateway, *httptest.Server) {
		g, gerr := New(Config{
			PolicyStore:             NewPolicyStore(pol, drivers),
			Drivers:                 drivers,
			ControlPlaneURL:         "http://127.0.0.1:1",
			ControlToken:            secret.New(controlToken),
			RequireStatusAuth:       true,
			AllowLoopbackSandboxURL: true,
			Pricing:                 billing.DefaultPricing(),
			QuotaStateFile:          quotaFile,
			Now:                     nowFn,
		}, nil)
		if gerr != nil {
			t.Fatalf("New Gateway: %v", gerr)
		}
		return g, httptest.NewServer(g)
	}

	gw, srv := newGateway()

	// Replay 6 windows of real usage + real RESOURCE_EXHAUSTED trips.
	windowTokens := []int64{300_000, 360_000, 320_000, 340_000, 310_000, 330_000}
	wantConfidence := []QuotaConfidence{
		QuotaConfidenceLow,
		QuotaConfidenceLow,
		QuotaConfidenceMedium,
		QuotaConfidenceMedium,
		QuotaConfidenceMedium,
		QuotaConfidenceHigh,
	}

	var attempt uint64
	for i, tok := range windowTokens {
		attempt++
		dOK := fmt.Sprintf("d-ok-%d", i)
		registerDummyHTTPSandbox(t, gw, dOK, "JOB-SUB", attempt)
		fb, status := runQuotaSessionPrompt(t, srv.URL, controlToken, dOK, "JOB-SUB", attempt, "ws-sub", "sub", fmt.Sprintf("TOKENS:%d", tok))
		if fb || status != 0 {
			t.Fatalf("window %d usage turn failed: fb=%v status=%d", i+1, fb, status)
		}

		advance(45 * time.Minute)
		attempt++
		dTrip := fmt.Sprintf("d-trip-%d", i)
		registerDummyHTTPSandbox(t, gw, dTrip, "JOB-SUB", attempt)
		fb, status = runQuotaSessionPrompt(t, srv.URL, controlToken, dTrip, "JOB-SUB", attempt, "ws-sub", "sub", "TRIP:429")
		if !fb || status != 0 {
			t.Fatalf("window %d expected fallback on RESOURCE_EXHAUSTED, got fb=%v status=%d", i+1, fb, status)
		}

		// Verify a subsequent fast-fail 503 while breaker is open does NOT add a spurious calibration sample.
		attempt++
		dFastFail := fmt.Sprintf("d-ff-%d", i)
		registerDummyHTTPSandbox(t, gw, dFastFail, "JOB-SUB", attempt)
		_, ffStatus := runQuotaSessionPrompt(t, srv.URL, controlToken, dFastFail, "JOB-SUB", attempt, "ws-sub", "sub", "TOKENS:1000")
		if ffStatus != http.StatusServiceUnavailable {
			t.Fatalf("window %d fast-fail status = %d, want 503", i+1, ffStatus)
		}

		st := gw.UsageSnapshot()
		if len(st.SubscriptionQuotas) != 1 {
			t.Fatalf("window %d quotas = %d, want 1", i+1, len(st.SubscriptionQuotas))
		}
		q := st.SubscriptionQuotas[0]
		if q.CalibrationSamples != i+1 || q.Confidence != wantConfidence[i] {
			t.Fatalf("window %d calibration = (samples=%d, conf=%q), want (%d, %q)", i+1, q.CalibrationSamples, q.Confidence, i+1, wantConfidence[i])
		}
		if q.LastObservedCooldownSeconds != 600 {
			t.Fatalf("window %d observed cooldown = %ds, want 600s (10m from error)", i+1, q.LastObservedCooldownSeconds)
		}

		// Advance past 5h rolling window & 15m breaker cooldown for next window.
		advance(5*time.Hour + time.Minute)
	}

	// Also run one API and one local session to verify billing_modes summary on /v1/acp/status.
	registerDummyHTTPSandbox(t, gw, "d-api", "JOB-API", 1)
	runQuotaSessionPrompt(t, srv.URL, controlToken, "d-api", "JOB-API", 1, "ws-api", "api", "normal")
	registerDummyHTTPSandbox(t, gw, "d-local", "JOB-LOCAL", 1)
	runQuotaSessionPrompt(t, srv.URL, controlToken, "d-local", "JOB-LOCAL", 1, "ws-local", "local", "normal")

	// Consume 156,250 tokens in fresh window (50% of P25=312,500) before restarting gateway.
	attempt++
	registerDummyHTTPSandbox(t, gw, "d-pre-restart", "JOB-SUB", attempt)
	runQuotaSessionPrompt(t, srv.URL, controlToken, "d-pre-restart", "JOB-SUB", attempt, "ws-sub", "sub", "TOKENS:156250")

	reqBefore, err := http.NewRequest(http.MethodGet, srv.URL+PathACPStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	reqBefore.Header.Set("Authorization", "Bearer "+controlToken)
	reqBefore.Header.Set(HeaderTenantID, "tenant-test")
	resp, err := http.DefaultClient.Do(reqBefore)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/acp/status before restart = %d, want 200", resp.StatusCode)
	}
	var beforeRestart StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&beforeRestart); err != nil {
		t.Fatalf("decode status before restart: %v", err)
	}
	_ = resp.Body.Close()

	// Verify billing_modes summary has api (with cost_usd), subscription (nil cost_usd), and local (nil cost_usd).
	if beforeRestart.BillingModes["api"].CostUSD == nil || *beforeRestart.BillingModes["api"].CostUSD <= 0 {
		t.Fatalf("api billing_mode summary missing positive cost_usd: %+v", beforeRestart.BillingModes["api"])
	}
	if beforeRestart.BillingModes["subscription"].CostUSD != nil {
		t.Fatalf("subscription billing_mode summary must omit/null cost_usd: %+v", beforeRestart.BillingModes["subscription"])
	}
	if beforeRestart.BillingModes["local"].CostUSD != nil {
		t.Fatalf("local billing_mode summary must omit/null cost_usd: %+v", beforeRestart.BillingModes["local"])
	}

	// Shut down and restart a brand-new Gateway pointing at the same QuotaStateFile.
	srv.Close()
	gw.Close()

	gw2, srv2 := newGateway()
	defer func() {
		srv2.Close()
		gw2.Close()
	}()

	reqAfter, err := http.NewRequest(http.MethodGet, srv2.URL+PathACPStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	reqAfter.Header.Set("Authorization", "Bearer "+controlToken)
	reqAfter.Header.Set(HeaderTenantID, "tenant-test")
	resp2, err := http.DefaultClient.Do(reqAfter)
	if err != nil {
		t.Fatal(err)
	}
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/acp/status after restart = %d, want 200", resp2.StatusCode)
	}
	var afterRestart StatusResponse
	if err := json.NewDecoder(resp2.Body).Decode(&afterRestart); err != nil {
		t.Fatalf("decode status after restart: %v", err)
	}
	_ = resp2.Body.Close()

	if len(afterRestart.SubscriptionQuotas) != 1 {
		t.Fatalf("after restart SubscriptionQuotas = %+v, want 1", afterRestart.SubscriptionQuotas)
	}
	q := afterRestart.SubscriptionQuotas[0]
	// Sorted samples: [300k, 310k, 320k, 330k, 340k, 360k] -> P25 = 312,500; EWMA ~= 325,990 -> min = 312,500.
	if q.CalibrationSamples != 6 || q.Confidence != QuotaConfidenceHigh {
		t.Fatalf("after restart calibration = %+v, want samples=6 confidence=high", q)
	}
	if q.EstimatedWindowCapacityTokens == nil || *q.EstimatedWindowCapacityTokens != 312_500 {
		t.Fatalf("after restart capacity = %v, want 312500", q.EstimatedWindowCapacityTokens)
	}
	if q.TokensConsumedInWindow != 156_250 || q.EstimatedQuotaUsedPct == nil || math.Abs(*q.EstimatedQuotaUsedPct-50.0) > 1e-6 {
		t.Fatalf("after restart window/pct = (tokens=%d, pct=%v), want (156250, 50.0)", q.TokensConsumedInWindow, q.EstimatedQuotaUsedPct)
	}
}

func TestGatewayConcurrentQuotaRecordingAndStatusRace(t *testing.T) {
	drivers := NewDriverRegistry()
	drivers.Register(stubQuotaDriver{
		name: "agy",
		promptFn: func(_ acpclient.PromptRequest) (json.RawMessage, error) {
			return json.RawMessage(`{"usage":{"input_tokens":100,"output_tokens":50}}`), nil
		},
	})
	pol, err := ParsePolicy([]byte(`{
		"default_policy": "sub",
		"agents": {"agy": {"driver": "agy", "subscription_window": "5h", "estimated_window_tokens": 500000, "account": "race-acct"}},
		"policies": {"sub": {"agent": "agy", "model": "claude-sonnet-4"}}
	}`), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New("ctrl-race"),
		RequireStatusAuth:       true,
		AllowLoopbackSandboxURL: true,
		QuotaStateFile:          filepath.Join(t.TempDir(), "race.json"),
	}, nil)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	defer gw.Close()
	srv := httptest.NewServer(gw)
	defer srv.Close()

	resolved, err := pol.Resolve(SessionContext{Policy: "sub"})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Go(func() {
			for i := range 20 {
				gw.recordUsage("ws-race", fmt.Sprintf("JOB-%d", g), resolved, "claude-sonnet-4", billing.UsageTokens{InputTokens: 200, OutputTokens: 50})
				if i%10 == 0 {
					gw.recordQuotaTrip(resolved, "claude-sonnet-4", time.Minute)
				}
				rReq, _ := http.NewRequest(http.MethodGet, srv.URL+PathACPStatus, nil)
				rReq.Header.Set("Authorization", "Bearer ctrl-race")
				rReq.Header.Set(HeaderTenantID, "tenant-test")
				resp, rerr := http.DefaultClient.Do(rReq)
				if rerr == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}
		})
	}
	wg.Wait()

	snap := gw.UsageSnapshot()
	if len(snap.SubscriptionQuotas) != 1 || snap.SubscriptionQuotas[0].TotalTokens != 6*20*250 {
		t.Fatalf("concurrent final quota = %+v", snap.SubscriptionQuotas)
	}
}
