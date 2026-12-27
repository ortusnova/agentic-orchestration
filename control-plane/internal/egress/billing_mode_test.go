package egress

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestBillingModeConfigParsingAndLegacyMeteredCompat(t *testing.T) {
	cfg := mustParseGateway(t, `{
	  "backends": {
	    "api-explicit": {
	      "base_url": "https://api.example.internal/v1",
	      "transport": "nono",
	      "billing_mode": "api",
	      "account": "org-main"
	    },
	    "api-legacy": {
	      "base_url": "https://legacy.example.internal/v1",
	      "transport": "nono",
	      "billing_mode": "metered"
	    },
	    "api-default": {
	      "base_url": "https://default.example.internal/v1",
	      "transport": "nono"
	    },
	    "sub": {
	      "base_url": "https://sub.example.internal/v1",
	      "transport": "nono",
	      "billing_mode": "subscription",
	      "subscription_window": "5h",
	      "estimated_window_tokens": 2500000,
	      "account": "work-pro"
	    },
	    "local-gpu": {
	      "base_url": "http://local-gpu:8000/v1",
	      "transport": "direct",
	      "allow_http": true,
	      "billing_mode": "local"
	    }
	  },
	  "aliases": {
	    "build": [{"backend": "api-explicit", "model": "claude-sonnet-4"}]
	  }
	}`)

	if be, ok := cfg.Lookup("api-explicit"); !ok || be.BillingMode != BillingAPI || be.Account != "org-main" {
		t.Fatalf("api-explicit = %+v, want billing_mode=api account=org-main", be)
	}
	if be, ok := cfg.Lookup("api-legacy"); !ok || be.BillingMode != BillingAPI {
		t.Fatalf("api-legacy = %+v, want legacy metered normalized to api", be)
	}
	if be, ok := cfg.Lookup("api-default"); !ok || be.BillingMode != BillingAPI {
		t.Fatalf("api-default = %+v, want default billing_mode=api", be)
	}
	if be, ok := cfg.Lookup("sub"); !ok || be.BillingMode != BillingSubscription ||
		be.SubscriptionWindow != 5*time.Hour || be.EstimatedWindowTokens != 2500000 || be.Account != "work-pro" {
		t.Fatalf("sub = %+v, want subscription/5h/2500000/work-pro", be)
	}
	if be, ok := cfg.Lookup("local-gpu"); !ok || be.BillingMode != BillingLocal {
		t.Fatalf("local-gpu = %+v, want local", be)
	}

	// Verify shipped control-plane/egress/{llm-gateway.json, pricing.json}.
	shippedGW, err := LoadLLMGatewayConfig("../../egress/llm-gateway.json")
	if err != nil {
		t.Fatalf("LoadLLMGatewayConfig(shipped): %v", err)
	}
	if cloud, ok := shippedGW.Lookup("cloud"); !ok || cloud.BillingMode != BillingAPI {
		t.Fatalf("shipped cloud backend = %+v, want billing_mode=api", cloud)
	}
	if localLLM, ok := shippedGW.Lookup("local-llm"); !ok || localLLM.BillingMode != BillingLocal {
		t.Fatalf("shipped local-llm backend = %+v, want billing_mode=local", localLLM)
	}
	if sys, ok := shippedGW.Lookup("system"); !ok || sys.BillingMode != BillingAPI {
		t.Fatalf("shipped system backend = %+v, want billing_mode=api", sys)
	}
	shippedPricing, err := LoadPricing("../../egress/pricing.json")
	if err != nil {
		t.Fatalf("LoadPricing(shipped): %v", err)
	}
	if got := shippedPricing.CostUSDForBilling("", "qwen3-coder", UsageTokens{InputTokens: 1000, OutputTokens: 500}); got != nil {
		t.Fatalf("shipped qwen3-coder cost = %v, want nil (local)", *got)
	}
	if got := shippedPricing.CostUSDForBilling("", "claude-sonnet-4", UsageTokens{InputTokens: 1_000_000}); got == nil || math.Abs(*got-3.0) > 1e-9 {
		t.Fatalf("shipped claude-sonnet-4 cost = %v, want 3.0", got)
	}

	// Verify fail-closed validation of invalid billing fields.
	invalidCases := []struct {
		name    string
		backend string
		wantSub string
	}{
		{"bad_billing_mode", `"billing_mode": "prepaid"`, `unknown billing_mode "prepaid"`},
		{"bad_window_syntax", `"billing_mode": "subscription", "subscription_window": "forever"`, `subscription_window`},
		{"zero_window", `"billing_mode": "subscription", "subscription_window": "0s"`, `positive duration`},
		{"negative_window", `"billing_mode": "subscription", "subscription_window": "-1h"`, `positive duration`},
		{"negative_estimated_tokens", `"billing_mode": "subscription", "estimated_window_tokens": -5`, `non-negative`},
		{"control_char_account", `"billing_mode": "subscription", "account": "bad\naccount"`, `control characters`},
		{"oversized_account", `"billing_mode": "subscription", "account": "` + strings.Repeat("a", 129) + `"`, `exceeds 128`},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"backends": {"b": {"base_url": "https://b.example/v1", ` + tc.backend + `}}, "aliases": {"a": [{"backend": "b", "model": "m"}]}}`
			_, err := ParseLLMGatewayConfig([]byte(raw))
			assertConfigPrefix(t, err)
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}

	// Pricing table rejects unknown billing_mode fail-closed and normalizes legacy "metered".
	badPricing := writePricing(t, `{"version":"bad","models":{"m":{"billing_mode":"credits"}}}`)
	if _, err := LoadPricing(badPricing); err == nil || !strings.Contains(err.Error(), "unknown billing_mode") {
		t.Fatalf("expected invalid pricing billing_mode to fail, got %v", err)
	}
	legacyPricing := writePricing(t, `{"version":"legacy","default":{"billing_mode":"metered","input_per_mtok":10}}`)
	lp, err := LoadPricing(legacyPricing)
	if err != nil {
		t.Fatalf("LoadPricing(legacy metered): %v", err)
	}
	if lp.Default.BillingMode != BillingAPI {
		t.Fatalf("pricing default billing_mode = %q, want api", lp.Default.BillingMode)
	}
}

func TestBillingModeCostUSDAndOTLPAcrossModes(t *testing.T) {
	const (
		secretPrompt = "SECRET_PROMPT_TEXT_DO_NOT_LEAK_98765"
		secretKey    = "sk-live-secret-key-do-not-leak-98765"
	)
	localSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"local-1","object":"chat.completion","model":"qwen3-coder","choices":[{"index":0,"message":{"role":"assistant","content":"local ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1200,"completion_tokens":300,"prompt_tokens_details":{"cached_tokens":200}}}`)
	}))
	t.Cleanup(localSrv.Close)

	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp-1","object":"chat.completion","model":"`+body.Model+`","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"input_tokens":10000,"output_tokens":2000,"cache_read_input_tokens":4000,"cache_creation_input_tokens":1000}}`)
	}

	collectorURL, collected := newOTLPCollector(t)
	pricing := writePricing(t, `{
	  "version": "billing-test-v1",
	  "default": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0, "cache_read_per_mtok": 0.3, "cache_write_per_mtok": 3.75},
	  "models": {
	    "claude-sonnet-4": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0, "cache_read_per_mtok": 0.3, "cache_write_per_mtok": 3.75},
	    "qwen3-coder": {"billing_mode": "local"}
	  }
	}`)

	cfg := testGatewayConfig(t, `{
	  "backends": {
	    "cloud-api": {"base_url": "https://api.cloud.internal/v1", "transport": "nono", "billing_mode": "api", "account": "api-org"},
	    "cloud-legacy": {"base_url": "https://legacy.cloud.internal/v1", "transport": "nono", "billing_mode": "metered"},
	    "cloud-sub": {"base_url": "https://sub.cloud.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription", "subscription_window": "5h", "estimated_window_tokens": 1000000, "account": "team-pro"},
	    "local-gpu": {"base_url": "`+localSrv.URL+`", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "api": [{"backend": "cloud-api", "model": "claude-sonnet-4"}],
	    "legacy": [{"backend": "cloud-legacy", "model": "claude-sonnet-4"}],
	    "sub": [{"backend": "cloud-sub", "model": "claude-sonnet-4"}],
	    "local": [{"backend": "local-gpu", "model": "qwen3-coder"}]
	  }
	}`)

	env := newGatewayEnv(t, cfg, nonoHandler, func(m *LLMMetering) {
		m.OTLPEndpoint = collectorURL
		m.PricingFile = pricing
		m.DeployEnv = "dev"
	})

	send := func(job, ws, alias string) {
		t.Helper()
		tok := env.sortie.mintWithWorkstream(job, ws)
		reply := env.post(tok, GatewayChatPath, `{"model":"`+alias+`","stream":false,"messages":[{"role":"user","content":"`+secretPrompt+` `+secretKey+`"}]}`)
		if reply.Status != http.StatusOK {
			t.Fatalf("alias %s status = %d, body = %s", alias, reply.Status, reply.Body)
		}
	}

	send("JOB-API", "ws-api", "api")
	send("JOB-LEGACY", "ws-legacy", "legacy")
	send("JOB-SUB", "ws-sub", "sub")
	send("JOB-LOCAL", "ws-local", "local")

	// Inspect raw /v1/usage JSON to verify cost_usd is present & non-null for api/legacy,
	// and omitted/null (never 0 / $0.0000) for subscription and local.
	req, _ := http.NewRequest(http.MethodGet, env.gate.URL+UsagePath, nil)
	req.Header.Set("X-Tenant-ID", "tenant-test")
	req.Header.Set("Authorization", "Bearer "+controlToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	rawUsage, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var rawMap struct {
		Jobs                map[string]map[string]any `json:"jobs"`
		Workstreams         map[string]map[string]any `json:"workstreams"`
		SubscriptionWindows []SubscriptionWindowUsage `json:"subscription_windows"`
	}
	if err := json.Unmarshal(rawUsage, &rawMap); err != nil {
		t.Fatalf("unmarshal raw usage: %v", err)
	}

	// Expected API cost for 10k in ($0.03) + 2k out ($0.03) + 4k cache_read ($0.0012) + 1k cache_write ($0.00375) = $0.06495.
	const wantAPICost = 0.06495
	for _, id := range []string{"JOB-API", "JOB-LEGACY"} {
		j := rawMap.Jobs[id]
		if j["billing_mode"] != "api" {
			t.Fatalf("%s billing_mode = %v, want api", id, j["billing_mode"])
		}
		v, ok := j["cost_usd"].(float64)
		if !ok || math.Abs(v-wantAPICost) > 1e-9 {
			t.Fatalf("%s cost_usd = %#v, want %f", id, j["cost_usd"], wantAPICost)
		}
	}
	for _, tc := range []struct {
		id         string
		mode       string
		wantTokens float64
	}{
		{"JOB-SUB", "subscription", 17000},
		{"JOB-LOCAL", "local", 1500},
	} {
		j := rawMap.Jobs[tc.id]
		if j["billing_mode"] != tc.mode {
			t.Fatalf("%s billing_mode = %v, want %s", tc.id, j["billing_mode"], tc.mode)
		}
		if v, exists := j["cost_usd"]; exists && v != nil {
			t.Fatalf("%s cost_usd = %#v, want omitted/null (never $0.0000)", tc.id, v)
		}
		if got := j["total_tokens"].(float64); got != tc.wantTokens {
			t.Fatalf("%s total_tokens = %v, want %v", tc.id, got, tc.wantTokens)
		}
	}
	if len(rawMap.SubscriptionWindows) != 1 {
		t.Fatalf("subscription_windows count = %d, want 1: %+v", len(rawMap.SubscriptionWindows), rawMap.SubscriptionWindows)
	}
	sw := rawMap.SubscriptionWindows[0]
	if sw.Provider != "cloud-sub" || sw.Account != "team-pro" || sw.Model != "claude-sonnet-4" ||
		sw.InputTokens != 10000 || sw.OutputTokens != 2000 || sw.CacheReadTokens != 4000 || sw.CacheWriteTokens != 1000 ||
		sw.TotalTokens != 17000 || sw.EstimatedWindowTokens != 1000000 || sw.WindowSeconds != 18000 {
		t.Fatalf("unexpected subscription window: %+v", sw)
	}

	env.g.Close()

	// Inspect OTLP metrics and traces per job to verify api emits egress.llm.cost.usd
	// while subscription and local omit it completely, with zero prompt/credential leaks.
	collected.mu.Lock()
	metricsPayloads := append([]string(nil), collected.metrics...)
	tracesPayloads := append([]string(nil), collected.traces...)
	collected.mu.Unlock()

	checkPayloads := func(kind string, payloads []string) {
		var sawAPI, sawLegacy, sawSub, sawLocal bool
		for _, p := range payloads {
			for _, forbidden := range []string{secretPrompt, secretKey} {
				if strings.Contains(p, forbidden) {
					t.Errorf("%s OTLP leaked %q", kind, forbidden)
				}
			}
			switch {
			case strings.Contains(p, `"JOB-API"`):
				sawAPI = true
				if !strings.Contains(p, `"egress.llm.cost.usd"`) || !strings.Contains(p, `"api"`) {
					t.Errorf("JOB-API %s missing egress.llm.cost.usd or api billing_mode:\n%s", kind, p)
				}
			case strings.Contains(p, `"JOB-LEGACY"`):
				sawLegacy = true
				if !strings.Contains(p, `"egress.llm.cost.usd"`) || !strings.Contains(p, `"api"`) {
					t.Errorf("JOB-LEGACY %s missing egress.llm.cost.usd or normalized api:\n%s", kind, p)
				}
				if strings.Contains(p, `"metered"`) {
					t.Errorf("JOB-LEGACY %s emitted un-normalized metered:\n%s", kind, p)
				}
			case strings.Contains(p, `"JOB-SUB"`):
				sawSub = true
				if strings.Contains(p, `"egress.llm.cost.usd"`) {
					t.Errorf("JOB-SUB %s must omit egress.llm.cost.usd:\n%s", kind, p)
				}
				for _, want := range []string{`"subscription"`, `"team-pro"`} {
					if !strings.Contains(p, want) {
						t.Errorf("JOB-SUB %s missing %s:\n%s", kind, want, p)
					}
				}
				if kind == "metrics" && (!strings.Contains(p, `"egress.llm.subscription.window_tokens"`) || !strings.Contains(p, `"gauge"`)) {
					t.Errorf("JOB-SUB metrics should emit egress.llm.subscription.window_tokens as an OTLP gauge:\n%s", p)
				}
			case strings.Contains(p, `"JOB-LOCAL"`):
				sawLocal = true
				if strings.Contains(p, `"egress.llm.cost.usd"`) {
					t.Errorf("JOB-LOCAL %s must omit egress.llm.cost.usd:\n%s", kind, p)
				}
				if !strings.Contains(p, `"local"`) {
					t.Errorf("JOB-LOCAL %s missing local billing_mode:\n%s", kind, p)
				}
			}
		}
		if !sawAPI || !sawLegacy || !sawSub || !sawLocal {
			t.Fatalf("%s missing job payloads: api=%v legacy=%v sub=%v local=%v", kind, sawAPI, sawLegacy, sawSub, sawLocal)
		}
	}
	checkPayloads("metrics", metricsPayloads)
	checkPayloads("traces", tracesPayloads)
}

func TestSubscriptionRollingWindowAccumulationAndReset(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	stateFile := filepath.Join(t.TempDir(), "quota-state.json")
	store, err := newQuotaStore(QuotaLimits{}, stateFile, "test-v1", nowFn, nil)
	if err != nil {
		t.Fatalf("newQuotaStore: %v", err)
	}

	// Request 1 at T0 under (anthropic-sub, work-acct, claude-sonnet-4) with 2h window.
	win1 := store.recordResponse(responseRecord{
		Grant:                 Grant{Job: "J1", WorkstreamID: "ws-1"},
		Usage:                 UsageTokens{InputTokens: 1000, OutputTokens: 500, CacheReadTokens: 200, CacheWriteTokens: 100},
		CostUSD:               nil,
		BillingMode:           BillingSubscription,
		Provider:              "anthropic-sub",
		Account:               "work-acct",
		Model:                 "claude-sonnet-4",
		SubscriptionWindow:    2 * time.Hour,
		EstimatedWindowTokens: 500000,
		StatusCode:            200,
	})
	if win1 == nil || win1.TotalTokens != 1800 || win1.Requests != 1 || !win1.Active || win1.EstimatedWindowTokens != 500000 {
		t.Fatalf("win1 = %+v", win1)
	}

	// Request 2 at T0 + 1h accumulates inside the same active rolling window.
	advance(1 * time.Hour)
	win2 := store.recordResponse(responseRecord{
		Grant:                 Grant{Job: "J1", WorkstreamID: "ws-1"},
		Usage:                 UsageTokens{InputTokens: 2000, OutputTokens: 1000},
		CostUSD:               nil,
		BillingMode:           BillingSubscription,
		Provider:              "anthropic-sub",
		Account:               "work-acct",
		Model:                 "claude-sonnet-4",
		SubscriptionWindow:    2 * time.Hour,
		EstimatedWindowTokens: 500000,
		StatusCode:            200,
	})
	if win2 == nil || win2.TotalTokens != 4800 || win2.InputTokens != 3000 || win2.OutputTokens != 1500 || win2.Requests != 2 {
		t.Fatalf("win2 = %+v, want accumulated 4800 tokens", win2)
	}
	if !win2.WindowStartedAt.Equal(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("win2 started_at = %v, want T0", win2.WindowStartedAt)
	}

	// Request under a different account is tracked independently.
	store.recordResponse(responseRecord{
		Grant:              Grant{Job: "J2", WorkstreamID: "ws-2"},
		Usage:              UsageTokens{InputTokens: 500, OutputTokens: 250},
		BillingMode:        BillingSubscription,
		Provider:           "anthropic-sub",
		Account:            "personal-acct",
		Model:              "claude-sonnet-4",
		SubscriptionWindow: 2 * time.Hour,
		StatusCode:         200,
	})

	// Reload from persisted stateFile and verify active rolling windows survived restart.
	reloaded, err := newQuotaStore(QuotaLimits{}, stateFile, "test-v1", nowFn, nil)
	if err != nil {
		t.Fatalf("reload quotaStore: %v", err)
	}
	snap := reloaded.snapshot("", "")
	if snap.Jobs["J1"].CostUSD != nil {
		t.Fatalf("reloaded subscription job CostUSD = %v, want nil", *snap.Jobs["J1"].CostUSD)
	}
	if len(snap.SubscriptionWindows) != 2 {
		t.Fatalf("reloaded windows = %+v, want 2", snap.SubscriptionWindows)
	}
	// Sorted by (provider, account, model): personal-acct first, work-acct second.
	if snap.SubscriptionWindows[0].Account != "personal-acct" || snap.SubscriptionWindows[0].TotalTokens != 750 {
		t.Fatalf("personal window = %+v", snap.SubscriptionWindows[0])
	}
	if snap.SubscriptionWindows[1].Account != "work-acct" || snap.SubscriptionWindows[1].TotalTokens != 4800 || !snap.SubscriptionWindows[1].Active {
		t.Fatalf("work window = %+v", snap.SubscriptionWindows[1])
	}

	// Advance clock past the 2h window (T0 + 2h + 1s): work-acct window resets, personal-acct (started at T0+1h) stays active!
	advance(1*time.Hour + time.Second)
	afterExpiry := reloaded.snapshot("", "")
	if afterExpiry.SubscriptionWindows[0].TotalTokens != 750 || !afterExpiry.SubscriptionWindows[0].Active {
		t.Fatalf("personal window should still be active: %+v", afterExpiry.SubscriptionWindows[0])
	}
	if afterExpiry.SubscriptionWindows[1].TotalTokens != 0 || afterExpiry.SubscriptionWindows[1].Requests != 0 || afterExpiry.SubscriptionWindows[1].Active {
		t.Fatalf("work window should have reset after 2h elapsed: %+v", afterExpiry.SubscriptionWindows[1])
	}

	// Next request for work-acct starts a fresh rolling window with only the new request's tokens.
	win3 := reloaded.recordResponse(responseRecord{
		Grant:                 Grant{Job: "J1", WorkstreamID: "ws-1"},
		Usage:                 UsageTokens{InputTokens: 300, OutputTokens: 100},
		BillingMode:           BillingSubscription,
		Provider:              "anthropic-sub",
		Account:               "work-acct",
		Model:                 "claude-sonnet-4",
		SubscriptionWindow:    2 * time.Hour,
		EstimatedWindowTokens: 500000,
		StatusCode:            200,
	})
	if win3 == nil || win3.TotalTokens != 400 || win3.Requests != 1 || !win3.Active {
		t.Fatalf("win3 after reset = %+v, want fresh 400 tokens", win3)
	}

	// Concurrent -race stress test on RollingWindowTracker.
	tracker := NewRollingWindowTracker(nowFn)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 25 {
				tracker.Record("prov", "acct", "model", time.Hour, 100000, UsageTokens{InputTokens: 10, OutputTokens: 5})
				_ = tracker.Snapshot()
			}
		})
	}
	wg.Wait()
	final := tracker.Snapshot()
	if len(final) != 1 || final[0].TotalTokens != 8*25*15 || final[0].Requests != 8*25 {
		t.Fatalf("concurrent tracker final = %+v, want 3000 tokens / 200 requests", final)
	}
}

func TestMITMBillingModeOmitsCostForLocalModel(t *testing.T) {
	collectorURL, collected := newOTLPCollector(t)
	pricing := writePricing(t, `{
	  "version": "mitm-local-v1",
	  "default": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0},
	  "models": {
	    "qwen3-coder": {"billing_mode": "local"}
	  }
	}`)
	env := newLLMTestEnv(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"qwen3-coder","usage":{"prompt_tokens":800,"completion_tokens":200}}`)
	}, func(m *LLMMetering) {
		m.PricingFile = pricing
		m.OTLPEndpoint = collectorURL
	})

	tok := env.sortie.mintWithWorkstream("ONS-MITM-LOCAL", "ws-mitm-local")
	req, _ := http.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions",
		strings.NewReader(`{"model":"qwen3-coder","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := env.agentClient(tok).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	_, snap := env.getUsage(t, controlToken)
	j := snap.Jobs["ONS-MITM-LOCAL"]
	if j.BillingMode != BillingLocal || j.TotalTokens != 1000 || j.CostUSD != nil {
		t.Fatalf("MITM local job = %+v, want billing_mode=local total_tokens=1000 cost_usd=nil", j)
	}

	env.g.Close()
	if strings.Contains(collected.all(), `"egress.llm.cost.usd"`) {
		t.Fatalf("MITM local OTLP must omit egress.llm.cost.usd:\n%s", collected.all())
	}
	if !strings.Contains(collected.all(), `"local"`) {
		t.Fatalf("MITM local OTLP missing local billing_mode:\n%s", collected.all())
	}
}
