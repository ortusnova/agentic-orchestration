package egress

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSubscriptionQuotaEstimatorUncalibratedSeedAndNullPct(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSubscriptionQuotaEstimator: %v", err)
	}

	// 1. Seeded uncalibrated subscription uses estimated_window_tokens hint.
	seeded := est.RecordUsage("cloud-sub", "work-acct", "claude-sonnet-4", 5*time.Hour, 1_000_000, UsageTokens{
		InputTokens:  200_000,
		OutputTokens: 50_000,
	})
	if seeded.CalibrationSamples != 0 {
		t.Fatalf("seeded CalibrationSamples = %d, want 0", seeded.CalibrationSamples)
	}
	if seeded.Confidence != QuotaConfidenceUncalibrated {
		t.Fatalf("seeded Confidence = %q, want %q", seeded.Confidence, QuotaConfidenceUncalibrated)
	}
	if seeded.EstimatedWindowCapacityTokens == nil || *seeded.EstimatedWindowCapacityTokens != 1_000_000 {
		t.Fatalf("seeded EstimatedWindowCapacityTokens = %v, want 1000000", seeded.EstimatedWindowCapacityTokens)
	}
	if seeded.EstimatedQuotaUsedPct == nil || math.Abs(*seeded.EstimatedQuotaUsedPct-25.0) > 1e-6 {
		t.Fatalf("seeded EstimatedQuotaUsedPct = %v, want 25.0", seeded.EstimatedQuotaUsedPct)
	}

	// 2. Unseeded uncalibrated subscription reports null capacity and null pct.
	unseeded := est.RecordUsage("cloud-sub", "personal-acct", "claude-sonnet-4", 5*time.Hour, 0, UsageTokens{
		InputTokens:  80_000,
		OutputTokens: 20_000,
	})
	if unseeded.CalibrationSamples != 0 {
		t.Fatalf("unseeded CalibrationSamples = %d, want 0", unseeded.CalibrationSamples)
	}
	if unseeded.Confidence != QuotaConfidenceUncalibrated {
		t.Fatalf("unseeded Confidence = %q, want %q", unseeded.Confidence, QuotaConfidenceUncalibrated)
	}
	if unseeded.EstimatedWindowCapacityTokens != nil {
		t.Fatalf("unseeded EstimatedWindowCapacityTokens = %v, want nil", *unseeded.EstimatedWindowCapacityTokens)
	}
	if unseeded.EstimatedQuotaUsedPct != nil {
		t.Fatalf("unseeded EstimatedQuotaUsedPct = %v, want nil", *unseeded.EstimatedQuotaUsedPct)
	}

	// Verify JSON literally encodes null for unseeded uncalibrated pct and capacity.
	raw, err := json.Marshal(unseeded)
	if err != nil {
		t.Fatalf("marshal unseeded: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	if v, ok := m["estimated_quota_used_pct"]; !ok || v != nil {
		t.Fatalf("JSON estimated_quota_used_pct = (%v, ok=%v), want explicit null", v, ok)
	}
	if v, ok := m["estimated_window_capacity_tokens"]; !ok || v != nil {
		t.Fatalf("JSON estimated_window_capacity_tokens = (%v, ok=%v), want explicit null", v, ok)
	}
	if m["confidence"] != "uncalibrated" {
		t.Fatalf("JSON confidence = %v, want uncalibrated", m["confidence"])
	}
}

func TestSubscriptionQuotaEstimatorMultiWindowReplayCalibrationAndPersistence(t *testing.T) {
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

	stateFile := filepath.Join(t.TempDir(), "quota-estimator.json")
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: stateFile,
		Now:       nowFn,
	})
	if err != nil {
		t.Fatalf("NewSubscriptionQuotaEstimator: %v", err)
	}

	const winDur = 5 * time.Hour
	const seedHint int64 = 1_000_000

	// Cold-start 429 before any locally observed tokens records the trip without poisoning capacity.
	coldTrip := est.RecordQuotaTrip("agy", "work", "claude-sonnet-4", winDur, seedHint, 10*time.Minute)
	if coldTrip.TripCount != 1 || coldTrip.CalibrationSamples != 0 || coldTrip.Confidence != QuotaConfidenceUncalibrated {
		t.Fatalf("cold-start 429 = %+v, want trip_count=1 calibration_samples=0 confidence=uncalibrated", coldTrip)
	}
	if coldTrip.EstimatedWindowCapacityTokens == nil || *coldTrip.EstimatedWindowCapacityTokens != seedHint {
		t.Fatalf("cold-start 429 should preserve seed capacity %d, got %v", seedHint, coldTrip.EstimatedWindowCapacityTokens)
	}

	// Replay 6 rolling windows with varying real 429 thresholds to test conservative P25/EWMA & confidence ladder.
	type replayWin struct {
		tokens         int64
		elapsed        time.Duration
		cooldown       time.Duration
		wantSamples    int
		wantConfidence QuotaConfidence
	}
	windows := []replayWin{
		{tokens: 400_000, elapsed: 90 * time.Minute, cooldown: 15 * time.Minute, wantSamples: 1, wantConfidence: QuotaConfidenceLow},
		{tokens: 500_000, elapsed: 120 * time.Minute, cooldown: 20 * time.Minute, wantSamples: 2, wantConfidence: QuotaConfidenceLow},
		{tokens: 460_000, elapsed: 110 * time.Minute, cooldown: 15 * time.Minute, wantSamples: 3, wantConfidence: QuotaConfidenceMedium},
		{tokens: 480_000, elapsed: 130 * time.Minute, cooldown: 10 * time.Minute, wantSamples: 4, wantConfidence: QuotaConfidenceMedium},
		{tokens: 420_000, elapsed: 100 * time.Minute, cooldown: 15 * time.Minute, wantSamples: 5, wantConfidence: QuotaConfidenceMedium},
		{tokens: 440_000, elapsed: 105 * time.Minute, cooldown: 12 * time.Minute, wantSamples: 6, wantConfidence: QuotaConfidenceHigh},
	}

	var lastStatus SubscriptionQuotaStatus
	for i, w := range windows {
		// Split consumption across two requests within the window.
		half := w.tokens / 2
		est.RecordUsage("agy", "work", "claude-sonnet-4", winDur, seedHint, UsageTokens{InputTokens: half})
		advance(w.elapsed)
		est.RecordUsage("agy", "work", "claude-sonnet-4", winDur, seedHint, UsageTokens{OutputTokens: w.tokens - half})

		st := est.RecordQuotaTrip("agy", "work", "claude-sonnet-4", winDur, seedHint, w.cooldown)
		if st.CalibrationSamples != w.wantSamples {
			t.Fatalf("window %d: calibration_samples = %d, want %d", i+1, st.CalibrationSamples, w.wantSamples)
		}
		if st.Confidence != w.wantConfidence {
			t.Fatalf("window %d: confidence = %q, want %q", i+1, st.Confidence, w.wantConfidence)
		}
		if st.EstimatedWindowCapacityTokens == nil || *st.EstimatedWindowCapacityTokens <= 0 {
			t.Fatalf("window %d: missing empirical capacity", i+1)
		}
		if st.LastObservedCooldownSeconds != int64(w.cooldown/time.Second) {
			t.Fatalf("window %d: last_observed_cooldown_seconds = %d, want %d", i+1, st.LastObservedCooldownSeconds, int64(w.cooldown/time.Second))
		}
		lastObs := st.RecentTrips[len(st.RecentTrips)-1]
		if lastObs.TokensConsumedInWindow != w.tokens || lastObs.WindowElapsedSeconds != int64(w.elapsed/time.Second) {
			t.Fatalf("window %d: observation = %+v, want tokens=%d elapsed=%ds", i+1, lastObs, w.tokens, int64(w.elapsed/time.Second))
		}

		// On window 2 (500k after 400k), conservative P25 is 425k so pct > 100% (tests 0-100%+).
		if i == 1 {
			if *st.EstimatedWindowCapacityTokens != 425_000 {
				t.Fatalf("window 2 conservative capacity = %d, want 425000", *st.EstimatedWindowCapacityTokens)
			}
			if st.EstimatedQuotaUsedPct == nil || *st.EstimatedQuotaUsedPct <= 100.0 {
				t.Fatalf("window 2 pct = %v, want > 100.0", st.EstimatedQuotaUsedPct)
			}
		}

		lastStatus = st
		// Advance past rolling window expiry before next replay window.
		advance(winDur + time.Minute)
	}

	// Verify final conservative capacity across [400k, 420k, 440k, 460k, 480k, 500k]:
	// mean = 450k, P25 = 425k, EWMA ~= 448.1k -> conservative min(P25, EWMA) = 425k (< mean).
	if *lastStatus.EstimatedWindowCapacityTokens != 425_000 {
		t.Fatalf("final conservative capacity = %d, want 425000", *lastStatus.EstimatedWindowCapacityTokens)
	}
	if lastStatus.Confidence != QuotaConfidenceHigh {
		t.Fatalf("final confidence = %q, want high", lastStatus.Confidence)
	}

	// Verify file permissions are restrictive (0600).
	info, err := os.Stat(stateFile)
	if err != nil {
		t.Fatalf("stat state file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("state file perm = %#o, want 0600", perm)
	}

	// Start a fresh window after the last expiry, consume 212,500 tokens (exactly 50% of 425k).
	est.RecordUsage("agy", "work", "claude-sonnet-4", winDur, seedHint, UsageTokens{InputTokens: 212_500})

	// Simulate restart: load fresh estimator from stateFile.
	reloaded, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: stateFile,
		Now:       nowFn,
	})
	if err != nil {
		t.Fatalf("reload estimator: %v", err)
	}
	snaps := reloaded.Snapshot()
	if len(snaps) != 1 {
		t.Fatalf("reloaded snapshots = %d, want 1", len(snaps))
	}
	got := snaps[0]
	if got.CalibrationSamples != 6 || got.Confidence != QuotaConfidenceHigh || got.TripCount != 7 {
		t.Fatalf("reloaded calibration = %+v, want samples=6 confidence=high trips=7", got)
	}
	if got.EstimatedWindowCapacityTokens == nil || *got.EstimatedWindowCapacityTokens != 425_000 {
		t.Fatalf("reloaded capacity = %v, want 425000", got.EstimatedWindowCapacityTokens)
	}
	if got.EstimatedQuotaUsedPct == nil || math.Abs(*got.EstimatedQuotaUsedPct-50.0) > 1e-6 {
		t.Fatalf("reloaded pct = %v, want 50.0", got.EstimatedQuotaUsedPct)
	}
	if got.TokensConsumedInWindow != 212_500 || !got.Active {
		t.Fatalf("reloaded active window = %+v, want 212500 active", got)
	}

	// Corrupt state file fails closed on load.
	badPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{StateFile: badPath}); err == nil {
		t.Fatal("expected error loading corrupt quota state file")
	}
}

func TestSubscriptionQuotaEstimatorConcurrentRace(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	stateFile := filepath.Join(t.TempDir(), "race-state.json")
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: stateFile,
		Now:       nowFn,
	})
	if err != nil {
		t.Fatalf("NewSubscriptionQuotaEstimator: %v", err)
	}

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Go(func() {
			for i := range 20 {
				est.RecordUsage("prov", "acct", "model-a", time.Hour, 100_000, UsageTokens{InputTokens: 100, OutputTokens: 50})
				if i%10 == 0 && g%2 == 0 {
					est.RecordQuotaTrip("prov", "acct", "model-a", time.Hour, 100_000, 30*time.Second)
				}
				_ = est.Snapshot()
				_ = est.WindowSnapshots()
			}
		})
	}
	wg.Wait()

	snaps := est.Snapshot()
	if len(snaps) != 1 {
		t.Fatalf("snaps = %d, want 1", len(snaps))
	}
	if snaps[0].TotalTokens != 6*20*150 || snaps[0].Requests != 6*20 {
		t.Fatalf("final concurrent totals = %+v, want tokens=%d requests=%d", snaps[0], 6*20*150, 6*20)
	}
	if snaps[0].TripCount != 6 {
		t.Fatalf("final trip_count = %d, want 6", snaps[0].TripCount)
	}
}

func TestGatewayUsageExposureSubscriptionQuotasBillingModesAnd429FailoverCalibration(t *testing.T) {
	var subCalls atomic.Int32
	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.Host, "sub.cloud.internal"):
			n := subCalls.Add(1)
			if n <= 2 {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"sub-ok","object":"chat.completion","model":"claude-sonnet-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"input_tokens":40000,"output_tokens":10000}}`)
				return
			}
			// 3rd call hits real upstream 429 with Retry-After header; gateway fails over to API fallback!
			w.Header().Set("Retry-After", "180")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"status":"RESOURCE_EXHAUSTED","message":"subscription quota exceeded"}}`)
		case strings.Contains(r.Host, "api.cloud.internal"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"api-fb","object":"chat.completion","model":"claude-sonnet-4","choices":[{"index":0,"message":{"role":"assistant","content":"fallback"},"finish_reason":"stop"}],"usage":{"input_tokens":10000,"output_tokens":2000}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}

	pricing := writePricing(t, `{
	  "version": "quota-test-v1",
	  "default": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0},
	  "models": {
	    "claude-sonnet-4": {"billing_mode": "api", "input_per_mtok": 3.0, "output_per_mtok": 15.0}
	  }
	}`)
	stateFile := filepath.Join(t.TempDir(), "egress-quota-state.json")

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)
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

	cfg := testGatewayConfig(t, `{
	  "backends": {
	    "cloud-sub": {"base_url": "https://sub.cloud.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription", "subscription_window": "5h", "estimated_window_tokens": 500000, "account": "team-pro"},
	    "cloud-api": {"base_url": "https://api.cloud.internal/v1", "transport": "nono", "billing_mode": "api", "account": "api-org"}
	  },
	  "aliases": {
	    "work": [
	      {"backend": "cloud-sub", "model": "claude-sonnet-4"},
	      {"backend": "cloud-api", "model": "claude-sonnet-4"}
	    ]
	  }
	}`)

	env := newGatewayEnv(t, cfg, nonoHandler, func(m *LLMMetering) {
		m.PricingFile = pricing
		m.StateFile = stateFile
		m.Now = nowFn
	})

	tok := env.sortie.mintWithWorkstream("JOB-FAILOVER", "ws-failover")

	// Calls 1 & 2 succeed on cloud-sub (50k + 50k = 100k tokens consumed in window).
	for range 2 {
		reply := env.post(tok, GatewayChatPath, `{"model":"work","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
		if reply.Status != http.StatusOK {
			t.Fatalf("sub call status = %d, body = %s", reply.Status, reply.Body)
		}
		advance(15 * time.Minute)
	}

	// Before any 429: uncalibrated with seed 500k -> 100k / 500k = 20%.
	_, beforeSnap := env.getUsage(t)
	if len(beforeSnap.SubscriptionQuotas) != 1 {
		t.Fatalf("before SubscriptionQuotas = %+v, want 1", beforeSnap.SubscriptionQuotas)
	}
	bq := beforeSnap.SubscriptionQuotas[0]
	if bq.Confidence != QuotaConfidenceUncalibrated || bq.CalibrationSamples != 0 || bq.EstimatedWindowCapacityTokens == nil || *bq.EstimatedWindowCapacityTokens != 500_000 {
		t.Fatalf("before 429 quota = %+v, want uncalibrated seed 500000", bq)
	}
	if bq.EstimatedQuotaUsedPct == nil || math.Abs(*bq.EstimatedQuotaUsedPct-20.0) > 1e-6 {
		t.Fatalf("before 429 pct = %v, want 20.0", bq.EstimatedQuotaUsedPct)
	}

	// Call 3 hits real 429 on cloud-sub (at 100k tokens, Retry-After: 180) and fails over to cloud-api!
	reply3 := env.post(tok, GatewayChatPath, `{"model":"work","stream":false,"messages":[{"role":"user","content":"hi3"}]}`)
	if reply3.Status != http.StatusOK {
		t.Fatalf("failover call status = %d, body = %s", reply3.Status, reply3.Body)
	}

	// Inspect raw GET /v1/usage JSON.
	req, _ := http.NewRequest(http.MethodGet, env.gate.URL+UsagePath, nil)
	req.Header.Set("X-Tenant-ID", "tenant-test")
	req.Header.Set("Authorization", "Bearer "+controlToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	rawUsage, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	var snap UsageSnapshot
	if err := json.Unmarshal(rawUsage, &snap); err != nil {
		t.Fatalf("unmarshal usage: %v", err)
	}
	if len(snap.SubscriptionQuotas) != 1 {
		t.Fatalf("after 429 SubscriptionQuotas = %+v, want 1", snap.SubscriptionQuotas)
	}
	aq := snap.SubscriptionQuotas[0]
	if aq.Provider != "cloud-sub" || aq.Account != "team-pro" || aq.Model != "claude-sonnet-4" {
		t.Fatalf("unexpected tuple: %+v", aq)
	}
	if aq.CalibrationSamples != 1 || aq.Confidence != QuotaConfidenceLow {
		t.Fatalf("after 429 calibration = %+v, want samples=1 confidence=low", aq)
	}
	if aq.EstimatedWindowCapacityTokens == nil || *aq.EstimatedWindowCapacityTokens != 100_000 {
		t.Fatalf("after 429 empirical capacity = %v, want 100000", aq.EstimatedWindowCapacityTokens)
	}
	if aq.EstimatedQuotaUsedPct == nil || math.Abs(*aq.EstimatedQuotaUsedPct-100.0) > 1e-6 {
		t.Fatalf("after 429 pct = %v, want 100.0", aq.EstimatedQuotaUsedPct)
	}
	if aq.LastObservedCooldownSeconds != 180 || len(aq.RecentTrips) != 1 || aq.RecentTrips[0].TokensConsumedInWindow != 100_000 {
		t.Fatalf("after 429 trip metadata = %+v", aq)
	}

	// Verify billing_modes summary separates subscription (null cost_usd) and api (priced cost_usd).
	subBM, okSub := snap.BillingModes["subscription"]
	apiBM, okAPI := snap.BillingModes["api"]
	if !okSub || !okAPI {
		t.Fatalf("billing_modes = %+v, want both subscription and api", snap.BillingModes)
	}
	if subBM.TotalTokens != 100_000 || subBM.Requests != 2 || subBM.CostUSD != nil {
		t.Fatalf("subscription billing_mode = %+v, want 100000 tokens, 2 requests, nil cost", subBM)
	}
	// API fallback: 10k input ($0.03) + 2k output ($0.03) = $0.06.
	if apiBM.TotalTokens != 12_000 || apiBM.Requests != 1 || apiBM.CostUSD == nil || math.Abs(*apiBM.CostUSD-0.06) > 1e-6 {
		t.Fatalf("api billing_mode = %+v, want 12000 tokens, 1 request, $0.06", apiBM)
	}

	// Verify calibration and billing_modes survive quotaStore restart from stateFile.
	reloaded, err := newQuotaStore(QuotaLimits{}, stateFile, "quota-test-v1", nowFn, nil)
	if err != nil {
		t.Fatalf("reload quotaStore: %v", err)
	}
	rs := reloaded.snapshot("", "")
	if len(rs.SubscriptionQuotas) != 1 || rs.SubscriptionQuotas[0].CalibrationSamples != 1 || rs.SubscriptionQuotas[0].Confidence != QuotaConfidenceLow {
		t.Fatalf("reloaded SubscriptionQuotas = %+v", rs.SubscriptionQuotas)
	}
	if rs.BillingModes["subscription"].CostUSD != nil || rs.BillingModes["api"].CostUSD == nil {
		t.Fatalf("reloaded BillingModes = %+v", rs.BillingModes)
	}
}

func TestParseRetryAfterAndUpstreamQuotaTripDetection(t *testing.T) {
	now := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	if got := ParseRetryAfter("90", now, 30*time.Second); got != 90*time.Second {
		t.Fatalf("delta seconds = %v, want 90s", got)
	}
	httpDate := now.Add(2 * time.Minute).Format(http.TimeFormat)
	if got := ParseRetryAfter(httpDate, now, 30*time.Second); got != 2*time.Minute {
		t.Fatalf("http-date = %v, want 2m", got)
	}
	if got := ParseRetryAfter("", now, 45*time.Second); got != 45*time.Second {
		t.Fatalf("empty fallback = %v, want 45s", got)
	}
	if !IsUpstreamQuotaTrip(http.StatusTooManyRequests, "") {
		t.Fatal("429 should be detected as upstream quota trip")
	}
	if !IsUpstreamQuotaTrip(http.StatusServiceUnavailable, `{"error":{"status":"RESOURCE_EXHAUSTED"}}`) {
		t.Fatal("503 RESOURCE_EXHAUSTED should be detected as upstream quota trip")
	}
	if IsUpstreamQuotaTrip(http.StatusOK, "RESOURCE_EXHAUSTED") {
		t.Fatal("200 OK should never be classified as quota trip")
	}
}

func TestGatewayNonFailoverResourceExhaustedCalibratesQuota(t *testing.T) {
	var calls atomic.Int32
	nonoHandler := func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Host, "sub.cloud.internal") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"ok-1","object":"chat.completion","model":"claude-sonnet-4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"input_tokens":60000,"output_tokens":15000}}`)
			return
		}
		// Non-failover 403 with RESOURCE_EXHAUSTED must still calibrate subscription capacity.
		w.Header().Set("Retry-After", "240")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"error":{"status":"RESOURCE_EXHAUSTED","message":"subscription quota exhausted"}}`)
	}

	cfg := testGatewayConfig(t, `{
	  "backends": {
	    "cloud-sub": {"base_url": "https://sub.cloud.internal/v1", "transport": "nono-oauth", "billing_mode": "subscription", "subscription_window": "5h", "account": "team-pro"}
	  },
	  "aliases": {
	    "work": [{"backend": "cloud-sub", "model": "claude-sonnet-4"}]
	  }
	}`)
	env := newGatewayEnv(t, cfg, nonoHandler, nil)
	tok := env.sortie.mintWithWorkstream("JOB-403-RE", "ws-403")

	reply1 := env.post(tok, GatewayChatPath, `{"model":"work","stream":false,"messages":[{"role":"user","content":"hi"}]}`)
	if reply1.Status != http.StatusOK {
		t.Fatalf("call 1 status = %d, body = %s", reply1.Status, reply1.Body)
	}
	reply2 := env.post(tok, GatewayChatPath, `{"model":"work","stream":false,"messages":[{"role":"user","content":"hi2"}]}`)
	if reply2.Status != http.StatusForbidden {
		t.Fatalf("call 2 status = %d, want 403", reply2.Status)
	}

	_, snap := env.getUsage(t)
	if len(snap.SubscriptionQuotas) != 1 {
		t.Fatalf("SubscriptionQuotas = %+v, want 1", snap.SubscriptionQuotas)
	}
	q := snap.SubscriptionQuotas[0]
	if q.CalibrationSamples != 1 || q.Confidence != QuotaConfidenceLow {
		t.Fatalf("calibration = (samples=%d, conf=%q), want (1, low)", q.CalibrationSamples, q.Confidence)
	}
	if q.EstimatedWindowCapacityTokens == nil || *q.EstimatedWindowCapacityTokens != 75_000 {
		t.Fatalf("capacity = %v, want 75000", q.EstimatedWindowCapacityTokens)
	}
	if q.LastObservedCooldownSeconds != 240 {
		t.Fatalf("cooldown = %ds, want 240s", q.LastObservedCooldownSeconds)
	}
}
