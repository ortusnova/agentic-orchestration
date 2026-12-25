package billing

import (
	"encoding/json"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestModesValidationAndTokenEstimation(t *testing.T) {
	modes := Modes()
	if len(modes) != 3 || modes[0] != ModeAPI || modes[1] != ModeLocal || modes[2] != ModeSubscription {
		t.Fatalf("Modes() = %v, want [api local subscription]", modes)
	}
	for _, tc := range []struct {
		mode  Mode
		valid bool
		norm  Mode
	}{
		{ModeAPI, true, ModeAPI},
		{ModeMetered, true, ModeAPI},
		{ModeLocal, true, ModeLocal},
		{ModeSubscription, true, ModeSubscription},
		{Mode("  local  "), true, ModeLocal},
		{Mode(""), false, ModeAPI},
		{Mode("unknown"), false, ModeAPI},
	} {
		if got := tc.mode.Valid(); got != tc.valid {
			t.Errorf("Mode(%q).Valid() = %v, want %v", tc.mode, got, tc.valid)
		}
		if got := tc.mode.Normalize(); got != tc.norm {
			t.Errorf("Mode(%q).Normalize() = %q, want %q", tc.mode, got, tc.norm)
		}
	}

	if _, err := ValidateAccountLabel(strings.Repeat("a", 128)); err != nil {
		t.Fatalf("128-char label should pass: %v", err)
	}
	if _, err := ValidateAccountLabel(strings.Repeat("a", 129)); err == nil {
		t.Fatal("129-char label must fail")
	}
	if _, err := ValidateAccountLabel("bad\x7flabel"); err == nil {
		t.Fatal("DEL control char must fail")
	}

	if got := EstimateTokensFromLengths(0, -10); got.InputTokens != 0 || got.OutputTokens != 0 || got.Total() != 0 {
		t.Fatalf("EstimateTokensFromLengths(0,-10) = %+v, want zeroes", got)
	}
	if got := EstimateTokensFromLengths(16, 17); got.InputTokens != 4 || got.OutputTokens != 5 || got.Total() != 9 {
		t.Fatalf("EstimateTokensFromLengths(16,17) = %+v, want 4/5", got)
	}
}

func TestPricingLoadLookupAndCost(t *testing.T) {
	def, err := LoadPricing("")
	if err != nil || def.Version == "" {
		t.Fatalf("LoadPricing('') = (%v, %v)", def, err)
	}

	if _, err := LoadPricing(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("expected error for missing pricing file")
	}

	dir := t.TempDir()
	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPricing(badJSON); err == nil {
		t.Fatal("expected error for malformed pricing JSON")
	}

	badDefaultMode := filepath.Join(dir, "bad-default-mode.json")
	if err := os.WriteFile(badDefaultMode, []byte(`{"default":{"billing_mode":"invalid"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPricing(badDefaultMode); err == nil {
		t.Fatal("expected error for invalid default billing_mode")
	}

	badModelMode := filepath.Join(dir, "bad-model-mode.json")
	if err := os.WriteFile(badModelMode, []byte(`{"models":{"m1":{"billing_mode":"invalid"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPricing(badModelMode); err == nil {
		t.Fatal("expected error for invalid model billing_mode")
	}

	customPath := filepath.Join(dir, "custom.json")
	customBody := `{
		"default": {"billing_mode": "metered", "input_per_mtok": 1.0, "output_per_mtok": 2.0},
		"models": {
			"local-llm": {"billing_mode": "local"},
			"sub-llm": {"billing_mode": "subscription"},
			"claude-sonnet-4": {"input_per_mtok": 3.0, "output_per_mtok": 15.0, "cache_read_per_mtok": 0.3, "cache_write_per_mtok": 3.75},
			"claude-sonnet-4-extended": {"input_per_mtok": 4.0, "output_per_mtok": 20.0}
		}
	}`
	if err := os.WriteFile(customPath, []byte(customBody), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadPricing(customPath)
	if err != nil {
		t.Fatalf("LoadPricing(custom) = %v", err)
	}
	if cfg.Version != "custom" || cfg.Default.BillingMode != ModeAPI {
		t.Fatalf("unexpected loaded pricing metadata: %+v", cfg)
	}

	// Nil receiver falls back to DefaultPricing.
	var nilCfg *PricingConfig
	if r := nilCfg.RateFor("claude-opus-4-20260101"); r.InputPerMTok != 15.0 {
		t.Fatalf("nil PricingConfig.RateFor(claude-opus-4-20260101) = %+v", r)
	}
	// Longest prefix match.
	if r := cfg.RateFor("claude-sonnet-4-extended-v2"); r.InputPerMTok != 4.0 {
		t.Fatalf("longest prefix RateFor = %+v, want 4.0", r)
	}
	// Bedrock regional + vendor prefix and ARN inference profile.
	if r := cfg.RateFor("us.anthropic.claude-sonnet-4-20250514-v1:0"); r.InputPerMTok != 3.0 {
		t.Fatalf("bedrock regional prefix RateFor = %+v, want 3.0", r)
	}
	if r := cfg.RateFor("arn:aws:bedrock:us-east-1:123456789012:inference-profile/global.anthropic.claude-sonnet-4-v1"); r.InputPerMTok != 3.0 {
		t.Fatalf("bedrock ARN RateFor = %+v, want 3.0", r)
	}
	// Empty / unknown model falls back to Default.
	if r := cfg.RateFor(""); r.InputPerMTok != 1.0 {
		t.Fatalf("RateFor('') = %+v, want default 1.0", r)
	}
	if r := cfg.RateFor("unlisted-model"); r.InputPerMTok != 1.0 {
		t.Fatalf("RateFor(unlisted) = %+v, want default 1.0", r)
	}

	// Effective billing modes and CostUSDForBilling.
	if got := cfg.EffectiveBillingMode("", "local-llm"); got != ModeLocal {
		t.Fatalf("EffectiveBillingMode(local-llm) = %q, want local", got)
	}
	if got := cfg.EffectiveBillingMode(ModeSubscription, "claude-sonnet-4"); got != ModeSubscription {
		t.Fatalf("explicit declared mode must win: got %q", got)
	}
	if got := cfg.EffectiveBillingMode("", "sub-llm"); got != ModeSubscription {
		t.Fatalf("EffectiveBillingMode(sub-llm) = %q, want subscription", got)
	}
	u := UsageTokens{
		Model:            "claude-sonnet-4",
		InputTokens:      500_000,
		OutputTokens:     200_000,
		CacheReadTokens:  1_000_000,
		CacheWriteTokens: 1_000_000,
	}
	cost := cfg.CostUSD("", u)
	wantCost := 1.5 + 3.0 + 0.3 + 3.75
	if math.Abs(cost-wantCost) > 1e-9 {
		t.Fatalf("CostUSD = %v, want %v", cost, wantCost)
	}
	if p := cfg.CostUSDForBilling("", "local-llm", u); p != nil {
		t.Fatalf("local billing mode must return nil CostUSD, got %v", *p)
	}
	if p := cfg.CostUSDForBilling(ModeAPI, "", u); p == nil || math.Abs(*p-wantCost) > 1e-9 {
		t.Fatalf("CostUSDForBilling(api) = %v, want %v", p, wantCost)
	}

	// SubjectUsage and BillingModeUsageSummary helpers.
	var su SubjectUsage
	if su.CostUSDValue() != 0 {
		t.Fatalf("nil CostUSDValue = %v, want 0", su.CostUSDValue())
	}
	v := 1.25
	su.CostUSD = &v
	if su.CostUSDValue() != 1.25 {
		t.Fatalf("CostUSDValue = %v, want 1.25", su.CostUSDValue())
	}
	if CloneFloat64Ptr(nil) != nil {
		t.Fatal("CloneFloat64Ptr(nil) must return nil")
	}
	sum := BillingModeUsageSummary{BillingMode: ModeAPI, CostUSD: &v}
	cloned := sum.Clone()
	*cloned.CostUSD = 9.99
	if *sum.CostUSD != 1.25 {
		t.Fatal("BillingModeUsageSummary.Clone must deep-copy CostUSD")
	}
}

func TestRollingWindowTrackerTenantIsolationAndExpiry(t *testing.T) {
	var nilTracker *RollingWindowTracker
	if snaps := nilTracker.Snapshot(); snaps != nil {
		t.Fatalf("nil Snapshot = %v", snaps)
	}
	if _, ok := nilTracker.LookupForTenant("t1", "p", "a", "m"); ok {
		t.Fatal("nil LookupForTenant must return false")
	}
	nilTracker.Load([]SubscriptionWindowUsage{{Provider: "p"}})

	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	tr := NewRollingWindowTracker(func() time.Time { return now })
	if tr.Snapshot() != nil {
		t.Fatal("empty tracker Snapshot should return nil")
	}

	// Record identical (provider, account, model) under tenant-a, tenant-b, and legacy "".
	wA := tr.RecordForTenant("tenant-a", "anthropic", "acct-1", "claude-sonnet-4", time.Hour, 5000, UsageTokens{InputTokens: 100, OutputTokens: 50})
	wB := tr.RecordForTenant("tenant-b", "anthropic", "acct-1", "claude-sonnet-4", time.Hour, 5000, UsageTokens{InputTokens: 400, OutputTokens: 200})
	wLegacy := tr.Record("", "", "", 0, 0, UsageTokens{InputTokens: 10})

	if wA.TenantID != "tenant-a" || wA.TotalTokens != 150 {
		t.Fatalf("tenant-a window = %+v", wA)
	}
	if wB.TenantID != "tenant-b" || wB.TotalTokens != 600 {
		t.Fatalf("tenant-b window = %+v", wB)
	}
	if wLegacy.TenantID != "" || wLegacy.Provider != "default" || wLegacy.Account != DefaultAccountLabel || wLegacy.Model != "unknown" {
		t.Fatalf("legacy default normalization = %+v", wLegacy)
	}

	// Tenant-scoped snapshots must never leak other tenants.
	snapsA := tr.SnapshotForTenant("tenant-a")
	if len(snapsA) != 1 || snapsA[0].TenantID != "tenant-a" || snapsA[0].TotalTokens != 150 {
		t.Fatalf("SnapshotForTenant(tenant-a) = %+v", snapsA)
	}
	snapsB := tr.SnapshotForTenant("tenant-b")
	if len(snapsB) != 1 || snapsB[0].TenantID != "tenant-b" || snapsB[0].TotalTokens != 600 {
		t.Fatalf("SnapshotForTenant(tenant-b) = %+v", snapsB)
	}
	if len(tr.SnapshotForTenant("tenant-c")) != 0 {
		t.Fatal("SnapshotForTenant(tenant-c) must be empty")
	}
	if all := tr.Snapshot(); len(all) != 3 {
		t.Fatalf("Snapshot() count = %d, want 3", len(all))
	}

	// Lookup and duration resize within active window.
	tr.RecordForTenant("tenant-a", "anthropic", "acct-1", "claude-sonnet-4", 2*time.Hour, 6000, UsageTokens{InputTokens: 50})
	gotA, ok := tr.LookupForTenant("tenant-a", "anthropic", "acct-1", "claude-sonnet-4")
	if !ok || gotA.TotalTokens != 200 || gotA.WindowSeconds != 7200 || gotA.EstimatedWindowTokens != 6000 {
		t.Fatalf("LookupForTenant(tenant-a) = (%+v, %v)", gotA, ok)
	}

	// Advance past tenant-b's 1h window (but before tenant-a's 2h window).
	now = now.Add(90 * time.Minute)
	gotB, ok := tr.LookupForTenant("tenant-b", "anthropic", "acct-1", "claude-sonnet-4")
	if !ok || gotB.Active || gotB.TotalTokens != 0 {
		t.Fatalf("expired tenant-b window = %+v, want reset & inactive", gotB)
	}
	gotA, _ = tr.LookupForTenant("tenant-a", "anthropic", "acct-1", "claude-sonnet-4")
	if !gotA.Active || gotA.TotalTokens != 200 {
		t.Fatalf("tenant-a 2h window must remain active: %+v", gotA)
	}

	// Recording into expired tenant-b starts a fresh window.
	wB2 := tr.RecordForTenant("tenant-b", "anthropic", "acct-1", "claude-sonnet-4", time.Hour, 5000, UsageTokens{InputTokens: 77})
	if !wB2.Active || wB2.TotalTokens != 77 || wB2.Requests != 1 {
		t.Fatalf("restarted tenant-b window = %+v", wB2)
	}

	// Load preserves TenantID and WindowSeconds fallback.
	tr2 := NewRollingWindowTracker(func() time.Time { return now })
	tr2.Load([]SubscriptionWindowUsage{
		{TenantID: "tenant-a", Provider: "p1", Account: "a1", Model: "m1", WindowSeconds: 1800, TotalTokens: 99, WindowStartedAt: now, WindowResetsAt: now.Add(30 * time.Minute)},
		{TenantID: "tenant-b", Provider: "p1", Account: "a1", Model: "m1", Window: "1h", TotalTokens: 42, WindowStartedAt: now, WindowResetsAt: now.Add(time.Hour)},
	})
	if sa := tr2.SnapshotForTenant("tenant-a"); len(sa) != 1 || sa[0].TotalTokens != 99 || sa[0].WindowSeconds != 1800 {
		t.Fatalf("loaded tenant-a = %+v", sa)
	}
	if sb := tr2.SnapshotForTenant("tenant-b"); len(sb) != 1 || sb[0].TotalTokens != 42 {
		t.Fatalf("loaded tenant-b = %+v", sb)
	}
}

func TestSubscriptionQuotaEstimatorCalibrationTenantsAndPersistence(t *testing.T) {
	var nilEst *SubscriptionQuotaEstimator
	if len(nilEst.Snapshot()) != 0 || nilEst.ExportState() != nil {
		t.Fatal("nil estimator should return empty snapshot/state")
	}
	if _, ok := nilEst.StatusForTenant("t1", "p", "a", "m"); ok {
		t.Fatal("nil estimator StatusForTenant must return false")
	}
	nilEst.LoadEntries([]PersistedQuotaEntry{{}})
	nilEst.LoadLegacyWindows([]SubscriptionWindowUsage{{}})

	// Confidence tiers.
	if QuotaConfidenceForSamples(0) != QuotaConfidenceUncalibrated ||
		QuotaConfidenceForSamples(1) != QuotaConfidenceLow ||
		QuotaConfidenceForSamples(2) != QuotaConfidenceLow ||
		QuotaConfidenceForSamples(3) != QuotaConfidenceMedium ||
		QuotaConfidenceForSamples(5) != QuotaConfidenceMedium ||
		QuotaConfidenceForSamples(6) != QuotaConfidenceHigh {
		t.Fatal("unexpected confidence tier mapping")
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	statePath := filepath.Join(t.TempDir(), "sub", "quota.json")
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: statePath,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSubscriptionQuotaEstimator: %v", err)
	}

	// Zero-token trip increments TripCount without calibrating capacity.
	zTrip := est.RecordQuotaTripForTenant("tenant-a", "prov", "acct", "m1", time.Hour, 1000, -5*time.Second)
	if zTrip.TenantID != "tenant-a" || zTrip.TripCount != 1 || zTrip.CalibrationSamples != 0 || zTrip.Confidence != QuotaConfidenceUncalibrated {
		t.Fatalf("zero-token trip = %+v", zTrip)
	}
	if zTrip.EstimatedWindowCapacityTokens == nil || *zTrip.EstimatedWindowCapacityTokens != 1000 {
		t.Fatalf("seed capacity should be used before calibration: %+v", zTrip)
	}

	// Drive 6 calibrated trips across rolling windows for tenant-a to reach High confidence.
	sampleTotals := []int64{1000, 1200, 900, 1100, 950, 1050}
	for i, tok := range sampleTotals {
		now = now.Add(2 * time.Hour)
		est.RecordUsageForTenant("tenant-a", "prov", "acct", "m1", time.Hour, 5000, UsageTokens{InputTokens: tok})
		now = now.Add(10 * time.Minute)
		st := est.RecordQuotaTripForTenant("tenant-a", "prov", "acct", "m1", time.Hour, 5000, time.Duration(i+1)*10*time.Second)
		if st.CalibrationSamples != i+1 {
			t.Fatalf("step %d: calibration samples = %d, want %d", i, st.CalibrationSamples, i+1)
		}
	}

	// Record isolated usage for tenant-b on exact same (prov, acct, m1).
	est.RecordUsageForTenant("tenant-b", "prov", "acct", "m1", time.Hour, 8000, UsageTokens{InputTokens: 400})

	stA, ok := est.StatusForTenant("tenant-a", "prov", "acct", "m1")
	if !ok || stA.Confidence != QuotaConfidenceHigh || stA.CalibrationSamples != 6 || stA.EstimatedWindowCapacityTokens == nil {
		t.Fatalf("tenant-a high confidence status = %+v", stA)
	}
	if *stA.EstimatedWindowCapacityTokens < 900 || *stA.EstimatedWindowCapacityTokens > 1200 {
		t.Fatalf("estimated conservative capacity out of expected range: %d", *stA.EstimatedWindowCapacityTokens)
	}
	if stA.EstimatedQuotaUsedPct == nil || *stA.EstimatedQuotaUsedPct <= 0 {
		t.Fatalf("expected positive quota used pct: %+v", stA)
	}

	stB, ok := est.StatusForTenant("tenant-b", "prov", "acct", "m1")
	if !ok || stB.Confidence != QuotaConfidenceUncalibrated || stB.TotalTokens != 400 || stB.CalibrationSamples != 0 {
		t.Fatalf("tenant-b must be isolated from tenant-a calibration: %+v", stB)
	}

	if snapsA := est.SnapshotForTenant("tenant-a"); len(snapsA) != 1 || snapsA[0].TenantID != "tenant-a" {
		t.Fatalf("SnapshotForTenant(tenant-a) = %+v", snapsA)
	}
	if wsB := est.WindowSnapshotsForTenant("tenant-b"); len(wsB) != 1 || wsB[0].TenantID != "tenant-b" || wsB[0].TotalTokens != 400 {
		t.Fatalf("WindowSnapshotsForTenant(tenant-b) = %+v", wsB)
	}
	if allWS := est.WindowSnapshots(); len(allWS) != 2 {
		t.Fatalf("WindowSnapshots() len = %d, want 2", len(allWS))
	}

	// Reload from disk and verify tenant-scoped state survived intact.
	reloaded, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: statePath,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("reload estimator: %v", err)
	}
	rA, ok := reloaded.StatusForTenant("tenant-a", "prov", "acct", "m1")
	if !ok || rA.CalibrationSamples != 6 || rA.Confidence != QuotaConfidenceHigh {
		t.Fatalf("reloaded tenant-a = %+v", rA)
	}
	rB, ok := reloaded.StatusForTenant("tenant-b", "prov", "acct", "m1")
	if !ok || rB.TotalTokens != 400 || rB.CalibrationSamples != 0 {
		t.Fatalf("reloaded tenant-b = %+v", rB)
	}

	// LoadLegacyWindows must not overwrite existing entries, but should add missing ones.
	reloaded.LoadLegacyWindows([]SubscriptionWindowUsage{
		{TenantID: "tenant-b", Provider: "prov", Account: "acct", Model: "m1", TotalTokens: 99999},
		{TenantID: "tenant-c", Provider: "prov", Account: "acct", Model: "m2", WindowSeconds: 3600, TotalTokens: 123, WindowStartedAt: now, WindowResetsAt: now.Add(time.Hour)},
	})
	if bCheck, _ := reloaded.StatusForTenant("tenant-b", "prov", "acct", "m1"); bCheck.TotalTokens != 400 {
		t.Fatalf("LoadLegacyWindows overwrote existing tenant-b entry: %+v", bCheck)
	}
	if cCheck, ok := reloaded.StatusForTenant("tenant-c", "prov", "acct", "m2"); !ok || cCheck.TotalTokens != 123 {
		t.Fatalf("LoadLegacyWindows did not restore tenant-c entry: (%+v, %v)", cCheck, ok)
	}

	// LoadEntries backfills CapacitySamples from Observations and caps history at maxCalibrationHistory.
	var manyObs []QuotaTripObservation
	for i := range maxCalibrationHistory + 10 {
		manyObs = append(manyObs, QuotaTripObservation{
			TokensConsumedInWindow: int64(500 + i),
			Timestamp:              now,
		})
	}
	reloaded.LoadEntries([]PersistedQuotaEntry{{
		Window:       SubscriptionWindowUsage{TenantID: "tenant-d", Provider: "p", Account: "a", Model: "m"},
		Observations: manyObs,
	}})
	dCheck, ok := reloaded.StatusForTenant("tenant-d", "p", "a", "m")
	if !ok || len(dCheck.RecentTrips) != maxCalibrationHistory || dCheck.CalibrationSamples != maxCalibrationHistory {
		t.Fatalf("history cap / backfill failed: len=%d samples=%d", len(dCheck.RecentTrips), dCheck.CalibrationSamples)
	}

	// Verify JSON tags omit empty tenant_id and include non-empty tenant_id.
	bJSON, err := json.Marshal(rB)
	if err != nil || !strings.Contains(string(bJSON), `"tenant_id":"tenant-b"`) {
		t.Fatalf("marshaled tenant-b status missing tenant_id: %s (%v)", string(bJSON), err)
	}

	// Empty state file and invalid JSON state file handling.
	emptyPath := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(emptyPath, []byte("   "), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{StateFile: emptyPath}); err != nil {
		t.Fatalf("empty state file should load cleanly: %v", err)
	}
	corruptPath := filepath.Join(t.TempDir(), "corrupt.json")
	if err := os.WriteFile(corruptPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{StateFile: corruptPath}); err == nil {
		t.Fatal("corrupt state file must return error")
	}
}

func TestUpstreamQuotaTripAndRetryAfterHelpers(t *testing.T) {
	if !IsUpstreamQuotaTrip(http.StatusTooManyRequests, "") {
		t.Fatal("429 must be detected as quota trip")
	}
	if IsUpstreamQuotaTrip(http.StatusOK, "resource_exhausted") {
		t.Fatal("200 OK must not be detected as quota trip")
	}
	if !IsUpstreamQuotaTrip(http.StatusForbidden, `{"error":"RESOURCE_EXHAUSTED"}`) {
		t.Fatal("403 RESOURCE_EXHAUSTED must be detected as quota trip")
	}
	if !IsUpstreamQuotaTrip(http.StatusBadRequest, "quota exceeded for plan") {
		t.Fatal("400 quota exceeded must be detected as quota trip")
	}
	if IsUpstreamQuotaTrip(http.StatusInternalServerError, "internal server error") {
		t.Fatal("generic 500 must not be detected as quota trip")
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	fb := 45 * time.Second
	if got := ParseRetryAfter("", now, fb); got != fb {
		t.Fatalf("empty Retry-After = %v, want %v", got, fb)
	}
	if got := ParseRetryAfter("120", now, fb); got != 120*time.Second {
		t.Fatalf("delta-seconds Retry-After = %v, want 120s", got)
	}
	if got := ParseRetryAfter("12.3", now, fb); got != 13*time.Second {
		t.Fatalf("float Retry-After = %v, want 13s", got)
	}
	httpDate := now.Add(90 * time.Second).Format(http.TimeFormat)
	if got := ParseRetryAfter(httpDate, now, fb); got != 90*time.Second {
		t.Fatalf("HTTP-date Retry-After = %v, want 90s", got)
	}
	if got := ParseRetryAfter("not-a-date", now, fb); got != fb {
		t.Fatalf("invalid Retry-After = %v, want fallback %v", got, fb)
	}
	if got := estimateConservativeCapacity(nil); got != 0 {
		t.Fatalf("estimateConservativeCapacity(nil) = %d, want 0", got)
	}
	if got := percentileInt64(nil, 25); got != 0 {
		t.Fatalf("percentileInt64(nil) = %v, want 0", got)
	}
	if got := percentileInt64([]int64{42}, 25); got != 42 {
		t.Fatalf("percentileInt64([42]) = %v, want 42", got)
	}
}
