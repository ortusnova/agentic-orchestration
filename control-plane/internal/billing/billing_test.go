package billing

import (
	"path/filepath"
	"testing"
	"time"
)

func TestBillingModeAndAccountValidation(t *testing.T) {
	if m, ok := ParseMode("metered"); !ok || m != ModeAPI {
		t.Fatalf("ParseMode(metered) = (%q, %v), want (%q, true)", m, ok, ModeAPI)
	}
	if m, ok := ParseMode("subscription"); !ok || m != ModeSubscription {
		t.Fatalf("ParseMode(subscription) = (%q, %v), want (%q, true)", m, ok, ModeSubscription)
	}
	if _, ok := ParseMode("bogus"); ok {
		t.Fatal("ParseMode(bogus) should fail")
	}
	if Mode("").Normalize() != ModeAPI {
		t.Fatal("empty mode must normalize to api")
	}
	if acct, err := ValidateAccountLabel("  org-main "); err != nil || acct != "org-main" {
		t.Fatalf("ValidateAccountLabel = (%q, %v)", acct, err)
	}
	if _, err := ValidateAccountLabel("bad\nlabel"); err == nil {
		t.Fatal("control characters in account label must fail")
	}
}

func TestPricingAndSubscriptionQuotaEstimator(t *testing.T) {
	p := DefaultPricing()
	u := UsageTokens{Model: "claude-sonnet-4", InputTokens: 1_000_000, OutputTokens: 1_000_000}
	if c := p.CostUSDForBilling(ModeAPI, "", u); c == nil || *c < 17.99 || *c > 18.01 {
		t.Fatalf("CostUSDForBilling(api) = %v, want ~18.0", c)
	}
	if c := p.CostUSDForBilling(ModeSubscription, "", u); c != nil {
		t.Fatalf("CostUSDForBilling(subscription) = %v, want nil", *c)
	}
	if est := EstimateTokensFromLengths(9, 1); est.InputTokens != 3 || est.OutputTokens != 1 {
		t.Fatalf("EstimateTokensFromLengths(9,1) = %+v", est)
	}

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	statePath := filepath.Join(t.TempDir(), "quota.json")
	est, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: statePath,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	st := est.RecordUsage("prov", "acct", "m1", time.Hour, 1000, UsageTokens{InputTokens: 200, OutputTokens: 50})
	if st.TotalTokens != 250 || st.Confidence != QuotaConfidenceUncalibrated {
		t.Fatalf("unexpected status: %+v", st)
	}
	trip := est.RecordQuotaTrip("prov", "acct", "m1", time.Hour, 1000, 30*time.Second)
	if trip.CalibrationSamples != 1 || trip.Confidence != QuotaConfidenceLow || trip.EstimatedWindowCapacityTokens == nil || *trip.EstimatedWindowCapacityTokens != 250 {
		t.Fatalf("unexpected trip status: %+v", trip)
	}

	reloaded, err := NewSubscriptionQuotaEstimator(QuotaEstimatorOptions{
		StateFile: statePath,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	snaps := reloaded.Snapshot()
	if len(snaps) != 1 || snaps[0].CalibrationSamples != 1 {
		t.Fatalf("reloaded snapshots = %+v", snaps)
	}
}
