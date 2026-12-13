package egress

import (
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

// QuotaConfidence indicates the empirical calibration maturity of a
// subscription provider's estimated rolling-window token capacity.
type QuotaConfidence = billing.QuotaConfidence

const (
	// QuotaConfidenceUncalibrated means zero positive-token 429 /
	// RESOURCE_EXHAUSTED calibration trips have been observed.
	QuotaConfidenceUncalibrated = billing.QuotaConfidenceUncalibrated
	// QuotaConfidenceLow means 1-2 real quota trips have been observed.
	QuotaConfidenceLow = billing.QuotaConfidenceLow
	// QuotaConfidenceMedium means 3-5 real quota trips have been observed.
	QuotaConfidenceMedium = billing.QuotaConfidenceMedium
	// QuotaConfidenceHigh means 6 or more real quota trips have been observed.
	QuotaConfidenceHigh = billing.QuotaConfidenceHigh
)

// QuotaConfidenceForSamples maps a positive-token calibration sample count to
// its canonical confidence tier.
func QuotaConfidenceForSamples(samples int) QuotaConfidence {
	return billing.QuotaConfidenceForSamples(samples)
}

// QuotaTripObservation records one real upstream 429 / RESOURCE_EXHAUSTED
// quota-trip event observed within a rolling subscription window.
type QuotaTripObservation = billing.QuotaTripObservation

// SubscriptionQuotaStatus is the live, non-secret rolling window and empirical
// calibration snapshot exposed for one (provider, account, model) subscription
// tuple on GET /v1/usage and GET /v1/acp/status.
type SubscriptionQuotaStatus = billing.SubscriptionQuotaStatus

// BillingModeUsageSummary aggregates cumulative usage for one normalized
// billing_mode ("api", "subscription", or "local"). CostUSD is non-nil only
// for "api"; subscription and local modes omit/null CostUSD.
type BillingModeUsageSummary = billing.BillingModeUsageSummary

// QuotaEstimatorOptions configures a [SubscriptionQuotaEstimator].
type QuotaEstimatorOptions = billing.QuotaEstimatorOptions

// PersistedQuotaEntry is the JSON-serializable state for one
// (provider, account, model) subscription bucket.
type PersistedQuotaEntry = billing.PersistedQuotaEntry

// PersistedQuotaEstimatorState is the on-disk schema written atomically by
// [SubscriptionQuotaEstimator] when StateFile is configured.
type PersistedQuotaEstimatorState = billing.PersistedQuotaEstimatorState

// SubscriptionQuotaEstimator is a thread-safe rolling token window tracker and
// empirical 429 / RESOURCE_EXHAUSTED capacity estimator keyed by
// (provider, account, model) with optional atomic JSON persistence.
type SubscriptionQuotaEstimator = billing.SubscriptionQuotaEstimator

// NewSubscriptionQuotaEstimator creates a new thread-safe estimator, loading
// any existing state from opts.StateFile when configured.
func NewSubscriptionQuotaEstimator(opts QuotaEstimatorOptions) (*SubscriptionQuotaEstimator, error) {
	return billing.NewSubscriptionQuotaEstimator(opts)
}

// WriteJSONAtomic marshals v as indented JSON and atomically replaces path via
// a 0600 temporary file in the same directory.
func WriteJSONAtomic(path string, v any, tmpPattern string) error {
	return billing.WriteJSONAtomic(path, v, tmpPattern)
}

// IsUpstreamQuotaTrip reports whether an upstream HTTP status code and error
// body snippet represent a real 429 / RESOURCE_EXHAUSTED quota exhaustion event.
func IsUpstreamQuotaTrip(statusCode int, bodySnippet string) bool {
	return billing.IsUpstreamQuotaTrip(statusCode, bodySnippet)
}

// ParseRetryAfter parses an HTTP Retry-After header (delta-seconds or HTTP-date)
// relative to now, returning fallback when empty or unparseable.
func ParseRetryAfter(headerVal string, now time.Time, fallback time.Duration) time.Duration {
	return billing.ParseRetryAfter(headerVal, now, fallback)
}
