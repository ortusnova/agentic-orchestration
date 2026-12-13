package acpgateway

import (
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"
)

// QuotaConfidence indicates the empirical calibration maturity of a
// subscription provider's estimated rolling-window token capacity.
type QuotaConfidence = billing.QuotaConfidence

const (
	QuotaConfidenceUncalibrated = billing.QuotaConfidenceUncalibrated
	QuotaConfidenceLow          = billing.QuotaConfidenceLow
	QuotaConfidenceMedium       = billing.QuotaConfidenceMedium
	QuotaConfidenceHigh         = billing.QuotaConfidenceHigh
)

// QuotaTripObservation records one real 429 / RESOURCE_EXHAUSTED quota-trip
// event observed within a rolling subscription window.
type QuotaTripObservation = billing.QuotaTripObservation

// SubscriptionQuotaStatus is the live rolling window and empirical calibration
// snapshot exposed per (provider, account, model) on GET /v1/acp/status.
type SubscriptionQuotaStatus = billing.SubscriptionQuotaStatus

// BillingModeUsageSummary summarizes cumulative token/request/cost usage for
// one normalized billing_mode ("api", "subscription", or "local").
type BillingModeUsageSummary = billing.BillingModeUsageSummary

// QuotaEstimatorOptions configures a [QuotaEstimator].
type QuotaEstimatorOptions = billing.QuotaEstimatorOptions

// QuotaEstimator is the thread-safe empirical subscription quota calibration
// store and estimator backed by [billing.SubscriptionQuotaEstimator].
type QuotaEstimator = billing.SubscriptionQuotaEstimator

// NewQuotaEstimator constructs a thread-safe empirical subscription quota
// estimator, loading any persisted state from opts.StateFile when configured.
func NewQuotaEstimator(opts QuotaEstimatorOptions) (*QuotaEstimator, error) {
	return billing.NewSubscriptionQuotaEstimator(opts)
}

var (
	retryAfterTextRe = regexp.MustCompile(`(?i)(?:retry[-_ ]?after|cooldown|try again in|reset(?:s)? in)\s*[:=]?\s*(\d+(?:\.\d+)?)\s*(ms|s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?\b`)
)

// ParseQuotaCooldown extracts an observed retry-after / cooldown duration from
// a 429 / RESOURCE_EXHAUSTED ACP error (checking structured RPCError.Data
// fields first, then error text), falling back to fallback when absent.
func ParseQuotaCooldown(err error, now time.Time, fallback time.Duration) time.Duration {
	if err == nil {
		return fallback
	}
	if rpcErr, ok := errors.AsType[*acpclient.RPCError](err); ok && len(rpcErr.Data) > 0 {
		if d := parseCooldownJSON(rpcErr.Data, now); d > 0 {
			return d
		}
	}
	if d := parseCooldownText(err.Error()); d > 0 {
		return d
	}
	return fallback
}

func parseCooldownJSON(raw json.RawMessage, now time.Time) time.Duration {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return 0
	}
	for _, key := range []string{
		"retry_after_seconds",
		"retryAfterSeconds",
		"cooldown_seconds",
		"cooldownSeconds",
		"retry_after",
		"retryAfter",
		"cooldown",
	} {
		v, ok := obj[key]
		if !ok || v == nil {
			continue
		}
		switch val := v.(type) {
		case float64:
			if val > 0 && !math.IsNaN(val) && !math.IsInf(val, 0) {
				return time.Duration(math.Ceil(val)) * time.Second
			}
		case string:
			s := strings.TrimSpace(val)
			if s == "" {
				continue
			}
			if d, err := time.ParseDuration(s); err == nil && d > 0 {
				if d < time.Second {
					return time.Second
				}
				return d.Truncate(time.Second)
			}
			if d := billing.ParseRetryAfter(s, now, 0); d > 0 {
				return d
			}
		}
	}
	return 0
}

func parseCooldownText(msg string) time.Duration {
	m := retryAfterTextRe.FindStringSubmatch(msg)
	if len(m) < 2 {
		return 0
	}
	val, err := strconv.ParseFloat(m[1], 64)
	if err != nil || val <= 0 || math.IsNaN(val) || math.IsInf(val, 0) {
		return 0
	}
	unit := strings.ToLower(strings.TrimSpace(m[2]))
	switch unit {
	case "", "s", "sec", "secs", "second", "seconds":
		return time.Duration(math.Ceil(val)) * time.Second
	case "ms":
		d := time.Duration(math.Ceil(val)) * time.Millisecond
		if d < time.Second {
			return time.Second
		}
		return d.Truncate(time.Second)
	case "m", "min", "mins", "minute", "minutes":
		return time.Duration(math.Ceil(val*60)) * time.Second
	case "h", "hr", "hrs", "hour", "hours":
		return time.Duration(math.Ceil(val*3600)) * time.Second
	default:
		return 0
	}
}
