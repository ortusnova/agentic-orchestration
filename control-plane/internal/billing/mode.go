// Package billing provides pure leaf types and helpers for LLM/ACP billing
// modes, per-model USD pricing, usage accounting DTOs, and empirical
// subscription rolling-window quota estimation shared across control-plane
// modules without coupling acpgateway to egress.
package billing

import (
	"errors"
	"slices"
	"strings"
)

// Mode names how a backend or provider's usage is priced and accounted.
type Mode string

const (
	// ModeAPI bills an upstream API per token at the pricing table's rates:
	// the marginal USD of the call.
	ModeAPI Mode = "api"
	// ModeMetered is the legacy spelling of ModeAPI, accepted on input and
	// normalized to ModeAPI.
	ModeMetered Mode = "metered"
	// ModeLocal marks a local inference server: its own hardware cost is not
	// marginal API spend (cost_usd is omitted/null), while still enforcing
	// token, request and runaway limits.
	ModeLocal Mode = "local"
	// ModeSubscription marks a subscription-backed endpoint (a seat or a
	// plan's API): cost_usd is omitted/null while token, request, runaway
	// limits, and rolling per-(provider, account, model) windows are tracked.
	ModeSubscription Mode = "subscription"
)

// DefaultMode is the mode used when a backend or provider declares none.
const DefaultMode = ModeAPI

// ParseMode parses a declared billing_mode value ("api", "subscription",
// "local", or legacy "metered" normalized to "api").
func ParseMode(raw string) (Mode, bool) {
	switch Mode(strings.TrimSpace(raw)) {
	case ModeAPI, ModeMetered:
		return ModeAPI, true
	case ModeLocal:
		return ModeLocal, true
	case ModeSubscription:
		return ModeSubscription, true
	default:
		return "", false
	}
}

// Normalize returns the canonical billing mode for m, mapping legacy "metered"
// and unknown/empty values to ModeAPI.
func (m Mode) Normalize() Mode {
	if mode, ok := ParseMode(string(m)); ok {
		return mode
	}
	return DefaultMode
}

// Valid reports whether m is a declared billing mode (including legacy "metered").
func (m Mode) Valid() bool {
	_, ok := ParseMode(string(m))
	return ok
}

// Modes returns the canonical declared billing modes, sorted.
func Modes() []Mode {
	out := []Mode{ModeAPI, ModeLocal, ModeSubscription}
	slices.Sort(out)
	return out
}

// ValidateAccountLabel trims and validates an optional non-secret account
// label, rejecting control characters or oversized values.
func ValidateAccountLabel(raw string) (string, error) {
	acct := strings.TrimSpace(raw)
	if len(acct) > 128 {
		return "", errors.New("account label exceeds 128 characters")
	}
	for _, r := range acct {
		if r < 0x20 || r == 0x7f {
			return "", errors.New("account label contains control characters")
		}
	}
	return acct, nil
}

// EstimateTokensFromLengths conservatively estimates input and output tokens
// from byte lengths at four bytes per token, rounded up, so the estimate never
// under-counts.
func EstimateTokensFromLengths(requestBytes, responseBytes int64) UsageTokens {
	const bytesPerToken = 4
	var input, output int64
	if requestBytes > 0 {
		input = (requestBytes + bytesPerToken - 1) / bytesPerToken
	}
	if responseBytes > 0 {
		output = (responseBytes + bytesPerToken - 1) / bytesPerToken
	}
	return UsageTokens{InputTokens: input, OutputTokens: output}
}
