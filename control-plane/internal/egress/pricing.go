package egress

import "github.com/ortusnova/agentic-orchestration/control-plane/internal/billing"

// ModelPrice holds per-million-token USD rates and optional billing_mode for
// one model family.
type ModelPrice = billing.ModelPrice

// PricingConfig is a versioned table of per-model USD token pricing.
type PricingConfig = billing.PricingConfig

// UsageTokens holds token counts extracted from one LLM response.
type UsageTokens = billing.UsageTokens

// DefaultPricing returns sensible built-in USD/MTok defaults for common
// Anthropic Claude and OpenAI models.
func DefaultPricing() *PricingConfig {
	return billing.DefaultPricing()
}

// LoadPricing reads a versioned JSON pricing file, or returns DefaultPricing
// when path is empty.
func LoadPricing(path string) (*PricingConfig, error) {
	return billing.LoadPricing(path)
}
