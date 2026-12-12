package egress

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// ModelPrice holds per-million-token USD rates and optional billing_mode for
// one model family.
type ModelPrice struct {
	BillingMode       GatewayBillingMode `json:"billing_mode,omitempty"`
	InputPerMTok      float64            `json:"input_per_mtok"`
	OutputPerMTok     float64            `json:"output_per_mtok"`
	CacheReadPerMTok  float64            `json:"cache_read_per_mtok"`
	CacheWritePerMTok float64            `json:"cache_write_per_mtok"`
}

// PricingConfig is a versioned table of per-model USD token pricing.
type PricingConfig struct {
	Version string                `json:"version"`
	Default ModelPrice            `json:"default"`
	Models  map[string]ModelPrice `json:"models"`
}

// UsageTokens holds token counts extracted from one LLM response.
type UsageTokens struct {
	Model            string
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
}

// Total returns the total tokens counted for quota accounting.
func (u UsageTokens) Total() int64 {
	return u.InputTokens + u.OutputTokens + u.CacheReadTokens + u.CacheWriteTokens
}

// DefaultPricing returns sensible built-in USD/MTok defaults for common
// Anthropic Claude and OpenAI models.
func DefaultPricing() *PricingConfig {
	return &PricingConfig{
		Version: "builtin-2026-01",
		Default: ModelPrice{
			InputPerMTok:      3.0,
			OutputPerMTok:     15.0,
			CacheReadPerMTok:  0.30,
			CacheWritePerMTok: 3.75,
		},
		Models: map[string]ModelPrice{
			"claude-opus-4":     {InputPerMTok: 15.0, OutputPerMTok: 75.0, CacheReadPerMTok: 1.50, CacheWritePerMTok: 18.75},
			"claude-sonnet-4":   {InputPerMTok: 3.0, OutputPerMTok: 15.0, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
			"claude-haiku-4":    {InputPerMTok: 0.80, OutputPerMTok: 4.0, CacheReadPerMTok: 0.08, CacheWritePerMTok: 1.00},
			"claude-3-7-sonnet": {InputPerMTok: 3.0, OutputPerMTok: 15.0, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
			"claude-3-5-sonnet": {InputPerMTok: 3.0, OutputPerMTok: 15.0, CacheReadPerMTok: 0.30, CacheWritePerMTok: 3.75},
			"claude-3-5-haiku":  {InputPerMTok: 0.80, OutputPerMTok: 4.0, CacheReadPerMTok: 0.08, CacheWritePerMTok: 1.00},
			"gpt-4o-mini":       {InputPerMTok: 0.15, OutputPerMTok: 0.60, CacheReadPerMTok: 0.075, CacheWritePerMTok: 0.15},
			"gpt-4o":            {InputPerMTok: 2.50, OutputPerMTok: 10.0, CacheReadPerMTok: 1.25, CacheWritePerMTok: 2.50},
			"gpt-4.1-mini":      {InputPerMTok: 0.40, OutputPerMTok: 1.60, CacheReadPerMTok: 0.10, CacheWritePerMTok: 0.40},
			"gpt-4.1-nano":      {InputPerMTok: 0.10, OutputPerMTok: 0.40, CacheReadPerMTok: 0.025, CacheWritePerMTok: 0.10},
			"gpt-4.1":           {InputPerMTok: 2.00, OutputPerMTok: 8.00, CacheReadPerMTok: 0.50, CacheWritePerMTok: 2.00},
			"o3-mini":           {InputPerMTok: 1.10, OutputPerMTok: 4.40, CacheReadPerMTok: 0.55, CacheWritePerMTok: 1.10},
			"o3":                {InputPerMTok: 2.00, OutputPerMTok: 8.00, CacheReadPerMTok: 0.50, CacheWritePerMTok: 2.00},
			"o4-mini":           {InputPerMTok: 1.10, OutputPerMTok: 4.40, CacheReadPerMTok: 0.275, CacheWritePerMTok: 1.10},
		},
	}
}

// LoadPricing reads a versioned JSON pricing file, or returns DefaultPricing
// when path is empty.
func LoadPricing(path string) (*PricingConfig, error) {
	if strings.TrimSpace(path) == "" {
		return DefaultPricing(), nil
	}
	b, err := os.ReadFile(path) // #nosec G304 -- the configuration names the file
	if err != nil {
		return nil, fmt.Errorf("llm pricing file: %w", err)
	}
	var cfg PricingConfig
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("llm pricing file %s: %w", path, err)
	}
	if cfg.Version == "" {
		cfg.Version = "custom"
	}
	if cfg.Default.BillingMode != "" {
		norm, ok := ParseBillingMode(string(cfg.Default.BillingMode))
		if !ok {
			return nil, fmt.Errorf("llm pricing file %s: default has unknown billing_mode %q", path, cfg.Default.BillingMode)
		}
		cfg.Default.BillingMode = norm
	}
	if cfg.Models == nil {
		cfg.Models = map[string]ModelPrice{}
	}
	for name, mp := range cfg.Models {
		if mp.BillingMode != "" {
			norm, ok := ParseBillingMode(string(mp.BillingMode))
			if !ok {
				return nil, fmt.Errorf("llm pricing file %s: model %q has unknown billing_mode %q", path, name, mp.BillingMode)
			}
			mp.BillingMode = norm
			cfg.Models[name] = mp
		}
	}
	return &cfg, nil
}

// RateFor looks up the pricing for model using exact match first, then
// longest lower-cased prefix match (also normalizing Amazon Bedrock regional/
// provider prefixes such as "us.anthropic.claude-sonnet-4-..."), falling back
// to Default.
func (p *PricingConfig) RateFor(model string) ModelPrice {
	if p == nil {
		return DefaultPricing().RateFor(model)
	}
	m := strings.ToLower(strings.TrimSpace(model))
	if r, ok := p.matchModel(m); ok {
		return r
	}
	if stripped := stripBedrockModelPrefix(m); stripped != "" && stripped != m {
		if r, ok := p.matchModel(stripped); ok {
			return r
		}
	}
	return p.Default
}

func (p *PricingConfig) matchModel(m string) (ModelPrice, bool) {
	if m == "" {
		return ModelPrice{}, false
	}
	if r, ok := p.Models[m]; ok {
		return r, true
	}
	bestLen := 0
	var best ModelPrice
	for k, v := range p.Models {
		lk := strings.ToLower(k)
		if strings.HasPrefix(m, lk) && len(lk) > bestLen {
			bestLen = len(lk)
			best = v
		}
	}
	if bestLen > 0 {
		return best, true
	}
	return ModelPrice{}, false
}

func stripBedrockModelPrefix(m string) string {
	// Handle ARN inference profiles: arn:aws:bedrock:<region>:<acct>:inference-profile/<id>
	if idx := strings.LastIndex(m, "/"); idx >= 0 && strings.HasPrefix(m, "arn:") {
		m = m[idx+1:]
	}
	for _, geo := range []string{"us.", "eu.", "apac.", "global."} {
		if rest, ok := strings.CutPrefix(m, geo); ok {
			m = rest
			break
		}
	}
	for _, vendor := range []string{"anthropic.", "amazon.", "meta.", "mistral.", "cohere.", "deepseek.", "openai."} {
		if rest, ok := strings.CutPrefix(m, vendor); ok {
			return rest
		}
	}
	return m
}

// EffectiveBillingMode resolves the canonical billing mode for a request:
// an explicitly declared mode wins (normalized so legacy "metered" becomes
// "api"), otherwise the model's pricing table billing_mode applies, falling
// back to BillingAPI.
func (p *PricingConfig) EffectiveBillingMode(declared GatewayBillingMode, model string) GatewayBillingMode {
	if strings.TrimSpace(string(declared)) != "" {
		return declared.Normalize()
	}
	r := p.RateFor(model)
	if strings.TrimSpace(string(r.BillingMode)) != "" {
		return r.BillingMode.Normalize()
	}
	return BillingAPI
}

// CostUSD computes USD cost for u using model (or u.Model if model is empty).
func (p *PricingConfig) CostUSD(model string, u UsageTokens) float64 {
	if model == "" {
		model = u.Model
	}
	r := p.RateFor(model)
	const perMTok = 1_000_000.0
	return (float64(u.InputTokens)*r.InputPerMTok +
		float64(u.OutputTokens)*r.OutputPerMTok +
		float64(u.CacheReadTokens)*r.CacheReadPerMTok +
		float64(u.CacheWriteTokens)*r.CacheWritePerMTok) / perMTok
}

// CostUSDForBilling returns a non-nil pointer to the computed USD cost when
// the effective billing mode is BillingAPI, and nil for subscription or local
// providers (never emitting a fake $0.0000).
func (p *PricingConfig) CostUSDForBilling(mode GatewayBillingMode, model string, u UsageTokens) *float64 {
	if model == "" {
		model = u.Model
	}
	if p.EffectiveBillingMode(mode, model) != BillingAPI {
		return nil
	}
	c := p.CostUSD(model, u)
	return &c
}
