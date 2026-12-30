package domain

import "testing"

func TestSupportedProviders_CanonicalCatalogValid(t *testing.T) {
	t.Parallel()

	providers := SupportedProviders()
	if len(providers) < 3 {
		t.Fatalf("expected at least 3 supported providers, got %d", len(providers))
	}

	byID := make(map[string]SupportedProvider, len(providers))
	for _, p := range providers {
		if err := p.Validate(); err != nil {
			t.Fatalf("SupportedProvider %q failed Validate(): %v", p.ID, err)
		}
		if _, dup := byID[p.ID]; dup {
			t.Fatalf("duplicate supported provider ID %q", p.ID)
		}
		byID[p.ID] = p
	}

	for _, want := range []string{"deepinfra", "custom-openai", "antigravity"} {
		if _, ok := byID[want]; !ok {
			t.Fatalf("expected supported provider %q in canonical catalog", want)
		}
	}
	di := byID["deepinfra"]
	if di.Category != "api" {
		t.Fatalf("deepinfra Category = %q, want api", di.Category)
	}
	if di.APIKeyEnvVar != "DEEPINFRA_API_KEY" {
		t.Fatalf("deepinfra APIKeyEnvVar = %q, want DEEPINFRA_API_KEY", di.APIKeyEnvVar)
	}
	if di.DefaultModel != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("deepinfra DefaultModel = %q, want deepseek-ai/DeepSeek-V4.1-Flash-1214", di.DefaultModel)
	}
	co := byID["custom-openai"]
	if co.Name != "Custom (OpenAI API, Local or Remote)" || co.Category != "api" {
		t.Fatalf("custom-openai Name=%q Category=%q, want Custom (OpenAI API, Local or Remote) / api", co.Name, co.Category)
	}
	ag := byID["antigravity"]
	if ag.DefaultModel != "Neon" {
		t.Fatalf("antigravity DefaultModel = %q, want Neon", ag.DefaultModel)
	}
	// Subscription-only / unimplemented providers must not be advertised as API-key providers.
	for _, forbidden := range []string{"openai", "codex", "anthropic"} {
		if _, ok := byID[forbidden]; ok {
			t.Fatalf("unsupported provider %q must not be advertised", forbidden)
		}
	}
}

func TestSupportedProvider_ValidateFailClosed(t *testing.T) {
	t.Parallel()

	invalid := []SupportedProvider{
		{ID: "", Name: "X", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "openai-compatible", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "api", Protocol: "p", BillingMode: "bad", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: "bad", SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: nil},
		{ID: "x", Name: "X", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"global"}},
		{ID: "x", Name: "X", Category: "api", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, APIKeyEnvVar: "bad-env", SupportedScopes: []string{"org"}},
	}
	for i, tc := range invalid {
		if err := tc.Validate(); err == nil {
			t.Errorf("case %d: expected Validate() error for %+v", i, tc)
		}
	}
}
