package domain

import "testing"

func TestSupportedProviders_CanonicalCatalogValid(t *testing.T) {
	t.Parallel()

	providers := SupportedProviders()
	if len(providers) < 3 {
		t.Fatalf("expected at least 3 supported providers, got %d", len(providers))
	}

	seen := make(map[string]bool, len(providers))
	for _, p := range providers {
		if err := p.Validate(); err != nil {
			t.Fatalf("SupportedProvider %q failed Validate(): %v", p.ID, err)
		}
		if seen[p.ID] {
			t.Fatalf("duplicate supported provider ID %q", p.ID)
		}
		seen[p.ID] = true
	}

	for _, want := range []string{"deepinfra", "custom-openai", "antigravity"} {
		if _, ok := LookupSupportedProvider(want); !ok {
			t.Fatalf("expected supported provider %q in canonical catalog", want)
		}
	}
	di, ok := LookupSupportedProvider("deepinfra")
	if !ok {
		t.Fatal("expected deepinfra in supported providers")
	}
	if di.Category != "api" {
		t.Fatalf("deepinfra Category = %q, want api", di.Category)
	}
	if di.APIKeyEnvVar != "DEEPINFRA_API_KEY" {
		t.Fatalf("deepinfra APIKeyEnvVar = %q, want DEEPINFRA_API_KEY", di.APIKeyEnvVar)
	}
	if di.DefaultModel != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
		t.Fatalf("deepinfra DefaultModel = %q, want deepseek-ai/DeepSeek-V4.1-Flash-1214", di.DefaultModel)
	}
	co, ok := LookupSupportedProvider("custom-openai")
	if !ok {
		t.Fatal("expected custom-openai in supported providers")
	}
	if co.Name != "Custom (OpenAI API, Local or Remote)" || co.Category != "api" {
		t.Fatalf("custom-openai Name=%q Category=%q, want Custom (OpenAI API, Local or Remote) / api", co.Name, co.Category)
	}
	ag, ok := LookupSupportedProvider("antigravity")
	if !ok {
		t.Fatal("expected antigravity in supported providers")
	}
	if ag.DefaultModel != "Neon" {
		t.Fatalf("antigravity DefaultModel = %q, want Neon", ag.DefaultModel)
	}
	// Subscription-only / unimplemented providers must not be advertised as API-key providers.
	for _, forbidden := range []string{"openai", "codex", "anthropic"} {
		if _, ok := LookupSupportedProvider(forbidden); ok {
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
