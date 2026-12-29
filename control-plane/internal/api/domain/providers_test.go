package domain

import "testing"

func TestSupportedProviders_CanonicalCatalogValid(t *testing.T) {
	t.Parallel()

	providers := SupportedProviders()
	if len(providers) < 4 {
		t.Fatalf("expected at least 4 supported providers, got %d", len(providers))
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

	for _, want := range []string{"deepinfra", "custom-openai", "anthropic", "antigravity"} {
		if _, ok := LookupSupportedProvider(want); !ok {
			t.Fatalf("expected supported provider %q in canonical catalog", want)
		}
	}
	// OpenAI Codex is not yet supported and must not be advertised.
	for _, forbidden := range []string{"openai", "codex"} {
		if _, ok := LookupSupportedProvider(forbidden); ok {
			t.Fatalf("unsupported provider %q must not be advertised", forbidden)
		}
	}
}

func TestSupportedProvider_ValidateFailClosed(t *testing.T) {
	t.Parallel()

	invalid := []SupportedProvider{
		{ID: "", Name: "X", Category: "c", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "", Category: "c", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "c", Protocol: "p", BillingMode: "bad", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "c", Protocol: "p", BillingMode: "api", AuthKind: "bad", SupportedScopes: []string{"org"}},
		{ID: "x", Name: "X", Category: "c", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: nil},
		{ID: "x", Name: "X", Category: "c", Protocol: "p", BillingMode: "api", AuthKind: ProviderAuthAPIKey, SupportedScopes: []string{"global"}},
	}
	for i, tc := range invalid {
		if err := tc.Validate(); err == nil {
			t.Errorf("case %d: expected Validate() error for %+v", i, tc)
		}
	}
}
