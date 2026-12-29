package domain

import (
	"fmt"
	"slices"
	"strings"
)

// ProviderAuthKind classifies how a supported LLM/ACP provider authenticates.
type ProviderAuthKind string

const (
	ProviderAuthAPIKey         ProviderAuthKind = "api_key"
	ProviderAuthAPIKeyOptional ProviderAuthKind = "api_key_optional"
	ProviderAuthOAuthFiles     ProviderAuthKind = "oauth_files"
)

// SupportedProvider describes one LLM/ACP provider actually implemented by
// ao-control's egress/ACP gateway drivers. This is the single canonical source
// of truth advertised by GET /api/v1/providers/supported and consumed by the
// ao CLI and Web UI onboarding flows.
type SupportedProvider struct {
	ID              string           `json:"id"`
	Name            string           `json:"name"`
	Category        string           `json:"category"`
	Protocol        string           `json:"protocol"`
	BillingMode     string           `json:"billing_mode"`
	AuthKind        ProviderAuthKind `json:"auth_kind"`
	DefaultBaseURL  string           `json:"default_base_url,omitempty"`
	DefaultModel    string           `json:"default_model,omitempty"`
	RequiresBaseURL bool             `json:"requires_base_url,omitempty"`
	SupportedScopes []string         `json:"supported_scopes"`
	Description     string           `json:"description"`
}

// Validate enforces fail-closed invariants on a SupportedProvider entry.
func (p SupportedProvider) Validate() error {
	if err := validateCatalogSlug("provider.id", p.ID); err != nil {
		return err
	}
	if strings.TrimSpace(p.Name) == "" {
		return NewError(ErrCodeValidation, "supported provider name is required")
	}
	if strings.TrimSpace(p.Category) == "" {
		return NewError(ErrCodeValidation, "supported provider category is required")
	}
	if strings.TrimSpace(p.Protocol) == "" {
		return NewError(ErrCodeValidation, "supported provider protocol is required")
	}
	if !IsValidBillingMode(p.BillingMode) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid supported provider billing_mode %q", p.BillingMode))
	}
	switch p.AuthKind {
	case ProviderAuthAPIKey, ProviderAuthAPIKeyOptional, ProviderAuthOAuthFiles:
	default:
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid supported provider auth_kind %q", p.AuthKind))
	}
	if len(p.SupportedScopes) == 0 {
		return NewError(ErrCodeValidation, "supported provider must declare at least one supported scope")
	}
	for _, sc := range p.SupportedScopes {
		switch sc {
		case "org", "personal":
		default:
			return NewError(ErrCodeValidation, fmt.Sprintf("invalid supported provider scope %q", sc))
		}
	}
	return nil
}

// SupportedProviders returns a fresh copy of the canonical list of LLM/ACP
// providers currently implemented in ao-control.
func SupportedProviders() []SupportedProvider {
	return []SupportedProvider{
		{
			ID:              "deepinfra",
			Name:            "DeepInfra",
			Category:        "openai-compatible",
			Protocol:        "openai-chat",
			BillingMode:     "api",
			AuthKind:        ProviderAuthAPIKey,
			DefaultBaseURL:  "https://api.deepinfra.com/v1/openai",
			DefaultModel:    "deepseek-ai/DeepSeek-V3.2",
			SupportedScopes: []string{"org", "personal"},
			Description:     "Generic OpenAI-compatible metered inference via DeepInfra",
		},
		{
			ID:              "custom-openai",
			Name:            "Custom OpenAI-Compatible (Local or Remote)",
			Category:        "openai-compatible",
			Protocol:        "openai-chat",
			BillingMode:     "local",
			AuthKind:        ProviderAuthAPIKeyOptional,
			RequiresBaseURL: true,
			SupportedScopes: []string{"org", "personal"},
			Description:     "Any local (Ollama/vLLM/llama.cpp) or remote OpenAI-compatible endpoint",
		},
		{
			ID:              "anthropic",
			Name:            "Anthropic",
			Category:        "anthropic",
			Protocol:        "anthropic-messages",
			BillingMode:     "api",
			AuthKind:        ProviderAuthAPIKey,
			DefaultBaseURL:  "https://api.anthropic.com/v1",
			DefaultModel:    "claude-sonnet-4-20250514",
			SupportedScopes: []string{"org", "personal"},
			Description:     "Anthropic Messages API (Claude models)",
		},
		{
			ID:              "antigravity",
			Name:            "Antigravity (agy)",
			Category:        "subscription",
			Protocol:        "acp-sub",
			BillingMode:     "subscription",
			AuthKind:        ProviderAuthOAuthFiles,
			DefaultModel:    "gemini-2.5-pro",
			SupportedScopes: []string{"personal", "org"},
			Description:     "Antigravity CLI subscription (per-user personal or tenant-shared custody via OpenBao)",
		},
	}
}

// LookupSupportedProvider finds an implemented provider by canonical ID.
func LookupSupportedProvider(id string) (SupportedProvider, bool) {
	needle := strings.ToLower(strings.TrimSpace(id))
	for _, p := range SupportedProviders() {
		if p.ID == needle {
			p.SupportedScopes = slices.Clone(p.SupportedScopes)
			return p, true
		}
	}
	return SupportedProvider{}, false
}
