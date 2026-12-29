package domain

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var envVarNameRe = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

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
	APIKeyEnvVar    string           `json:"api_key_env_var,omitempty"`
	DefaultBaseURL  string           `json:"default_base_url,omitempty"`
	DefaultModel    string           `json:"default_model,omitempty"`
	RequiresBaseURL bool             `json:"requires_base_url,omitempty"`
	SupportedScopes []string         `json:"supported_scopes"`
	Description     string           `json:"description"`
	Ready           bool             `json:"ready"`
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
	if p.APIKeyEnvVar != "" && !envVarNameRe.MatchString(p.APIKeyEnvVar) {
		return NewError(ErrCodeValidation, fmt.Sprintf("invalid supported provider api_key_env_var %q", p.APIKeyEnvVar))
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
		{ //nolint:gosec // G101: APIKeyEnvVar holds an environment variable name, not a credential
			ID:              "deepinfra",
			Name:            "DeepInfra",
			Category:        "openai-compatible",
			Protocol:        "openai-chat",
			BillingMode:     "api",
			AuthKind:        ProviderAuthAPIKey,
			APIKeyEnvVar:    "DEEPINFRA_API_KEY",
			DefaultBaseURL:  "https://api.deepinfra.com/v1/openai",
			DefaultModel:    "deepseek-ai/DeepSeek-V4.1-Flash-1214",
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
