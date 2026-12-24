package ports

import (
	"context"
	"net/http"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// IdentityResult captures the outcome of a single IdentityProvider attempt.
//
// Semantics (fail-closed):
//   - Matched == false && ErrStatus == 0: the provider did not find credentials
//     applicable to it; a chain may try the next provider.
//   - Matched == true && Principal.IsAuthenticated(): authentication succeeded.
//   - ErrStatus != 0 (or ErrMessage != "" with Matched == true): the provider
//     recognized credentials that were invalid/expired/revoked and MUST fail
//     closed without falling through to weaker providers.
type IdentityResult struct {
	Matched    bool
	Principal  domain.Principal
	ViaCookie  bool
	ErrStatus  int
	ErrCode    string
	ErrMessage string
}

// IdentityProvider authenticates an incoming HTTP request into a canonical
// domain.Principal. Implementations (Authentik/Pomerium forward-auth, OIDC
// bearer/PKCE, signed session cookie, static operator token, or self-hosted
// plugins) are composed via IdentityChain.
type IdentityProvider interface {
	Name() string
	Authenticate(ctx context.Context, r *http.Request) IdentityResult
}

// IdentityProviderFunc adapts a function to IdentityProvider.
type IdentityProviderFunc struct {
	ProviderName string
	Fn           func(ctx context.Context, r *http.Request) IdentityResult
}

// Name implements IdentityProvider.
func (f IdentityProviderFunc) Name() string {
	if f.ProviderName != "" {
		return f.ProviderName
	}
	return "custom"
}

// Authenticate implements IdentityProvider.
func (f IdentityProviderFunc) Authenticate(ctx context.Context, r *http.Request) IdentityResult {
	if f.Fn == nil {
		return IdentityResult{}
	}
	return f.Fn(ctx, r)
}

// IdentityChain evaluates IdentityProviders in deterministic order and fails
// closed on the first explicit rejection without falling through.
type IdentityChain struct {
	providers []IdentityProvider
}

// NewIdentityChain creates a fail-closed chain of IdentityProviders, ignoring
// nil entries.
func NewIdentityChain(providers ...IdentityProvider) *IdentityChain {
	filtered := make([]IdentityProvider, 0, len(providers))
	for _, p := range providers {
		if p != nil {
			filtered = append(filtered, p)
		}
	}
	return &IdentityChain{providers: filtered}
}

// Providers returns a shallow copy of the registered providers.
func (c *IdentityChain) Providers() []IdentityProvider {
	if c == nil {
		return nil
	}
	out := make([]IdentityProvider, len(c.providers))
	copy(out, c.providers)
	return out
}

// Authenticate evaluates each provider in order. The first provider that
// matches (either returning an authenticated Principal or an explicit error)
// terminates evaluation fail-closed.
func (c *IdentityChain) Authenticate(ctx context.Context, r *http.Request) IdentityResult {
	if c == nil {
		return IdentityResult{}
	}
	for _, p := range c.providers {
		res := p.Authenticate(ctx, r)
		if res.ErrStatus != 0 || res.ErrMessage != "" {
			res.Matched = true
			return res
		}
		if res.Matched {
			return res
		}
	}
	return IdentityResult{}
}
