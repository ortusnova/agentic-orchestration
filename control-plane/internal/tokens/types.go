// Package tokens implements control-plane attempt token minting,
// revocation, introspection, and scoped GitHub App installation token minting
// for HA-safe on-demand egress hydration.
package tokens

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Control-plane token HTTP routes ready to mount in ao-control --role=control.
const (
	PathMint       = "/api/v1/tokens/mint"        // #nosec G101 -- HTTP route path, not a credential
	PathRevoke     = "/api/v1/tokens/revoke"      // #nosec G101 -- HTTP route path, not a credential
	PathIntrospect = "/api/v1/tokens/introspect"  // #nosec G101 -- HTTP route path, not a credential
	PathForgeToken = "/api/v1/tokens/forge-token" // #nosec G101 -- HTTP route path, not a credential

	// ForgeAccessRead permits read-only Git fetch/clone and read-only forge API calls.
	ForgeAccessRead = "read"
	// ForgeAccessWrite permits authorized Git pushes and forge API mutations
	// scoped to the repository's granted permissions.
	ForgeAccessWrite = "write"

	// DefaultTokenTTL is the default lifetime of a minted attempt or session token.
	DefaultTokenTTL = 2 * time.Hour
	// DefaultMaxTokenTTL caps the requested lifetime of any minted token.
	DefaultMaxTokenTTL = 24 * time.Hour
	// DefaultForgeRefreshLeeway refreshes cached GitHub App installation tokens
	// this far ahead of their upstream expiration.
	DefaultForgeRefreshLeeway = 5 * time.Minute
)

var (
	// ErrInvalidRequest indicates a malformed or policy-invalid token request.
	ErrInvalidRequest = errors.New("tokens: invalid request")
	// ErrTokenNotFound indicates an unknown, expired, or revoked token.
	ErrTokenNotFound = errors.New("tokens: token not found")
	// ErrNoForgeGrant indicates an active token carries no forge repository grants.
	ErrNoForgeGrant = errors.New("tokens: token has no forge grants")
	// ErrForgeUnavailable indicates forge token minting is not configured or failed upstream.
	ErrForgeUnavailable = errors.New("tokens: forge token minter unavailable")
)

var (
	flowNameRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	ownerNameRe = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$`)
	repoPartRe  = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)
	permNameRe  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	tokenTextRe = regexp.MustCompile(`^[\x21-\x7e]+$`)
)

// ForgeRepoGrant declares least-privilege repository access for an attempt.
type ForgeRepoGrant struct {
	Repository  string            `json:"repository"`
	Access      string            `json:"access,omitempty"`
	Permissions map[string]string `json:"permissions,omitempty"`
}

// ForgeGrant carries the optional scoped forge repository grants attached to
// an attempt token so any egress replica can hydrate per-attempt GitHub App
// tokens on demand without stateful push registration.
type ForgeGrant struct {
	Repositories []ForgeRepoGrant `json:"repositories,omitempty"`
}

// Clone returns a deep copy of ForgeGrant.
func (f *ForgeGrant) Clone() *ForgeGrant {
	if f == nil {
		return nil
	}
	out := &ForgeGrant{
		Repositories: make([]ForgeRepoGrant, len(f.Repositories)),
	}
	for i, r := range f.Repositories {
		out.Repositories[i] = ForgeRepoGrant{
			Repository:  r.Repository,
			Access:      r.Access,
			Permissions: maps.Clone(r.Permissions),
		}
	}
	return out
}

// Grant is the full claim set returned by POST /api/v1/tokens/introspect,
// wire-compatible with egress.Grant and acpgateway.TokenGrant plus optional
// scoped forge repository grants.
type Grant struct {
	TenantID           string      `json:"tenant_id,omitempty"`
	Job                string      `json:"job"`
	Attempt            uint64      `json:"attempt"`
	Flow               string      `json:"flow"`
	WorkstreamID       string      `json:"workstream_id,omitempty"`
	WorkClass          string      `json:"workclass,omitempty"`
	SpawnDepth         int         `json:"spawn_depth,omitempty"`
	AllowedMCP         []string    `json:"allowed_mcp,omitempty"`
	Principal          string      `json:"principal,omitempty"`
	DelegatedBy        string      `json:"delegated_by,omitempty"`
	SessionID          string      `json:"session_id,omitempty"`
	SessionMode        string      `json:"session_mode,omitempty"`
	SessionMaxUSD      float64     `json:"session_max_usd,omitempty"`
	SessionMaxTokens   int64       `json:"session_max_tokens,omitempty"`
	PrincipalMaxUSD    float64     `json:"principal_max_usd,omitempty"`
	PrincipalMaxTokens int64       `json:"principal_max_tokens,omitempty"`
	ExpiresAt          time.Time   `json:"expires_at,omitempty"`
	Forge              *ForgeGrant `json:"forge,omitempty"`
}

// Clone returns a deep copy of Grant.
func (g Grant) Clone() Grant {
	g.AllowedMCP = slices.Clone(g.AllowedMCP)
	g.Forge = g.Forge.Clone()
	return g
}

// MintRequest is the JSON payload for POST /api/v1/tokens/mint.
type MintRequest struct {
	TenantID           string      `json:"tenant_id,omitempty"`
	Job                string      `json:"job,omitempty"`
	Attempt            uint64      `json:"attempt,omitempty"`
	Flow               string      `json:"flow"`
	WorkstreamID       string      `json:"workstream_id,omitempty"`
	WorkClass          string      `json:"workclass,omitempty"`
	SpawnDepth         int         `json:"spawn_depth,omitempty"`
	AllowedMCP         []string    `json:"allowed_mcp,omitempty"`
	Principal          string      `json:"principal,omitempty"`
	DelegatedBy        string      `json:"delegated_by,omitempty"`
	SessionID          string      `json:"session_id,omitempty"`
	SessionMode        string      `json:"session_mode,omitempty"`
	SessionMaxUSD      float64     `json:"session_max_usd,omitempty"`
	SessionMaxTokens   int64       `json:"session_max_tokens,omitempty"`
	PrincipalMaxUSD    float64     `json:"principal_max_usd,omitempty"`
	PrincipalMaxTokens int64       `json:"principal_max_tokens,omitempty"`
	TTLSeconds         int64       `json:"ttl_seconds,omitempty"`
	Forge              *ForgeGrant `json:"forge,omitempty"`
}

// MintResponse is the JSON response for POST /api/v1/tokens/mint.
type MintResponse struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
	Grant     Grant     `json:"grant"`
}

// RevokeRequest is the JSON payload for POST /api/v1/tokens/revoke.
// Exactly one target selector (token, job [+ optional attempt], or session_id)
// must be provided.
type RevokeRequest struct {
	TenantID  string `json:"tenant_id,omitempty"`
	Token     string `json:"token,omitempty"`
	Job       string `json:"job,omitempty"`
	Attempt   uint64 `json:"attempt,omitempty"`
	SessionID string `json:"session_id,omitempty"`
}

// RevokeResponse is the JSON response for POST /api/v1/tokens/revoke.
type RevokeResponse struct {
	Revoked int `json:"revoked"`
}

// IntrospectRequest is the JSON payload for POST /api/v1/tokens/introspect.
type IntrospectRequest struct {
	Token string `json:"token"`
}

// ForgeTokenRequest is the JSON payload for POST /api/v1/tokens/forge-token.
type ForgeTokenRequest struct {
	Token string `json:"token"`
}

// MintedForgeRepository is a single repository-scoped GitHub installation token
// returned by POST /api/v1/tokens/forge-token, wire-compatible with
// egress.ForgeRepository.
type MintedForgeRepository struct {
	Repository  string            `json:"repository"`
	Access      string            `json:"access,omitempty"`
	Permissions map[string]string `json:"permissions,omitempty"`
	Token       string            `json:"token"`
	ExpiresAt   time.Time         `json:"expires_at"`
}

// ForgeTokenResponse is the JSON response for POST /api/v1/tokens/forge-token,
// wire-compatible with egress.ForgeRegistration plus ExpiresAt.
type ForgeTokenResponse struct {
	Job          string                  `json:"job"`
	Attempt      uint64                  `json:"attempt"`
	ExpiresAt    time.Time               `json:"expires_at"`
	Repositories []MintedForgeRepository `json:"repositories"`
}

// SplitGitHubRepo validates and lower-cases an "owner/name" GitHub repository
// identifier, rejecting traversal, slashes, or invalid characters fail-closed.
func SplitGitHubRepo(full string) (owner, repo string, err error) {
	o, r, ok := strings.Cut(strings.TrimSpace(full), "/")
	if !ok || o == "" || r == "" || strings.Contains(r, "/") {
		return "", "", fmt.Errorf("%w: invalid repository %q (want owner/name)", ErrInvalidRequest, full)
	}
	if !ownerNameRe.MatchString(o) {
		return "", "", fmt.Errorf("%w: invalid repository owner %q in %q", ErrInvalidRequest, o, full)
	}
	if !repoPartRe.MatchString(r) || r == "." || r == ".." || strings.HasPrefix(r, "-") || strings.HasSuffix(strings.ToLower(r), ".git") {
		return "", "", fmt.Errorf("%w: invalid repository name %q in %q", ErrInvalidRequest, r, full)
	}
	return strings.ToLower(o), strings.ToLower(r), nil
}

// NormalizeForgeGrant validates and canonicalizes a ForgeGrant fail-closed.
func NormalizeForgeGrant(fg *ForgeGrant) (*ForgeGrant, error) {
	if fg == nil {
		return nil, nil
	}
	if len(fg.Repositories) == 0 {
		return nil, fmt.Errorf("%w: forge grant must declare at least one repository", ErrInvalidRequest)
	}
	seen := make(map[string]bool, len(fg.Repositories))
	out := &ForgeGrant{
		Repositories: make([]ForgeRepoGrant, 0, len(fg.Repositories)),
	}
	for i, r := range fg.Repositories {
		owner, repo, err := SplitGitHubRepo(r.Repository)
		if err != nil {
			return nil, fmt.Errorf("forge.repositories[%d]: %w", i, err)
		}
		repoKey := owner + "/" + repo
		if seen[repoKey] {
			return nil, fmt.Errorf("%w: forge.repositories[%d]: duplicate repository %q", ErrInvalidRequest, i, repoKey)
		}
		seen[repoKey] = true

		perms := map[string]string{}
		hasWrite := false
		for k, v := range r.Permissions {
			lk := strings.ToLower(strings.TrimSpace(k))
			lv := strings.ToLower(strings.TrimSpace(v))
			if !permNameRe.MatchString(lk) {
				return nil, fmt.Errorf("%w: forge.repositories[%d]: invalid permission name %q", ErrInvalidRequest, i, k)
			}
			switch lv {
			case "read", "write", "none":
			default:
				return nil, fmt.Errorf("%w: forge.repositories[%d]: invalid permission level %q for %s (want read, write, or none)", ErrInvalidRequest, i, v, lk)
			}
			if lv == "write" {
				hasWrite = true
			}
			perms[lk] = lv
		}

		access := strings.ToLower(strings.TrimSpace(r.Access))
		switch access {
		case "":
			if hasWrite {
				access = ForgeAccessWrite
			} else {
				access = ForgeAccessRead
			}
		case ForgeAccessRead:
			if hasWrite {
				return nil, fmt.Errorf("%w: forge.repositories[%d]: repository %s declares access=read with write permissions", ErrInvalidRequest, i, repoKey)
			}
		case ForgeAccessWrite:
			if len(perms) > 0 && !hasWrite {
				return nil, fmt.Errorf("%w: forge.repositories[%d]: repository %s declares access=write with no write permissions", ErrInvalidRequest, i, repoKey)
			}
		default:
			return nil, fmt.Errorf("%w: forge.repositories[%d]: invalid access %q (want %q or %q)", ErrInvalidRequest, i, r.Access, ForgeAccessRead, ForgeAccessWrite)
		}

		var outPerms map[string]string
		if len(perms) > 0 {
			outPerms = perms
		}
		out.Repositories = append(out.Repositories, ForgeRepoGrant{
			Repository:  repoKey,
			Access:      access,
			Permissions: outPerms,
		})
	}
	return out, nil
}
