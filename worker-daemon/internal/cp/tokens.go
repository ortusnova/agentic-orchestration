package cp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	// TokenMintPath is the Control Plane endpoint for minting short-lived,
	// scoped attempt/session tokens.
	TokenMintPath = "/api/v1/tokens/mint" // #nosec G101 -- HTTP route path, not a credential

	// HeaderTenantID carries the tenant scope on tenant-aware Control Plane requests.
	HeaderTenantID = "X-Tenant-ID"

	defaultTokenMintTimeout = 15 * time.Second
	defaultSessionMintTTL   = 15 * time.Minute
)

type tenantIDCtxKey struct{}

// WithTenantID attaches a tenant ID to ctx for downstream Control Plane clients.
func WithTenantID(ctx context.Context, tenantID string) context.Context {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return ctx
	}
	return context.WithValue(ctx, tenantIDCtxKey{}, tid)
}

// TenantIDFromContext returns the tenant ID attached to ctx, if any.
func TenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tid, _ := ctx.Value(tenantIDCtxKey{}).(string)
	return strings.TrimSpace(tid)
}

// ErrTokenMintUnavailable indicates that Control Plane token minting is not
// configured or failed closed.
var ErrTokenMintUnavailable = errors.New("cp: token minting unavailable")

// ForgeRepoGrant declares least-privilege repository access for a minted token,
// wire-compatible with control-plane/internal/tokens.ForgeRepoGrant.
type ForgeRepoGrant struct {
	Repository  string            `json:"repository"`
	Access      string            `json:"access,omitempty"`
	Permissions map[string]string `json:"permissions,omitempty"`
}

// ForgeGrant attaches scoped forge repository grants to a minted token so
// egress replicas can hydrate per-attempt forge credentials via
// POST /api/v1/tokens/forge-token.
type ForgeGrant struct {
	Repositories []ForgeRepoGrant `json:"repositories,omitempty"`
}

// NewForgeRepoGrant constructs a least-privilege ForgeGrant for a single
// repository ("owner/repo"). When write is false, read-only permissions are
// granted; when write is true, contents and pull_requests write permissions
// are included. Returns nil when repo is empty.
func NewForgeRepoGrant(repo string, write bool) *ForgeGrant {
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return nil
	}
	access := "read"
	perms := map[string]string{
		"contents":      "read",
		"pull_requests": "read",
		"checks":        "read",
		"statuses":      "read",
	}
	if write {
		access = "write"
		perms["contents"] = "write"
		perms["pull_requests"] = "write"
	}
	return &ForgeGrant{
		Repositories: []ForgeRepoGrant{{
			Repository:  repo,
			Access:      access,
			Permissions: perms,
		}},
	}
}

// TokenMintRequest is the wire payload for POST /api/v1/tokens/mint.
type TokenMintRequest struct {
	TenantID     string      `json:"tenant_id,omitempty"`
	Job          string      `json:"job,omitempty"`
	Attempt      uint64      `json:"attempt,omitempty"`
	Flow         string      `json:"flow"`
	WorkstreamID string      `json:"workstream_id,omitempty"`
	WorkClass    string      `json:"workclass,omitempty"`
	AllowedMCP   []string    `json:"allowed_mcp,omitempty"`
	Principal    string      `json:"principal,omitempty"`
	SessionID    string      `json:"session_id,omitempty"`
	SessionMode  string      `json:"session_mode,omitempty"`
	TTLSeconds   int64       `json:"ttl_seconds,omitempty"`
	Forge        *ForgeGrant `json:"forge,omitempty"`
}

// TokenMintResponse is the wire response from POST /api/v1/tokens/mint.
type TokenMintResponse struct {
	Token     secret.Secret `json:"token"`
	ExpiresAt time.Time     `json:"expires_at"`
}

// TokenMinter mints short-lived, scoped attempt/session tokens from
// Control Plane POST /api/v1/tokens/mint so sandboxes never receive the
// worker's long-lived control token or Hatchet JWT.
type TokenMinter struct {
	BaseURL        string
	HTTP           *http.Client
	TokenFile      string
	BearerToken    secret.Secret
	TokenFunc      func(ctx context.Context) (string, error)
	IdentityHeader string
	WorkerID       string
	TenantID       string
	Timeout        time.Duration
}

// Mint requests a short-lived scoped token from Control Plane fail-closed.
func (m *TokenMinter) Mint(ctx context.Context, reqBody TokenMintRequest) (TokenMintResponse, error) {
	if m == nil || strings.TrimSpace(m.BaseURL) == "" {
		return TokenMintResponse{}, fmt.Errorf("%w: control-plane base URL is required", ErrTokenMintUnavailable)
	}
	if strings.TrimSpace(reqBody.Flow) == "" {
		return TokenMintResponse{}, fmt.Errorf("%w: flow is required", ErrTokenMintUnavailable)
	}
	ctrlTok, err := m.controlToken(ctx)
	if err != nil {
		return TokenMintResponse{}, fmt.Errorf("%w: %w", ErrTokenMintUnavailable, err)
	}
	if strings.TrimSpace(reqBody.TenantID) == "" && strings.TrimSpace(m.TenantID) != "" {
		reqBody.TenantID = strings.TrimSpace(m.TenantID)
	}
	if reqBody.TTLSeconds <= 0 {
		reqBody.TTLSeconds = int64(defaultSessionMintTTL / time.Second)
	}

	raw, err := json.Marshal(reqBody)
	if err != nil {
		return TokenMintResponse{}, fmt.Errorf("cp: marshal token mint request: %w", err)
	}

	timeout := m.Timeout
	if timeout <= 0 {
		timeout = defaultTokenMintTimeout
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	endpoint := strings.TrimRight(strings.TrimSpace(m.BaseURL), "/") + TokenMintPath
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, endpoint, bytes.NewReader(raw)) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return TokenMintResponse{}, fmt.Errorf("cp: build token mint request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+ctrlTok)
	if hdr := strings.TrimSpace(m.IdentityHeader); hdr != "" && strings.TrimSpace(m.WorkerID) != "" {
		req.Header.Set(hdr, strings.TrimSpace(m.WorkerID))
	}
	if tid := strings.TrimSpace(reqBody.TenantID); tid != "" {
		req.Header.Set(HeaderTenantID, tid)
	}

	client := m.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return TokenMintResponse{}, fmt.Errorf("cp: mint attempt token: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return TokenMintResponse{}, fmt.Errorf("cp: read token mint response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := secret.Scrub(strings.TrimSpace(string(body)), ctrlTok)
		return TokenMintResponse{}, fmt.Errorf("cp: mint attempt token HTTP %d: %s", resp.StatusCode, msg)
	}

	var parsed TokenMintResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return TokenMintResponse{}, fmt.Errorf("cp: decode token mint response: %w", err)
	}
	trimmed := strings.TrimSpace(parsed.Token.Expose())
	if trimmed == "" {
		return TokenMintResponse{}, errors.New("cp: token mint response contained empty token")
	}
	parsed.Token = secret.New(trimmed)
	return parsed, nil
}

func (m *TokenMinter) controlToken(ctx context.Context) (string, error) {
	if m.TokenFunc != nil {
		tok, err := m.TokenFunc(ctx)
		if err != nil {
			return "", err
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return "", errors.New("control token function returned empty token")
		}
		return tok, nil
	}
	if strings.TrimSpace(m.TokenFile) != "" {
		b, err := os.ReadFile(m.TokenFile) // #nosec G304 -- operator-configured control token path
		if err != nil {
			return "", err
		}
		tok := strings.TrimSpace(string(b))
		clear(b)
		if tok == "" {
			return "", fmt.Errorf("control token file %s is empty", m.TokenFile)
		}
		return tok, nil
	}
	if tok := strings.TrimSpace(m.BearerToken.Expose()); tok != "" {
		return tok, nil
	}
	return "", errors.New("control token is required")
}
