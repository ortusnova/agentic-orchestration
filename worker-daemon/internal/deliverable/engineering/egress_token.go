package engineering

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
	"sync"
	"time"
)

const (
	controlPlaneTokenMintPath = "/api/v1/tokens/mint" // #nosec G101 -- HTTP route path, not a credential
	defaultEgressMintTTL      = 10 * time.Minute
	egressTokenRefreshLeeway  = 60 * time.Second
)

type egressTokenCtxKey struct{}
type egressScopeCtxKey struct{}

// EgressScope describes the least-privilege job/repository scope needed when
// minting an on-demand flow="egress" attempt token from ao-control.
type EgressScope struct {
	TenantID     string
	Job          string
	Attempt      uint64
	WorkstreamID string
	Repository   string
	Write        bool
}

// WithEgressToken attaches a pre-minted flow="egress" attempt token to ctx so
// egress-routed SCM calls authenticate to cp-egress without persisting the
// token on disk or in serialized step outputs.
func WithEgressToken(ctx context.Context, token string) context.Context {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return ctx
	}
	return context.WithValue(ctx, egressTokenCtxKey{}, tok)
}

func egressTokenFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tok, _ := ctx.Value(egressTokenCtxKey{}).(string)
	return strings.TrimSpace(tok)
}

// WithEgressScope attaches or refines the EgressScope carried on ctx.
func WithEgressScope(ctx context.Context, scope EgressScope) context.Context {
	if prev, ok := EgressScopeFromContext(ctx); ok {
		if scope.TenantID == "" {
			scope.TenantID = prev.TenantID
		}
		if scope.Job == "" {
			scope.Job = prev.Job
		}
		if scope.Attempt == 0 {
			scope.Attempt = prev.Attempt
		}
		if scope.WorkstreamID == "" {
			scope.WorkstreamID = prev.WorkstreamID
		}
		if scope.Repository == "" {
			scope.Repository = prev.Repository
		}
	}
	return context.WithValue(ctx, egressScopeCtxKey{}, scope)
}

// EgressScopeFromContext reads the EgressScope attached to ctx, if any.
func EgressScopeFromContext(ctx context.Context) (EgressScope, bool) {
	if ctx == nil {
		return EgressScope{}, false
	}
	scope, ok := ctx.Value(egressScopeCtxKey{}).(EgressScope)
	return scope, ok
}

func inheritEgressContext(dst, src context.Context) context.Context {
	if tok := egressTokenFromContext(src); tok != "" {
		dst = WithEgressToken(dst, tok)
	}
	if scope, ok := EgressScopeFromContext(src); ok {
		dst = WithEgressScope(dst, scope)
	}
	return dst
}

// ControlPlaneEgressTokenMinter mints short-lived, repository-scoped
// flow="egress" attempt tokens on demand from ao-control POST /api/v1/tokens/mint
// using the worker's control bearer token. Tokens are cached in memory per
// (job, attempt, repository, access) until shortly before expiry.
type ControlPlaneEgressTokenMinter struct {
	BaseURL        string
	HTTP           *http.Client
	TokenFile      string
	BearerToken    string
	IdentityHeader string
	WorkerID       string
	TenantID       string
	TTL            time.Duration
	Now            func() time.Time

	mu    sync.Mutex
	cache map[egressMintCacheKey]cachedEgressToken
}

type egressMintCacheKey struct {
	tenantID string
	job      string
	attempt  uint64
	repo     string
	access   string
}

type cachedEgressToken struct {
	token     string
	expiresAt time.Time
}

// TokenForContext resolves a live flow="egress" attempt token for ctx: using a
// pre-minted token from ctx when present, otherwise minting (or returning a
// cached) least-privilege egress token from ao-control.
func (m *ControlPlaneEgressTokenMinter) TokenForContext(ctx context.Context) (string, error) {
	if tok := egressTokenFromContext(ctx); tok != "" {
		return tok, nil
	}
	if m == nil || strings.TrimSpace(m.BaseURL) == "" {
		return "", errors.New("engineering: control-plane URL is required to mint egress tokens")
	}

	scope, _ := EgressScopeFromContext(ctx)
	job := firstNonEmpty(strings.TrimSpace(scope.Job), strings.TrimSpace(scope.WorkstreamID), strings.TrimSpace(m.WorkerID), "worker-scm")
	attempt := scope.Attempt
	if attempt == 0 {
		attempt = 1
	}
	repo := strings.TrimSpace(scope.Repository)
	access := "read"
	if scope.Write {
		access = "write"
	}

	tenantID := firstNonEmpty(strings.TrimSpace(scope.TenantID), strings.TrimSpace(m.TenantID))
	now := m.now().UTC()
	key := egressMintCacheKey{
		tenantID: tenantID,
		job:      job,
		attempt:  attempt,
		repo:     strings.ToLower(repo),
		access:   access,
	}

	m.mu.Lock()
	if m.cache != nil {
		if cached, ok := m.cache[key]; ok && now.Add(egressTokenRefreshLeeway).Before(cached.expiresAt) {
			tok := cached.token
			m.mu.Unlock()
			return tok, nil
		}
	}
	m.mu.Unlock()

	ctrlTok, err := m.controlToken()
	if err != nil {
		return "", err
	}

	ttl := m.TTL
	if ttl <= 0 {
		ttl = defaultEgressMintTTL
	}
	payload := map[string]any{
		"job":         job,
		"attempt":     attempt,
		"flow":        "egress",
		"ttl_seconds": max(int64(60), int64(ttl/time.Second)),
	}
	if tenantID != "" {
		payload["tenant_id"] = tenantID
	}
	if wsID := strings.TrimSpace(scope.WorkstreamID); wsID != "" {
		payload["workstream_id"] = wsID
	}
	if repo != "" {
		perms := map[string]string{
			"contents":      "read",
			"pull_requests": "read",
			"checks":        "read",
			"statuses":      "read",
		}
		if scope.Write {
			perms["contents"] = "write"
			perms["pull_requests"] = "write"
		}
		payload["forge"] = map[string]any{
			"repositories": []map[string]any{{
				"repository":  repo,
				"access":      access,
				"permissions": perms,
			}},
		}
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("engineering: marshal egress token mint request: %w", err)
	}
	endpoint := strings.TrimRight(strings.TrimSpace(m.BaseURL), "/") + controlPlaneTokenMintPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq)) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return "", fmt.Errorf("engineering: build egress token mint request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+ctrlTok)
	if hdr := strings.TrimSpace(m.IdentityHeader); hdr != "" && strings.TrimSpace(m.WorkerID) != "" {
		req.Header.Set(hdr, strings.TrimSpace(m.WorkerID))
	}
	if tenantID != "" {
		req.Header.Set("X-Tenant-ID", tenantID)
	}

	client := m.HTTP
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	resp, err := client.Do(req) // #nosec G704 -- operator-configured control-plane URL
	if err != nil {
		return "", fmt.Errorf("engineering: mint egress token: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", fmt.Errorf("engineering: read egress token mint response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("engineering: mint egress token HTTP %d: %s", resp.StatusCode, redactSecret(strings.TrimSpace(string(rawResp)), ctrlTok))
	}

	var parsed struct {
		Token     string    `json:"token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", fmt.Errorf("engineering: decode egress token mint response: %w", err)
	}
	tok := strings.TrimSpace(parsed.Token)
	if tok == "" {
		return "", errors.New("engineering: mint egress token returned empty token")
	}
	exp := parsed.ExpiresAt.UTC()
	if exp.IsZero() {
		exp = now.Add(ttl)
	}

	m.mu.Lock()
	if m.cache == nil {
		m.cache = make(map[egressMintCacheKey]cachedEgressToken)
	}
	m.cache[key] = cachedEgressToken{token: tok, expiresAt: exp}
	m.mu.Unlock()
	return tok, nil
}

func (m *ControlPlaneEgressTokenMinter) controlToken() (string, error) {
	if tok := strings.TrimSpace(m.BearerToken); tok != "" {
		return tok, nil
	}
	if strings.TrimSpace(m.TokenFile) == "" {
		return "", errors.New("engineering: control token file is required to mint egress tokens")
	}
	b, err := os.ReadFile(m.TokenFile) // #nosec G304 -- operator-configured control token path
	if err != nil {
		return "", fmt.Errorf("engineering: read control token for egress mint: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	clear(b)
	if tok == "" {
		return "", fmt.Errorf("engineering: control token file %s is empty", m.TokenFile)
	}
	return tok, nil
}

func (m *ControlPlaneEgressTokenMinter) now() time.Time {
	if m != nil && m.Now != nil {
		return m.Now()
	}
	return time.Now()
}
