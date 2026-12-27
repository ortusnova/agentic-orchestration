package engineering

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
)

const (
	controlPlaneTokenMintPath = cp.TokenMintPath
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
	BearerToken    secret.Secret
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
	token     secret.Secret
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
			tok := cached.token.Expose()
			m.mu.Unlock()
			return tok, nil
		}
	}
	m.mu.Unlock()

	ttl := m.TTL
	if ttl <= 0 {
		ttl = defaultEgressMintTTL
	}
	minter := &cp.TokenMinter{
		BaseURL:        m.BaseURL,
		HTTP:           m.HTTP,
		TokenFile:      m.TokenFile,
		BearerToken:    m.BearerToken,
		IdentityHeader: m.IdentityHeader,
		WorkerID:       m.WorkerID,
		TenantID:       tenantID,
	}
	parsed, err := minter.Mint(ctx, cp.TokenMintRequest{
		TenantID:     tenantID,
		Job:          job,
		Attempt:      attempt,
		Flow:         "egress",
		WorkstreamID: strings.TrimSpace(scope.WorkstreamID),
		TTLSeconds:   max(int64(60), int64(ttl/time.Second)),
		Forge:        cp.NewForgeRepoGrant(repo, scope.Write),
	})
	if err != nil {
		return "", fmt.Errorf("engineering: mint egress token: %w", err)
	}
	tok := strings.TrimSpace(parsed.Token.Expose())
	exp := parsed.ExpiresAt.UTC()
	if exp.IsZero() {
		exp = now.Add(ttl)
	}

	m.mu.Lock()
	if m.cache == nil {
		m.cache = make(map[egressMintCacheKey]cachedEgressToken)
	}
	m.cache[key] = cachedEgressToken{token: secret.New(tok), expiresAt: exp}
	m.mu.Unlock()
	return tok, nil
}

func (m *ControlPlaneEgressTokenMinter) now() time.Time {
	if m != nil && m.Now != nil {
		return m.Now()
	}
	return time.Now()
}
