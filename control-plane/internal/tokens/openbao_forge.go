package tokens

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	defaultOpenBaoMount      = "secret"
	defaultOpenBaoPathPrefix = "users"
	defaultOpenBaoProvider   = "github"
	defaultOpenBaoCacheTTL   = 15 * time.Minute
	maxOpenBaoRespBytes      = 256 << 10
)

var (
	openBaoTenantRe   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	openBaoUIDRe      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	openBaoProviderRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	openBaoSegmentRe  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
)

func validateOpenBaoPathSegments(label, raw string) ([]string, error) {
	trimmed := strings.Trim(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return nil, fmt.Errorf("tokens: openbao %s is required", label)
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, "..") || !openBaoSegmentRe.MatchString(seg) {
			return nil, fmt.Errorf("tokens: invalid openbao %s segment %q", label, seg)
		}
		out = append(out, seg)
	}
	return out, nil
}

// ForgeMintContext identifies the verified tenant and principal bound to the
// active attempt/session token being hydrated.
type ForgeMintContext struct {
	TenantID  string
	Principal string
}

// ContextualForgeMinter optionally extends ForgeMinter so tenant- and
// principal-scoped credential stores (such as OpenBao per-user custody) can
// resolve the exact owner's GitHub token without cross-tenant/cross-user leaks.
type ContextualForgeMinter interface {
	ForgeMinter
	MintRepositoryTokenForContext(ctx context.Context, mc ForgeMintContext, grant ForgeRepoGrant) (MintedForgeToken, error)
}

// OpenBaoForgeConfig configures OpenBaoForgeMinter reading personal GitHub
// tokens stored via `ao auth connect github` from OpenBao KV v2.
type OpenBaoForgeConfig struct {
	Addr       string
	Token      secret.Secret
	TokenFile  string
	Mount      string
	PathPrefix string
	Provider   string
	Namespace  string
	CAFile     string
	AllowHTTP  bool
	CacheTTL   time.Duration
	HTTPClient *http.Client
	Now        func() time.Time
}

// OpenBaoForgeMinter resolves a tenant- and principal-scoped GitHub token from
// OpenBao KV v2 (`tenants/<tenant_id>/users/<uid>/github`) so interactive
// sandboxes can authenticate to GitHub via ao-egress -> nono without ever
// holding a raw GitHub token.
type OpenBaoForgeMinter struct {
	baseURL     *url.URL
	token       secret.Secret
	tokenFile   string
	mountParts  []string
	prefixParts []string
	provider    string
	namespace   string
	cacheTTL    time.Duration
	client      *http.Client
	nowFn       func() time.Time
}

// NewOpenBaoForgeMinter validates cfg and constructs an OpenBaoForgeMinter.
func NewOpenBaoForgeMinter(cfg OpenBaoForgeConfig) (*OpenBaoForgeMinter, error) {
	rawAddr := strings.TrimRight(strings.TrimSpace(cfg.Addr), "/")
	if rawAddr == "" {
		return nil, errors.New("tokens: openbao addr is required")
	}
	u, err := url.Parse(rawAddr)
	if err != nil || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("tokens: invalid openbao addr %q", cfg.Addr)
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !cfg.AllowHTTP {
			return nil, fmt.Errorf("tokens: plain http openbao addr %q requires allow_http_openbao", cfg.Addr)
		}
	default:
		return nil, fmt.Errorf("tokens: unsupported openbao scheme %q", u.Scheme)
	}
	if strings.TrimSpace(cfg.Token.Expose()) == "" && strings.TrimSpace(cfg.TokenFile) == "" {
		return nil, errors.New("tokens: openbao token or token_file is required")
	}

	mount := strings.Trim(strings.TrimSpace(cfg.Mount), "/")
	if mount == "" {
		mount = defaultOpenBaoMount
	}
	mountParts, err := validateOpenBaoPathSegments("mount", mount)
	if err != nil {
		return nil, err
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.PathPrefix), "/")
	if prefix == "" {
		prefix = defaultOpenBaoPathPrefix
	}
	prefixParts, err := validateOpenBaoPathSegments("path_prefix", prefix)
	if err != nil {
		return nil, err
	}
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider == "" {
		provider = defaultOpenBaoProvider
	}
	if !openBaoProviderRe.MatchString(provider) {
		return nil, fmt.Errorf("tokens: invalid openbao provider %q", provider)
	}
	cacheTTL := cfg.CacheTTL
	if cacheTTL <= 0 {
		cacheTTL = defaultOpenBaoCacheTTL
	}

	client := cfg.HTTPClient
	if client == nil {
		var tlsCfg *tls.Config
		if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
			pemBytes, rerr := os.ReadFile(caFile) // #nosec G304 -- operator-configured OpenBao CA file
			if rerr != nil {
				return nil, fmt.Errorf("tokens: read openbao ca file: %w", rerr)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("tokens: parse openbao ca file %s: no valid certificates", caFile)
			}
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
		}
		client = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              15 * time.Second,
			AllowPrivateNetworks: httpx.IsClusterInternalHost(u.Hostname()),
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectReject,
			TLSConfig:            tlsCfg,
		})
	} else {
		cloned := *client
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		client = &cloned
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &OpenBaoForgeMinter{
		baseURL:     u,
		token:       cfg.Token,
		tokenFile:   strings.TrimSpace(cfg.TokenFile),
		mountParts:  mountParts,
		prefixParts: prefixParts,
		provider:    provider,
		namespace:   strings.TrimSpace(cfg.Namespace),
		cacheTTL:    cacheTTL,
		client:      client,
		nowFn:       nowFn,
	}, nil
}

// MintRepositoryToken fails closed because OpenBao personal custody requires a
// verified tenant and principal context.
func (m *OpenBaoForgeMinter) MintRepositoryToken(_ context.Context, _ ForgeRepoGrant) (MintedForgeToken, error) {
	return MintedForgeToken{}, errors.New("tokens: openbao forge custody requires verified tenant and principal context")
}

// MintRepositoryTokenForContext reads the principal's personal GitHub token
// from OpenBao KV v2 strictly under tenants/<tenant_id>/users/<uid>/github.
func (m *OpenBaoForgeMinter) MintRepositoryTokenForContext(ctx context.Context, mc ForgeMintContext, _ ForgeRepoGrant) (MintedForgeToken, error) {
	if m == nil {
		return MintedForgeToken{}, errors.New("tokens: openbao forge minter is nil")
	}
	tenantID := strings.TrimSpace(mc.TenantID)
	if tenantID == "" || strings.Contains(tenantID, "..") || !openBaoTenantRe.MatchString(tenantID) {
		return MintedForgeToken{}, errors.New("tokens: valid tenant_id is required for openbao forge custody")
	}
	uid, ok := extractOpenBaoUserUID(mc.Principal)
	if !ok {
		return MintedForgeToken{}, errors.New("tokens: verified user principal is required for openbao forge custody")
	}

	vaultTok, err := m.readVaultToken()
	if err != nil {
		return MintedForgeToken{}, err
	}

	pathElems := make([]string, 0, 4+len(m.mountParts)+len(m.prefixParts))
	pathElems = append(pathElems, "v1")
	pathElems = append(pathElems, m.mountParts...)
	pathElems = append(pathElems, "data", "tenants", url.PathEscape(tenantID))
	pathElems = append(pathElems, m.prefixParts...)
	pathElems = append(pathElems, url.PathEscape(uid), url.PathEscape(m.provider))
	endpoint := m.baseURL.JoinPath(pathElems...).String()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody) // #nosec G704 -- operator-configured OpenBao address with validated segments
	if err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: build openbao request: %w", err)
	}
	req.Header.Set("X-Vault-Token", vaultTok.Expose())
	req.Header.Set("Accept", "application/json")
	if m.namespace != "" {
		req.Header.Set("X-Vault-Namespace", m.namespace)
	}

	resp, err := m.client.Do(req) // #nosec G704 -- operator-configured OpenBao address
	if err != nil {
		return MintedForgeToken{}, errors.New("tokens: openbao forge lookup failed: transport error")
	}
	defer func() { _ = resp.Body.Close() }()
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, maxOpenBaoRespBytes))
	if rerr != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: read openbao response: %w", rerr)
	}
	if resp.StatusCode == http.StatusNotFound {
		return MintedForgeToken{}, fmt.Errorf("tokens: no %s credential connected in openbao for principal %s", m.provider, uid)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return MintedForgeToken{}, fmt.Errorf("tokens: openbao returned HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		Data struct {
			Data map[string]any `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return MintedForgeToken{}, fmt.Errorf("tokens: decode openbao response: %w", err)
	}
	fields := parsed.Data.Data
	tok := firstStringField(fields, "credential", "access_token", "token")
	if tok == "" {
		return MintedForgeToken{}, fmt.Errorf("tokens: openbao %s secret contains no credential field", m.provider)
	}
	if !tokenTextRe.MatchString(tok) {
		return MintedForgeToken{}, errors.New("tokens: openbao forge credential contains invalid characters")
	}

	return MintedForgeToken{
		Token:     tok,
		ExpiresAt: m.nowFn().UTC().Add(m.cacheTTL),
	}, nil
}

func (m *OpenBaoForgeMinter) readVaultToken() (secret.Secret, error) {
	if tok := strings.TrimSpace(m.token.Expose()); tok != "" {
		return secret.New(tok), nil
	}
	b, err := os.ReadFile(m.tokenFile) // #nosec G304,G703 -- operator-configured OpenBao token file
	if err != nil {
		return secret.Secret{}, fmt.Errorf("tokens: read openbao token file: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return secret.Secret{}, errors.New("tokens: openbao token file is empty")
	}
	return secret.New(tok), nil
}

func extractOpenBaoUserUID(principal string) (string, bool) {
	p := strings.TrimSpace(principal)
	if !strings.HasPrefix(p, "user:") {
		return "", false
	}
	uid := strings.TrimPrefix(p, "user:")
	if uid == "" || strings.Contains(uid, "..") || strings.ContainsAny(uid, `/\`) {
		return "", false
	}
	return uid, openBaoUIDRe.MatchString(uid)
}

func firstStringField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

// compositeForgeMinter tries each configured ForgeMinter in priority order.
// When a verified user Principal is present (interactive session custody), it
// strictly restricts resolution to ContextualForgeMinter implementations and
// NEVER falls back to an unscoped global minter (preventing cross-tenant
// credential escalation).
type compositeForgeMinter struct {
	minters []ForgeMinter
}

// NewCompositeForgeMinter returns a ForgeMinter that tries non-nil minters in order.
func NewCompositeForgeMinter(minters ...ForgeMinter) ForgeMinter {
	filtered := make([]ForgeMinter, 0, len(minters))
	for _, m := range minters {
		if m != nil {
			filtered = append(filtered, m)
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	if len(filtered) == 1 {
		return filtered[0]
	}
	return &compositeForgeMinter{minters: filtered}
}

// MintRepositoryToken tries each non-contextual minter without principal context.
func (c *compositeForgeMinter) MintRepositoryToken(ctx context.Context, grant ForgeRepoGrant) (MintedForgeToken, error) {
	return c.MintRepositoryTokenForContext(ctx, ForgeMintContext{}, grant)
}

// MintRepositoryTokenForContext tries each eligible minter in order, returning
// the first minted token. When mc.Principal is set (interactive user session),
// unscoped global minters are skipped fail-closed so one tenant's user can
// never inherit a global GitHub App installation token.
func (c *compositeForgeMinter) MintRepositoryTokenForContext(ctx context.Context, mc ForgeMintContext, grant ForgeRepoGrant) (MintedForgeToken, error) {
	requireContextual := strings.TrimSpace(mc.Principal) != ""
	var errs []error
	for _, m := range c.minters {
		var (
			tok MintedForgeToken
			err error
		)
		if cm, ok := m.(ContextualForgeMinter); ok {
			tok, err = cm.MintRepositoryTokenForContext(ctx, mc, grant)
		} else {
			if requireContextual {
				continue
			}
			tok, err = m.MintRepositoryToken(ctx, grant)
		}
		if err == nil && strings.TrimSpace(tok.Token) != "" {
			return tok, nil
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) == 0 {
		return MintedForgeToken{}, errors.New("tokens: no eligible forge minter produced a token")
	}
	return MintedForgeToken{}, errors.Join(errs...)
}
