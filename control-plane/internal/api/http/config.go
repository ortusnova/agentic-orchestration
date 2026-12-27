package apihttp

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

// SystemStore is the narrow global system-registry Unit-of-Work interface
// satisfied by *store.Store for verifying tenant_memberships and enumerating
// tenants.
type SystemStore interface {
	System(ctx context.Context, fn func(system.Repos) error) error
}

const (
	// DefaultSessionCookieName matches workbench's existing session cookie name.
	DefaultSessionCookieName = "workbench_session"
	// DefaultLoginCookieName matches workbench's OIDC login-state cookie name.
	DefaultLoginCookieName = "workbench_login"
	// DefaultSessionMaxAge is the default signed session cookie lifetime.
	DefaultSessionMaxAge = 24 * time.Hour
	// DefaultLoginMaxAge matches workbench's 600s OIDC login attempt TTL.
	DefaultLoginMaxAge = 10 * time.Minute
	// DefaultOIDCClockSkew matches workbench's 60s JWT leeway.
	DefaultOIDCClockSkew = 60 * time.Second
	// DefaultJWKSCacheTTL is the default JWKS refresh interval.
	DefaultJWKSCacheTTL = 15 * time.Minute
	// DefaultDiscoveryCacheTTL is the default OIDC discovery cache interval.
	DefaultDiscoveryCacheTTL = 15 * time.Minute

	// DefaultProxyUserHeader is the default Authentik forward-auth username header.
	DefaultProxyUserHeader = "X-authentik-username"
	// DefaultProxyGroupsHeader is the default Authentik forward-auth groups header.
	DefaultProxyGroupsHeader = "X-authentik-groups"
	// DefaultProxyEmailHeader is the default Authentik forward-auth email header.
	DefaultProxyEmailHeader = "X-authentik-email"
	// DefaultProxyNameHeader is the default Authentik forward-auth display name header.
	DefaultProxyNameHeader = "X-authentik-name"
	// DefaultProxyUIDHeader is the default Authentik forward-auth UID header.
	DefaultProxyUIDHeader = "X-authentik-uid"
	// DefaultProxyAMRHeader is the optional Authentik AMR/MFA claims header.
	DefaultProxyAMRHeader = "X-authentik-amr"
	// DefaultProxyTenantIDHeader is the default Authentik forward-auth tenant ID header.
	DefaultProxyTenantIDHeader = "X-authentik-tenant-id"
	// FallbackProxyTenantIDHeader is the secondary trusted-proxy tenant ID header.
	FallbackProxyTenantIDHeader = "X-Tenant-ID"

	// DefaultAboutName matches workbench's /api/about name metadata.
	DefaultAboutName = "plan-workbench"
	// DefaultAboutLicense is the AGPLv3 SPDX license identifier.
	DefaultAboutLicense = "AGPL-3.0-or-later"
	// DefaultAboutSourceURL is the canonical upstream repository URL.
	DefaultAboutSourceURL = "https://github.com/ortusnova/agentic-orchestration"

	// LocalIssuer identifies local scrypt session principals.
	LocalIssuer = "local"
	// ProxyIssuer identifies forward-auth proxy principals.
	ProxyIssuer = "proxy"
	// TokenIssuer identifies static bearer token principals.
	TokenIssuer = "token"
)

// AuthConfig configures all coexisting authentication modes, CSRF/Origin
// validation, session cookies, and /api/about metadata.
//
// Zero values fail closed: if no auth mode is enabled, all protected requests
// are rejected with 401 Unauthorized.
type AuthConfig struct {
	// SessionSecret is the HMAC-SHA256 signing secret for session and OIDC
	// login-state cookies. Required when Local or OIDC browser login is enabled.
	SessionSecret string
	// SessionCookieName overrides DefaultSessionCookieName.
	SessionCookieName string
	// LoginCookieName overrides DefaultLoginCookieName.
	LoginCookieName string
	// SessionMaxAge overrides DefaultSessionMaxAge.
	SessionMaxAge time.Duration
	// LoginMaxAge overrides DefaultLoginMaxAge.
	LoginMaxAge time.Duration
	// CookieSecure sets the Secure attribute on issued cookies.
	CookieSecure bool

	// TrustProxyHeaders enables trusting reverse-proxy headers (X-authentik-*
	// when Proxy.Enabled is true, and X-Forwarded-Proto/X-Forwarded-Host for
	// Origin validation). Fail-closed when false.
	TrustProxyHeaders bool
	// TrustedProxyCIDRs restricts which direct peer IPs (r.RemoteAddr) may supply
	// trusted proxy headers when TrustProxyHeaders is true. Must be non-empty
	// whenever TrustProxyHeaders is enabled; empty TrustedProxyCIDRs fails closed
	// at both startup validation and request evaluation.
	TrustedProxyCIDRs []string

	// Proxy configures Mode 1: Authentik reverse-proxy forward-auth.
	Proxy ProxyAuthConfig
	// OIDC configures Mode 2: OIDC PKCE + JWKS + RFC 8628 Device Flow.
	OIDC *OIDCConfig
	// Local configures Mode 3: local scrypt password + HMAC session cookie.
	Local LocalAuthConfig
	// BearerTokens configures Mode 4: static Bearer operator tokens.
	BearerTokens []BearerTokenConfig
	// IdentityProviders registers optional pluggable ports.IdentityProvider
	// implementations (e.g. Pomerium JWT, mTLS, custom enterprise IdP) evaluated
	// fail-closed inside the authentication chain.
	IdentityProviders []ports.IdentityProvider

	// AllowedOrigins lists additional normalized origins (e.g. "https://ao.example.com")
	// accepted by CSRF/Origin validation alongside same-origin requests.
	AllowedOrigins []string

	// About configures public /api/about license and source metadata.
	About AboutConfig

	// MultiTenant enforces strict fail-closed tenant context resolution when
	// true. When false (default), single-tenant compatibility mode binds empty
	// Principal.TenantID values explicitly to DefaultTenantID ("default").
	MultiTenant bool
	// DefaultTenantID is the tenant identifier bound in single-tenant mode when
	// an authenticated principal has no explicit tenant claim. Defaults to
	// domain.DefaultTenantID ("default").
	DefaultTenantID domain.TenantID
	// SystemStore optionally supplies global tenant_memberships verification
	// via Store.System. Satisfied directly by *store.Store.
	SystemStore SystemStore

	// Now overrides the clock for deterministic tests. Defaults to time.Now.
	Now func() time.Time
}

// ProxyAuthConfig configures Authentik forward-auth header extraction and group
// to role mapping. Forward-auth headers are ONLY trusted when
// AuthConfig.TrustProxyHeaders is true and the direct peer matches
// AuthConfig.TrustedProxyCIDRs (if configured).
type ProxyAuthConfig struct {
	Enabled        bool
	UserHeader     string
	GroupsHeader   string
	EmailHeader    string
	NameHeader     string
	UIDHeader      string
	AMRHeader      string
	TenantIDHeader string
	ApproverGroups []string
	PlannerGroups  []string
	OperatorGroups []string
	// DefaultRole optionally grants a baseline non-approver role (operator or
	// planner) when an authenticated proxy user matches no explicit group.
	// Empty (default) fails closed with zero roles. Approver is never allowed
	// as a DefaultRole.
	DefaultRole domain.Role
}

// OIDCConfig configures OIDC discovery, JWKS validation, browser PKCE flow,
// and RFC 8628 Device Flow metadata/Bearer JWT verification.
type OIDCConfig struct {
	Issuer            string
	ClientID          string
	ClientSecret      string
	RedirectURL       string
	Scopes            []string
	RolesClaim        string
	OrgIDClaim        string
	TenantIDClaim     string
	ApproverGroups    []string
	PlannerGroups     []string
	OperatorGroups    []string
	DeviceClientID    string
	DeviceScopes      []string
	AllowedAudiences  []string
	ClockSkew         time.Duration
	JWKSCacheTTL      time.Duration
	DiscoveryCacheTTL time.Duration
	HTTPClient        *http.Client
}

// LocalAuthConfig configures Mode 3: local scrypt password login for dev.
type LocalAuthConfig struct {
	Enabled      bool
	PasswordHash string
	Username     string
	DisplayName  string
	Email        string
	TenantID     domain.TenantID `json:"tenant_id,omitempty"`
	// Roles overrides the roles granted to the local dev principal.
	// When nil, defaults to [operator, planner, approver] for local dev parity.
	Roles []domain.Role
}

// BearerTokenConfig configures a static operator Bearer token.
//
// Roles defaults fail-closed to least-privilege [domain.RoleOperator] when nil
// (never blindly granting planner or approver unless explicitly configured).
type BearerTokenConfig struct {
	Token    string
	Subject  string
	Username string
	Name     string
	Email    string
	TenantID domain.TenantID `json:"tenant_id,omitempty"`
	Roles    []domain.Role
}

// AboutConfig configures public /api/about metadata.
type AboutConfig struct {
	Name      string
	License   string
	SourceURL string
	Version   string
}

type normalizedConfig struct {
	sessionSecret     string
	sessionCookieName string
	loginCookieName   string
	sessionMaxAge     time.Duration
	loginMaxAge       time.Duration
	cookieSecure      bool

	trustProxyHeaders bool
	trustedProxyNets  []netip.Prefix

	proxy             normalizedProxyConfig
	oidc              *normalizedOIDCConfig
	local             normalizedLocalConfig
	bearerTokens      []normalizedBearerToken
	identityProviders *ports.IdentityChain

	allowedOrigins  map[string]struct{}
	about           AboutConfig
	multiTenant     bool
	defaultTenantID domain.TenantID
	systemStore     SystemStore
	now             func() time.Time
}

type normalizedProxyConfig struct {
	enabled        bool
	userHeader     string
	groupsHeader   string
	emailHeader    string
	nameHeader     string
	uidHeader      string
	amrHeader      string
	tenantIDHeader string
	approverGroups map[string]struct{}
	plannerGroups  map[string]struct{}
	operatorGroups map[string]struct{}
	defaultRole    domain.Role
}

type normalizedOIDCConfig struct {
	issuer            string
	clientID          string
	clientSecret      string
	redirectURL       string
	scopes            []string
	rolesClaim        string
	rolesClaims       []string
	orgIDClaim        string
	orgIDClaims       []string
	tenantIDClaims    []string
	approverGroups    map[string]struct{}
	plannerGroups     map[string]struct{}
	operatorGroups    map[string]struct{}
	deviceClientID    string
	deviceScopes      []string
	allowedAudiences  map[string]struct{}
	clockSkew         time.Duration
	jwksCacheTTL      time.Duration
	discoveryCacheTTL time.Duration
	httpClient        *http.Client
	browserLogin      bool
}

type normalizedLocalConfig struct {
	enabled      bool
	passwordHash string
	username     string
	displayName  string
	email        string
	tenantID     domain.TenantID
	roles        []domain.Role
}

type normalizedBearerToken struct {
	token    string
	subject  string
	username string
	name     string
	email    string
	tenantID domain.TenantID
	roles    []domain.Role
}

func normalizeAuthConfig(cfg AuthConfig) (*normalizedConfig, error) {
	defaultTenantID := cfg.DefaultTenantID.Normalized()
	if defaultTenantID.IsEmpty() {
		defaultTenantID = domain.DefaultTenantID
	}
	if err := defaultTenantID.Validate(); err != nil {
		return nil, fmt.Errorf("apihttp: invalid DefaultTenantID %q: %w", cfg.DefaultTenantID, err)
	}

	nc := &normalizedConfig{
		sessionSecret:     cfg.SessionSecret,
		sessionCookieName: strings.TrimSpace(cfg.SessionCookieName),
		loginCookieName:   strings.TrimSpace(cfg.LoginCookieName),
		sessionMaxAge:     cfg.SessionMaxAge,
		loginMaxAge:       cfg.LoginMaxAge,
		cookieSecure:      cfg.CookieSecure,
		trustProxyHeaders: cfg.TrustProxyHeaders,
		allowedOrigins:    make(map[string]struct{}, len(cfg.AllowedOrigins)),
		about:             cfg.About,
		multiTenant:       cfg.MultiTenant,
		defaultTenantID:   defaultTenantID,
		systemStore:       cfg.SystemStore,
		identityProviders: ports.NewIdentityChain(cfg.IdentityProviders...),
		now:               cfg.Now,
	}

	if nc.sessionCookieName == "" {
		nc.sessionCookieName = DefaultSessionCookieName
	}
	if nc.loginCookieName == "" {
		nc.loginCookieName = DefaultLoginCookieName
	}
	if nc.sessionMaxAge <= 0 {
		nc.sessionMaxAge = DefaultSessionMaxAge
	}
	if nc.loginMaxAge <= 0 {
		nc.loginMaxAge = DefaultLoginMaxAge
	}
	if nc.now == nil {
		nc.now = time.Now
	}

	if strings.TrimSpace(nc.about.Name) == "" {
		nc.about.Name = DefaultAboutName
	}
	if strings.TrimSpace(nc.about.License) == "" {
		nc.about.License = DefaultAboutLicense
	}
	if strings.TrimSpace(nc.about.SourceURL) == "" {
		nc.about.SourceURL = DefaultAboutSourceURL
	}
	nc.about.Version = strings.TrimSpace(nc.about.Version)

	for _, rawCIDR := range cfg.TrustedProxyCIDRs {
		raw := strings.TrimSpace(rawCIDR)
		if raw == "" {
			continue
		}
		if strings.Contains(raw, "/") {
			pfx, err := netip.ParsePrefix(raw)
			if err != nil {
				return nil, fmt.Errorf("apihttp: invalid trusted proxy CIDR %q: %w", raw, err)
			}
			nc.trustedProxyNets = append(nc.trustedProxyNets, pfx)
		} else {
			addr, err := netip.ParseAddr(raw)
			if err != nil {
				return nil, fmt.Errorf("apihttp: invalid trusted proxy IP %q: %w", raw, err)
			}
			addr = addr.Unmap()
			nc.trustedProxyNets = append(nc.trustedProxyNets, netip.PrefixFrom(addr, addr.BitLen()))
		}
	}

	if nc.trustProxyHeaders && len(nc.trustedProxyNets) == 0 {
		return nil, fmt.Errorf("apihttp: TrustedProxyCIDRs must not be empty when TrustProxyHeaders is enabled")
	}

	for _, rawOrigin := range cfg.AllowedOrigins {
		norm, ok := normalizeOrigin(rawOrigin)
		if !ok {
			return nil, fmt.Errorf("apihttp: invalid allowed origin %q", rawOrigin)
		}
		nc.allowedOrigins[norm] = struct{}{}
	}

	// Normalize Mode 1: Authentik forward-auth proxy config.
	if cfg.Proxy.Enabled {
		defaultRole := domain.Role(strings.ToLower(strings.TrimSpace(string(cfg.Proxy.DefaultRole))))
		if defaultRole != "" {
			if defaultRole == domain.RoleApprover || !domain.IsValidRole(defaultRole) {
				return nil, fmt.Errorf("apihttp: invalid proxy default role %q (must be empty, operator, or planner)", cfg.Proxy.DefaultRole)
			}
		}
		nc.proxy = normalizedProxyConfig{
			enabled:        true,
			userHeader:     defaultString(cfg.Proxy.UserHeader, DefaultProxyUserHeader),
			groupsHeader:   defaultString(cfg.Proxy.GroupsHeader, DefaultProxyGroupsHeader),
			emailHeader:    defaultString(cfg.Proxy.EmailHeader, DefaultProxyEmailHeader),
			nameHeader:     defaultString(cfg.Proxy.NameHeader, DefaultProxyNameHeader),
			uidHeader:      defaultString(cfg.Proxy.UIDHeader, DefaultProxyUIDHeader),
			amrHeader:      defaultString(cfg.Proxy.AMRHeader, DefaultProxyAMRHeader),
			tenantIDHeader: defaultString(cfg.Proxy.TenantIDHeader, DefaultProxyTenantIDHeader),
			approverGroups: parseGroupSet(cfg.Proxy.ApproverGroups),
			plannerGroups:  parseGroupSet(cfg.Proxy.PlannerGroups),
			operatorGroups: parseGroupSet(cfg.Proxy.OperatorGroups),
			defaultRole:    defaultRole,
		}
	}

	// Normalize Mode 2: OIDC config.
	if cfg.OIDC != nil {
		oidcCfg, err := normalizeOIDCConfig(cfg.OIDC)
		if err != nil {
			return nil, err
		}
		if oidcCfg.browserLogin && strings.TrimSpace(nc.sessionSecret) == "" {
			return nil, fmt.Errorf("apihttp: SessionSecret is required when OIDC browser login is enabled")
		}
		nc.oidc = oidcCfg
	}

	// Normalize Mode 3: Local scrypt password config.
	if cfg.Local.Enabled {
		if strings.TrimSpace(cfg.Local.PasswordHash) == "" {
			return nil, fmt.Errorf("apihttp: Local.PasswordHash is required when Local.Enabled is true")
		}
		if strings.TrimSpace(nc.sessionSecret) == "" {
			return nil, fmt.Errorf("apihttp: SessionSecret is required when Local.Enabled is true")
		}
		if _, err := parseScryptHash(cfg.Local.PasswordHash); err != nil {
			return nil, fmt.Errorf("apihttp: invalid Local.PasswordHash: %w", err)
		}
		var roles []domain.Role
		if cfg.Local.Roles == nil {
			roles = []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}
		} else {
			roles = domain.NormalizeRoles(cfg.Local.Roles)
		}
		localTenantID := cfg.Local.TenantID.Normalized()
		if !localTenantID.IsEmpty() {
			if err := localTenantID.Validate(); err != nil {
				return nil, fmt.Errorf("apihttp: invalid Local.TenantID %q: %w", cfg.Local.TenantID, err)
			}
		}
		nc.local = normalizedLocalConfig{
			enabled:      true,
			passwordHash: strings.TrimSpace(cfg.Local.PasswordHash),
			username:     defaultString(cfg.Local.Username, "operator"),
			displayName:  defaultString(cfg.Local.DisplayName, "Local operator"),
			email:        strings.TrimSpace(cfg.Local.Email),
			tenantID:     localTenantID,
			roles:        roles,
		}
	}

	// Normalize Mode 4: Static Bearer operator tokens.
	for i, entry := range cfg.BearerTokens {
		tok := strings.TrimSpace(entry.Token)
		if tok == "" {
			return nil, fmt.Errorf("apihttp: BearerTokens[%d].Token must not be empty", i)
		}
		tokTenantID := entry.TenantID.Normalized()
		if !tokTenantID.IsEmpty() {
			if err := tokTenantID.Validate(); err != nil {
				return nil, fmt.Errorf("apihttp: invalid BearerTokens[%d].TenantID %q: %w", i, entry.TenantID, err)
			}
		}
		var roles []domain.Role
		if entry.Roles == nil {
			// Fail-closed least-privilege default: operator only, never planner or approver.
			roles = []domain.Role{domain.RoleOperator}
		} else {
			roles = domain.NormalizeRoles(entry.Roles)
		}
		username := defaultString(entry.Username, "operator")
		subject := defaultString(entry.Subject, username)
		name := defaultString(entry.Name, "API operator")
		nc.bearerTokens = append(nc.bearerTokens, normalizedBearerToken{
			token:    tok,
			subject:  subject,
			username: username,
			name:     name,
			email:    strings.TrimSpace(entry.Email),
			tenantID: tokTenantID,
			roles:    roles,
		})
	}

	return nc, nil
}

func normalizeOIDCConfig(cfg *OIDCConfig) (*normalizedOIDCConfig, error) {
	issuer := strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	if issuer == "" {
		return nil, fmt.Errorf("apihttp: OIDC.Issuer must not be empty")
	}
	parsedIssuer, err := url.Parse(issuer)
	if err != nil || (parsedIssuer.Scheme != "https" && parsedIssuer.Scheme != "http") || parsedIssuer.Host == "" {
		return nil, fmt.Errorf("apihttp: invalid OIDC.Issuer %q", cfg.Issuer)
	}

	clientID := strings.TrimSpace(cfg.ClientID)
	deviceClientID := strings.TrimSpace(cfg.DeviceClientID)
	if clientID == "" && deviceClientID == "" {
		return nil, fmt.Errorf("apihttp: OIDC.ClientID or OIDC.DeviceClientID must be configured")
	}
	if deviceClientID == "" {
		deviceClientID = clientID
	}

	redirectURL := strings.TrimSpace(cfg.RedirectURL)
	if redirectURL != "" {
		parsedRedir, rerr := url.Parse(redirectURL)
		if rerr != nil || (parsedRedir.Scheme != "https" && parsedRedir.Scheme != "http") || parsedRedir.Host == "" {
			return nil, fmt.Errorf("apihttp: invalid OIDC.RedirectURL %q", cfg.RedirectURL)
		}
	}

	scopes := normalizeScopes(cfg.Scopes)
	deviceScopes := scopes
	if len(cfg.DeviceScopes) > 0 {
		deviceScopes = normalizeScopes(cfg.DeviceScopes)
	}

	allowedAud := make(map[string]struct{})
	if clientID != "" {
		allowedAud[clientID] = struct{}{}
	}
	if deviceClientID != "" {
		allowedAud[deviceClientID] = struct{}{}
	}
	for _, a := range cfg.AllowedAudiences {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			allowedAud[trimmed] = struct{}{}
		}
	}

	clockSkew := cfg.ClockSkew
	if clockSkew <= 0 {
		clockSkew = DefaultOIDCClockSkew
	}
	jwksTTL := cfg.JWKSCacheTTL
	if jwksTTL <= 0 {
		jwksTTL = DefaultJWKSCacheTTL
	}
	discTTL := cfg.DiscoveryCacheTTL
	if discTTL <= 0 {
		discTTL = DefaultDiscoveryCacheTTL
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = newSSRFGuardedHTTPClient(15*time.Second, isLoopbackHostname(parsedIssuer.Hostname()))
	} else {
		httpClient = hardenInjectedHTTPClient(httpClient)
	}

	rolesClaim := defaultString(cfg.RolesClaim, "groups")
	rolesClaims := parseClaimNames(rolesClaim)
	orgIDClaim := strings.TrimSpace(cfg.OrgIDClaim)
	orgIDClaims := parseClaimNames(orgIDClaim)
	tenantIDClaims := parseClaimNames(defaultString(cfg.TenantIDClaim, "tenant_id,org_id"))
	if strings.TrimSpace(cfg.TenantIDClaim) == "" {
		for _, cName := range orgIDClaims {
			if !slices.Contains(tenantIDClaims, cName) {
				tenantIDClaims = append(tenantIDClaims, cName)
			}
		}
	}

	return &normalizedOIDCConfig{
		issuer:            issuer,
		clientID:          clientID,
		clientSecret:      cfg.ClientSecret,
		redirectURL:       redirectURL,
		scopes:            scopes,
		rolesClaim:        rolesClaim,
		rolesClaims:       rolesClaims,
		orgIDClaim:        orgIDClaim,
		orgIDClaims:       orgIDClaims,
		tenantIDClaims:    tenantIDClaims,
		approverGroups:    parseGroupSet(cfg.ApproverGroups),
		plannerGroups:     parseGroupSet(cfg.PlannerGroups),
		operatorGroups:    parseGroupSet(cfg.OperatorGroups),
		deviceClientID:    deviceClientID,
		deviceScopes:      deviceScopes,
		allowedAudiences:  allowedAud,
		clockSkew:         clockSkew,
		jwksCacheTTL:      jwksTTL,
		discoveryCacheTTL: discTTL,
		httpClient:        httpClient,
		browserLogin:      clientID != "" && redirectURL != "",
	}, nil
}

func defaultString(val, fallback string) string {
	if trimmed := strings.TrimSpace(val); trimmed != "" {
		return trimmed
	}
	return fallback
}

func parseClaimNames(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		clean := strings.TrimSpace(p)
		if clean == "" || slices.Contains(out, clean) {
			continue
		}
		out = append(out, clean)
	}
	return out
}

func normalizeScopes(raw []string) []string {
	var out []string
	for _, entry := range raw {
		for part := range strings.FieldsSeq(entry) {
			if part != "" && !slices.Contains(out, part) {
				out = append(out, part)
			}
		}
	}
	if len(out) == 0 {
		return []string{"openid", "profile", "email", "groups"}
	}
	if !slices.Contains(out, "openid") {
		out = append([]string{"openid"}, out...)
	}
	return out
}

// ParseGroupList parses pipe- or comma-separated group lists (matching
// Authentik's X-authentik-groups format and workbench's parse_proxy_groups),
// trimming whitespace and preserving deduplicated order.
func ParseGroupList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	replaced := strings.ReplaceAll(raw, "|", ",")
	parts := strings.Split(replaced, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		clean := strings.TrimSpace(p)
		if clean == "" || slices.Contains(out, clean) {
			continue
		}
		out = append(out, clean)
	}
	return out
}

func parseGroupSet(entries []string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, entry := range entries {
		for _, g := range ParseGroupList(entry) {
			set[g] = struct{}{}
		}
	}
	return set
}

// mapGroupsToRoles maps IdP group names to canonical RBAC roles fail-closed.
// Approver implies planner + operator; planner implies operator.
func mapGroupsToRoles(groups []string, approverSet, plannerSet, operatorSet map[string]struct{}, defaultRole domain.Role) []domain.Role {
	hasApprover := false
	hasPlanner := false
	hasOperator := false
	for _, g := range groups {
		if _, ok := approverSet[g]; ok {
			hasApprover = true
		}
		if _, ok := plannerSet[g]; ok {
			hasPlanner = true
		}
		if _, ok := operatorSet[g]; ok {
			hasOperator = true
		}
	}

	switch {
	case hasApprover:
		return []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover}
	case hasPlanner:
		return []domain.Role{domain.RoleOperator, domain.RolePlanner}
	case hasOperator:
		return []domain.Role{domain.RoleOperator}
	case defaultRole == domain.RolePlanner:
		return []domain.Role{domain.RoleOperator, domain.RolePlanner}
	case defaultRole == domain.RoleOperator:
		return []domain.Role{domain.RoleOperator}
	default:
		return nil
	}
}
