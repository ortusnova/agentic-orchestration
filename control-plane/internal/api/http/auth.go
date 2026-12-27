package apihttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

type (
	authContextKey   struct{}
	tenantContextKey struct{}
)

type authResult struct {
	evaluated bool
	principal domain.Principal
	viaCookie bool
	errStatus int
	errCode   string
	errMsg    string
}

// Authenticator validates incoming HTTP requests across all configured
// authentication modes and provides reusable authentication, CSRF/Origin, and
// RBAC middleware.
type Authenticator struct {
	cfg    *normalizedConfig
	signer *cookieSigner
	oidc   *oidcClient
}

// NewAuthenticator validates cfg and constructs an Authenticator.
// Returns an error fail-closed on malformed CIDRs, origins, OIDC settings,
// scrypt hashes, or missing SessionSecret when cookie-based auth is enabled.
func NewAuthenticator(cfg AuthConfig) (*Authenticator, error) {
	nc, err := normalizeAuthConfig(cfg)
	if err != nil {
		return nil, err
	}
	var oidc *oidcClient
	if nc.oidc != nil {
		oidc = newOIDCClient(nc.oidc, nc.now)
	}
	var signer *cookieSigner
	if nc.sessionSecret != "" {
		signer = newCookieSigner(nc.sessionSecret, nc.sessionMaxAge, nc.loginMaxAge, nc.now)
	}
	return &Authenticator{
		cfg:    nc,
		signer: signer,
		oidc:   oidc,
	}, nil
}

// contextWithVerifiedPrincipal returns a derived context carrying p as the
// authenticated principal. Unverified or unauthenticated principals are
// rejected fail-closed (returning ctx unchanged).
func contextWithVerifiedPrincipal(ctx context.Context, p domain.Principal) context.Context {
	if ctx == nil || !p.IsVerified() || !p.IsAuthenticated() {
		return ctx
	}
	return context.WithValue(ctx, authContextKey{}, authResult{
		evaluated: true,
		principal: p,
	})
}

// ContextWithTenantID returns a derived context tagged with a validated
// non-empty TenantID for internal service or background calls that do not carry
// a full Principal. It NEVER satisfies PrincipalFromContext or HTTP
// authentication middleware, and rejects invalid/empty TenantIDs fail-closed.
func ContextWithTenantID(ctx context.Context, tenantID domain.TenantID) context.Context {
	if ctx == nil {
		return ctx
	}
	clean := tenantID.Normalized()
	if err := clean.Validate(); err != nil {
		return ctx
	}
	return context.WithValue(ctx, tenantContextKey{}, clean)
}

// PrincipalFromContext returns the verified, authenticated domain.Principal
// stored in ctx, or false if no valid verified principal is present
// (fail-closed).
func PrincipalFromContext(ctx context.Context) (domain.Principal, bool) {
	if ctx == nil {
		return domain.Principal{}, false
	}
	if res, ok := authResultFromContext(ctx); ok {
		if res.principal.IsVerified() && res.principal.IsAuthenticated() {
			return res.principal, true
		}
		return domain.Principal{}, false
	}
	if p, ok := domain.PrincipalFromContext(ctx); ok {
		return p, true
	}
	return domain.Principal{}, false
}

func tenantIDFromPrincipal(p domain.Principal) (domain.TenantID, error) {
	if tid := p.TenantID.Normalized(); !tid.IsEmpty() {
		if err := tid.Validate(); err != nil {
			return "", err
		}
		return tid, nil
	}
	return "", domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
}

func tenantIDFromContext(ctx context.Context) (domain.TenantID, error) {
	if p, ok := PrincipalFromContext(ctx); ok {
		return tenantIDFromPrincipal(p)
	}
	if ctx != nil {
		if tid, ok := ctx.Value(tenantContextKey{}).(domain.TenantID); ok && !tid.IsEmpty() {
			clean := tid.Normalized()
			if err := clean.Validate(); err != nil {
				return "", err
			}
			return clean, nil
		}
		if tid, ok := domain.TenantIDFromContext(ctx); ok {
			return tid, nil
		}
	}
	return "", domain.NewError(domain.ErrCodeForbidden, "tenant context is required")
}

func requirePrincipalTenant(w http.ResponseWriter, r *http.Request) (domain.Principal, domain.TenantID, bool) {
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
		return domain.Principal{}, "", false
	}
	tid, err := tenantIDFromPrincipal(p)
	if err != nil {
		writeError(w, http.StatusForbidden, "tenant_required", "tenant context is required")
		return domain.Principal{}, "", false
	}
	return p, tid, true
}

func authResultFromContext(ctx context.Context) (authResult, bool) {
	if ctx == nil {
		return authResult{}, false
	}
	res, ok := ctx.Value(authContextKey{}).(authResult)
	return res, ok
}

// Authenticate resolves any valid credentials on the request into a
// domain.Principal stored in r.Context() before calling next. It does not block
// unauthenticated requests on its own; compose with RequireAuthenticated or a
// role middleware to enforce authentication.
func (a *Authenticator) Authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = a.ensureAuthenticated(r)
		next.ServeHTTP(w, r)
	})
}

// RequireAuthenticated enforces that the request carries a valid authenticated
// domain.Principal, returning 401 Unauthorized fail-closed otherwise.
func (a *Authenticator) RequireAuthenticated(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = a.ensureAuthenticated(r)
		res, _ := authResultFromContext(r.Context())
		if !res.principal.IsAuthenticated() {
			status := res.errStatus
			if status == 0 {
				status = http.StatusUnauthorized
			}
			code := res.errCode
			if code == "" {
				code = "unauthorized"
			}
			msg := res.errMsg
			if msg == "" {
				msg = "sign in first"
			}
			writeError(w, status, code, msg)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// RequireRole returns middleware enforcing authentication (401) and that the
// principal holds the exact canonical RBAC role (403). Invalid roles fail closed.
func (a *Authenticator) RequireRole(role domain.Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return a.RequireAuthenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := PrincipalFromContext(r.Context())
			if !ok {
				writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
				return
			}
			if !p.HasRole(role) {
				writeError(w, http.StatusForbidden, "role_required", "this action requires the "+string(role)+" role")
				return
			}
			next.ServeHTTP(w, r)
		}))
	}
}

// RequireOperator enforces authentication (401) and at least operator access (403).
func (a *Authenticator) RequireOperator(next http.Handler) http.Handler {
	return a.RequireAuthenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
			return
		}
		if !p.CanOperate() {
			writeError(w, http.StatusForbidden, "role_required", "this action requires the operator role")
			return
		}
		next.ServeHTTP(w, r)
	}))
}

// RequirePlanner enforces authentication (401) and planner or approver access (403).
func (a *Authenticator) RequirePlanner(next http.Handler) http.Handler {
	return a.RequireAuthenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok {
			writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
			return
		}
		if !p.CanPlan() {
			writeError(w, http.StatusForbidden, "role_required", "this action requires the planner role")
			return
		}
		next.ServeHTTP(w, r)
	}))
}

// RequireApprover returns middleware enforcing authentication (401), the
// approver role (403 role_required), and when requireMFA is true, RFC 8176 MFA
// / WebAuthn AMR claims (403 mfa_required).
func (a *Authenticator) RequireApprover(requireMFA bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return a.RequireAuthenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := PrincipalFromContext(r.Context())
			if !ok {
				writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
				return
			}
			if !p.CanApprove() {
				writeError(w, http.StatusForbidden, "role_required", "this action requires the approver role")
				return
			}
			if requireMFA && !p.HasMFA() {
				writeError(w, http.StatusForbidden, "mfa_required", "this action requires MFA step-up authentication")
				return
			}
			next.ServeHTTP(w, r)
		}))
	}
}

func (a *Authenticator) ensureAuthenticated(r *http.Request) *http.Request {
	if res, ok := authResultFromContext(r.Context()); ok && res.evaluated {
		if res.principal.IsVerified() && res.principal.IsAuthenticated() {
			return r
		}
		if res.errStatus != 0 || res.errMsg != "" {
			return r
		}
		// Fail-closed: an evaluated authResult carrying an unsealed/unverified
		// Principal literal is never trusted and never short-circuits auth.
		return r.WithContext(context.WithValue(r.Context(), authContextKey{}, authResult{
			evaluated: true,
			errStatus: http.StatusUnauthorized,
			errCode:   "unauthorized",
			errMsg:    "unverified principal",
		}))
	}
	if p, ok := domain.PrincipalFromContext(r.Context()); ok {
		return r.WithContext(context.WithValue(r.Context(), authContextKey{}, authResult{
			evaluated: true,
			principal: p,
		}))
	}
	res := a.resolveRequest(r)
	return r.WithContext(context.WithValue(r.Context(), authContextKey{}, res))
}

func (a *Authenticator) resolveRequest(r *http.Request) authResult {
	// 1. Explicit Authorization: Bearer credential (static operator token OR OIDC / Device Flow JWT).
	// When an Authorization: Bearer header is present, it is authoritative and fails closed
	// without falling through to ambient cookies or proxy headers.
	if rawAuth := strings.TrimSpace(r.Header.Get("Authorization")); rawAuth != "" {
		scheme, token, hasSep := strings.Cut(rawAuth, " ")
		if strings.EqualFold(scheme, "bearer") {
			tok := strings.TrimSpace(token)
			if !hasSep || tok == "" {
				return authResult{evaluated: true, errMsg: "invalid bearer token"}
			}
			if p, ok := a.matchStaticBearerToken(tok); ok {
				return a.finalizeAuthResult(r, p, false)
			}
			if a.oidc != nil {
				claims, err := a.oidc.ValidateBearerToken(r.Context(), tok)
				if err != nil {
					return authResult{evaluated: true, errMsg: "invalid bearer token: " + err.Error()}
				}
				p := a.oidc.principalFromClaims(claims, false)
				if !p.IsAuthenticated() {
					return authResult{evaluated: true, errMsg: "invalid bearer token claims"}
				}
				return a.finalizeAuthResult(r, p, false)
			}
			return authResult{evaluated: true, errMsg: "invalid bearer token"}
		}
	}

	// 2. Authentik reverse-proxy forward-auth headers (trusted peers only, fail-closed).
	if a.cfg.proxy.enabled && a.isTrustedProxyRequest(r) {
		if p, ok := a.resolveProxyPrincipal(r); ok {
			return a.finalizeAuthResult(r, p, false)
		}
	}

	// 2b. Pluggable ports.IdentityProvider chain (e.g. Pomerium JWT, mTLS, custom IdP).
	if a.cfg.identityProviders != nil {
		if res := a.cfg.identityProviders.Authenticate(r.Context(), r); res.Matched {
			if res.ErrStatus != 0 || res.ErrMessage != "" {
				status := res.ErrStatus
				if status == 0 {
					status = http.StatusUnauthorized
				}
				return authResult{
					evaluated: true,
					viaCookie: res.ViaCookie,
					errStatus: status,
					errCode:   res.ErrCode,
					errMsg:    res.ErrMessage,
				}
			}
			if !res.Principal.IsVerified() || !res.Principal.IsAuthenticated() {
				return authResult{evaluated: true, errStatus: http.StatusUnauthorized, errCode: "unauthorized", errMsg: "invalid principal from identity provider"}
			}
			return a.finalizeAuthResult(r, res.Principal, res.ViaCookie)
		}
	}

	// 3. Signed HMAC-SHA256 session cookie (only when Local or OIDC browser login is enabled).
	if a.sessionCookieEnabled() && a.signer != nil {
		if cookie, err := r.Cookie(a.cfg.sessionCookieName); err == nil && cookie.Value != "" {
			if p, ok := a.signer.verifySession(cookie.Value); ok && a.isCookieMethodEnabled(p.AuthMethod) {
				return a.finalizeAuthResult(r, p, true)
			}
			return authResult{evaluated: true, errMsg: "invalid or expired session"}
		}
	}

	return authResult{evaluated: true, errMsg: "sign in first"}
}

func (a *Authenticator) finalizeAuthResult(r *http.Request, p domain.Principal, viaCookie bool) authResult {
	if !p.IsVerified() || !p.IsAuthenticated() {
		return authResult{
			evaluated: true,
			viaCookie: viaCookie,
			errStatus: http.StatusUnauthorized,
			errCode:   "unauthorized",
			errMsg:    "unverified principal",
		}
	}
	resolved, status, code, msg := a.resolveTenantContext(r.Context(), r, p, viaCookie)
	if status != 0 {
		return authResult{
			evaluated: true,
			viaCookie: viaCookie,
			errStatus: status,
			errCode:   code,
			errMsg:    msg,
		}
	}
	return authResult{
		evaluated: true,
		principal: resolved,
		viaCookie: viaCookie,
	}
}

func requestedTenantSelector(r *http.Request, fromTrustedProxy bool) string {
	if r == nil {
		return ""
	}
	if r.URL != nil {
		if q := strings.TrimSpace(r.URL.Query().Get("tenant_id")); q != "" {
			return q
		}
	}
	if !fromTrustedProxy {
		if h := strings.TrimSpace(r.Header.Get(FallbackProxyTenantIDHeader)); h != "" {
			return h
		}
	}
	return ""
}

// resolveTenantContext resolves and verifies Principal.TenantID exclusively from
// verified credentials, trusted proxy headers, or global tenant_memberships.
// In multi-tenant mode, empty/invalid tenants or revoked memberships fail closed
// with 401/403 and unverified request parameters can never switch tenants.
func (a *Authenticator) resolveTenantContext(
	ctx context.Context,
	r *http.Request,
	principal domain.Principal,
	viaCookie bool,
) (domain.Principal, int, string, string) {
	if !principal.IsVerified() || !principal.IsAuthenticated() {
		return domain.Principal{}, http.StatusUnauthorized, "unauthorized", "unverified principal"
	}
	p := principal
	rebind := func(tid domain.TenantID, roles []domain.Role) (domain.Principal, int, string, string) {
		bound, err := p.WithTenantAndRoles(tid, roles)
		if err != nil {
			if domain.IsCode(err, domain.ErrCodeUnauthorized) {
				return domain.Principal{}, http.StatusUnauthorized, "unauthorized", "unverified principal"
			}
			return domain.Principal{}, http.StatusForbidden, "invalid_tenant", "invalid tenant identifier"
		}
		return bound, 0, "", ""
	}
	claimTenant := p.TenantID.Normalized()
	if !claimTenant.IsEmpty() {
		if err := claimTenant.Validate(); err != nil {
			return domain.Principal{}, http.StatusForbidden, "invalid_tenant", "invalid tenant identifier"
		}
	}

	// Always multi-tenant fail-closed mode.
	fromTrustedProxy := p.AuthMethod == domain.AuthMethodAuthentikProxy
	rawRequested := requestedTenantSelector(r, fromTrustedProxy)
	var requested domain.TenantID
	if rawRequested != "" {
		requested = domain.TenantID(rawRequested).Normalized()
		if err := requested.Validate(); err != nil {
			return domain.Principal{}, http.StatusForbidden, "invalid_tenant", "invalid requested tenant_id"
		}
	}

	// Cookie-authenticated requests (except local_scrypt) MUST re-verify
	// (Issuer, Subject, TenantID) and roles against tenant_memberships on every
	// request so revoked memberships take effect immediately.
	if viaCookie && p.AuthMethod != domain.AuthMethodLocalScrypt {
		if a.cfg.systemStore == nil {
			return domain.Principal{}, http.StatusUnauthorized, "tenant_store_unavailable", "tenant membership store is not configured"
		}
		targetTenant := claimTenant
		if !requested.IsEmpty() {
			targetTenant = requested
		}
		if targetTenant.IsEmpty() {
			return domain.Principal{}, http.StatusForbidden, "tenant_required", "tenant context is required"
		}
		membership, ok, err := a.lookupActiveMembership(ctx, p.Issuer, p.Subject, targetTenant)
		if err != nil {
			return domain.Principal{}, http.StatusUnauthorized, "membership_check_failed", "failed to verify tenant membership"
		}
		if !ok {
			if !requested.IsEmpty() && requested != claimTenant {
				return domain.Principal{}, http.StatusForbidden, "tenant_forbidden", "principal does not have access to requested tenant"
			}
			return domain.Principal{}, http.StatusUnauthorized, "membership_revoked", "tenant membership revoked or missing"
		}
		return rebind(membership.TenantID, membership.Roles)
	}

	// Static bearer tokens and local_scrypt are pinned strictly to their
	// configured TenantID and cannot switch tenants via request parameters.
	if p.AuthMethod == domain.AuthMethodBearerToken || p.AuthMethod == domain.AuthMethodLocalScrypt {
		if claimTenant.IsEmpty() {
			return domain.Principal{}, http.StatusForbidden, "tenant_required", "tenant context is required"
		}
		if !requested.IsEmpty() && requested != claimTenant {
			return domain.Principal{}, http.StatusForbidden, "tenant_forbidden", "cannot switch tenant on static credential"
		}
		return rebind(claimTenant, nil)
	}

	// Non-cookie OIDC / Authentik proxy requests in multi-tenant mode.
	if a.cfg.systemStore != nil && strings.TrimSpace(p.Issuer) != "" && strings.TrimSpace(p.Subject) != "" {
		if !requested.IsEmpty() {
			membership, ok, err := a.lookupActiveMembership(ctx, p.Issuer, p.Subject, requested)
			if err != nil {
				return domain.Principal{}, http.StatusForbidden, "membership_check_failed", "failed to verify tenant membership"
			}
			if ok {
				return rebind(membership.TenantID, membership.Roles)
			}
			if !claimTenant.IsEmpty() && requested == claimTenant {
				hasAny, activeOK, err := a.checkClaimTenantWithoutMembership(ctx, p.Issuer, p.Subject, claimTenant)
				if err != nil {
					return domain.Principal{}, http.StatusForbidden, "membership_check_failed", "failed to verify tenant context"
				}
				if !hasAny && activeOK {
					return rebind(claimTenant, nil)
				}
			}
			return domain.Principal{}, http.StatusForbidden, "tenant_forbidden", "principal does not have access to requested tenant"
		}

		if !claimTenant.IsEmpty() {
			membership, ok, err := a.lookupActiveMembership(ctx, p.Issuer, p.Subject, claimTenant)
			if err != nil {
				return domain.Principal{}, http.StatusForbidden, "membership_check_failed", "failed to verify tenant membership"
			}
			if ok {
				return rebind(membership.TenantID, membership.Roles)
			}
			hasAny, activeOK, err := a.checkClaimTenantWithoutMembership(ctx, p.Issuer, p.Subject, claimTenant)
			if err != nil {
				return domain.Principal{}, http.StatusForbidden, "membership_check_failed", "failed to verify tenant context"
			}
			if hasAny || !activeOK {
				return domain.Principal{}, http.StatusForbidden, "tenant_forbidden", "principal does not have active membership in claimed tenant"
			}
			return rebind(claimTenant, nil)
		}

		// No explicit tenant claim: resolve from tenant_memberships (only if unambiguous).
		activeMemberships, err := a.listActiveMemberships(ctx, p.Issuer, p.Subject)
		if err != nil {
			return domain.Principal{}, http.StatusForbidden, "membership_check_failed", "failed to resolve tenant memberships"
		}
		if len(activeMemberships) == 0 {
			return domain.Principal{}, http.StatusForbidden, "tenant_required", "tenant context is required"
		}
		if len(activeMemberships) > 1 {
			return domain.Principal{}, http.StatusForbidden, "tenant_ambiguous", "multiple tenant memberships exist; select a tenant"
		}
		return rebind(activeMemberships[0].TenantID, activeMemberships[0].Roles)
	}

	// Multi-tenant mode without SystemStore: rely strictly on verified IdP/proxy claim.
	if claimTenant.IsEmpty() {
		return domain.Principal{}, http.StatusForbidden, "tenant_required", "tenant context is required"
	}
	if !requested.IsEmpty() && requested != claimTenant {
		return domain.Principal{}, http.StatusForbidden, "tenant_forbidden", "principal does not have access to requested tenant"
	}
	return rebind(claimTenant, nil)
}

func (a *Authenticator) lookupActiveMembership(ctx context.Context, issuer, subject string, tenantID domain.TenantID) (domain.TenantMembership, bool, error) {
	var (
		membership domain.TenantMembership
		found      bool
	)
	err := a.cfg.systemStore.System(ctx, func(sys system.Repos) error {
		m, err := sys.Tenants.GetMembership(ctx, issuer, subject, tenantID)
		if err != nil {
			if domain.IsCode(err, domain.ErrCodeNotFound) {
				return nil
			}
			return err
		}
		t, err := sys.Tenants.GetTenant(ctx, tenantID)
		if err != nil {
			if domain.IsCode(err, domain.ErrCodeNotFound) {
				return nil
			}
			return err
		}
		if t.Status != domain.TenantStatusActive {
			return nil
		}
		membership = m
		found = true
		return nil
	})
	return membership, found, err
}

func (a *Authenticator) listActiveMemberships(ctx context.Context, issuer, subject string) ([]domain.TenantMembership, error) {
	var out []domain.TenantMembership
	err := a.cfg.systemStore.System(ctx, func(sys system.Repos) error {
		all, err := sys.Tenants.ListMembershipsForPrincipal(ctx, issuer, subject)
		if err != nil {
			return err
		}
		for _, m := range all {
			t, err := sys.Tenants.GetTenant(ctx, m.TenantID)
			if err != nil {
				if domain.IsCode(err, domain.ErrCodeNotFound) {
					continue
				}
				return err
			}
			if t.Status == domain.TenantStatusActive {
				out = append(out, m)
			}
		}
		return nil
	})
	return out, err
}

func (a *Authenticator) checkClaimTenantWithoutMembership(ctx context.Context, issuer, subject string, claimTenant domain.TenantID) (hasAnyMembership bool, tenantActive bool, err error) {
	err = a.cfg.systemStore.System(ctx, func(sys system.Repos) error {
		all, listErr := sys.Tenants.ListMembershipsForPrincipal(ctx, issuer, subject)
		if listErr != nil {
			return listErr
		}
		hasAnyMembership = len(all) > 0
		t, getErr := sys.Tenants.GetTenant(ctx, claimTenant)
		if getErr != nil {
			if domain.IsCode(getErr, domain.ErrCodeNotFound) {
				tenantActive = false
				return nil
			}
			return getErr
		}
		tenantActive = t.Status == domain.TenantStatusActive
		return nil
	})
	return hasAnyMembership, tenantActive, err
}

func (a *Authenticator) matchStaticBearerToken(candidate string) (domain.Principal, bool) {
	if len(a.cfg.bearerTokens) == 0 {
		return domain.Principal{}, false
	}
	candDigest := sha256.Sum256([]byte(candidate))
	matchedIdx := -1
	for i, entry := range a.cfg.bearerTokens {
		wantDigest := sha256.Sum256([]byte(entry.token))
		if subtle.ConstantTimeCompare(candDigest[:], wantDigest[:]) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return domain.Principal{}, false
	}
	entry := a.cfg.bearerTokens[matchedIdx]
	p, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   entry.tenantID,
		Issuer:     TokenIssuer,
		Subject:    entry.subject,
		Username:   entry.username,
		Email:      entry.email,
		Name:       entry.name,
		UID:        entry.subject,
		Roles:      slices.Clone(entry.roles),
		AuthMethod: domain.AuthMethodBearerToken,
	})
	if err != nil {
		return domain.Principal{}, false
	}
	return p, true
}

func (a *Authenticator) resolveProxyPrincipal(r *http.Request) (domain.Principal, bool) {
	username := strings.TrimSpace(r.Header.Get(a.cfg.proxy.userHeader))
	if username == "" {
		return domain.Principal{}, false
	}
	groups := ParseGroupList(r.Header.Get(a.cfg.proxy.groupsHeader))
	roles := mapGroupsToRoles(
		groups,
		a.cfg.proxy.approverGroups,
		a.cfg.proxy.plannerGroups,
		a.cfg.proxy.operatorGroups,
		a.cfg.proxy.defaultRole,
	)
	uid := strings.TrimSpace(r.Header.Get(a.cfg.proxy.uidHeader))
	sub := uid
	if sub == "" {
		sub = username
	}
	name := strings.TrimSpace(r.Header.Get(a.cfg.proxy.nameHeader))
	if name == "" {
		name = username
	}
	email := strings.TrimSpace(r.Header.Get(a.cfg.proxy.emailHeader))
	amr := parseAMRHeader(r.Header.Get(a.cfg.proxy.amrHeader))
	tenantRaw := strings.TrimSpace(r.Header.Get(a.cfg.proxy.tenantIDHeader))
	if tenantRaw == "" {
		tenantRaw = strings.TrimSpace(r.Header.Get(FallbackProxyTenantIDHeader))
	}

	p, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   domain.TenantID(tenantRaw).Normalized(),
		Issuer:     ProxyIssuer,
		Subject:    sub,
		Username:   username,
		Email:      email,
		Name:       name,
		UID:        uid,
		Roles:      roles,
		Groups:     groups,
		AuthMethod: domain.AuthMethodAuthentikProxy,
		AMR:        amr,
	})
	if err != nil {
		return domain.Principal{}, false
	}
	return p, true
}

func parseAMRHeader(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	replacer := strings.NewReplacer("|", ",", ";", ",", " ", ",")
	parts := strings.Split(replacer.Replace(raw), ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		clean := strings.ToLower(strings.TrimSpace(p))
		if clean == "" || slices.Contains(out, clean) {
			continue
		}
		out = append(out, clean)
	}
	return out
}

func (a *Authenticator) isTrustedProxyRequest(r *http.Request) bool {
	if !a.cfg.trustProxyHeaders || len(a.cfg.trustedProxyNets) == 0 {
		return false
	}
	peerIP, ok := parseRemoteIP(r.RemoteAddr)
	if !ok {
		return false
	}
	for _, pfx := range a.cfg.trustedProxyNets {
		if pfx.Contains(peerIP) {
			return true
		}
	}
	return false
}

func parseRemoteIP(remoteAddr string) (netip.Addr, bool) {
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return netip.Addr{}, false
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		trimmed = host
	}
	addr, err := netip.ParseAddr(trimmed)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func (a *Authenticator) proxyAuthActive() bool {
	return a.cfg.proxy.enabled && a.cfg.trustProxyHeaders
}

func (a *Authenticator) oidcBrowserEnabled() bool {
	return a.cfg.oidc != nil && a.cfg.oidc.browserLogin && a.signer != nil
}

func (a *Authenticator) sessionCookieEnabled() bool {
	return a.cfg.local.enabled || a.oidcBrowserEnabled()
}

func (a *Authenticator) isCookieMethodEnabled(m domain.AuthMethod) bool {
	switch m {
	case domain.AuthMethodLocalScrypt:
		return a.cfg.local.enabled
	case domain.AuthMethodOIDC:
		return a.oidcBrowserEnabled()
	default:
		return false
	}
}

func (a *Authenticator) enabledModes() []string {
	var modes []string
	if a.proxyAuthActive() {
		modes = append(modes, string(domain.AuthMethodAuthentikProxy))
	}
	if a.oidc != nil {
		modes = append(modes, string(domain.AuthMethodOIDC), string(domain.AuthMethodOIDCDevice))
	}
	if a.cfg.local.enabled {
		modes = append(modes, string(domain.AuthMethodLocalScrypt))
	}
	if len(a.cfg.bearerTokens) > 0 {
		modes = append(modes, string(domain.AuthMethodBearerToken))
	}
	if modes == nil {
		return []string{}
	}
	return modes
}

func (a *Authenticator) primaryMode() string {
	switch {
	case a.proxyAuthActive():
		return "proxy"
	case a.oidc != nil:
		return "oidc"
	case a.cfg.local.enabled:
		return "local"
	case len(a.cfg.bearerTokens) > 0:
		return "token"
	default:
		return "none"
	}
}
