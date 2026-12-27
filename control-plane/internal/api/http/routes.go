package apihttp

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const maxLoginBodyBytes = 8 << 10 // 8 KiB

// AuthRouter exposes the control-plane authentication HTTP routes:
//   - GET  /api/auth/mode
//   - GET  /api/about
//   - GET  /api/me
//   - POST /api/login
//   - POST /api/logout
//   - GET  /api/auth/login
//   - GET  /api/auth/callback
type AuthRouter struct {
	auth *Authenticator
}

// NewAuthRouter constructs an AuthRouter backed by auth.
func NewAuthRouter(auth *Authenticator) *AuthRouter {
	return &AuthRouter{auth: auth}
}

// RegisterAuthRoutes mounts all authentication routes on mux.
func (a *Authenticator) RegisterAuthRoutes(mux *http.ServeMux) {
	NewAuthRouter(a).RegisterAuthRoutes(mux)
}

// RegisterAuthRoutes mounts all authentication routes on mux.
func (rt *AuthRouter) RegisterAuthRoutes(mux *http.ServeMux) {
	tr := NewTypedRouter(mux, rt.auth)
	tr.HandlePublicFunc("GET /api/auth/mode", "public auth mode discovery", rt.handleAuthMode)
	tr.HandlePublicFunc("GET /api/about", "public version/about metadata", rt.handleAbout)
	tr.HandleTenantFunc("GET /api/me", RouteSecurity{
		SkipTenantContext: true,
		AuditAction:       "auth.me",
	}, rt.handleMe)
	tr.HandlePublic("POST /api/login", "public password login endpoint (RequireOrigin CSRF enforced)", rt.auth.RequireOrigin(http.HandlerFunc(rt.handleLogin)))
	tr.HandlePublic("POST /api/logout", "public session logout endpoint (RequireOrigin CSRF enforced)", rt.auth.RequireOrigin(http.HandlerFunc(rt.handleLogout)))
	tr.HandlePublicFunc("GET /api/auth/login", "public OIDC login initiation", rt.handleOIDCLogin)
	tr.HandlePublicFunc("GET /api/auth/callback", "public OIDC authorization code callback", rt.handleOIDCCallback)
}

// Handler returns a standalone http.Handler serving all auth routes.
func (rt *AuthRouter) Handler() http.Handler {
	mux := http.NewServeMux()
	rt.RegisterAuthRoutes(mux)
	return mux
}

type authModeResponse struct {
	Mode        string        `json:"mode"`
	Modes       []string      `json:"modes"`
	ProxyAuth   bool          `json:"proxy_auth"`
	LocalAuth   bool          `json:"local_auth"`
	BearerAuth  bool          `json:"bearer_auth"`
	OIDCEnabled bool          `json:"oidc_enabled"`
	OIDC        *oidcModeInfo `json:"oidc,omitempty"`
}

type oidcModeInfo struct {
	Issuer                      string   `json:"issuer"`
	ClientID                    string   `json:"client_id"`
	DeviceClientID              string   `json:"device_client_id,omitempty"`
	Scopes                      []string `json:"scopes"`
	DeviceScopes                []string `json:"device_scopes,omitempty"`
	RolesClaim                  string   `json:"roles_claim,omitempty"`
	OrgIDClaim                  string   `json:"org_id_claim,omitempty"`
	AuthorizationEndpoint       string   `json:"authorization_endpoint,omitempty"`
	TokenEndpoint               string   `json:"token_endpoint,omitempty"`
	DeviceAuthorizationEndpoint string   `json:"device_authorization_endpoint,omitempty"`
	EndSessionEndpoint          string   `json:"end_session_endpoint,omitempty"`
	BrowserLogin                bool     `json:"browser_login"`
	DeviceFlow                  bool     `json:"device_flow"`
}

func (rt *AuthRouter) handleAuthMode(w http.ResponseWriter, r *http.Request) {
	resp := authModeResponse{
		Mode:        rt.auth.primaryMode(),
		Modes:       rt.auth.enabledModes(),
		ProxyAuth:   rt.auth.proxyAuthActive(),
		LocalAuth:   rt.auth.cfg.local.enabled,
		BearerAuth:  len(rt.auth.cfg.bearerTokens) > 0,
		OIDCEnabled: rt.auth.oidc != nil,
	}

	if rt.auth.oidc != nil {
		oc := rt.auth.cfg.oidc
		clientID := oc.clientID
		if clientID == "" {
			clientID = oc.deviceClientID
		}
		info := &oidcModeInfo{
			Issuer:         oc.issuer,
			ClientID:       clientID,
			DeviceClientID: oc.deviceClientID,
			Scopes:         oc.scopes,
			DeviceScopes:   oc.deviceScopes,
			RolesClaim:     oc.rolesClaim,
			OrgIDClaim:     oc.orgIDClaim,
			BrowserLogin:   rt.auth.oidcBrowserEnabled(),
		}
		if doc, err := rt.auth.oidc.Discovery(r.Context()); err == nil && doc != nil {
			info.AuthorizationEndpoint = doc.AuthorizationEndpoint
			info.TokenEndpoint = doc.TokenEndpoint
			info.DeviceAuthorizationEndpoint = doc.DeviceAuthorizationEndpoint
			info.EndSessionEndpoint = doc.EndSessionEndpoint
			info.DeviceFlow = strings.TrimSpace(doc.DeviceAuthorizationEndpoint) != ""
		}
		resp.OIDC = info
	}

	writeJSON(w, http.StatusOK, resp)
}

type aboutResponse struct {
	Name      string `json:"name"`
	License   string `json:"license"`
	SourceURL string `json:"source_url"`
	Version   string `json:"version,omitempty"`
}

func (rt *AuthRouter) handleAbout(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, aboutResponse(rt.auth.cfg.about))
}

type tenantOptionDTO struct {
	ID     domain.TenantID     `json:"id"`
	Slug   string              `json:"slug,omitempty"`
	Name   string              `json:"name,omitempty"`
	Status domain.TenantStatus `json:"status,omitempty"`
}

type principalIdentityDTO struct {
	ID         string            `json:"id"`
	TenantID   domain.TenantID   `json:"tenant_id,omitempty"`
	Tenants    []tenantOptionDTO `json:"tenants,omitempty"`
	Name       string            `json:"name"`
	Email      string            `json:"email"`
	Username   string            `json:"username"`
	UID        string            `json:"uid"`
	OrgID      string            `json:"org_id,omitempty"`
	Roles      []domain.Role     `json:"roles"`
	Groups     []string          `json:"groups"`
	AuthMethod domain.AuthMethod `json:"auth_method"`
	AMR        []string          `json:"amr"`
	CanApprove bool              `json:"can_approve"`
	CanPlan    bool              `json:"can_plan"`
	CanOperate bool              `json:"can_operate"`
	HasMFA     bool              `json:"has_mfa"`
}

type meResponse struct {
	SignedIn   bool                 `json:"signed_in"`
	Mode       string               `json:"mode"`
	ID         string               `json:"id"`
	TenantID   domain.TenantID      `json:"tenant_id,omitempty"`
	Tenants    []tenantOptionDTO    `json:"tenants,omitempty"`
	Issuer     string               `json:"issuer"`
	Subject    string               `json:"subject"`
	Username   string               `json:"username"`
	Email      string               `json:"email"`
	Name       string               `json:"name"`
	UID        string               `json:"uid"`
	OrgID      string               `json:"org_id,omitempty"`
	Roles      []domain.Role        `json:"roles"`
	Groups     []string             `json:"groups"`
	AuthMethod domain.AuthMethod    `json:"auth_method"`
	AMR        []string             `json:"amr"`
	CanApprove bool                 `json:"can_approve"`
	CanPlan    bool                 `json:"can_plan"`
	CanOperate bool                 `json:"can_operate"`
	HasMFA     bool                 `json:"has_mfa"`
	Identity   principalIdentityDTO `json:"identity"`
}

func (rt *AuthRouter) handleMe(w http.ResponseWriter, r *http.Request) {
	p, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
		return
	}

	roles := domain.NormalizeRoles(p.Roles)
	if roles == nil {
		roles = []domain.Role{}
	}
	groups := p.Groups
	if groups == nil {
		groups = []string{}
	}
	amr := p.NormalizedAMR()

	accessibleTenants := rt.auth.accessibleTenantsForPrincipal(r.Context(), p)

	idDTO := principalIdentityDTO{
		ID:         p.Key(),
		TenantID:   p.TenantID,
		Tenants:    accessibleTenants,
		Name:       p.DisplayName(),
		Email:      p.Email,
		Username:   p.Username,
		UID:        p.UID,
		OrgID:      p.OrgID,
		Roles:      roles,
		Groups:     groups,
		AuthMethod: p.AuthMethod,
		AMR:        amr,
		CanApprove: p.CanApprove(),
		CanPlan:    p.CanPlan(),
		CanOperate: p.CanOperate(),
		HasMFA:     p.HasMFA(),
	}

	writeJSON(w, http.StatusOK, meResponse{
		SignedIn:   true,
		Mode:       uiModeForAuthMethod(p.AuthMethod),
		ID:         idDTO.ID,
		TenantID:   p.TenantID,
		Tenants:    accessibleTenants,
		Issuer:     p.Issuer,
		Subject:    p.Subject,
		Username:   p.Username,
		Email:      p.Email,
		Name:       idDTO.Name,
		UID:        p.UID,
		OrgID:      p.OrgID,
		Roles:      roles,
		Groups:     groups,
		AuthMethod: p.AuthMethod,
		AMR:        amr,
		CanApprove: idDTO.CanApprove,
		CanPlan:    idDTO.CanPlan,
		CanOperate: idDTO.CanOperate,
		HasMFA:     idDTO.HasMFA,
		Identity:   idDTO,
	})
}

func uiModeForAuthMethod(m domain.AuthMethod) string {
	switch m {
	case domain.AuthMethodAuthentikProxy:
		return "proxy"
	case domain.AuthMethodOIDC, domain.AuthMethodOIDCDevice:
		return "oidc"
	case domain.AuthMethodLocalScrypt:
		return "local"
	case domain.AuthMethodBearerToken:
		return "token"
	default:
		return "none"
	}
}

func (rt *AuthRouter) handleLogin(w http.ResponseWriter, r *http.Request) {
	if !rt.auth.cfg.local.enabled || rt.auth.signer == nil {
		writeError(w, http.StatusNotFound, "not_found", "local password login is disabled")
		return
	}

	var req struct {
		Password string `json:"password"`
	}
	if !decodeRequestJSON(w, r, maxLoginBodyBytes, &req, false) {
		return
	}

	if !VerifyScryptPassword(req.Password, rt.auth.cfg.local.passwordHash) {
		writeError(w, http.StatusUnauthorized, "unauthorized", "wrong password")
		return
	}

	lc := rt.auth.cfg.local
	principal, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   lc.tenantID,
		Issuer:     LocalIssuer,
		Subject:    lc.username,
		Username:   lc.username,
		Email:      lc.email,
		Name:       lc.displayName,
		UID:        lc.username,
		Roles:      lc.roles,
		AuthMethod: domain.AuthMethodLocalScrypt,
	})
	if err != nil {
		writeError(w, http.StatusUnauthorized, "unauthorized", "invalid local account configuration")
		return
	}
	resolved, status, code, msg := rt.auth.resolveTenantContext(r.Context(), r, principal, false)
	if status != 0 {
		writeError(w, status, code, msg)
		return
	}

	if err := rt.setSessionCookie(w, resolved); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to issue session cookie")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"signed_in": true})
}

func (rt *AuthRouter) handleLogout(w http.ResponseWriter, r *http.Request) {
	rt.clearSessionCookie(w)

	var endSession any
	if rt.auth.oidc != nil {
		if urlStr := rt.auth.oidc.EndSessionURL(r.Context()); urlStr != "" {
			endSession = urlStr
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"signed_in":       false,
		"end_session_url": endSession,
	})
}

func (rt *AuthRouter) handleOIDCLogin(w http.ResponseWriter, r *http.Request) {
	if !rt.auth.oidcBrowserEnabled() {
		writeError(w, http.StatusNotFound, "not_found", "OIDC browser login is not enabled")
		return
	}

	state, err := randomBase64URL(24)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to generate OIDC state")
		return
	}
	nonce, err := randomBase64URL(24)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to generate OIDC nonce")
		return
	}
	verifier, challenge, err := PKCEPair()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to generate PKCE challenge")
		return
	}

	authURL, err := rt.auth.oidc.AuthorizeURL(r.Context(), state, nonce, challenge)
	if err != nil {
		slog.Error("oidc authorize url failed", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		writeError(w, http.StatusBadGateway, "provider_unavailable", "the identity provider is unavailable")
		return
	}

	loginToken, err := rt.auth.signer.issueLogin(loginAttemptPayload{
		State:    state,
		Nonce:    nonce,
		Verifier: verifier,
		Next:     SafeNext(r.URL.Query().Get("next")),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to issue login cookie")
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	http.SetCookie(w, rt.buildCookie(rt.auth.cfg.loginCookieName, loginToken, "/api/auth", int(rt.auth.cfg.loginMaxAge.Seconds())))
	http.Redirect(w, r, authURL, http.StatusFound)
}

func (rt *AuthRouter) handleOIDCCallback(w http.ResponseWriter, r *http.Request) {
	if !rt.auth.oidcBrowserEnabled() {
		writeError(w, http.StatusNotFound, "not_found", "OIDC browser login is not enabled")
		return
	}

	refuse := func(reason string) {
		// A refused sign-in also clears any earlier session cookie so refusal
		// never leaves a previous user signed in.
		rt.clearLoginCookie(w)
		rt.clearSessionCookie(w)
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, "/#/signin?error="+reason, http.StatusFound)
	}

	q := r.URL.Query()
	if q.Get("error") != "" {
		refuse("provider_refused")
		return
	}

	loginCookie, err := r.Cookie(rt.auth.cfg.loginCookieName)
	if err != nil || loginCookie.Value == "" {
		refuse("expired")
		return
	}
	attempt, ok := rt.auth.signer.verifyLogin(loginCookie.Value)
	if !ok {
		refuse("expired")
		return
	}

	state := q.Get("state")
	code := q.Get("code")
	if state == "" || code == "" || subtle.ConstantTimeCompare([]byte(state), []byte(attempt.State)) != 1 {
		refuse("unverified")
		return
	}

	claims, err := rt.auth.oidc.ExchangeCode(r.Context(), code, attempt.Verifier, attempt.Nonce)
	if err != nil {
		refuse("unverified")
		return
	}

	principal := rt.auth.oidc.principalFromClaims(claims, true)
	if !principal.IsAuthenticated() {
		refuse("unverified")
		return
	}
	resolved, status, _, _ := rt.auth.resolveTenantContext(r.Context(), r, principal, false)
	if status != 0 {
		refuse("unverified")
		return
	}
	principal = resolved
	if len(domain.NormalizeRoles(principal.Roles)) == 0 {
		refuse("no_role")
		return
	}

	if err := rt.setSessionCookie(w, principal); err != nil {
		refuse("unverified")
		return
	}
	rt.clearLoginCookie(w)
	w.Header().Set("Cache-Control", "no-store")
	http.Redirect(w, r, SafeNext(attempt.Next), http.StatusFound)
}

func (rt *AuthRouter) buildCookie(name, value, path string, maxAge int) *http.Cookie {
	//nolint:gosec // G124: HttpOnly and SameSite=Lax are always enforced; Secure is controlled by AuthConfig.CookieSecure (true in prod, configurable for local HTTP dev/tests).
	return &http.Cookie{
		Name:     name,
		Value:    value,
		Path:     path,
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   rt.auth.cfg.cookieSecure,
		SameSite: http.SameSiteLaxMode,
	}
}

func (rt *AuthRouter) setSessionCookie(w http.ResponseWriter, p domain.Principal) error {
	tok, err := rt.auth.signer.issueSession(p)
	if err != nil {
		return err
	}
	http.SetCookie(w, rt.buildCookie(rt.auth.cfg.sessionCookieName, tok, "/", int(rt.auth.cfg.sessionMaxAge.Seconds())))
	return nil
}

func (rt *AuthRouter) clearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, rt.buildCookie(rt.auth.cfg.sessionCookieName, "", "/", -1))
}

func (rt *AuthRouter) clearLoginCookie(w http.ResponseWriter) {
	http.SetCookie(w, rt.buildCookie(rt.auth.cfg.loginCookieName, "", "/api/auth", -1))
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}
