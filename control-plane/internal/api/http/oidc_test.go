package apihttp

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

type fakeAuthCode struct {
	nonce         string
	codeChallenge string
	redirectURI   string
	clientID      string
}

type fakeOIDCProvider struct {
	server *httptest.Server

	mu             sync.Mutex
	rsaKey         *rsa.PrivateKey
	rsaKid         string
	ecKey          *ecdsa.PrivateKey
	ecKid          string
	jwksReads      int
	codes          map[string]fakeAuthCode
	defaultClaims  map[string]any
	claimOverrides map[string]any
	signWithKey    *rsa.PrivateKey
	issuedTokens   []string
	now            func() time.Time
}

func newFakeOIDCProvider(t *testing.T, now func() time.Time) *fakeOIDCProvider {
	t.Helper()
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ec key: %v", err)
	}

	p := &fakeOIDCProvider{
		rsaKey: rsaKey,
		rsaKid: "rsa-k1",
		ecKey:  ecKey,
		ecKid:  "ec-k1",
		codes:  make(map[string]fakeAuthCode),
		defaultClaims: map[string]any{
			"sub":                "ana-sub-1",
			"preferred_username": "ana",
			"name":               "Ana Ruiz",
			"email":              "ana@example.com",
			"tenant_id":          string(testTenantID),
			"groups":             []string{"eng", "plan-approvers"},
			"amr":                []string{"pwd", "hwk"},
		},
		now: now,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", p.handleDiscovery)
	mux.HandleFunc("GET /jwks", p.handleJWKS)
	mux.HandleFunc("POST /token", p.handleToken)
	p.server = httptest.NewServer(mux)
	t.Cleanup(p.server.Close)
	return p
}

func (p *fakeOIDCProvider) issuer() string {
	return p.server.URL
}

func (p *fakeOIDCProvider) rotateKeys(t *testing.T) {
	t.Helper()
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rotate rsa key: %v", err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("rotate ec key: %v", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rsaKey = rsaKey
	p.rsaKid += "-rot"
	p.ecKey = ecKey
	p.ecKid += "-rot"
}

func (p *fakeOIDCProvider) jwksReadCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.jwksReads
}

func (p *fakeOIDCProvider) handleDiscovery(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(OIDCDiscovery{
		Issuer:                      p.server.URL,
		AuthorizationEndpoint:       p.server.URL + "/authorize",
		TokenEndpoint:               p.server.URL + "/token",
		JWKSURI:                     p.server.URL + "/jwks",
		EndSessionEndpoint:          p.server.URL + "/logout",
		DeviceAuthorizationEndpoint: p.server.URL + "/device",
	})
}

func (p *fakeOIDCProvider) handleJWKS(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	p.jwksReads++
	rsaPub := p.rsaKey.PublicKey
	rsaKid := p.rsaKid
	ecPub := p.ecKey.PublicKey
	ecKid := p.ecKid
	p.mu.Unlock()

	eBytes := big.NewInt(int64(rsaPub.E)).Bytes()
	ecBytes, err := ecPub.Bytes()
	if err != nil || len(ecBytes) != 65 || ecBytes[0] != 0x04 {
		http.Error(w, "invalid ec pubkey", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(jwksDocument{
		Keys: []jwkKey{
			{
				Kty: "RSA",
				Use: "sig",
				Alg: "RS256",
				Kid: rsaKid,
				N:   base64.RawURLEncoding.EncodeToString(rsaPub.N.Bytes()),
				E:   base64.RawURLEncoding.EncodeToString(eBytes),
			},
			{
				Kty: "EC",
				Use: "sig",
				Alg: "ES256",
				Kid: ecKid,
				Crv: "P-256",
				X:   base64.RawURLEncoding.EncodeToString(ecBytes[1:33]),
				Y:   base64.RawURLEncoding.EncodeToString(ecBytes[33:65]),
			},
		},
	})
}

func (p *fakeOIDCProvider) authorize(t *testing.T, authLocation string) (code, state string) {
	t.Helper()
	u, err := url.Parse(authLocation)
	if err != nil {
		t.Fatalf("parse auth location: %v", err)
	}
	q := u.Query()
	if q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
		t.Fatalf("missing S256 PKCE challenge in %s", authLocation)
	}
	code = "code-" + q.Get("state")
	p.mu.Lock()
	p.codes[code] = fakeAuthCode{
		nonce:         q.Get("nonce"),
		codeChallenge: q.Get("code_challenge"),
		redirectURI:   q.Get("redirect_uri"),
		clientID:      q.Get("client_id"),
	}
	p.mu.Unlock()
	return code, q.Get("state")
}

func (p *fakeOIDCProvider) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	code := r.FormValue("code")
	verifier := r.FormValue("code_verifier")

	p.mu.Lock()
	entry, ok := p.codes[code]
	delete(p.codes, code)
	p.mu.Unlock()
	if !ok {
		http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
		return
	}

	// Verify PKCE S256 challenge.
	sum := sha256.Sum256([]byte(verifier))
	gotChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if gotChallenge != entry.codeChallenge {
		http.Error(w, `{"error":"invalid_grant","error_description":"pkce mismatch"}`, http.StatusBadRequest)
		return
	}

	now := p.now().UTC()
	p.mu.Lock()
	claims := make(map[string]any, len(p.defaultClaims)+6)
	maps.Copy(claims, p.defaultClaims)
	claims["iss"] = p.server.URL
	claims["aud"] = entry.clientID
	claims["nonce"] = entry.nonce
	claims["iat"] = now.Unix()
	claims["exp"] = now.Add(15 * time.Minute).Unix()
	maps.Copy(claims, p.claimOverrides)
	overrideKey := p.signWithKey
	p.mu.Unlock()

	idToken := p.signRS256(claims, overrideKey)
	p.mu.Lock()
	p.issuedTokens = append(p.issuedTokens, idToken)
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id_token":     idToken,
		"access_token": "provider-secret-access-token",
		"token_type":   "Bearer",
	})
}

func (p *fakeOIDCProvider) signRS256(claims map[string]any, keyOverride *rsa.PrivateKey) string {
	p.mu.Lock()
	key := p.rsaKey
	kid := p.rsaKid
	p.mu.Unlock()
	if keyOverride != nil {
		key = keyOverride
	}

	hdrBytes, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid})
	payBytes, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		panic(err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func (p *fakeOIDCProvider) signES256(claims map[string]any) string {
	p.mu.Lock()
	key := p.ecKey
	kid := p.ecKid
	p.mu.Unlock()

	hdrBytes, _ := json.Marshal(map[string]string{"alg": "ES256", "typ": "JWT", "kid": kid})
	payBytes, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	sum := sha256.Sum256([]byte(signingInput))
	r, s, err := ecdsa.Sign(rand.Reader, key, sum[:])
	if err != nil {
		panic(err)
	}
	sig := make([]byte, 64)
	rBytes := r.Bytes()
	sBytes := s.Bytes()
	copy(sig[32-len(rBytes):32], rBytes)
	copy(sig[64-len(sBytes):64], sBytes)
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func signFakeHS256(claims map[string]any, secret string) string {
	hdrBytes, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	payBytes, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestOIDCPKCERoundTripOpenRedirectRotationAndRefusals(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	provider := newFakeOIDCProvider(t, func() time.Time { return now })
	st := newTestStore(t)
	if err := st.System(context.Background(), func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertMembership(context.Background(), domain.TenantMembership{
			Issuer:   provider.issuer(),
			Subject:  "ana-sub-1",
			TenantID: testTenantID,
		})
		return err
	}); err != nil {
		t.Fatalf("seed membership: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "oidc-session-secret",
		SystemStore:   st,
		OIDC: &OIDCConfig{
			Issuer:         provider.issuer(),
			ClientID:       "ao-web",
			ClientSecret:   "web-client-secret",
			RedirectURL:    "https://ao.example.com/api/auth/callback",
			ApproverGroups: []string{"plan-approvers"},
			PlannerGroups:  []string{"eng"},
			HTTPClient:     provider.server.Client(),
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	h := NewAuthRouter(auth).Handler()

	runPKCE := func(nextPath string, tamperState bool, prevCookies []*http.Cookie) (*httptest.ResponseRecorder, []*http.Cookie) {
		loginReq := httptest.NewRequest(http.MethodGet, "/api/auth/login?next="+url.QueryEscape(nextPath), http.NoBody)
		for _, c := range prevCookies {
			loginReq.AddCookie(c)
		}
		loginRec := httptest.NewRecorder()
		h.ServeHTTP(loginRec, loginReq)
		if loginRec.Code != http.StatusFound {
			t.Fatalf("GET /api/auth/login status = %d, body = %s", loginRec.Code, loginRec.Body.String())
		}
		loc := loginRec.Header().Get("Location")
		if !strings.HasPrefix(loc, provider.issuer()+"/authorize?") {
			t.Fatalf("unexpected authorize redirect: %s", loc)
		}
		code, state := provider.authorize(t, loc)
		if tamperState {
			state = "forged-state"
		}

		cbReq := httptest.NewRequest(http.MethodGet, "/api/auth/callback?code="+url.QueryEscape(code)+"&state="+url.QueryEscape(state), http.NoBody)
		for _, c := range prevCookies {
			cbReq.AddCookie(c)
		}
		for _, c := range loginRec.Result().Cookies() {
			cbReq.AddCookie(c)
		}
		cbRec := httptest.NewRecorder()
		h.ServeHTTP(cbRec, cbReq)
		return cbRec, cbRec.Result().Cookies()
	}

	// 1. Successful PKCE login sets session cookie and redirects to relative next path.
	cbRec, cbCookies := runPKCE("/#/projects/demo", false, nil)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/#/projects/demo" {
		t.Fatalf("expected 302 -> /#/projects/demo, got %d -> %s", cbRec.Code, cbRec.Header().Get("Location"))
	}

	var sessCookie *http.Cookie
	for _, c := range cbCookies {
		if c.Name == DefaultSessionCookieName && c.Value != "" {
			sessCookie = c
		}
	}
	if sessCookie == nil || !sessCookie.HttpOnly || sessCookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("missing or insecure session cookie: %+v", cbCookies)
	}

	// Provider tokens must never leak into response headers or body.
	meReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	meReq.AddCookie(sessCookie)
	meRec := httptest.NewRecorder()
	h.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusOK {
		t.Fatalf("GET /api/me status = %d, body = %s", meRec.Code, meRec.Body.String())
	}
	var me meResponse
	if err := json.Unmarshal(meRec.Body.Bytes(), &me); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	if me.AuthMethod != domain.AuthMethodOIDC || me.Username != "ana" || !me.CanApprove || !me.HasMFA {
		t.Fatalf("unexpected OIDC /api/me: %+v", me)
	}
	for _, tok := range append(slices.Clone(provider.issuedTokens), "provider-secret-access-token", "web-client-secret") {
		if strings.Contains(cbRec.Body.String(), tok) || strings.Contains(meRec.Body.String(), tok) ||
			strings.Contains(cbRec.Header().Get("Set-Cookie"), tok) {
			t.Fatalf("provider token or secret leaked in response")
		}
	}

	// 2. Open redirect protection on next parameter.
	for _, evilNext := range []string{"https://evil.example/", "//evil.example/path", "/\\evil.example", "/ok\r\nSet-Cookie: x=1"} {
		rec, _ := runPKCE(evilNext, false, nil)
		if rec.Header().Get("Location") != "/" {
			t.Fatalf("open redirect not sanitized for %q: got %q", evilNext, rec.Header().Get("Location"))
		}
	}

	// 3. Key rotation triggers JWKS refresh and succeeds seamlessly.
	readsBefore := provider.jwksReadCount()
	provider.rotateKeys(t)
	recRot, _ := runPKCE("/#/rotated", false, nil)
	if recRot.Code != http.StatusFound || recRot.Header().Get("Location") != "/#/rotated" {
		t.Fatalf("post-rotation PKCE login failed: %d -> %s", recRot.Code, recRot.Header().Get("Location"))
	}
	if provider.jwksReadCount() != readsBefore+1 {
		t.Fatalf("expected JWKS reads to increment by 1 on rotation: before=%d after=%d", readsBefore, provider.jwksReadCount())
	}

	// 4. Logout returns provider end_session_url and clears session cookie.
	logoutReq := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/logout", http.NoBody)
	logoutReq.Header.Set("Origin", "http://ao.example.com")
	logoutReq.AddCookie(sessCookie)
	logoutRec := httptest.NewRecorder()
	h.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusOK {
		t.Fatalf("POST /api/logout status = %d", logoutRec.Code)
	}
	var logoutResp map[string]any
	if err := json.Unmarshal(logoutRec.Body.Bytes(), &logoutResp); err != nil {
		t.Fatalf("decode logout: %v", err)
	}
	if logoutResp["end_session_url"] != provider.issuer()+"/logout" {
		t.Fatalf("unexpected end_session_url: %+v", logoutResp)
	}

	// 5. Refused callbacks clear any earlier session and redirect to /#/signin?error=...
	forgedKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	refusals := []struct {
		name        string
		tamperState bool
		overrides   map[string]any
		forgedKey   *rsa.PrivateKey
		wantReason  string
	}{
		{"tampered_state", true, nil, nil, "unverified"},
		{"bad_nonce", false, map[string]any{"nonce": "wrong"}, nil, "unverified"},
		{"bad_issuer", false, map[string]any{"iss": "https://evil.example"}, nil, "unverified"},
		{"bad_audience", false, map[string]any{"aud": "other-client"}, nil, "unverified"},
		{"expired_token", false, map[string]any{"exp": now.Add(-10 * time.Minute).Unix()}, nil, "unverified"},
		{"forged_sig", false, nil, forgedKey, "unverified"},
		{"no_role", false, map[string]any{"groups": []string{"visitors"}}, nil, "no_role"},
	}

	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			provider.mu.Lock()
			provider.claimOverrides = tc.overrides
			provider.signWithKey = tc.forgedKey
			provider.mu.Unlock()
			t.Cleanup(func() {
				provider.mu.Lock()
				provider.claimOverrides = nil
				provider.signWithKey = nil
				provider.mu.Unlock()
			})

			rec, cookies := runPKCE("/#/x", tc.tamperState, []*http.Cookie{sessCookie})
			wantLoc := "/#/signin?error=" + tc.wantReason
			if rec.Code != http.StatusFound || rec.Header().Get("Location") != wantLoc {
				t.Fatalf("got %d -> %s, want 302 -> %s", rec.Code, rec.Header().Get("Location"), wantLoc)
			}
			clearedSess := false
			for _, c := range cookies {
				if c.Name == DefaultSessionCookieName && c.MaxAge < 0 {
					clearedSess = true
				}
			}
			if !clearedSess {
				t.Fatalf("expected refused callback to clear earlier session cookie")
			}
		})
	}

	// 6. Expired login cookie and provider error query refuse cleanly and clear earlier session.
	t.Run("expired_login_cookie", func(t *testing.T) {
		loginRec := httptest.NewRecorder()
		h.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/api/auth/login", http.NoBody))
		code, state := provider.authorize(t, loginRec.Header().Get("Location"))
		cbReq := httptest.NewRequest(http.MethodGet, "/api/auth/callback?code="+url.QueryEscape(code)+"&state="+url.QueryEscape(state), http.NoBody)
		cbReq.AddCookie(sessCookie)
		// Omit login cookie to simulate expiration.
		cbRec := httptest.NewRecorder()
		h.ServeHTTP(cbRec, cbReq)
		if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/#/signin?error=expired" {
			t.Fatalf("expected 302 -> /#/signin?error=expired, got %d -> %s", cbRec.Code, cbRec.Header().Get("Location"))
		}
	})

	t.Run("provider_refused_error_param", func(t *testing.T) {
		cbReq := httptest.NewRequest(http.MethodGet, "/api/auth/callback?error=access_denied", http.NoBody)
		cbReq.AddCookie(sessCookie)
		cbRec := httptest.NewRecorder()
		h.ServeHTTP(cbRec, cbReq)
		if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/#/signin?error=provider_refused" {
			t.Fatalf("expected 302 -> /#/signin?error=provider_refused, got %d -> %s", cbRec.Code, cbRec.Header().Get("Location"))
		}
	})
}

func TestCoexistingAuthentikForwardAuthAndOIDCDeviceFlowBearerJWT(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	provider := newFakeOIDCProvider(t, func() time.Time { return now })

	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret:     "coexist-secret",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
			PlannerGroups:  []string{"planners"},
		},
		OIDC: &OIDCConfig{
			Issuer:         provider.issuer(),
			ClientID:       "ao-web",
			DeviceClientID: "ao-cli",
			RedirectURL:    "https://ao.example.com/api/auth/callback",
			ApproverGroups: []string{"approvers"},
			PlannerGroups:  []string{"planners"},
			OperatorGroups: []string{"operators"},
			HTTPClient:     provider.server.Client(),
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	mux.Handle("POST /api/v1/stories/s1/approve",
		auth.RequireOrigin(auth.RequireApprover(true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, _ := PrincipalFromContext(r.Context())
			writeJSON(w, http.StatusOK, map[string]any{
				"actor":       p.Username,
				"auth_method": p.AuthMethod,
				"amr":         p.NormalizedAMR(),
			})
		}))),
	)

	// 1. /api/auth/mode exposes BOTH proxy_auth and OIDC browser + RFC 8628 Device Flow metadata.
	modeRec := httptest.NewRecorder()
	mux.ServeHTTP(modeRec, httptest.NewRequest(http.MethodGet, "/api/auth/mode", http.NoBody))
	if modeRec.Code != http.StatusOK {
		t.Fatalf("GET /api/auth/mode status = %d", modeRec.Code)
	}
	var modeResp authModeResponse
	if err := json.Unmarshal(modeRec.Body.Bytes(), &modeResp); err != nil {
		t.Fatalf("decode mode: %v", err)
	}
	if modeResp.Mode != "proxy" || !modeResp.ProxyAuth || !modeResp.OIDCEnabled || modeResp.OIDC == nil {
		t.Fatalf("expected proxy + oidc coexistence in /api/auth/mode: %+v", modeResp)
	}
	if !modeResp.OIDC.DeviceFlow ||
		modeResp.OIDC.DeviceAuthorizationEndpoint != provider.issuer()+"/device" ||
		modeResp.OIDC.TokenEndpoint != provider.issuer()+"/token" ||
		modeResp.OIDC.DeviceClientID != "ao-cli" ||
		modeResp.OIDC.Issuer != provider.issuer() {
		t.Fatalf("missing or wrong device-flow metadata in /api/auth/mode: %+v", modeResp.OIDC)
	}

	// 2. Authentik forward-auth request from trusted proxy works on the same server.
	proxyReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	proxyReq.RemoteAddr = "10.1.2.3:4444"
	proxyReq.Header.Set("X-authentik-username", "web-user")
	proxyReq.Header.Set("X-authentik-groups", "planners")
	proxyReq.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	proxyRec := httptest.NewRecorder()
	mux.ServeHTTP(proxyRec, proxyReq)
	if proxyRec.Code != http.StatusOK {
		t.Fatalf("forward-auth /api/me status = %d, body = %s", proxyRec.Code, proxyRec.Body.String())
	}

	// 3. RFC 8628 Device Flow ES256 Bearer JWT from `ao login` works simultaneously (even from external peer IP and without Origin header!).
	deviceJWT := provider.signES256(map[string]any{
		"iss":                provider.issuer(),
		"sub":                "cli-user-42",
		"preferred_username": "cli-operator",
		"email":              "cli@example.com",
		"aud":                "ao-cli",
		"tenant_id":          string(testTenantID),
		"groups":             []string{"approvers"},
		"amr":                []string{"mfa", "hwk"},
		"iat":                now.Unix(),
		"exp":                now.Add(10 * time.Minute).Unix(),
	})
	cliReq := httptest.NewRequest(http.MethodPost, "/api/v1/stories/s1/approve", http.NoBody)
	cliReq.RemoteAddr = "203.0.113.50:50000"
	cliReq.Header.Set("Authorization", "Bearer "+deviceJWT)
	cliRec := httptest.NewRecorder()
	mux.ServeHTTP(cliRec, cliReq)
	if cliRec.Code != http.StatusOK {
		t.Fatalf("device-flow ES256 Bearer approval status = %d, body = %s", cliRec.Code, cliRec.Body.String())
	}
	var approveBody map[string]any
	if err := json.Unmarshal(cliRec.Body.Bytes(), &approveBody); err != nil {
		t.Fatalf("decode approve body: %v", err)
	}
	if approveBody["actor"] != "cli-operator" || approveBody["auth_method"] != string(domain.AuthMethodOIDCDevice) {
		t.Fatalf("expected oidc_device auth method, got %+v", approveBody)
	}

	// 4. Algorithm-confusion attacks (alg=HS256, alg=none) and expired/bad-aud Bearer JWTs fail closed (401),
	// even if trusted proxy headers are also present on the same request!
	badJWTs := []struct {
		name string
		jwt  string
	}{
		{
			name: "hs256_confusion",
			jwt: signFakeHS256(map[string]any{
				"iss": provider.issuer(), "sub": "evil", "aud": "ao-cli",
				"groups": []string{"approvers"}, "exp": now.Add(time.Hour).Unix(),
			}, "secret"),
		},
		{
			name: "alg_none",
			jwt: base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
				base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"`+provider.issuer()+`","sub":"evil","aud":"ao-cli","exp":9999999999}`)) + ".",
		},
		{
			name: "expired_es256",
			jwt: provider.signES256(map[string]any{
				"iss": provider.issuer(), "sub": "cli-user-42", "aud": "ao-cli",
				"groups": []string{"approvers"}, "exp": now.Add(-5 * time.Minute).Unix(),
			}),
		},
		{
			name: "bad_aud_es256",
			jwt: provider.signES256(map[string]any{
				"iss": provider.issuer(), "sub": "cli-user-42", "aud": "wrong-audience",
				"groups": []string{"approvers"}, "exp": now.Add(5 * time.Minute).Unix(),
			}),
		},
		{
			name: "future_nbf",
			jwt: provider.signES256(map[string]any{
				"iss": provider.issuer(), "sub": "cli-user-42", "aud": "ao-cli",
				"groups": []string{"approvers"},
				"nbf":    now.Add(10 * time.Minute).Unix(),
				"exp":    now.Add(20 * time.Minute).Unix(),
			}),
		},
	}

	for _, tc := range badJWTs {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
			req.RemoteAddr = "10.1.2.3:4444"
			req.Header.Set("Authorization", "Bearer "+tc.jwt)
			// Even with valid proxy headers, an invalid Bearer token must fail closed.
			req.Header.Set("X-authentik-username", "web-user")
			req.Header.Set("X-authentik-groups", "approvers")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("bad JWT %s returned %d, want 401", tc.name, rec.Code)
			}
		})
	}
}

func TestOIDCZitadelMapKeyedRolesAndOrgIDClaim(t *testing.T) {
	now := time.Date(2026, 12, 19, 22, 0, 0, 0, time.UTC)
	provider := newFakeOIDCProvider(t, func() time.Time { return now })

	zitadelScopes := []string{
		"openid",
		"profile",
		"email",
		"urn:zitadel:iam:org:project:roles",
		"urn:zitadel:iam:user:resourceowner",
	}
	st := newTestStore(t)
	seedTenants(t, st, "org-acme-1", "org-beta-2")
	if err := st.System(context.Background(), func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertMembership(context.Background(), domain.TenantMembership{
			Issuer:   provider.issuer(),
			Subject:  "zitadel-user-1",
			TenantID: "org-acme-1",
			Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		})
		return err
	}); err != nil {
		t.Fatalf("seed zitadel membership: %v", err)
	}
	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "zitadel-session-secret-0123456789",
		SystemStore:   st,
		CookieSecure:  false,
		OIDC: &OIDCConfig{
			Issuer:           provider.issuer(),
			ClientID:         "zitadel-web-client",
			RedirectURL:      "https://control.example.com/api/auth/callback",
			DeviceClientID:   "zitadel-cli-client",
			Scopes:           zitadelScopes,
			DeviceScopes:     zitadelScopes,
			RolesClaim:       "groups,urn:zitadel:iam:org:project:roles",
			OrgIDClaim:       "org_id,urn:zitadel:iam:user:resourceowner:id",
			ApproverGroups:   []string{"ao-approvers"},
			PlannerGroups:    []string{"ao-planners"},
			OperatorGroups:   []string{"ao-operators"},
			AllowedAudiences: []string{"zitadel-project-999"},
			HTTPClient:       provider.server.Client(),
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	mux.Handle("GET /api/op-only", auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, _ := PrincipalFromContext(r.Context())
		writeJSON(w, http.StatusOK, map[string]any{
			"org_id": p.OrgID,
			"roles":  p.Roles,
			"groups": p.Groups,
		})
	})))

	// 1. /api/auth/mode advertises Zitadel scopes and claim names for CLI discovery.
	modeRec := httptest.NewRecorder()
	mux.ServeHTTP(modeRec, httptest.NewRequest(http.MethodGet, "/api/auth/mode", http.NoBody))
	if modeRec.Code != http.StatusOK {
		t.Fatalf("GET /api/auth/mode = %d, want 200", modeRec.Code)
	}
	var modeDoc map[string]any
	if err := json.Unmarshal(modeRec.Body.Bytes(), &modeDoc); err != nil {
		t.Fatalf("decode /api/auth/mode: %v", err)
	}
	oidcDoc, _ := modeDoc["oidc"].(map[string]any)
	if oidcDoc["roles_claim"] != "groups,urn:zitadel:iam:org:project:roles" {
		t.Fatalf("unexpected roles_claim: %+v", oidcDoc["roles_claim"])
	}
	if oidcDoc["org_id_claim"] != "org_id,urn:zitadel:iam:user:resourceowner:id" {
		t.Fatalf("unexpected org_id_claim: %+v", oidcDoc["org_id_claim"])
	}

	// 2. Browser PKCE login with Zitadel native map-keyed roles + resourceowner org ID
	// persists roles, sorted groups, and org_id through the signed session cookie.
	provider.mu.Lock()
	provider.defaultClaims = map[string]any{
		"sub":                "zitadel-user-1",
		"preferred_username": "maya@acme.example",
		"name":               "Maya Lin",
		"email":              "maya@acme.example",
		"urn:zitadel:iam:org:project:roles": map[string]any{
			"ao-operators": map[string]any{"org-acme-1": "acme.example"},
			"ao-approvers": map[string]any{"org-acme-1": "acme.example"},
		},
		"urn:zitadel:iam:user:resourceowner:id": "org-acme-1",
		"amr":                                   []string{"hwk", "mfa"},
	}
	provider.mu.Unlock()

	loginRec := httptest.NewRecorder()
	mux.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/api/auth/login?next=/dashboard", http.NoBody))
	if loginRec.Code != http.StatusFound {
		t.Fatalf("GET /api/auth/login = %d, want 302", loginRec.Code)
	}
	loc := loginRec.Header().Get("Location")
	authURL, err := url.Parse(loc)
	if err != nil {
		t.Fatalf("parse authorize URL: %v", err)
	}
	if !strings.Contains(authURL.Query().Get("scope"), "urn:zitadel:iam:org:project:roles") {
		t.Fatalf("expected Zitadel roles scope in authorize URL, got %q", authURL.Query().Get("scope"))
	}
	code, state := provider.authorize(t, loc)
	cbReq := httptest.NewRequest(http.MethodGet, "/api/auth/callback?code="+url.QueryEscape(code)+"&state="+url.QueryEscape(state), http.NoBody)
	for _, c := range loginRec.Result().Cookies() {
		cbReq.AddCookie(c)
	}
	cbRec := httptest.NewRecorder()
	mux.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound {
		t.Fatalf("callback status = %d, body = %s", cbRec.Code, cbRec.Body.String())
	}
	var sessCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == DefaultSessionCookieName && c.Value != "" {
			sessCookie = c
		}
	}
	if sessCookie == nil {
		t.Fatalf("missing session cookie")
	}

	meReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	meReq.AddCookie(sessCookie)
	meRec := httptest.NewRecorder()
	mux.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusOK {
		t.Fatalf("GET /api/me = %d, body = %s", meRec.Code, meRec.Body.String())
	}
	var meBody map[string]any
	if err := json.Unmarshal(meRec.Body.Bytes(), &meBody); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	if meBody["org_id"] != "org-acme-1" {
		t.Fatalf("expected org_id=org-acme-1, got %+v", meBody["org_id"])
	}
	if meBody["can_approve"] != true || meBody["can_plan"] != true || meBody["can_operate"] != true {
		t.Fatalf("expected approver/planner/operator capabilities, got %+v", meBody)
	}
	wantGroups := []any{"ao-approvers", "ao-operators"}
	if gotGroups, ok := meBody["groups"].([]any); !ok || len(gotGroups) != len(wantGroups) || gotGroups[0] != wantGroups[0] || gotGroups[1] != wantGroups[1] {
		t.Fatalf("expected sorted groups %v, got %+v", wantGroups, meBody["groups"])
	}

	// 3. RFC 8628 Device Flow Bearer JWT with multi-audience aud + Action-projected
	// flat groups + org_id works cleanly and sets auth_method=oidc_device.
	deviceJWT := provider.signRS256(map[string]any{
		"iss":                provider.issuer(),
		"sub":                "zitadel-cli-user",
		"preferred_username": "cli@beta.example",
		"email":              "cli@beta.example",
		"aud":                []string{"zitadel-cli-client", "zitadel-project-999"},
		"azp":                "zitadel-cli-client",
		"groups":             []string{"ao-planners"},
		"org_id":             "org-beta-2",
		"exp":                now.Add(10 * time.Minute).Unix(),
		"iat":                now.Unix(),
	}, nil)
	cliReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	cliReq.Header.Set("Authorization", "Bearer "+deviceJWT)
	cliRec := httptest.NewRecorder()
	mux.ServeHTTP(cliRec, cliReq)
	if cliRec.Code != http.StatusOK {
		t.Fatalf("device GET /api/me = %d, body = %s", cliRec.Code, cliRec.Body.String())
	}
	var cliMe map[string]any
	if err := json.Unmarshal(cliRec.Body.Bytes(), &cliMe); err != nil {
		t.Fatalf("decode device /api/me: %v", err)
	}
	if cliMe["auth_method"] != string(domain.AuthMethodOIDCDevice) {
		t.Fatalf("expected auth_method=oidc_device, got %+v", cliMe["auth_method"])
	}
	if cliMe["org_id"] != "org-beta-2" {
		t.Fatalf("expected org_id=org-beta-2, got %+v", cliMe["org_id"])
	}
	if cliMe["can_plan"] != true || cliMe["can_approve"] != false {
		t.Fatalf("expected planner-only capabilities, got %+v", cliMe)
	}

	// 4. Unmapped Zitadel role map keys fail closed with 403 on RequireOperator.
	unmappedJWT := provider.signRS256(map[string]any{
		"iss": provider.issuer(),
		"sub": "guest-1",
		"aud": "zitadel-cli-client",
		"urn:zitadel:iam:org:project:roles": map[string]any{
			"viewer-only": map[string]any{"org-acme-1": "acme.example"},
		},
		"exp": now.Add(10 * time.Minute).Unix(),
		"iat": now.Unix(),
	}, nil)
	unmappedReq := httptest.NewRequest(http.MethodGet, "/api/op-only", http.NoBody)
	unmappedReq.Header.Set("Authorization", "Bearer "+unmappedJWT)
	unmappedRec := httptest.NewRecorder()
	mux.ServeHTTP(unmappedRec, unmappedReq)
	if unmappedRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unmapped Zitadel roles, got %d (%s)", unmappedRec.Code, unmappedRec.Body.String())
	}

	// 5. When OrgIDClaim is not configured, org_id is omitted fail-closed even if present in token.
	noOrgAuth, err := NewAuthenticator(AuthConfig{
		OIDC: &OIDCConfig{
			Issuer:         provider.issuer(),
			DeviceClientID: "zitadel-cli-client",
			RolesClaim:     "urn:zitadel:iam:org:project:roles",
			OperatorGroups: []string{"ao-operators"},
			HTTPClient:     provider.server.Client(),
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator(noOrgAuth): %v", err)
	}
	noOrgMux := http.NewServeMux()
	noOrgAuth.RegisterAuthRoutes(noOrgMux)
	opJWT := provider.signRS256(map[string]any{
		"iss": provider.issuer(),
		"sub": "op-1",
		"aud": "zitadel-cli-client",
		"urn:zitadel:iam:org:project:roles": map[string]any{
			"ao-operators": map[string]any{"org-acme-1": "acme.example"},
		},
		"urn:zitadel:iam:user:resourceowner:id": "org-acme-1",
		"org_id":                                "org-acme-1",
		"tenant_id":                             "org-acme-1",
		"exp":                                   now.Add(10 * time.Minute).Unix(),
		"iat":                                   now.Unix(),
	}, nil)
	noOrgReq := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	noOrgReq.Header.Set("Authorization", "Bearer "+opJWT)
	noOrgRec := httptest.NewRecorder()
	noOrgMux.ServeHTTP(noOrgRec, noOrgReq)
	if noOrgRec.Code != http.StatusOK {
		t.Fatalf("noOrg GET /api/me = %d, body = %s", noOrgRec.Code, noOrgRec.Body.String())
	}
	var noOrgMe map[string]any
	if err := json.Unmarshal(noOrgRec.Body.Bytes(), &noOrgMe); err != nil {
		t.Fatalf("decode noOrg /api/me: %v", err)
	}
	if _, exists := noOrgMe["org_id"]; exists {
		t.Fatalf("expected org_id omitted when OrgIDClaim is empty, got %+v", noOrgMe["org_id"])
	}
}

func TestOIDC_DiscoverySSRFValidationAndRedirectBlocking(t *testing.T) {
	t.Run("validateOIDCDiscoveryEndpoint rejects scheme downgrade, private/metadata/loopback IPs, and userinfo", func(t *testing.T) {
		const pubIssuer = "https://idp.example.com"
		badCases := []struct {
			name     string
			endpoint string
			issuer   string
		}{
			{"http downgrade", "http://idp.example.com/token", pubIssuer},
			{"metadata IP", "https://169.254.169.254/latest/meta-data", pubIssuer},
			{"private RFC1918", "https://10.0.0.5/jwks", pubIssuer},
			{"loopback IP on public issuer", "https://127.0.0.1:8443/jwks", pubIssuer},
			{"localhost on public issuer", "https://localhost/jwks", pubIssuer},
			{"userinfo embedded", "https://user:pass@idp.example.com/token", pubIssuer},
			{"metadata IP even on loopback issuer", "https://169.254.169.254/jwks", "http://127.0.0.1:8080"},
			{"private IP even on loopback issuer", "https://192.168.1.1/token", "http://127.0.0.1:8080"},
			{"cross-host http on loopback issuer", "http://other.local/token", "http://127.0.0.1:8080"},
		}
		for _, tc := range badCases {
			if err := validateOIDCDiscoveryEndpoint("jwks_uri", tc.endpoint, tc.issuer); err == nil {
				t.Errorf("%s: expected error for endpoint %q (issuer %q), got nil", tc.name, tc.endpoint, tc.issuer)
			}
		}

		goodCases := []struct {
			endpoint string
			issuer   string
		}{
			{"https://idp.example.com/jwks", pubIssuer},
			{"https://keys.example.net/jwks", pubIssuer},
			{"http://127.0.0.1:8080/jwks", "http://127.0.0.1:8080"},
		}
		for _, tc := range goodCases {
			if err := validateOIDCDiscoveryEndpoint("jwks_uri", tc.endpoint, tc.issuer); err != nil {
				t.Errorf("expected valid endpoint %q (issuer %q), got err=%v", tc.endpoint, tc.issuer, err)
			}
		}
	})

	t.Run("discovery rejects private metadata jwks_uri and token_endpoint", func(t *testing.T) {
		var srvURL string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":         srvURL,
				"jwks_uri":       "https://169.254.169.254/jwks",
				"token_endpoint": srvURL + "/token",
			})
		}))
		defer srv.Close()
		srvURL = srv.URL

		cfg, err := normalizeOIDCConfig(&OIDCConfig{
			Issuer:     srv.URL,
			ClientID:   "cid",
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("normalizeOIDCConfig: %v", err)
		}
		client := newOIDCClient(cfg, time.Now)
		if _, err := client.Discovery(t.Context()); err == nil {
			t.Fatal("expected Discovery to reject metadata jwks_uri, got nil")
		}
	})

	t.Run("oidcClient blocks HTTP redirects on discovery and token exchange", func(t *testing.T) {
		var targetHits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/.well-known/openid-configuration" {
				http.Redirect(w, r, "/secret-target", http.StatusFound)
				return
			}
			targetHits++
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		cfg, err := normalizeOIDCConfig(&OIDCConfig{
			Issuer:     srv.URL,
			ClientID:   "cid",
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("normalizeOIDCConfig: %v", err)
		}
		client := newOIDCClient(cfg, time.Now)
		if _, err := client.Discovery(t.Context()); err == nil {
			t.Fatal("expected Discovery to block 302 redirect, got nil")
		}
		if targetHits != 0 {
			t.Fatalf("redirect target was hit %d times, want 0", targetHits)
		}
	})

	t.Run("discovery rejects javascript/data/downgraded authorization_endpoint and end_session_endpoint", func(t *testing.T) {
		for _, field := range []string{"authorization_endpoint", "end_session_endpoint"} {
			for _, badURL := range []string{
				"javascript:alert(1)",
				"data:text/html,<script>alert(1)</script>",
				"http://idp.example.com/auth",
			} {
				if err := validateOIDCDiscoveryEndpoint(field, badURL, "https://idp.example.com"); err == nil {
					t.Errorf("%s accepted dangerous URL %q", field, badURL)
				}
			}
		}

		// Live Discovery rejects malicious authorization_endpoint / end_session_endpoint.
		for _, badDoc := range []struct {
			name string
			auth string
			end  string
		}{
			{"javascript authorization_endpoint", "javascript:alert(1)", ""},
			{"data end_session_endpoint", "", "data:text/html,xss"},
		} {
			var srvURL string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"issuer":                 srvURL,
					"jwks_uri":               srvURL + "/jwks",
					"authorization_endpoint": badDoc.auth,
					"end_session_endpoint":   badDoc.end,
				})
			}))
			srvURL = srv.URL
			cfg, err := normalizeOIDCConfig(&OIDCConfig{
				Issuer:     srv.URL,
				ClientID:   "cid",
				HTTPClient: srv.Client(),
			})
			if err != nil {
				srv.Close()
				t.Fatalf("normalizeOIDCConfig: %v", err)
			}
			client := newOIDCClient(cfg, time.Now)
			if _, err := client.Discovery(t.Context()); err == nil {
				srv.Close()
				t.Fatalf("%s: expected Discovery to reject malicious endpoint, got nil", badDoc.name)
			}
			srv.Close()
		}
	})

	t.Run("outbound guard blocks 0.0.0.0/8, 240.0.0.0/4, NAT64 64:ff9b::/96 and disables HTTP_PROXY", func(t *testing.T) {
		for _, rawIP := range []string{"0.1.2.3", "240.0.0.1", "255.255.255.255", "64:ff9b::10.0.0.1", "64:ff9b::169.254.169.254"} {
			ip := netip.MustParseAddr(rawIP)
			if !isBlockedOutboundIP(ip, true) {
				t.Errorf("isBlockedOutboundIP(%s) = false, want true", rawIP)
			}
		}
		if isBlockedOutboundIP(netip.MustParseAddr("93.184.216.34"), false) {
			t.Error("isBlockedOutboundIP(93.184.216.34) = true, want false")
		}
		hc := newSSRFGuardedHTTPClient(5*time.Second, false)
		tr, ok := hc.Transport.(*http.Transport)
		if !ok || tr == nil {
			t.Fatalf("expected *http.Transport, got %T", hc.Transport)
		}
		if tr.Proxy != nil {
			t.Fatal("expected Proxy == nil on SSRF-guarded transport so ambient HTTP_PROXY cannot bypass IP filtering")
		}
	})
}

func TestNewOIDCHTTPClient_SplitHorizonAndSSRFPolicy(t *testing.T) {
	t.Parallel()

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	mustURL := func(raw string) *url.URL {
		t.Helper()
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		return u
	}

	cases := []struct {
		name        string
		issuer      *url.URL
		dialAddr    string
		wantBlocked bool
	}{
		{
			name:        "split-horizon dex.localhost allows RFC1918 ClusterIP",
			issuer:      mustURL("http://dex.localhost:5556/dex"),
			dialAddr:    "10.96.0.10:5556",
			wantBlocked: false,
		},
		{
			name:        "split-horizon dex.localhost allows loopback",
			issuer:      mustURL("http://dex.localhost:5556/dex"),
			dialAddr:    "127.0.0.1:5556",
			wantBlocked: false,
		},
		{
			name:        "split-horizon dex.localhost still blocks cloud metadata",
			issuer:      mustURL("http://dex.localhost:5556/dex"),
			dialAddr:    "169.254.169.254:80",
			wantBlocked: true,
		},
		{
			name:        "cluster-internal svc issuer allows RFC1918",
			issuer:      mustURL("https://dex.ao-system.svc.cluster.local/dex"),
			dialAddr:    "10.96.12.34:443",
			wantBlocked: false,
		},
		{
			name:        "cluster-internal svc issuer blocks loopback",
			issuer:      mustURL("https://dex.ao-system.svc.cluster.local/dex"),
			dialAddr:    "127.0.0.1:443",
			wantBlocked: true,
		},
		{
			name:        "cluster-internal svc issuer blocks cloud metadata",
			issuer:      mustURL("https://dex.ao-system.svc.cluster.local/dex"),
			dialAddr:    "169.254.169.254:80",
			wantBlocked: true,
		},
		{
			name:        "public issuer blocks RFC1918",
			issuer:      mustURL("https://idp.example.com/dex"),
			dialAddr:    "10.96.0.10:443",
			wantBlocked: true,
		},
		{
			name:        "public issuer blocks loopback",
			issuer:      mustURL("https://idp.example.com/dex"),
			dialAddr:    "127.0.0.1:443",
			wantBlocked: true,
		},
		{
			name:        "public issuer blocks cloud metadata",
			issuer:      mustURL("https://idp.example.com/dex"),
			dialAddr:    "169.254.169.254:80",
			wantBlocked: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			hc := newOIDCHTTPClient(5*time.Second, tc.issuer)
			tr, ok := hc.Transport.(*http.Transport)
			if !ok || tr == nil || tr.DialContext == nil {
				t.Fatalf("expected *http.Transport with DialContext, got %T", hc.Transport)
			}
			conn, err := tr.DialContext(canceledCtx, "tcp", tc.dialAddr)
			if conn != nil {
				_ = conn.Close()
			}
			gotBlocked := errors.Is(err, httpx.ErrBlockedIP)
			if gotBlocked != tc.wantBlocked {
				t.Fatalf("DialContext(%s) blocked=%v (err=%v), want blocked=%v", tc.dialAddr, gotBlocked, err, tc.wantBlocked)
			}
		})
	}
}
