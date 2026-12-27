package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestScryptPasswordHashAndPythonVectorParity(t *testing.T) {
	// Exact hash produced by workbench/src/workbench/auth.py:hash_password("s3cr3t-pass", salt=b"0123456789abcdef")
	const pythonHash = "scrypt$16384$8$1$MDEyMzQ1Njc4OWFiY2RlZg$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8"

	if !VerifyScryptPassword("s3cr3t-pass", pythonHash) {
		t.Fatalf("expected Python workbench scrypt hash to verify")
	}
	if VerifyScryptPassword("wrong-pass", pythonHash) {
		t.Fatalf("expected wrong password to be rejected")
	}

	// Deterministic salt check proves our encoder matches Python byte-for-byte.
	gotDeterministic, err := hashScryptPasswordWithSalt("s3cr3t-pass", []byte("0123456789abcdef"))
	if err != nil {
		t.Fatalf("hashScryptPasswordWithSalt failed: %v", err)
	}
	if gotDeterministic != pythonHash {
		t.Fatalf("deterministic hash mismatch:\n got:  %s\n want: %s", gotDeterministic, pythonHash)
	}

	// Random-salt round-trip.
	hashed, err := HashScryptPassword("operator-password-123")
	if err != nil {
		t.Fatalf("HashScryptPassword failed: %v", err)
	}
	if !strings.HasPrefix(hashed, "scrypt$16384$8$1$") {
		t.Fatalf("unexpected scrypt prefix: %s", hashed)
	}
	if !VerifyScryptPassword("operator-password-123", hashed) {
		t.Fatalf("expected round-trip hash to verify")
	}
	if VerifyScryptPassword("other", hashed) {
		t.Fatalf("expected different password to fail")
	}

	// Malformed and out-of-bounds hashes fail closed.
	for _, bad := range []string{
		"",
		"garbage",
		"bcrypt$10$abc$def",
		"scrypt$12345$8$1$MDEyMzQ1Njc4OWFiY2RlZg$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8",    // N not power of 2
		"scrypt$33554432$8$1$MDEyMzQ1Njc4OWFiY2RlZg$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8", // N exceeds OOM cap
		"scrypt$16384$8$1$short$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8",                     // short salt
	} {
		if VerifyScryptPassword("s3cr3t-pass", bad) {
			t.Fatalf("expected malformed hash %q to be rejected", bad)
		}
	}
}

func TestFailClosedDefaultWhenNoAuthConfigured(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{})
	if err != nil {
		t.Fatalf("NewAuthenticator failed: %v", err)
	}
	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	mux.Handle("GET /api/protected", auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	// Public /api/auth/mode reports fail-closed "none".
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/auth/mode", http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/auth/mode status = %d, want 200", rec.Code)
	}
	var modeResp authModeResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &modeResp); err != nil {
		t.Fatalf("decode mode response: %v", err)
	}
	if modeResp.Mode != "none" || len(modeResp.Modes) != 0 || modeResp.ProxyAuth || modeResp.LocalAuth || modeResp.BearerAuth || modeResp.OIDCEnabled {
		t.Fatalf("unexpected empty auth mode response: %+v", modeResp)
	}

	// Protected routes return 401 even if spoofed proxy headers or bearer tokens are sent.
	for _, path := range []string{"/api/me", "/api/protected"} {
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		req.Header.Set("X-authentik-username", "admin")
		req.Header.Set("X-authentik-groups", "approvers")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("GET %s with spoofed headers status = %d, want 401", path, rec.Code)
		}
	}

	// Local login and OIDC login return 404 when disabled.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"x"}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /api/login status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/auth/login", http.NoBody))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /api/auth/login status = %d, want 404", rec.Code)
	}
}

func TestAboutEndpointPreservesAGPLv3Metadata(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{
		About: AboutConfig{
			SourceURL: "https://git.example.com/org/ao",
			Version:   "v1.2.3",
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator failed: %v", err)
	}
	h := NewAuthRouter(auth).Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/about", http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/about status = %d, want 200", rec.Code)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode /api/about: %v", err)
	}
	if got["name"] != DefaultAboutName || got["license"] != "AGPL-3.0-or-later" ||
		got["source_url"] != "https://git.example.com/org/ao" || got["version"] != "v1.2.3" {
		t.Fatalf("unexpected /api/about body: %+v", got)
	}
}

func TestAuthentikForwardAuthAndUntrustedPeerSpoofing(t *testing.T) {
	t.Run("trust proxy disabled rejects headers fail-closed", func(t *testing.T) {
		auth, err := NewAuthenticator(AuthConfig{
			TrustProxyHeaders: false,
			Proxy: ProxyAuthConfig{
				Enabled:        true,
				ApproverGroups: []string{"approvers"},
			},
		})
		if err != nil {
			t.Fatalf("NewAuthenticator failed: %v", err)
		}
		h := NewAuthRouter(auth).Handler()
		req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
		req.RemoteAddr = "10.0.0.5:44321"
		req.Header.Set("X-authentik-username", "alice")
		req.Header.Set("X-authentik-groups", "approvers")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 when TrustProxyHeaders is false, got %d", rec.Code)
		}
	})

	t.Run("trusted CIDR allows proxy and untrusted peer is rejected", func(t *testing.T) {
		auth, err := NewAuthenticator(AuthConfig{
			TrustProxyHeaders: true,
			TrustedProxyCIDRs: []string{"10.42.0.0/16", "127.0.0.1"},
			Proxy: ProxyAuthConfig{
				Enabled:        true,
				ApproverGroups: []string{"approvers,authentik Admins"},
				PlannerGroups:  []string{"planners"},
				OperatorGroups: []string{"operators"},
			},
		})
		if err != nil {
			t.Fatalf("NewAuthenticator failed: %v", err)
		}

		mux := http.NewServeMux()
		auth.RegisterAuthRoutes(mux)
		mux.Handle("GET /api/op", auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))
		mux.Handle("GET /api/plan", auth.RequirePlanner(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))
		mux.Handle("GET /api/approve", auth.RequireApprover(false)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))
		mux.Handle("GET /api/approve-mfa", auth.RequireApprover(true)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))

		// Spoofed request from outside TrustedProxyCIDRs -> 401.
		spoof := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
		spoof.RemoteAddr = "198.51.100.9:55555"
		spoof.Header.Set("X-authentik-username", "mallory")
		spoof.Header.Set("X-authentik-groups", "approvers")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, spoof)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("spoofed proxy header from untrusted IP status = %d, want 401", rec.Code)
		}

		// Trusted Authentik proxy request for approver with MFA.
		req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
		req.RemoteAddr = "10.42.1.15:39000"
		req.Header.Set("X-authentik-username", "alice")
		req.Header.Set("X-authentik-groups", "users|authentik Admins")
		req.Header.Set("X-authentik-email", "alice@example.com")
		req.Header.Set("X-authentik-name", "Alice Example")
		req.Header.Set("X-authentik-uid", "ak-101")
		req.Header.Set("X-authentik-amr", "pwd,webauthn")
		req.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("trusted proxy /api/me status = %d, body = %s", rec.Code, rec.Body.String())
		}

		var me meResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
			t.Fatalf("decode /api/me: %v", err)
		}
		if !me.SignedIn || me.Mode != "proxy" || me.AuthMethod != domain.AuthMethodAuthentikProxy ||
			me.Username != "alice" || me.Email != "alice@example.com" || me.Name != "Alice Example" ||
			me.UID != "ak-101" || !me.CanApprove || !me.CanPlan || !me.CanOperate || !me.HasMFA {
			t.Fatalf("unexpected /api/me response: %+v", me)
		}
		if me.Identity.ID != "proxy|ak-101" || me.Identity.Name != "Alice Example" {
			t.Fatalf("unexpected nested identity DTO: %+v", me.Identity)
		}

		// Approver with MFA passes all RBAC checks including MFA step-up.
		for _, path := range []string{"/api/op", "/api/plan", "/api/approve", "/api/approve-mfa"} {
			r := httptest.NewRequest(http.MethodGet, path, http.NoBody)
			r.RemoteAddr = "10.42.1.15:39000"
			r.Header.Set("X-authentik-username", "alice")
			r.Header.Set("X-authentik-groups", "approvers")
			r.Header.Set("X-authentik-amr", "hwk")
			r.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, r)
			if rr.Code != http.StatusOK {
				t.Fatalf("approver+MFA GET %s = %d, want 200", path, rr.Code)
			}
		}

		// Approver without MFA passes /api/approve but gets 403 mfa_required on /api/approve-mfa.
		rNoMFA := httptest.NewRequest(http.MethodGet, "/api/approve-mfa", http.NoBody)
		rNoMFA.RemoteAddr = "10.42.1.15:39000"
		rNoMFA.Header.Set("X-authentik-username", "alice")
		rNoMFA.Header.Set("X-authentik-groups", "approvers")
		rNoMFA.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, rNoMFA)
		if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), `"mfa_required"`) {
			t.Fatalf("expected 403 mfa_required, got %d %s", rr.Code, rr.Body.String())
		}

		// Operator-only user gets 200 on /api/op and 403 on /api/plan and /api/approve.
		for _, tc := range []struct {
			path string
			want int
		}{
			{"/api/op", http.StatusOK},
			{"/api/plan", http.StatusForbidden},
			{"/api/approve", http.StatusForbidden},
		} {
			r := httptest.NewRequest(http.MethodGet, tc.path, http.NoBody)
			r.RemoteAddr = "127.0.0.1:1234"
			r.Header.Set("X-authentik-username", "bob")
			r.Header.Set("X-authentik-groups", "operators")
			r.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, r)
			if rr.Code != tc.want {
				t.Fatalf("operator GET %s = %d, want %d", tc.path, rr.Code, tc.want)
			}
		}

		// Unmapped user gets zero roles -> 403 on all role-gated routes.
		rGuest := httptest.NewRequest(http.MethodGet, "/api/op", http.NoBody)
		rGuest.RemoteAddr = "127.0.0.1:1234"
		rGuest.Header.Set("X-authentik-username", "guest")
		rGuest.Header.Set("X-authentik-groups", "visitors")
		rGuest.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		rr = httptest.NewRecorder()
		mux.ServeHTTP(rr, rGuest)
		if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), `"role_required"`) {
			t.Fatalf("guest GET /api/op = %d %s, want 403 role_required", rr.Code, rr.Body.String())
		}

		// Signed session cookie must NOT bypass proxy-only mode.
		signer := newCookieSigner("some-secret", time.Hour, time.Minute, time.Now)
		forgedCookie, err := signer.issueSession(authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
			Issuer:     LocalIssuer,
			Subject:    "operator",
			Username:   "operator",
			Roles:      []domain.Role{domain.RoleApprover},
			AuthMethod: domain.AuthMethodLocalScrypt,
		}))
		if err != nil {
			t.Fatalf("issueSession: %v", err)
		}
		rCookie := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
		rCookie.RemoteAddr = "127.0.0.1:1234"
		rCookie.AddCookie(&http.Cookie{Name: DefaultSessionCookieName, Value: forgedCookie})
		rr = httptest.NewRecorder()
		mux.ServeHTTP(rr, rCookie)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("cookie in proxy-only mode status = %d, want 401", rr.Code)
		}
	})
}

func TestLocalScryptLoginSessionLifecycleExpiryAndTampering(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	hash, err := HashScryptPassword("dev-password-42")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "super-secret-hmac-key",
		SessionMaxAge: 30 * time.Minute,
		CookieSecure:  true,
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: hash,
			TenantID:     testTenantID,
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	h := NewAuthRouter(auth).Handler()

	// Wrong password fails with 401.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"nope"}`)))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong password status = %d, want 401", rec.Code)
	}

	// Valid password issues HttpOnly SameSite=Lax Secure signed session cookie.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"dev-password-42"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("valid login status = %d, body = %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != DefaultSessionCookieName {
		t.Fatalf("expected 1 session cookie, got %+v", cookies)
	}
	sessCookie := cookies[0]
	if !sessCookie.HttpOnly || !sessCookie.Secure || sessCookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("unexpected cookie attributes: %+v", sessCookie)
	}

	// Valid cookie authenticates /api/me.
	req := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/me with valid cookie status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var me meResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &me); err != nil {
		t.Fatalf("decode /api/me: %v", err)
	}
	if me.AuthMethod != domain.AuthMethodLocalScrypt || me.Mode != "local" || !me.CanApprove || !me.CanPlan || !me.CanOperate {
		t.Fatalf("unexpected local /api/me: %+v", me)
	}

	// Tampered cookie is rejected with 401.
	tampered := *sessCookie
	tampered.Value += "tampered"
	req = httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.AddCookie(&tampered)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered cookie status = %d, want 401", rec.Code)
	}

	// Cookie signed with a different key is rejected with 401.
	otherSigner := newCookieSigner("different-secret", time.Hour, time.Minute, func() time.Time { return now })
	otherTok, err := otherSigner.issueSession(authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     LocalIssuer,
		Subject:    "operator",
		Username:   "operator",
		Roles:      []domain.Role{domain.RoleApprover},
		AuthMethod: domain.AuthMethodLocalScrypt,
	}))
	if err != nil {
		t.Fatalf("otherSigner.issueSession: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.AddCookie(&http.Cookie{Name: DefaultSessionCookieName, Value: otherTok})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong-key cookie status = %d, want 401", rec.Code)
	}

	// Expired cookie is rejected with 401.
	now = now.Add(31 * time.Minute)
	req = httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	req.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired cookie status = %d, want 401", rec.Code)
	}

	// Reset clock and verify POST /api/logout (with same-origin Origin) clears the cookie.
	now = now.Add(-20 * time.Minute)
	logoutReq := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/logout", http.NoBody)
	logoutReq.Header.Set("Origin", "http://ao.example.com")
	logoutReq.AddCookie(sessCookie)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, logoutReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/logout status = %d, body = %s", rec.Code, rec.Body.String())
	}
	cleared := rec.Result().Cookies()
	if len(cleared) != 1 || cleared[0].MaxAge >= 0 || cleared[0].Value != "" {
		t.Fatalf("expected cleared session cookie, got %+v", cleared)
	}
}

func TestStaticBearerTokenFailClosedRolesAndNoSecretLeaks(t *testing.T) {
	const (
		defaultRoleToken = "op-default-secret-token"
		explicitApprover = "approver-explicit-secret-token"
		zeroRoleToken    = "zero-role-secret-token"
	)

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: defaultRoleToken, Username: "ci-bot", TenantID: testTenantID},
			{Token: explicitApprover, Username: "release-bot", TenantID: testTenantID, Roles: []domain.Role{domain.RoleApprover}},
			{Token: zeroRoleToken, Username: "auditor", TenantID: testTenantID, Roles: []domain.Role{}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	auth.RegisterAuthRoutes(mux)
	mux.Handle("GET /api/op", auth.RequireOperator(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	mux.Handle("GET /api/plan", auth.RequirePlanner(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	mux.Handle("GET /api/approve", auth.RequireApprover(false)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	mux.Handle("GET /api/exact-planner", auth.RequireRole(domain.RolePlanner)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	// Default bearer token gets least-privilege operator only — NEVER planner or approver!
	call := func(path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, http.NoBody)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	if got := call("/api/op", defaultRoleToken).Code; got != http.StatusOK {
		t.Fatalf("default bearer token /api/op = %d, want 200", got)
	}
	if got := call("/api/plan", defaultRoleToken).Code; got != http.StatusForbidden {
		t.Fatalf("default bearer token /api/plan = %d, want 403", got)
	}
	if got := call("/api/approve", defaultRoleToken).Code; got != http.StatusForbidden {
		t.Fatalf("default bearer token /api/approve = %d, want 403", got)
	}

	// Explicitly configured approver token can approve, but RequireRole(RolePlanner) checks exact role.
	if got := call("/api/approve", explicitApprover).Code; got != http.StatusOK {
		t.Fatalf("explicit approver token /api/approve = %d, want 200", got)
	}
	if got := call("/api/exact-planner", explicitApprover).Code; got != http.StatusForbidden {
		t.Fatalf("RequireRole(planner) with approver-only role = %d, want 403", got)
	}

	// Explicit empty role slice fails closed on all role-gated routes.
	if got := call("/api/op", zeroRoleToken).Code; got != http.StatusForbidden {
		t.Fatalf("zero-role token /api/op = %d, want 403", got)
	}

	// Invalid bearer token returns 401.
	if got := call("/api/me", "wrong-token").Code; got != http.StatusUnauthorized {
		t.Fatalf("invalid bearer token /api/me = %d, want 401", got)
	}

	// Secrets never appear in /api/me or /api/auth/mode responses.
	for _, rec := range []*httptest.ResponseRecorder{
		call("/api/me", defaultRoleToken),
		call("/api/auth/mode", ""),
	} {
		body := rec.Body.String()
		for _, secret := range []string{defaultRoleToken, explicitApprover, zeroRoleToken} {
			if bytes.Contains([]byte(body), []byte(secret)) {
				t.Fatalf("secret leaked in response body: %s", body)
			}
		}
	}
}

func TestConfigValidationFailsClosed(t *testing.T) {
	cases := []struct {
		name string
		cfg  AuthConfig
	}{
		{
			name: "invalid CIDR",
			cfg:  AuthConfig{TrustedProxyCIDRs: []string{"not-a-cidr/99"}},
		},
		{
			name: "invalid allowed origin",
			cfg:  AuthConfig{AllowedOrigins: []string{"ftp://bad.example.com"}},
		},
		{
			name: "proxy default role approver rejected",
			cfg: AuthConfig{
				Proxy: ProxyAuthConfig{Enabled: true, DefaultRole: domain.RoleApprover},
			},
		},
		{
			name: "local enabled without session secret",
			cfg: AuthConfig{
				Local: LocalAuthConfig{Enabled: true, PasswordHash: "scrypt$16384$8$1$MDEyMzQ1Njc4OWFiY2RlZg$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8"},
			},
		},
		{
			name: "local enabled with bad password hash",
			cfg: AuthConfig{
				SessionSecret: "s",
				Local:         LocalAuthConfig{Enabled: true, PasswordHash: "plaintext"},
			},
		},
		{
			name: "oidc browser login without session secret",
			cfg: AuthConfig{
				OIDC: &OIDCConfig{
					Issuer:      "https://auth.example.com",
					ClientID:    "ao-web",
					RedirectURL: "https://ao.example.com/api/auth/callback",
				},
			},
		},
		{
			name: "empty bearer token",
			cfg: AuthConfig{
				BearerTokens: []BearerTokenConfig{{Token: "   "}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewAuthenticator(tc.cfg); err == nil {
				t.Fatalf("expected NewAuthenticator error for %s, got nil", tc.name)
			}
		})
	}
}

func TestAllFourAuthModesCoexistSimultaneously(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	provider := newFakeOIDCProvider(t, func() time.Time { return now })
	hash, err := HashScryptPassword("local-dev-pw")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret:     "all-four-secret",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		Proxy: ProxyAuthConfig{
			Enabled:        true,
			ApproverGroups: []string{"approvers"},
		},
		OIDC: &OIDCConfig{
			Issuer:         provider.issuer(),
			ClientID:       "ao-web",
			DeviceClientID: "ao-cli",
			RedirectURL:    "https://ao.example.com/api/auth/callback",
			PlannerGroups:  []string{"eng"},
			HTTPClient:     provider.server.Client(),
		},
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: hash,
			TenantID:     testTenantID,
		},
		BearerTokens: []BearerTokenConfig{
			{Token: "static-op-token", Username: "automation", TenantID: testTenantID},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	h := NewAuthRouter(auth).Handler()

	// Mode 1: Authentik forward-auth
	rProxy := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	rProxy.RemoteAddr = "10.0.0.5:1234"
	rProxy.Header.Set("X-authentik-username", "alice")
	rProxy.Header.Set("X-authentik-groups", "approvers")
	rProxy.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, rProxy)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"authentik_proxy"`) {
		t.Fatalf("Mode 1 failed: %d %s", rec.Code, rec.Body.String())
	}

	// Mode 2: OIDC Device Flow Bearer JWT
	devJWT := provider.signES256(map[string]any{
		"iss": provider.issuer(), "sub": "cli-1", "preferred_username": "cli-user",
		"aud": "ao-cli", "groups": []string{"eng"}, "tenant_id": string(testTenantID),
		"iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
	})
	rOIDC := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	rOIDC.Header.Set("Authorization", "Bearer "+devJWT)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, rOIDC)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"oidc_device"`) {
		t.Fatalf("Mode 2 failed: %d %s", rec.Code, rec.Body.String())
	}

	// Mode 3: Local scrypt login + HMAC cookie
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, httptest.NewRequest(http.MethodPost, "/api/login", strings.NewReader(`{"password":"local-dev-pw"}`)))
	if loginRec.Code != http.StatusOK {
		t.Fatalf("Mode 3 login failed: %d %s", loginRec.Code, loginRec.Body.String())
	}
	rLocal := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	for _, c := range loginRec.Result().Cookies() {
		rLocal.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, rLocal)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"local_scrypt"`) {
		t.Fatalf("Mode 3 /api/me failed: %d %s", rec.Code, rec.Body.String())
	}

	// Mode 4: Static Bearer operator token
	rBearer := httptest.NewRequest(http.MethodGet, "/api/me", http.NoBody)
	rBearer.Header.Set("Authorization", "Bearer static-op-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, rBearer)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"bearer_token"`) {
		t.Fatalf("Mode 4 failed: %d %s", rec.Code, rec.Body.String())
	}

	// /api/auth/mode reports all enabled modes simultaneously.
	modeRec := httptest.NewRecorder()
	h.ServeHTTP(modeRec, httptest.NewRequest(http.MethodGet, "/api/auth/mode", http.NoBody))
	var modeResp authModeResponse
	if err := json.Unmarshal(modeRec.Body.Bytes(), &modeResp); err != nil {
		t.Fatalf("decode mode: %v", err)
	}
	if !modeResp.ProxyAuth || !modeResp.LocalAuth || !modeResp.BearerAuth || !modeResp.OIDCEnabled || len(modeResp.Modes) != 5 {
		t.Fatalf("expected all modes enabled in /api/auth/mode, got %+v", modeResp)
	}
}

func TestPrincipalFromContextFailClosed(t *testing.T) {
	if _, ok := PrincipalFromContext(t.Context()); ok {
		t.Fatalf("expected empty context to return ok=false")
	}
	unauthCtx := contextWithVerifiedPrincipal(t.Context(), domain.Principal{Username: "alice"}) // unsealed & missing AuthMethod
	if _, ok := PrincipalFromContext(unauthCtx); ok {
		t.Fatalf("expected unauthenticated principal in context to return ok=false")
	}
	forgedCtx := contextWithVerifiedPrincipal(t.Context(), domain.Principal{
		TenantID:   testTenantID,
		Username:   "admin",
		AuthMethod: domain.AuthMethodBearerToken,
		Roles:      []domain.Role{domain.RoleApprover},
	})
	if _, ok := PrincipalFromContext(forgedCtx); ok {
		t.Fatalf("expected unsealed raw domain.Principal struct literal to fail closed")
	}
	validCtx := authtest.ContextWithPrincipal(t.Context(), authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   testTenantID,
		Username:   "alice",
		AuthMethod: domain.AuthMethodAuthentikProxy,
		Roles:      []domain.Role{domain.RoleOperator},
	}))
	p, ok := PrincipalFromContext(validCtx)
	if !ok || p.Username != "alice" || !p.CanOperate() || !p.IsVerified() {
		t.Fatalf("expected valid verified principal from context, got %+v ok=%v", p, ok)
	}
}

func TestEnsureAuthenticatedRejectsUnsealedPrincipalLiteral(t *testing.T) {
	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{Token: "real-tok", TenantID: testTenantID, Username: "alice", Roles: []domain.Role{domain.RoleOperator}},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	protected := auth.Protect(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), RouteSecurityOptions{Role: domain.RoleApprover})

	// Even if a forged raw &domain.Principal struct literal is stuffed directly
	// into an evaluated authResult in context, ensureAuthenticated and
	// RequireAuthenticated MUST reject it fail-closed with 401.
	forged := &domain.Principal{
		TenantID:   testTenantID,
		Issuer:     TokenIssuer,
		Subject:    "admin",
		Username:   "admin",
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		AuthMethod: domain.AuthMethodBearerToken,
		AMR:        []string{"mfa", "hwk"},
	}
	if forged.IsVerified() || forged.IsAuthenticated() || forged.CanApprove() {
		t.Fatalf("expected raw struct literal to be unverified/unauthenticated")
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin", http.NoBody)
	req = req.WithContext(context.WithValue(req.Context(), authContextKey{}, authResult{
		evaluated: true,
		principal: *forged,
	}))
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("forged unsealed principal status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}

	// Direct resolveTenantContext call MUST also reject an unsealed Principal fail-closed.
	if _, status, code, _ := auth.resolveTenantContext(t.Context(), req, *forged, false); status != http.StatusUnauthorized || code != "unauthorized" {
		t.Fatalf("resolveTenantContext(forged) = (%d, %q), want (401, unauthorized)", status, code)
	}

	// Contrast with a properly sealed principal injected via authtest.
	verifiedReq := httptest.NewRequest(http.MethodGet, "/api/v1/admin", http.NoBody)
	verifiedReq = verifiedReq.WithContext(authtest.ContextWithPrincipal(
		verifiedReq.Context(),
		authtest.NewApproverWithMFA(testTenantID, "real-approver"),
	))
	rec = httptest.NewRecorder()
	protected.ServeHTTP(rec, verifiedReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("authtest verified principal status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}
