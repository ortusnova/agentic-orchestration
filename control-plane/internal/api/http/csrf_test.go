package apihttp

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestCSRFOriginValidationForCookieMutationsAndWebSockets(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	hash, err := HashScryptPassword("pw")
	if err != nil {
		t.Fatalf("HashScryptPassword: %v", err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret:     "csrf-test-secret",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.0.0.0/8"},
		AllowedOrigins:    []string{"https://console.example.com"},
		Local: LocalAuthConfig{
			Enabled:      true,
			PasswordHash: hash,
			TenantID:     testTenantID,
		},
		BearerTokens: []BearerTokenConfig{
			{Token: "cli-bearer-token", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator, domain.RolePlanner}},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	sessToken, err := auth.signer.issueSession(authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		Issuer:     LocalIssuer,
		Subject:    "operator",
		Username:   "operator",
		TenantID:   testTenantID,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
		AuthMethod: domain.AuthMethodLocalScrypt,
	}))
	if err != nil {
		t.Fatalf("issueSession: %v", err)
	}
	sessCookie := &http.Cookie{Name: DefaultSessionCookieName, Value: sessToken}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	protected := auth.Authenticate(auth.RequireOrigin(auth.RequireOperator(okHandler)))

	t.Run("safe GET with cookie allowed without Origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200", rec.Code)
		}
	})

	t.Run("same-origin cookie POST allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.Header.Set("Origin", "http://ao.example.com")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("same-origin POST status = %d, want 200", rec.Code)
		}
	})

	t.Run("allowlisted Origin cookie POST allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPatch, "http://ao.example.com/api/v1/stories/1", http.NoBody)
		req.Header.Set("Origin", "https://console.example.com:443")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("allowlisted Origin PATCH status = %d, want 200", rec.Code)
		}
	})

	t.Run("same-origin Referer fallback allowed on HTTP mutation", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodDelete, "http://ao.example.com/api/v1/sessions/1", http.NoBody)
		req.Header.Set("Referer", "http://ao.example.com/#/sessions/1")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("same-origin Referer DELETE status = %d, want 200", rec.Code)
		}
	})

	t.Run("cross-origin cookie POST rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.Header.Set("Origin", "https://evil.example.com")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `"csrf_forbidden"`) {
			t.Fatalf("cross-origin POST = %d %s, want 403 csrf_forbidden", rec.Code, rec.Body.String())
		}
	})

	t.Run("Origin null cookie POST rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.Header.Set("Origin", "null")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("Origin null POST status = %d, want 403", rec.Code)
		}
	})

	t.Run("missing Origin and Referer on cookie POST rejected with 403", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("missing Origin cookie POST status = %d, want 403", rec.Code)
		}
	})

	t.Run("trusted proxy X-Forwarded-Proto and X-Forwarded-Host match Origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8793/api/v1/stories", http.NoBody)
		req.RemoteAddr = "10.10.0.2:41234"
		req.Header.Set("X-Forwarded-Proto", "https")
		req.Header.Set("X-Forwarded-Host", "ao.internal.example")
		req.Header.Set("Origin", "https://ao.internal.example")
		req.AddCookie(sessCookie)
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("trusted proxy forwarded origin POST status = %d, body = %s", rec.Code, rec.Body.String())
		}

		// Untrusted peer spoofing X-Forwarded-Host is NOT trusted -> 403!
		spoof := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8793/api/v1/stories", http.NoBody)
		spoof.RemoteAddr = "198.51.100.22:41234"
		spoof.Header.Set("X-Forwarded-Proto", "https")
		spoof.Header.Set("X-Forwarded-Host", "evil.example")
		spoof.Header.Set("Origin", "https://evil.example")
		spoof.AddCookie(sessCookie)
		rec = httptest.NewRecorder()
		protected.ServeHTTP(rec, spoof)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("untrusted X-Forwarded-Host spoof status = %d, want 403", rec.Code)
		}
	})

	t.Run("WebSocket upgrade enforces Origin for cookie auth and allows Bearer auth", func(t *testing.T) {
		makeWS := func() *http.Request {
			r := httptest.NewRequest(http.MethodGet, "http://ao.example.com/api/v1/acp", http.NoBody)
			r.Header.Set("Connection", "keep-alive, Upgrade")
			r.Header.Set("Upgrade", "websocket")
			return r
		}

		// Cookie WS with same-origin Origin -> 200.
		rOK := makeWS()
		rOK.AddCookie(sessCookie)
		rOK.Header.Set("Origin", "http://ao.example.com")
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, rOK)
		if rec.Code != http.StatusOK {
			t.Fatalf("same-origin cookie WS status = %d, want 200", rec.Code)
		}

		// Cookie WS with cross-origin Origin -> 403.
		rCross := makeWS()
		rCross.AddCookie(sessCookie)
		rCross.Header.Set("Origin", "https://evil.example")
		rec = httptest.NewRecorder()
		protected.ServeHTTP(rec, rCross)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("cross-origin cookie WS status = %d, want 403", rec.Code)
		}

		// Cookie WS with missing Origin -> 403 (even if Referer is set).
		rNoOrigin := makeWS()
		rNoOrigin.AddCookie(sessCookie)
		rNoOrigin.Header.Set("Referer", "http://ao.example.com/")
		rec = httptest.NewRecorder()
		protected.ServeHTTP(rec, rNoOrigin)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("missing-Origin cookie WS status = %d, want 403", rec.Code)
		}

		// Bearer-token WS (e.g. `ao acp-proxy`) without Origin -> 200.
		rBearer := makeWS()
		rBearer.Header.Set("Authorization", "Bearer cli-bearer-token")
		rec = httptest.NewRecorder()
		protected.ServeHTTP(rec, rBearer)
		if rec.Code != http.StatusOK {
			t.Fatalf("Bearer WS status = %d, want 200", rec.Code)
		}
	})

	t.Run("proxy-auth WebSocket and Sec-Fetch-Site cross-site rejected", func(t *testing.T) {
		proxyAuth, err := NewAuthenticator(AuthConfig{
			TrustProxyHeaders: true,
			TrustedProxyCIDRs: []string{"10.0.0.0/8"},
			Proxy: ProxyAuthConfig{
				Enabled:        true,
				OperatorGroups: []string{"operators"},
			},
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		h := proxyAuth.Authenticate(proxyAuth.RequireOrigin(proxyAuth.RequireOperator(okHandler)))

		// Proxy WS without Origin -> 403.
		wsNoOrigin := httptest.NewRequest(http.MethodGet, "http://ao.example.com/api/v1/acp", http.NoBody)
		wsNoOrigin.RemoteAddr = "10.0.0.10:1234"
		wsNoOrigin.Header.Set("Connection", "Upgrade")
		wsNoOrigin.Header.Set("Upgrade", "websocket")
		wsNoOrigin.Header.Set("X-authentik-username", "alice")
		wsNoOrigin.Header.Set("X-authentik-groups", "operators")
		wsNoOrigin.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, wsNoOrigin)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("proxy WS missing Origin status = %d, want 403", rec.Code)
		}

		// Proxy WS with matching Origin -> 200.
		wsOK := wsNoOrigin.Clone(wsNoOrigin.Context())
		wsOK.Header.Set("Origin", "http://ao.example.com")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, wsOK)
		if rec.Code != http.StatusOK {
			t.Fatalf("proxy WS same-origin status = %d, want 200", rec.Code)
		}

		// Proxy POST with Sec-Fetch-Site: cross-site -> 403.
		crossPost := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		crossPost.RemoteAddr = "10.0.0.10:1234"
		crossPost.Header.Set("X-authentik-username", "alice")
		crossPost.Header.Set("X-authentik-groups", "operators")
		crossPost.Header.Set(DefaultProxyTenantIDHeader, string(testTenantID))
		crossPost.Header.Set("Sec-Fetch-Site", "cross-site")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, crossPost)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("proxy POST Sec-Fetch-Site cross-site status = %d, want 403", rec.Code)
		}
	})

	t.Run("Bearer-token POST without Origin is allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://ao.example.com/api/v1/stories", http.NoBody)
		req.Header.Set("Authorization", "Bearer cli-bearer-token")
		rec := httptest.NewRecorder()
		protected.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Bearer POST without Origin status = %d, want 200", rec.Code)
		}
	})
}
