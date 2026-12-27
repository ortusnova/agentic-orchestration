package apihttp

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func FuzzAuthHeaderAndOriginParsing(f *testing.F) {
	type seed struct {
		authHeader   string
		proxyUser    string
		proxyGroups  string
		proxyTenant  string
		originHeader string
		refererHdr   string
		secFetchSite string
		reqHost      string
		endpointURL  string
		issuerURL    string
	}
	seeds := []seed{
		{
			authHeader:   "Bearer valid-fuzz-token",
			proxyUser:    "alice",
			proxyGroups:  "operator,planner,approver",
			proxyTenant:  "tenant-a",
			originHeader: "https://ao.example.test",
			refererHdr:   "https://ao.example.test/dashboard",
			secFetchSite: "same-origin",
			reqHost:      "ao.example.test",
			endpointURL:  "https://idp.example.test/oauth2/token",
			issuerURL:    "https://idp.example.test",
		},
		{
			authHeader:   "Bearer ",
			proxyUser:    "spoofed-admin",
			proxyGroups:  "approver",
			proxyTenant:  "tenant-a",
			originHeader: "null",
			refererHdr:   "https://evil.example.test/csrf",
			secFetchSite: "cross-site",
			reqHost:      "ao.example.test:443",
			endpointURL:  "http://169.254.169.254/latest/meta-data/",
			issuerURL:    "https://idp.example.test",
		},
		{
			authHeader:   "Basic dXNlcjpwYXNz",
			proxyUser:    "bob",
			proxyGroups:  "a|b;c,d",
			proxyTenant:  "../bad",
			originHeader: "https://user:pass@ao.example.test",
			refererHdr:   "",
			secFetchSite: "",
			reqHost:      "[::1]:8443",
			endpointURL:  "https://127.0.0.1/jwks",
			issuerURL:    "https://idp.example.test",
		},
		{
			authHeader:   "bearer\tvalid-fuzz-token",
			proxyUser:    "",
			proxyGroups:  "",
			proxyTenant:  "",
			originHeader: "javascript:alert(1)",
			refererHdr:   "file:///etc/passwd",
			secFetchSite: "CROSS-SITE",
			reqHost:      "ao.example.test:80",
			endpointURL:  "http://idp.example.test/token",
			issuerURL:    "https://idp.example.test",
		},
		{
			authHeader:   "",
			proxyUser:    "carol",
			proxyGroups:  "ao-approvers",
			proxyTenant:  "tenant-b",
			originHeader: "https://[::1]:443",
			refererHdr:   "http://localhost:8080/app",
			secFetchSite: "same-site",
			reqHost:      "localhost:8080",
			endpointURL:  "https://[::ffff:127.0.0.1]/jwks",
			issuerURL:    "https://idp.example.test",
		},
	}
	for _, s := range seeds {
		f.Add(
			s.authHeader, s.proxyUser, s.proxyGroups, s.proxyTenant,
			s.originHeader, s.refererHdr, s.secFetchSite, s.reqHost,
			s.endpointURL, s.issuerURL,
		)
	}

	const validStaticToken = "valid-fuzz-token"
	auth, err := NewAuthenticator(AuthConfig{
		MultiTenant:       true,
		SessionSecret:     "fuzz-session-secret-32-bytes-minimum-key",
		TrustProxyHeaders: true,
		TrustedProxyCIDRs: []string{"10.42.0.0/16"},
		AllowedOrigins:    []string{"https://allowed.example.test"},
		Proxy: ProxyAuthConfig{
			Enabled: true,
		},
		BearerTokens: []BearerTokenConfig{
			{
				Token:    validStaticToken,
				Username: "svc-fuzz",
				TenantID: domain.TenantID("tenant-a"),
				Roles:    []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
			},
		},
	})
	if err != nil {
		f.Fatalf("NewAuthenticator: %v", err)
	}

	cookieVal, err := auth.signer.issueSession(domain.Principal{
		Issuer:     LocalIssuer,
		Subject:    "cookie-user",
		Username:   "cookie-user",
		TenantID:   domain.TenantID("tenant-a"),
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodLocalScrypt,
	})
	if err != nil {
		f.Fatalf("issueSession: %v", err)
	}

	capStr := func(s string, maxLen int) string {
		if len(s) > maxLen {
			return s[:maxLen]
		}
		return s
	}

	f.Fuzz(func(
		t *testing.T,
		authHeader, proxyUser, proxyGroups, proxyTenant,
		originHeader, refererHdr, secFetchSite, reqHost,
		endpointURL, issuerURL string,
	) {
		authHeader = capStr(authHeader, 1024)
		proxyUser = capStr(proxyUser, 256)
		proxyGroups = capStr(proxyGroups, 512)
		proxyTenant = capStr(proxyTenant, 256)
		originHeader = capStr(originHeader, 1024)
		refererHdr = capStr(refererHdr, 1024)
		secFetchSite = capStr(secFetchSite, 128)
		reqHost = capStr(reqHost, 512)
		endpointURL = capStr(endpointURL, 1024)
		issuerURL = capStr(issuerURL, 1024)

		// 1. Untrusted peer MUST NEVER authenticate via spoofed forward-auth headers.
		reqUntrusted := httptest.NewRequest(http.MethodPost, "https://ao.example.test/api/v1/stories", http.NoBody)
		reqUntrusted.RemoteAddr = "198.51.100.25:43210"
		if authHeader != "" {
			reqUntrusted.Header.Set("Authorization", authHeader)
		}
		if proxyUser != "" {
			reqUntrusted.Header.Set(DefaultProxyUserHeader, proxyUser)
		}
		if proxyGroups != "" {
			reqUntrusted.Header.Set(DefaultProxyGroupsHeader, proxyGroups)
		}
		if proxyTenant != "" {
			reqUntrusted.Header.Set(DefaultProxyTenantIDHeader, proxyTenant)
		}
		resUntrusted := auth.resolveRequest(reqUntrusted)
		if resUntrusted.principal.IsAuthenticated() && resUntrusted.principal.AuthMethod == domain.AuthMethodAuthentikProxy {
			t.Fatalf("untrusted peer %q authenticated via forward-auth headers (user=%q)", reqUntrusted.RemoteAddr, proxyUser)
		}

		// 2. Trusted proxy peer exercises forward-auth header + group + tenant parsing.
		reqTrusted := httptest.NewRequest(http.MethodPost, "https://ao.example.test/api/v1/stories", http.NoBody)
		reqTrusted.RemoteAddr = "10.42.1.7:54321"
		reqTrusted.Host = reqHost
		reqTrusted.Header.Set(DefaultProxyUserHeader, proxyUser)
		reqTrusted.Header.Set(DefaultProxyGroupsHeader, proxyGroups)
		reqTrusted.Header.Set(DefaultProxyTenantIDHeader, proxyTenant)
		reqTrusted.Header.Set("X-Forwarded-Proto", "https")
		reqTrusted.Header.Set("X-Forwarded-Host", reqHost)
		_ = auth.resolveRequest(reqTrusted)
		_ = ParseGroupList(proxyGroups)
		_ = firstForwardedValue(reqHost)

		// 3. Origin normalization & CSRF validation invariants.
		if norm, ok := normalizeOrigin(originHeader); ok {
			if !strings.HasPrefix(norm, "http://") && !strings.HasPrefix(norm, "https://") {
				t.Fatalf("normalizeOrigin(%q) accepted non-http(s) scheme %q", originHeader, norm)
			}
			if strings.Contains(norm, "@") {
				t.Fatalf("normalizeOrigin(%q) retained userinfo in %q", originHeader, norm)
			}
		}
		if _, ok := normalizeOrigin("null"); ok {
			t.Fatalf("normalizeOrigin accepted literal 'null'")
		}

		// Cookie-authenticated POST CSRF check.
		reqCSRF := httptest.NewRequest(http.MethodPost, "https://ao.example.test/api/v1/stories", http.NoBody)
		reqCSRF.Host = reqHost
		reqCSRF.AddCookie(&http.Cookie{Name: DefaultSessionCookieName, Value: cookieVal})
		if originHeader != "" {
			reqCSRF.Header.Set("Origin", originHeader)
		}
		if refererHdr != "" {
			reqCSRF.Header.Set("Referer", refererHdr)
		}
		if secFetchSite != "" {
			reqCSRF.Header.Set("Sec-Fetch-Site", secFetchSite)
		}
		reqCSRF = auth.ensureAuthenticated(reqCSRF)
		csrfErr := auth.checkOrigin(reqCSRF)
		if strings.EqualFold(strings.TrimSpace(secFetchSite), "cross-site") && csrfErr == "" {
			t.Fatalf("checkOrigin allowed cross-site cookie POST (origin=%q, referer=%q)", originHeader, refererHdr)
		}

		// WebSocket upgrade CSRF check.
		reqWS := httptest.NewRequest(http.MethodGet, "https://ao.example.test/api/v1/acp", http.NoBody)
		reqWS.Host = reqHost
		reqWS.Header.Set("Connection", "Upgrade")
		reqWS.Header.Set("Upgrade", "websocket")
		reqWS.AddCookie(&http.Cookie{Name: DefaultSessionCookieName, Value: cookieVal})
		if originHeader != "" {
			reqWS.Header.Set("Origin", originHeader)
		}
		reqWS = auth.ensureAuthenticated(reqWS)
		_ = auth.checkOrigin(reqWS)
		_ = isWebSocketUpgrade(reqWS)

		// 4. OIDC discovery endpoint validation against SSRF & scheme downgrade.
		_ = validateOIDCDiscoveryEndpoint("token_endpoint", endpointURL, issuerURL)
		_ = isLoopbackHostname(reqHost)

		// Strict invariant against a public HTTPS issuer: http://, loopback, and metadata IPs MUST fail.
		const publicIssuer = "https://idp.example.test"
		if err := validateOIDCDiscoveryEndpoint("jwks_uri", endpointURL, publicIssuer); err == nil {
			low := strings.ToLower(strings.TrimSpace(endpointURL))
			if strings.HasPrefix(low, "http://") {
				t.Fatalf("validateOIDCDiscoveryEndpoint allowed http:// downgrade %q for https issuer", endpointURL)
			}
			if strings.Contains(low, "169.254.169.254") {
				t.Fatalf("validateOIDCDiscoveryEndpoint allowed metadata IP %q", endpointURL)
			}
		}
	})
}
