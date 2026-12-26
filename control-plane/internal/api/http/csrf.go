package apihttp

import (
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// RequireOrigin enforces CSRF and Origin validation for cookie-authenticated
// state-changing HTTP requests (POST, PUT, PATCH, DELETE) and WebSocket
// upgrades (e.g. WS /api/v1/acp).
//
// Explicit Authorization: Bearer requests are not blocked by browser CSRF
// checks. Requests authenticated via session cookie (or carrying a session
// cookie) and WebSocket upgrades with browser credentials must present a valid
// same-origin or allowlisted Origin (or Referer fallback on non-WS mutations).
func (a *Authenticator) RequireOrigin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = a.ensureAuthenticated(r)
		if errMsg := a.checkOrigin(r); errMsg != "" {
			writeError(w, http.StatusForbidden, "csrf_forbidden", errMsg)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *Authenticator) checkOrigin(r *http.Request) string {
	wsUpgrade := isWebSocketUpgrade(r)
	mutating := isMutatingMethod(r.Method)
	if !wsUpgrade && !mutating {
		return ""
	}

	res, _ := authResultFromContext(r.Context())

	// Non-cookie Bearer token auth (static operator token or OIDC/device JWT)
	// is immune to ambient browser cookie CSRF.
	if res.principal.IsAuthenticated() && !res.viaCookie {
		switch res.principal.AuthMethod {
		case domain.AuthMethodBearerToken, domain.AuthMethodOIDC, domain.AuthMethodOIDCDevice:
			return ""
		case domain.AuthMethodAuthentikProxy, domain.AuthMethodLocalScrypt:
			// Proxy-injected and local cookie/session auth remain subject to CSRF origin checks below.
		}
	}

	hasSessionCookie := false
	if c, err := r.Cookie(a.cfg.sessionCookieName); err == nil && strings.TrimSpace(c.Value) != "" {
		hasSessionCookie = true
	}

	isCookieAuth := res.viaCookie || hasSessionCookie
	isProxyAuth := res.principal.IsAuthenticated() && res.principal.AuthMethod == domain.AuthMethodAuthentikProxy

	if !isCookieAuth && !isProxyAuth {
		// For unauthenticated WebSocket upgrades, still reject explicit cross-origin
		// Origin headers fail-closed.
		if wsUpgrade {
			if rawOrigin := strings.TrimSpace(r.Header.Get("Origin")); rawOrigin != "" {
				if !a.isAllowedOrigin(r, rawOrigin) {
					return "cross-origin WebSocket upgrade rejected"
				}
			}
		}
		return ""
	}

	// Reject explicit Fetch Metadata cross-site markers.
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		return "cross-site request rejected"
	}

	rawOrigin := strings.TrimSpace(r.Header.Get("Origin"))
	if rawOrigin != "" {
		if !a.isAllowedOrigin(r, rawOrigin) {
			if wsUpgrade {
				return "cross-origin WebSocket upgrade rejected"
			}
			return "cross-origin request rejected"
		}
		return ""
	}

	// WebSocket upgrades carrying cookie or proxy browser credentials must send Origin.
	if wsUpgrade {
		return "missing Origin header on WebSocket upgrade"
	}

	// For non-WebSocket HTTP mutations, allow Referer fallback when Origin is absent.
	rawReferer := strings.TrimSpace(r.Header.Get("Referer"))
	if rawReferer != "" {
		if !a.isAllowedOrigin(r, rawReferer) {
			return "cross-origin Referer rejected"
		}
		return ""
	}

	// Cookie- and forward-auth-proxy-authenticated mutations with neither
	// Origin nor Referer fail closed to prevent ambient browser CSRF.
	if isCookieAuth || isProxyAuth {
		return "missing Origin or Referer header on browser-authenticated mutation"
	}

	return ""
}

func (a *Authenticator) isAllowedOrigin(r *http.Request, raw string) bool {
	norm, ok := normalizeOrigin(raw)
	if !ok {
		return false
	}
	if _, allowed := a.cfg.allowedOrigins[norm]; allowed {
		return true
	}
	expected, ok := a.expectedRequestOrigin(r)
	if !ok {
		return false
	}
	return norm == expected
}

func (a *Authenticator) expectedRequestOrigin(r *http.Request) (string, bool) {
	trustProxy := a.isTrustedProxyRequest(r)

	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if trustProxy {
		if fwdProto := firstForwardedValue(r.Header.Get("X-Forwarded-Proto")); fwdProto != "" {
			low := strings.ToLower(fwdProto)
			if low == "http" || low == "https" {
				scheme = low
			}
		}
	}

	host := strings.TrimSpace(r.Host)
	if trustProxy {
		if fwdHost := firstForwardedValue(r.Header.Get("X-Forwarded-Host")); fwdHost != "" {
			host = fwdHost
		}
	}
	if host == "" {
		return "", false
	}
	return normalizeOrigin(scheme + "://" + host)
}

func normalizeOrigin(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "null") {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	if u.Host == "" || u.User != nil {
		return "", false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", false
	}
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		return scheme + "://" + net.JoinHostPort(host, port), true
	}
	if strings.Contains(host, ":") {
		return scheme + "://[" + host + "]", true
	}
	return scheme + "://" + host, true
}

func firstForwardedValue(raw string) string {
	first, _, _ := strings.Cut(raw, ",")
	return strings.TrimSpace(first)
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func isWebSocketUpgrade(r *http.Request) bool {
	return headerContainsToken(r.Header.Values("Connection"), "upgrade") &&
		headerContainsToken(r.Header.Values("Upgrade"), "websocket")
}

func headerContainsToken(values []string, token string) bool {
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}
