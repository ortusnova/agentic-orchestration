package apihttp

import (
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

func blockOutboundRedirects(req *http.Request, via []*http.Request) error {
	return httpx.RejectRedirect(req, via)
}

func isBlockedOutboundIP(addr netip.Addr, allowLoopback bool) bool {
	return httpx.CheckIPAllowed(addr, httpx.OutboundPolicy{
		AllowLoopback: allowLoopback,
	}) != nil
}

func isLoopbackHostname(host string) bool {
	h := strings.ToLower(strings.TrimRight(strings.TrimSpace(host), "."))
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil && ip.Zone() == "" {
		return ip.Unmap().IsLoopback()
	}
	return false
}

// newSSRFGuardedHTTPClient delegates to pkg/httpx.NewOutboundClient so all
// outbound HTTP calls share one canonical SSRF, TLS 1.2+, and redirect policy.
func newSSRFGuardedHTTPClient(timeout time.Duration, allowLoopback bool) *http.Client {
	return httpx.NewOutboundClient(httpx.OutboundPolicy{
		AllowLoopback: allowLoopback,
		RedirectMode:  httpx.RedirectReject,
		Timeout:       timeout,
	})
}

// newOIDCHTTPClient returns an SSRF-guarded HTTP client for an operator-configured
// OIDC issuer. When the operator explicitly configures a local/cluster-internal
// issuer (e.g., dex.localhost rewritten to a Kubernetes ClusterIP or *.svc),
// RFC1918 private networks are permitted while cloud metadata (169.254.169.254),
// link-local, unspecified, multicast, IPv6 transition ranges, and redirects remain
// strictly blocked.
func newOIDCHTTPClient(timeout time.Duration, issuerURL *url.URL) *http.Client {
	host := ""
	if issuerURL != nil {
		host = issuerURL.Hostname()
	}
	isLocal := isLoopbackHostname(host)
	return httpx.NewOutboundClient(httpx.OutboundPolicy{
		AllowLoopback:        isLocal,
		AllowPrivateNetworks: isLocal || httpx.IsClusterInternalHost(host),
		RedirectMode:         httpx.RedirectReject,
		Timeout:              timeout,
	})
}

// hardenInjectedHTTPClient returns a shallow clone of client with
// CheckRedirect set to blockOutboundRedirects if the caller left it nil.
func hardenInjectedHTTPClient(client *http.Client) *http.Client {
	if client == nil {
		return nil
	}
	cloned := *client
	if cloned.CheckRedirect == nil {
		cloned.CheckRedirect = blockOutboundRedirects
	}
	return &cloned
}

// validateOIDCDiscoveryEndpoint validates an OIDC discovery endpoint URL
// (such as token_endpoint or jwks_uri) against the configured issuer URL to
// prevent scheme downgrade, credential-bearing URLs, and SSRF into internal
// private/link-local/metadata/loopback addresses.
func validateOIDCDiscoveryEndpoint(name, rawEndpoint, issuerRaw string) error {
	trimmed := strings.TrimSpace(rawEndpoint)
	if trimmed == "" {
		return fmt.Errorf("oidc discovery missing %s", name)
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return fmt.Errorf("oidc discovery invalid %s", name)
	}
	if u.User != nil {
		return fmt.Errorf("oidc discovery %s must not contain userinfo", name)
	}
	issuerURL, err := url.Parse(strings.TrimSpace(issuerRaw))
	if err != nil || issuerURL.Host == "" {
		return errors.New("oidc issuer URL is invalid")
	}

	issuerIsLoopback := isLoopbackHostname(issuerURL.Hostname())
	switch u.Scheme {
	case "https":
		// Allowed for any issuer.
	case "http":
		// Plaintext HTTP endpoints are only permitted when the configured issuer
		// itself uses http:// on the exact same host (local dev/tests).
		if issuerURL.Scheme != "http" || !strings.EqualFold(u.Host, issuerURL.Host) {
			return fmt.Errorf("oidc discovery %s must use https", name)
		}
	default:
		return fmt.Errorf("oidc discovery %s has unsupported scheme %q", name, u.Scheme)
	}

	host := strings.ToLower(strings.TrimRight(strings.TrimSpace(u.Hostname()), "."))
	if host == "" {
		return fmt.Errorf("oidc discovery %s missing host", name)
	}
	if (host == "localhost" || strings.HasSuffix(host, ".localhost")) && !issuerIsLoopback {
		return fmt.Errorf("oidc discovery %s targets disallowed loopback host", name)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if isBlockedOutboundIP(ip, issuerIsLoopback) {
			return fmt.Errorf("oidc discovery %s targets disallowed IP address", name)
		}
	}
	return nil
}
