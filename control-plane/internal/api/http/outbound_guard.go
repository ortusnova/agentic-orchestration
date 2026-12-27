package apihttp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

var (
	errOutboundRedirectBlocked = errors.New("outbound HTTP redirects are disabled")
	cgnatPrefix                = netip.MustParsePrefix("100.64.0.0/10")
	thisNetworkPrefix          = netip.MustParsePrefix("0.0.0.0/8")
	reservedIPv4Prefix         = netip.MustParsePrefix("240.0.0.0/4")
	nat64Prefix                = netip.MustParsePrefix("64:ff9b::/96")
)

func blockOutboundRedirects(_ *http.Request, _ []*http.Request) error {
	return errOutboundRedirectBlocked
}

func isBlockedOutboundIP(addr netip.Addr, allowLoopback bool) bool {
	if !addr.IsValid() {
		return true
	}
	ip := addr.Unmap()
	if ip.IsLoopback() {
		return !allowLoopback
	}
	if ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() ||
		cgnatPrefix.Contains(ip) ||
		thisNetworkPrefix.Contains(ip) ||
		reservedIPv4Prefix.Contains(ip) ||
		nat64Prefix.Contains(ip) {
		return true
	}
	return false
}

func isLoopbackHostname(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return ip.Unmap().IsLoopback()
	}
	return false
}

// newSSRFGuardedHTTPClient returns an *http.Client that enforces TLS 1.2+,
// post-DNS IP filtering in DialContext (preventing DNS rebinding against
// loopback/RFC1918/link-local/metadata/CGNAT addresses), and disables HTTP
// redirects to prevent credential leakage and redirect-based SSRF.
func newSSRFGuardedHTTPClient(timeout time.Duration, allowLoopback bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	tr := &http.Transport{
		Proxy:                 nil, // Never allow ambient HTTP_PROXY to bypass destination IP filtering.
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, fmt.Errorf("invalid dial address %q: %w", address, err)
			}
			ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IP addresses resolved for host %q", host)
			}
			var allowed []netip.Addr
			for _, ip := range ips {
				if isBlockedOutboundIP(ip, allowLoopback) {
					return nil, fmt.Errorf("outbound connection to blocked IP %s (%s) refused", ip.Unmap().String(), host)
				}
				allowed = append(allowed, ip.Unmap())
			}
			var lastErr error
			for _, ip := range allowed {
				conn, dErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
				if dErr == nil {
					return conn, nil
				}
				lastErr = dErr
			}
			return nil, lastErr
		},
	}
	return &http.Client{
		Timeout:       timeout,
		Transport:     tr,
		CheckRedirect: blockOutboundRedirects,
	}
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

	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u.Hostname()), "."))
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
