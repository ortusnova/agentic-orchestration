// Package httpx provides hardened Go standard-library HTTP client, server,
// and bounded JSON decoding primitives with post-DNS SSRF IP filtering,
// explicit redirect controls, TLS 1.2+ defaults, and safe server timeouts.
package httpx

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
	"syscall"
	"time"
)

const (
	// DefaultDialTimeout is the default TCP dial timeout for outbound HTTP transports.
	DefaultDialTimeout = 10 * time.Second
	// DefaultKeepAlive is the default TCP keep-alive interval for outbound HTTP transports.
	DefaultKeepAlive = 30 * time.Second
	// DefaultTLSHandshakeTimeout is the default TLS handshake timeout.
	DefaultTLSHandshakeTimeout = 10 * time.Second
	// DefaultResponseHeaderTimeout is the default timeout awaiting upstream response headers.
	DefaultResponseHeaderTimeout = 30 * time.Second
	// DefaultIdleConnTimeout is the default idle keep-alive connection timeout.
	DefaultIdleConnTimeout = 60 * time.Second
	// DefaultExpectContinueTimeout is the default 100-continue wait timeout.
	DefaultExpectContinueTimeout = 1 * time.Second
	// DefaultMaxIdleConns is the default total idle connection pool size.
	DefaultMaxIdleConns = 100
	// DefaultMaxIdleConnsPerHost is the default per-host idle connection pool size.
	DefaultMaxIdleConnsPerHost = 16
	// DefaultClientTimeout is the default overall request timeout for NewOutboundClient.
	DefaultClientTimeout = 30 * time.Second
	// DefaultMaxRedirects is the maximum redirect hops permitted under RedirectSameOrigin.
	DefaultMaxRedirects = 5
)

var (
	// ErrBlockedIP is returned when a resolved or literal destination IP is
	// forbidden by OutboundPolicy (SSRF protection).
	ErrBlockedIP = errors.New("httpx: destination IP is blocked by outbound policy")
	// ErrDisallowedHost is returned when a destination host is not in AllowedHosts.
	ErrDisallowedHost = errors.New("httpx: destination host is not in allowlist")
	// ErrRedirectBlocked is returned when an upstream HTTP redirect is refused.
	ErrRedirectBlocked = errors.New("httpx: redirect blocked by outbound policy")
	// ErrInvalidURL is returned when an outbound URL is malformed or unsafe.
	ErrInvalidURL = errors.New("httpx: invalid outbound URL")
)

var (
	prefixUnspecifiedV4 = netip.MustParsePrefix("0.0.0.0/8")
	prefixLoopbackV4    = netip.MustParsePrefix("127.0.0.0/8")
	prefixPrivate10     = netip.MustParsePrefix("10.0.0.0/8")
	prefixPrivate172    = netip.MustParsePrefix("172.16.0.0/12")
	prefixPrivate192    = netip.MustParsePrefix("192.168.0.0/16")
	prefixCGNAT         = netip.MustParsePrefix("100.64.0.0/10")
	prefixLinkLocalV4   = netip.MustParsePrefix("169.254.0.0/16")
	prefixMulticastV4   = netip.MustParsePrefix("224.0.0.0/4")
	prefixBroadcastV4   = netip.MustParsePrefix("255.255.255.255/32")
	prefixLinkLocalV6   = netip.MustParsePrefix("fe80::/10")
	prefixULAV6         = netip.MustParsePrefix("fc00::/7")
	prefixMulticastV6   = netip.MustParsePrefix("ff00::/8")

	clusterInternalSuffixes = []string{
		".svc.cluster.local",
		".pod.cluster.local",
		".svc",
		".internal",
	}
)

// RedirectMode configures how outbound HTTP clients handle 3xx redirects.
type RedirectMode int

const (
	// RedirectReject refuses all HTTP redirects fail-closed (default).
	RedirectReject RedirectMode = iota
	// RedirectSameOrigin permits bounded redirects strictly to the exact same
	// scheme and host (case-insensitive) without embedded userinfo.
	RedirectSameOrigin
	// RedirectUseLastResponse returns the 3xx response directly to the caller
	// via http.ErrUseLastResponse without following it.
	RedirectUseLastResponse
)

// IPResolver resolves hostnames to IP addresses for post-DNS SSRF validation.
// *net.Resolver satisfies this interface.
type IPResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// OutboundPolicy controls post-DNS IP filtering, redirect handling, TLS, and
// timeouts for outbound HTTP transports and clients.
type OutboundPolicy struct {
	// AllowPrivateNetworks permits RFC1918 (10/8, 172.16/12, 192.168/16),
	// CGNAT (100.64/10), and IPv6 ULA (fc00::/7) strictly for verified
	// cluster-internal services (e.g., K8s API, OpenObserve, OpenBao, MinIO).
	// Link-local/cloud metadata (169.254/16, fe80::/10), unspecified (0.0.0.0/8, ::),
	// broadcast, and multicast remain ALWAYS blocked.
	AllowPrivateNetworks bool
	// AllowLoopback permits 127.0.0.0/8 and ::1. Must remain false in production
	// unless explicitly required for verified local-box services or loopback tests.
	AllowLoopback bool
	// AllowedHosts optionally restricts outbound connections to exact hostnames,
	// host:port pairs, or leading-dot DNS suffixes (e.g. ".example.com").
	AllowedHosts []string
	// RedirectMode controls 3xx redirect behavior when CheckRedirect is nil.
	// Defaults to RedirectReject.
	RedirectMode RedirectMode
	// MaxRedirects bounds RedirectSameOrigin hops (defaults to DefaultMaxRedirects).
	MaxRedirects int
	// CheckRedirect optionally overrides RedirectMode with a custom policy.
	CheckRedirect func(req *http.Request, via []*http.Request) error
	// TLSConfig optionally supplies custom TLS settings (e.g. RootCAs).
	// MinVersion is always clamped to at least tls.VersionTLS12.
	TLSConfig *tls.Config
	// ProxyFromEnv enables http.ProxyFromEnvironment. Defaults to false (Proxy: nil)
	// so ambient proxy variables cannot hijack internal/credentialed requests.
	ProxyFromEnv bool
	// DisableCompression sets http.Transport.DisableCompression.
	DisableCompression bool
	// DialTimeout bounds TCP connection establishment (defaults to DefaultDialTimeout).
	DialTimeout time.Duration
	// KeepAlive sets TCP keep-alive interval (defaults to DefaultKeepAlive).
	KeepAlive time.Duration
	// TLSHandshakeTimeout bounds TLS handshakes (defaults to DefaultTLSHandshakeTimeout).
	TLSHandshakeTimeout time.Duration
	// ResponseHeaderTimeout bounds waiting for response headers.
	// Zero uses DefaultResponseHeaderTimeout; negative disables the header timeout.
	ResponseHeaderTimeout time.Duration
	// IdleConnTimeout bounds idle keep-alive connections (defaults to DefaultIdleConnTimeout).
	IdleConnTimeout time.Duration
	// ExpectContinueTimeout bounds 100-continue waits (defaults to DefaultExpectContinueTimeout).
	ExpectContinueTimeout time.Duration
	// MaxIdleConns bounds total pooled idle connections (defaults to DefaultMaxIdleConns).
	MaxIdleConns int
	// MaxIdleConnsPerHost bounds per-host pooled idle connections (defaults to DefaultMaxIdleConnsPerHost).
	MaxIdleConnsPerHost int
	// Timeout sets http.Client.Timeout for NewOutboundClient.
	// Zero uses DefaultClientTimeout; negative sets Timeout = 0 (for streaming clients).
	Timeout time.Duration
	// Resolver overrides net.DefaultResolver for DNS resolution (primarily for tests).
	Resolver IPResolver
}

// ValidateOutboundURL parses rawURL and rejects non-http(s) schemes, HTTP when
// allowHTTP is false, empty hostnames, embedded userinfo credentials, and fragments.
func ValidateOutboundURL(rawURL string, allowHTTP bool) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty URL", ErrInvalidURL)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && (!allowHTTP || scheme != "http") {
		if allowHTTP {
			return nil, fmt.Errorf("%w: scheme %q must be http or https", ErrInvalidURL, u.Scheme)
		}
		return nil, fmt.Errorf("%w: scheme %q must be https", ErrInvalidURL, u.Scheme)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return nil, fmt.Errorf("%w: missing host", ErrInvalidURL)
	}
	if u.User != nil {
		return nil, fmt.Errorf("%w: embedded URL credentials are forbidden", ErrInvalidURL)
	}
	if u.Fragment != "" {
		return nil, fmt.Errorf("%w: URL fragment is forbidden", ErrInvalidURL)
	}
	return u, nil
}

// IsClusterInternalHost reports whether host ends with a standard
// cluster-internal DNS suffix (.svc, .svc.cluster.local, .pod.cluster.local, .internal).
func IsClusterInternalHost(host string) bool {
	norm := normalizeHost(host)
	if norm == "" {
		return false
	}
	for _, sfx := range clusterInternalSuffixes {
		if strings.HasSuffix(norm, sfx) && len(norm) > len(sfx) {
			return true
		}
	}
	return false
}

// HostAllowed reports whether host (and optional port) matches at least one entry
// in allowlist. Entries may be exact hostnames ("api.example.com"), host:port
// pairs ("127.0.0.1:8080"), or leading-dot DNS suffixes (".example.com").
func HostAllowed(host, port string, allowlist []string) bool {
	normHost := normalizeHost(host)
	if normHost == "" || len(allowlist) == 0 {
		return false
	}
	normPort := strings.TrimSpace(port)
	for _, rawEntry := range allowlist {
		entry := strings.ToLower(strings.TrimSpace(rawEntry))
		if entry == "" {
			continue
		}
		if strings.HasPrefix(entry, ".") {
			suffix := strings.TrimRight(entry, ".")
			if suffix != "" && strings.HasSuffix(normHost, suffix) && len(normHost) > len(suffix) {
				return true
			}
			continue
		}
		if eh, ep, err := net.SplitHostPort(entry); err == nil {
			if normalizeHost(eh) == normHost && strings.TrimSpace(ep) == normPort {
				return true
			}
			continue
		}
		if normalizeHost(entry) == normHost {
			return true
		}
	}
	return false
}

func normalizeHost(host string) string {
	h := strings.TrimSpace(host)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	return strings.ToLower(strings.TrimSuffix(h, "."))
}

// CheckIPAllowed validates addr against policy's SSRF IP rules.
// IPv4-mapped IPv6 addresses (e.g. ::ffff:127.0.0.1, ::ffff:169.254.169.254)
// are unmapped before evaluation so IPv4 range blocks always apply.
func CheckIPAllowed(addr netip.Addr, policy OutboundPolicy) error {
	if !addr.IsValid() {
		return fmt.Errorf("%w: invalid IP address", ErrBlockedIP)
	}
	ip := addr.Unmap()

	// Always blocked regardless of AllowPrivateNetworks / AllowLoopback:
	// unspecified, broadcast, multicast, and link-local / cloud metadata.
	if ip.IsUnspecified() || (ip.Is4() && prefixUnspecifiedV4.Contains(ip)) {
		return fmt.Errorf("%w: unspecified IP %s", ErrBlockedIP, ip)
	}
	if ip.Is4() && prefixBroadcastV4.Contains(ip) {
		return fmt.Errorf("%w: broadcast IP %s", ErrBlockedIP, ip)
	}
	if ip.IsMulticast() || ip.IsInterfaceLocalMulticast() || ip.IsLinkLocalMulticast() ||
		(ip.Is4() && prefixMulticastV4.Contains(ip)) || (ip.Is6() && prefixMulticastV6.Contains(ip)) {
		return fmt.Errorf("%w: multicast IP %s", ErrBlockedIP, ip)
	}
	if ip.IsLinkLocalUnicast() || (ip.Is4() && prefixLinkLocalV4.Contains(ip)) || (ip.Is6() && prefixLinkLocalV6.Contains(ip)) {
		return fmt.Errorf("%w: link-local/metadata IP %s", ErrBlockedIP, ip)
	}

	// Loopback (127.0.0.0/8, ::1).
	if ip.IsLoopback() || (ip.Is4() && prefixLoopbackV4.Contains(ip)) {
		if !policy.AllowLoopback {
			return fmt.Errorf("%w: loopback IP %s", ErrBlockedIP, ip)
		}
		return nil
	}

	// Private / internal ranges (RFC1918, CGNAT, IPv6 ULA).
	isPrivate := ip.IsPrivate() ||
		(ip.Is4() && (prefixPrivate10.Contains(ip) || prefixPrivate172.Contains(ip) || prefixPrivate192.Contains(ip) || prefixCGNAT.Contains(ip))) ||
		(ip.Is6() && prefixULAV6.Contains(ip))
	if isPrivate {
		if !policy.AllowPrivateNetworks {
			return fmt.Errorf("%w: private network IP %s", ErrBlockedIP, ip)
		}
		return nil
	}

	return nil
}

// SafeDialContext returns a DialContext function that enforces AllowedHosts,
// resolves hostnames via policy.Resolver (defaulting to net.DefaultResolver),
// validates EVERY resolved IP with CheckIPAllowed, dials validated IP literals
// directly (preventing DNS rebinding TOCTOU), and double-checks the final socket
// peer address inside net.Dialer.Control before connect().
func SafeDialContext(policy OutboundPolicy) func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialTimeout := policy.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = DefaultDialTimeout
	}
	keepAlive := policy.KeepAlive
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlive
	}
	resolver := policy.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}

	allowedHosts := append([]string(nil), policy.AllowedHosts...)
	baseDialer := &net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: keepAlive,
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("%w: parse peer %q: %w", ErrBlockedIP, address, err)
			}
			ip, err := netip.ParseAddr(host)
			if err != nil {
				return fmt.Errorf("%w: invalid peer IP %q", ErrBlockedIP, host)
			}
			return CheckIPAllowed(ip, policy)
		},
	}

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("httpx: invalid dial address %q: %w", addr, err)
		}
		if len(allowedHosts) > 0 && !HostAllowed(host, port, allowedHosts) {
			return nil, fmt.Errorf("%w: %s", ErrDisallowedHost, host)
		}

		// IP literal path: validate directly without DNS lookup.
		if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
			if err := CheckIPAllowed(ip, policy); err != nil {
				return nil, err
			}
			return baseDialer.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		}

		// Hostname path: resolve once, validate EVERY returned IP fail-closed,
		// and dial validated IP literals directly so DNS rebinding cannot occur
		// between validation and connect().
		ips, err := resolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, fmt.Errorf("httpx: resolve %s: %w", host, err)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("httpx: resolve %s: no IP addresses returned", host)
		}
		validated := make([]netip.Addr, 0, len(ips))
		for _, ip := range ips {
			if err := CheckIPAllowed(ip, policy); err != nil {
				return nil, fmt.Errorf("httpx: %s resolved to disallowed IP: %w", host, err)
			}
			validated = append(validated, ip.Unmap())
		}

		var lastErr error
		for _, ip := range validated {
			conn, dialErr := baseDialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
			if ctx.Err() != nil {
				break
			}
		}
		return nil, lastErr
	}
}

// RejectRedirect refuses every HTTP redirect fail-closed.
func RejectRedirect(_ *http.Request, _ []*http.Request) error {
	return ErrRedirectBlocked
}

// UseLastResponseRedirect instructs http.Client to return the 3xx response
// directly to the caller without following the Location header.
func UseLastResponseRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

// SameOriginCheckRedirect returns a CheckRedirect policy permitting up to
// maxRedirects hops strictly to the same scheme and host (case-insensitive)
// without embedded URL credentials or scheme downgrades.
func SameOriginCheckRedirect(maxRedirects int) func(req *http.Request, via []*http.Request) error {
	if maxRedirects <= 0 {
		maxRedirects = DefaultMaxRedirects
	}
	return func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return fmt.Errorf("%w: too many redirects (limit %d)", ErrRedirectBlocked, maxRedirects)
		}
		if req == nil || req.URL == nil || (req.URL.Scheme != "http" && req.URL.Scheme != "https") || req.URL.User != nil {
			return fmt.Errorf("%w: unsafe redirect target", ErrRedirectBlocked)
		}
		if len(via) > 0 && via[0] != nil && via[0].URL != nil {
			orig := via[0].URL
			if !strings.EqualFold(req.URL.Scheme, orig.Scheme) || !strings.EqualFold(req.URL.Host, orig.Host) {
				return fmt.Errorf("%w: cross-origin redirect to %s is forbidden", ErrRedirectBlocked, req.URL.Host)
			}
		}
		return nil
	}
}

func resolveCheckRedirect(policy OutboundPolicy) func(req *http.Request, via []*http.Request) error {
	if policy.CheckRedirect != nil {
		return policy.CheckRedirect
	}
	switch policy.RedirectMode {
	case RedirectSameOrigin:
		return SameOriginCheckRedirect(policy.MaxRedirects)
	case RedirectUseLastResponse:
		return UseLastResponseRedirect
	case RedirectReject:
		return RejectRedirect
	default:
		return RejectRedirect
	}
}

// NewOutboundTransport returns a hardened *http.Transport with post-DNS IP
// filtering, TLS 1.2+ enforcement, and explicit timeouts.
func NewOutboundTransport(policy OutboundPolicy) *http.Transport {
	tlsHandshakeTimeout := policy.TLSHandshakeTimeout
	if tlsHandshakeTimeout <= 0 {
		tlsHandshakeTimeout = DefaultTLSHandshakeTimeout
	}
	idleConnTimeout := policy.IdleConnTimeout
	if idleConnTimeout <= 0 {
		idleConnTimeout = DefaultIdleConnTimeout
	}
	expectContinueTimeout := policy.ExpectContinueTimeout
	if expectContinueTimeout <= 0 {
		expectContinueTimeout = DefaultExpectContinueTimeout
	}
	var respHeaderTimeout time.Duration
	switch {
	case policy.ResponseHeaderTimeout > 0:
		respHeaderTimeout = policy.ResponseHeaderTimeout
	case policy.ResponseHeaderTimeout == 0:
		respHeaderTimeout = DefaultResponseHeaderTimeout
	default:
		// Negative disables ResponseHeaderTimeout (for long-running streams).
		respHeaderTimeout = 0
	}
	maxIdle := policy.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = DefaultMaxIdleConns
	}
	maxIdlePerHost := policy.MaxIdleConnsPerHost
	if maxIdlePerHost <= 0 {
		maxIdlePerHost = DefaultMaxIdleConnsPerHost
	}

	var tlsCfg *tls.Config
	if policy.TLSConfig != nil {
		tlsCfg = policy.TLSConfig.Clone()
	} else {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if tlsCfg.MinVersion < tls.VersionTLS12 {
		tlsCfg.MinVersion = tls.VersionTLS12
	}

	var proxyFn func(*http.Request) (*url.URL, error)
	if policy.ProxyFromEnv {
		proxyFn = http.ProxyFromEnvironment
	}

	return &http.Transport{
		Proxy:                 proxyFn,
		DialContext:           SafeDialContext(policy),
		ForceAttemptHTTP2:     true,
		DisableCompression:    policy.DisableCompression,
		MaxIdleConns:          maxIdle,
		MaxIdleConnsPerHost:   maxIdlePerHost,
		IdleConnTimeout:       idleConnTimeout,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: respHeaderTimeout,
		ExpectContinueTimeout: expectContinueTimeout,
		TLSClientConfig:       tlsCfg,
	}
}

// NewOutboundClient returns a hardened *http.Client using NewOutboundTransport
// and an explicit CheckRedirect policy.
func NewOutboundClient(policy OutboundPolicy) *http.Client {
	var timeout time.Duration
	switch {
	case policy.Timeout > 0:
		timeout = policy.Timeout
	case policy.Timeout == 0:
		timeout = DefaultClientTimeout
	default:
		// Negative leaves Timeout = 0 for streaming clients with context deadlines.
		timeout = 0
	}
	return &http.Client{
		Timeout:       timeout,
		Transport:     NewOutboundTransport(policy),
		CheckRedirect: resolveCheckRedirect(policy),
	}
}
