package httpx

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type staticResolver struct {
	ips   map[string][]netip.Addr
	calls atomic.Int64
}

func (r *staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	r.calls.Add(1)
	if addrs, ok := r.ips[strings.ToLower(host)]; ok {
		return addrs, nil
	}
	return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
}

func TestCheckIPAllowed(t *testing.T) {
	t.Parallel()

	strict := OutboundPolicy{}
	priv := OutboundPolicy{AllowPrivateNetworks: true}
	loop := OutboundPolicy{AllowLoopback: true}
	both := OutboundPolicy{AllowPrivateNetworks: true, AllowLoopback: true}

	cases := []struct {
		ip        string
		strictOK  bool
		privOK    bool
		loopOK    bool
		bothOK    bool
		labelHint string
	}{
		// Public unicast
		{"93.184.216.34", true, true, true, true, "public v4"},
		{"2606:2800:220:1:248:1893:25c8:1946", true, true, true, true, "public v6"},
		// Loopback
		{"127.0.0.1", false, false, true, true, "loopback v4"},
		{"127.255.255.254", false, false, true, true, "loopback v4 high"},
		{"::1", false, false, true, true, "loopback v6"},
		{"::ffff:127.0.0.1", false, false, true, true, "mapped loopback"},
		// Private (RFC1918, CGNAT, ULA)
		{"10.0.0.1", false, true, false, true, "rfc1918 10/8"},
		{"172.16.0.1", false, true, false, true, "rfc1918 172.16/12"},
		{"172.31.255.254", false, true, false, true, "rfc1918 172.31"},
		{"192.168.1.1", false, true, false, true, "rfc1918 192.168/16"},
		{"100.64.0.1", false, true, false, true, "cgnat 100.64/10"},
		{"100.127.255.254", false, true, false, true, "cgnat high"},
		{"fc00::1", false, true, false, true, "ula fc00"},
		{"fd12:3456::1", false, true, false, true, "ula fd00"},
		{"::ffff:10.0.0.1", false, true, false, true, "mapped rfc1918"},
		{"::ffff:100.64.0.1", false, true, false, true, "mapped cgnat"},
		// ALWAYS blocked (even with AllowPrivateNetworks + AllowLoopback)
		{"169.254.169.254", false, false, false, false, "cloud metadata v4"},
		{"169.254.0.1", false, false, false, false, "link-local v4"},
		{"::ffff:169.254.169.254", false, false, false, false, "mapped metadata"},
		{"fe80::1", false, false, false, false, "link-local v6"},
		{"0.0.0.0", false, false, false, false, "unspecified v4"},
		{"0.1.2.3", false, false, false, false, "this-network 0/8"},
		{"::", false, false, false, false, "unspecified v6"},
		{"224.0.0.1", false, false, false, false, "multicast v4"},
		{"ff02::1", false, false, false, false, "multicast v6"},
		{"255.255.255.255", false, false, false, false, "broadcast v4"},
		{"240.0.0.1", false, false, false, false, "reserved class E v4"},
		{"198.18.0.1", false, false, false, false, "benchmarking v4"},
		{"2001:2::1", false, false, false, false, "benchmarking v6"},
		{"fec0::1", false, false, false, false, "deprecated site-local v6"},
		{"100::1", false, false, false, false, "discard-only v6"},
		{"64:ff9b::169.254.169.254", false, false, false, false, "NAT64 well-known metadata"},
		{"64:ff9b:1::10.0.0.1", false, false, false, false, "NAT64 local-use private"},
		{"2002:a9fe:a9fe::1", false, false, false, false, "6to4 metadata"},
		{"2001::1", false, false, false, false, "Teredo v6"},
		{"::169.254.169.254", false, false, false, false, "deprecated IPv4-compatible metadata"},
		{"::127.0.0.1", false, false, false, false, "deprecated IPv4-compatible loopback"},
		{"::ffff:0:169.254.169.254", false, false, false, false, "IPv4-translated metadata"},
		{"64:ff9b::169.254.169.254%eth0", false, false, false, false, "zoned NAT64 metadata"},
		{"2002:a9fe:a9fe::1%eth0", false, false, false, false, "zoned 6to4 metadata"},
		{"fe80::1%eth0", false, false, false, false, "zoned link-local v6"},
		{"::1%lo", false, false, false, false, "zoned loopback v6"},
	}

	for _, tc := range cases {
		addr := netip.MustParseAddr(tc.ip)
		check := func(mode string, pol OutboundPolicy, wantOK bool) {
			err := CheckIPAllowed(addr, pol)
			if wantOK && err != nil {
				t.Errorf("%s (%s) [%s]: unexpected error: %v", tc.ip, tc.labelHint, mode, err)
			}
			if !wantOK {
				if err == nil {
					t.Errorf("%s (%s) [%s]: expected ErrBlockedIP, got nil", tc.ip, tc.labelHint, mode)
				} else if !errors.Is(err, ErrBlockedIP) {
					t.Errorf("%s (%s) [%s]: expected ErrBlockedIP, got %v", tc.ip, tc.labelHint, mode, err)
				}
			}
		}
		check("strict", strict, tc.strictOK)
		check("private", priv, tc.privOK)
		check("loopback", loop, tc.loopOK)
		check("both", both, tc.bothOK)
	}

	if err := CheckIPAllowed(netip.Addr{}, both); !errors.Is(err, ErrBlockedIP) {
		t.Fatalf("invalid addr: got %v, want ErrBlockedIP", err)
	}
}

func TestSafeDialContext_DNSRebindingAndSNI(t *testing.T) {
	t.Parallel()

	// 1. Dual-record DNS returning a public IP AND a loopback/metadata IP fails closed.
	rebindRes := &staticResolver{
		ips: map[string][]netip.Addr{
			"rebind.example": {
				netip.MustParseAddr("93.184.216.34"),
				netip.MustParseAddr("127.0.0.1"),
			},
			"meta.example": {
				netip.MustParseAddr("169.254.169.254"),
			},
			"mapped-meta.example": {
				netip.MustParseAddr("::ffff:169.254.169.254"),
			},
		},
	}
	dialStrict := SafeDialContext(OutboundPolicy{Resolver: rebindRes})
	if conn, err := dialStrict(context.Background(), "tcp", "rebind.example:443"); err == nil {
		_ = conn.Close()
		t.Fatal("expected dual-record DNS rebind to 127.0.0.1 to be rejected")
	} else if !errors.Is(err, ErrBlockedIP) {
		t.Fatalf("expected ErrBlockedIP, got %v", err)
	}

	dialPermissive := SafeDialContext(OutboundPolicy{
		AllowPrivateNetworks: true,
		AllowLoopback:        true,
		Resolver:             rebindRes,
	})
	for _, host := range []string{"meta.example:80", "mapped-meta.example:80"} {
		if conn, err := dialPermissive(context.Background(), "tcp", host); err == nil {
			_ = conn.Close()
			t.Fatalf("expected %s to be blocked even with AllowPrivateNetworks+AllowLoopback", host)
		} else if !errors.Is(err, ErrBlockedIP) {
			t.Fatalf("%s: got %v, want ErrBlockedIP", host, err)
		}
	}

	// 2. Hostname resolved via SafeDialContext to 127.0.0.1 preserves TLS SNI ServerName
	// when dialing the validated IP literal directly.
	const sniHost = "sni-test.example.test"
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: sniHost},
		DNSNames:     []string{sniHost},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	var gotSNI string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil {
			gotSNI = r.TLS.ServerName
		}
		_, _ = io.WriteString(w, "sni-ok")
	}))
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	srv.StartTLS()
	defer srv.Close()

	_, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	if err != nil {
		t.Fatal(err)
	}
	sniRes := &staticResolver{
		ips: map[string][]netip.Addr{
			sniHost: {netip.MustParseAddr("127.0.0.1")},
		},
	}
	client := NewOutboundClient(OutboundPolicy{
		AllowLoopback: true,
		AllowedHosts:  []string{sniHost},
		Resolver:      sniRes,
		TLSConfig: &tls.Config{
			MinVersion: tls.VersionTLS10, // must be clamped up to TLS 1.2
			RootCAs:    pool,
		},
	})
	defer client.CloseIdleConnections()

	tr, ok := client.Transport.(*http.Transport)
	if !ok || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected TLS MinVersion clamped to TLS 1.2, got %#v", tr.TLSClientConfig)
	}
	if tr.Proxy != nil {
		t.Fatal("expected Proxy == nil by default")
	}

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://"+net.JoinHostPort(sniHost, port)+"/ping", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("SNI request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "sni-ok" || gotSNI != sniHost {
		t.Fatalf("body=%q sni=%q, want sni-ok / %s", string(body), gotSNI, sniHost)
	}
	if sniRes.calls.Load() != 1 {
		t.Fatalf("resolver calls = %d, want 1 (no double lookup)", sniRes.calls.Load())
	}

	// Disallowed host rejected before DNS lookup.
	badReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://other.example.test:"+port+"/ping", nil)
	if resp, err := client.Do(badReq); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected disallowed host to fail")
	} else if !errors.Is(err, ErrDisallowedHost) {
		t.Fatalf("got %v, want ErrDisallowedHost", err)
	}
}

func TestOutboundClient_RedirectPolicies(t *testing.T) {
	t.Parallel()

	var otherHits atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		_, _ = io.WriteString(w, "secret:"+r.Header.Get("Authorization"))
	}))
	defer other.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cross":
			http.Redirect(w, r, other.URL+"/steal", http.StatusFound)
		case "/same":
			http.Redirect(w, r, "/final", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		case "/final":
			_, _ = io.WriteString(w, "reached-final")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Default: RedirectReject refuses ALL redirects.
	rejectClient := NewOutboundClient(OutboundPolicy{AllowLoopback: true})
	defer rejectClient.CloseIdleConnections()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/same", nil)
	if resp, err := rejectClient.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("default RedirectReject should refuse same-origin redirect")
	} else if !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("got %v, want ErrRedirectBlocked", err)
	}

	// RedirectUseLastResponse returns 302 directly without following.
	lastRespClient := NewOutboundClient(OutboundPolicy{AllowLoopback: true, RedirectMode: RedirectUseLastResponse})
	defer lastRespClient.CloseIdleConnections()
	req, _ = http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/cross", nil)
	resp, err := lastRespClient.Do(req)
	if err != nil {
		t.Fatalf("RedirectUseLastResponse: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want 302", resp.StatusCode)
	}
	if otherHits.Load() != 0 {
		t.Fatal("cross-origin target was hit under RedirectUseLastResponse")
	}

	// RedirectSameOrigin follows same-origin, blocks cross-origin, caps loops.
	sameClient := NewOutboundClient(OutboundPolicy{AllowLoopback: true, RedirectMode: RedirectSameOrigin, MaxRedirects: 3})
	defer sameClient.CloseIdleConnections()

	req, _ = http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/same", nil)
	resp, err = sameClient.Do(req)
	if err != nil {
		t.Fatalf("same-origin redirect failed: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(b) != "reached-final" {
		t.Fatalf("body = %q, want reached-final", string(b))
	}

	req, _ = http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/cross", nil)
	req.Header.Set("Authorization", "Bearer top-secret")
	if resp, err := sameClient.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected cross-origin redirect to be rejected")
	} else if !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("got %v, want ErrRedirectBlocked", err)
	}
	if otherHits.Load() != 0 {
		t.Fatal("cross-origin redirect leaked request to other server")
	}

	req, _ = http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/loop", nil)
	if resp, err := sameClient.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected redirect loop to fail")
	} else if !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("got %v, want ErrRedirectBlocked", err)
	}
}

func TestValidateOutboundURLAndHostAllowed(t *testing.T) {
	t.Parallel()

	badURLs := []string{
		"",
		"ftp://example.com/file",
		"http://example.com/no-tls",
		"https:///missing-host",
		"https://user:pass@example.com/path",
		"https://example.com/path#frag",
	}
	for _, raw := range badURLs {
		if _, err := ValidateOutboundURL(raw, false); !errors.Is(err, ErrInvalidURL) {
			t.Errorf("ValidateOutboundURL(%q, false): got %v, want ErrInvalidURL", raw, err)
		}
	}
	if _, err := ValidateOutboundURL("http://example.com/ok", true); err != nil {
		t.Fatalf("ValidateOutboundURL http with allowHTTP=true: %v", err)
	}
	if _, err := ValidateOutboundURL("https://example.com/ok", false); err != nil {
		t.Fatalf("ValidateOutboundURL https: %v", err)
	}

	allow := []string{"api.example.com", "127.0.0.1:8080", ".trusted.internal"}
	if !HostAllowed("API.EXAMPLE.COM.", "443", allow) {
		t.Error("expected exact host match (case/trailing-dot insensitive)")
	}
	if !HostAllowed("127.0.0.1", "8080", allow) {
		t.Error("expected host:port match")
	}
	if HostAllowed("127.0.0.1", "9999", allow) {
		t.Error("expected host:port mismatch on port")
	}
	if !HostAllowed("sub.trusted.internal", "443", allow) {
		t.Error("expected suffix match")
	}
	if HostAllowed("eviltrusted.internal", "443", allow) {
		t.Error("expected suffix spoof rejected")
	}
	if HostAllowed("trusted.internal", "443", allow) {
		t.Error("leading-dot suffix should require subdomain")
	}
	if !IsClusterInternalHost("fake-git.ao-dev.svc") || !IsClusterInternalHost("k8s.default.svc.cluster.local") || IsClusterInternalHost("api.github.com") {
		t.Error("IsClusterInternalHost mismatch")
	}

	// EffectivePort & default-port matching in HostAllowed and SameOriginCheckRedirect.
	uHTTPS, _ := url.Parse("https://mcp.example.com/mcp")
	if got := EffectivePort(uHTTPS); got != "443" {
		t.Fatalf("EffectivePort(https) = %q, want 443", got)
	}
	uHTTP, _ := url.Parse("http://mcp.example.com/mcp")
	if got := EffectivePort(uHTTP); got != "80" {
		t.Fatalf("EffectivePort(http) = %q, want 80", got)
	}
	if !HostAllowed(uHTTPS.Hostname(), EffectivePort(uHTTPS), []string{"mcp.example.com:443"}) {
		t.Error("expected explicit :443 allowlist entry to match default-port HTTPS URL")
	}
	if !HostAllowed("API.EXAMPLE.COM..", "443", allow) {
		t.Error("expected multiple trailing dots to normalize cleanly")
	}

	sameOrigin := SameOriginCheckRedirect(5)
	origReq, _ := http.NewRequest(http.MethodGet, "https://example.com/a", nil)
	defaultPortRedir, _ := http.NewRequest(http.MethodGet, "https://EXAMPLE.COM.:443/b", nil)
	if err := sameOrigin(defaultPortRedir, []*http.Request{origReq}); err != nil {
		t.Fatalf("expected default-port same-origin redirect to succeed, got %v", err)
	}
	diffPortRedir, _ := http.NewRequest(http.MethodGet, "https://example.com:8443/b", nil)
	if err := sameOrigin(diffPortRedir, []*http.Request{origReq}); !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("expected port-changing redirect to fail with ErrRedirectBlocked, got %v", err)
	}
	downgradeRedir, _ := http.NewRequest(http.MethodGet, "http://example.com/b", nil)
	if err := sameOrigin(downgradeRedir, []*http.Request{origReq}); !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("expected scheme-downgrading redirect to fail with ErrRedirectBlocked, got %v", err)
	}
	emptyHostRedir, _ := http.NewRequest(http.MethodGet, "https:///b", nil)
	if err := sameOrigin(emptyHostRedir, []*http.Request{origReq}); !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("expected empty-host redirect to fail with ErrRedirectBlocked, got %v", err)
	}
}

func TestNewServerDefaults(t *testing.T) {
	t.Parallel()

	srv := NewServer(":8080", http.NotFoundHandler(), ServerOptions{})
	if srv.ReadHeaderTimeout != DefaultReadHeaderTimeout ||
		srv.IdleTimeout != DefaultIdleTimeout ||
		srv.MaxHeaderBytes != DefaultMaxHeaderBytes ||
		srv.ReadTimeout != DefaultReadTimeout ||
		srv.WriteTimeout != DefaultWriteTimeout {
		t.Fatalf("unexpected non-streaming defaults: %+v", srv)
	}

	streamSrv := NewServer(":8081", http.NotFoundHandler(), ServerOptions{
		Streaming: true,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS10},
	})
	if streamSrv.ReadTimeout != 0 || streamSrv.WriteTimeout != 0 {
		t.Fatalf("streaming server should leave ReadTimeout/WriteTimeout=0 by default: read=%v write=%v", streamSrv.ReadTimeout, streamSrv.WriteTimeout)
	}
	if streamSrv.IdleTimeout != DefaultIdleTimeout || streamSrv.MaxHeaderBytes != DefaultMaxHeaderBytes {
		t.Fatalf("streaming server missing idle/header defaults: idle=%v maxHdr=%d", streamSrv.IdleTimeout, streamSrv.MaxHeaderBytes)
	}
	if streamSrv.TLSConfig == nil || streamSrv.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected TLSConfig clamped to TLS 1.2, got %#v", streamSrv.TLSConfig)
	}
}

func TestDecodeJSON(t *testing.T) {
	t.Parallel()

	type payload struct {
		Name string `json:"name"`
	}

	t.Run("valid", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"ok"}`))
		got, err := DecodeJSON[payload](rec, req, 1024)
		if err != nil || got.Name != "ok" {
			t.Fatalf("DecodeJSON valid: got=%+v err=%v", got, err)
		}
	})

	t.Run("too_large", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"`+strings.Repeat("a", 200)+`"}`))
		if _, err := DecodeJSON[payload](rec, req, 64); !errors.Is(err, ErrBodyTooLarge) {
			t.Fatalf("DecodeJSON oversized: got %v, want ErrBodyTooLarge", err)
		}
	})

	t.Run("trailing_junk", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"ok"}{"extra":1}`))
		if _, err := DecodeJSON[payload](rec, req, 1024); !errors.Is(err, ErrMalformedJSON) {
			t.Fatalf("DecodeJSON trailing JSON: got %v, want ErrMalformedJSON", err)
		}
	})

	t.Run("empty", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(""))
		if _, err := DecodeJSON[payload](rec, req, 1024); !errors.Is(err, ErrMalformedJSON) {
			t.Fatalf("DecodeJSON empty: got %v, want ErrMalformedJSON", err)
		}
	})

	t.Run("strict_unknown_field", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"ok","unknown":true}`))
		if _, err := DecodeJSONStrict[payload](rec, req, 1024); !errors.Is(err, ErrMalformedJSON) {
			t.Fatalf("DecodeJSONStrict unknown field: got %v, want ErrMalformedJSON", err)
		}
	})
}
