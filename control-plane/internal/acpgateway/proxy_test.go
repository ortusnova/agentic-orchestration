package acpgateway

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

func TestConnectProxyL7DomainAllowlist(t *testing.T) {
	pol, err := ParsePolicy([]byte(`{
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "gemini-2.5-pro"}}
	}`), DefaultDrivers())
	if err != nil {
		t.Fatal(err)
	}
	store := NewPolicyStore(pol, DefaultDrivers())

	// Local TLS upstream simulating an allowed Google endpoint.
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok:"+r.Host)
	}))
	defer upstream.Close()
	upstreamAddr := strings.TrimPrefix(upstream.URL, "https://")

	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, upstreamAddr)
	}
	proxy, err := StartConnectProxy(context.Background(), store, dial, nil)
	if err != nil {
		t.Fatalf("StartConnectProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	proxyURL, err := url.Parse(proxy.URL())
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Transport: &http.Transport{
			Proxy:           http.ProxyURL(proxyURL),
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	defer client.CloseIdleConnections()

	// All 5 permitted Antigravity & Google OAuth hosts succeed on port 443.
	for _, host := range PermittedEgressHosts {
		resp, err := client.Get("https://" + host + "/v1/ping")
		if err != nil {
			t.Fatalf("GET allowed host %s: %v", host, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.HasPrefix(string(body), "ok:") {
			t.Fatalf("host %s: status=%d body=%q", host, resp.StatusCode, body)
		}
	}

	// Disallowed domains, non-443 ports, and IP literals are blocked fail-closed.
	blocked := []string{
		"https://evil.example.com/exfil",
		"https://api.openai.com/v1/chat/completions",
		"https://daily-cloudcode-pa.googleapis.com:8443/badport",
		"https://169.254.169.254/latest/meta-data/",
		"https://127.0.0.1/internal",
	}
	for _, target := range blocked {
		resp, err := client.Get(target)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatalf("expected %s to be blocked, got status %d", target, resp.StatusCode)
		}
	}

	// Plain HTTP non-CONNECT request is rejected with 405.
	resp, err := http.Get(proxy.URL() + "/plain")
	if err != nil {
		t.Fatalf("plain GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("plain GET status = %d, want 405", resp.StatusCode)
	}

	// Smuggled Host header on disallowed CONNECT authority is rejected with 403.
	rawConn, err := (&net.Dialer{}).Dial("tcp", proxyURL.Host)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	_, _ = io.WriteString(rawConn, "CONNECT evil.example.com:443 HTTP/1.1\r\nHost: daily-cloudcode-pa.googleapis.com:443\r\nConnection: close\r\n\r\n")
	rawResp, _ := io.ReadAll(rawConn)
	_ = rawConn.Close()
	if !strings.Contains(string(rawResp), "403 Forbidden") {
		t.Fatalf("smuggled CONNECT response = %q, want 403 Forbidden", rawResp)
	}

	stats := proxy.Stats()
	if stats.AllowedConnects != int64(len(PermittedEgressHosts)) {
		t.Fatalf("allowed connects = %d, want %d", stats.AllowedConnects, len(PermittedEgressHosts))
	}
	if stats.BlockedConnects < int64(len(blocked)+2) {
		t.Fatalf("blocked connects = %d, want >= %d", stats.BlockedConnects, len(blocked)+2)
	}
	if proxy.srv.IdleTimeout <= 0 {
		t.Fatalf("expected ConnectProxy IdleTimeout > 0, got %v", proxy.srv.IdleTimeout)
	}
}

type staticProxyResolver struct {
	ips map[string][]netip.Addr
}

func (r *staticProxyResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if addrs, ok := r.ips[strings.ToLower(host)]; ok {
		return addrs, nil
	}
	return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
}

func TestConnectProxyBlocksDNSRebindingToPrivateAndMetadataIPs(t *testing.T) {
	pol, err := ParsePolicy([]byte(`{
		"agents": {"agy": {"driver": "agy"}},
		"policies": {"default": {"agent": "agy", "model": "gemini-2.5-pro"}}
	}`), DefaultDrivers())
	if err != nil {
		t.Fatal(err)
	}
	store := NewPolicyStore(pol, DefaultDrivers())

	rebindResolver := &staticProxyResolver{
		ips: map[string][]netip.Addr{
			"daily-cloudcode-pa.googleapis.com": {netip.MustParseAddr("127.0.0.1")},
			"cloudcode-pa.googleapis.com":       {netip.MustParseAddr("169.254.169.254")},
			"oauth2.googleapis.com":             {netip.MustParseAddr("10.0.0.1")},
			"accounts.google.com":               {netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("127.0.0.1")},
		},
	}
	safeDial := httpx.SafeDialContext(httpx.OutboundPolicy{
		AllowPrivateNetworks: false,
		AllowLoopback:        false,
		Resolver:             rebindResolver,
	})
	proxy, err := StartConnectProxy(context.Background(), store, safeDial, nil)
	if err != nil {
		t.Fatalf("StartConnectProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	proxyURL, err := url.Parse(proxy.URL())
	if err != nil {
		t.Fatal(err)
	}
	for host := range rebindResolver.ips {
		rawConn, err := (&net.Dialer{}).Dial("tcp", proxyURL.Host)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		_, _ = io.WriteString(rawConn, "CONNECT "+host+":443 HTTP/1.1\r\nHost: "+host+":443\r\nConnection: close\r\n\r\n")
		rawResp, _ := io.ReadAll(rawConn)
		_ = rawConn.Close()
		if !strings.Contains(string(rawResp), "403 Forbidden") {
			t.Fatalf("DNS rebind %s: response = %q, want 403 Forbidden", host, string(rawResp))
		}
	}
	if stats := proxy.Stats(); stats.AllowedConnects != 0 || stats.BlockedConnects != int64(len(rebindResolver.ips)) {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
