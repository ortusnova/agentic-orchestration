package acpgateway

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

// ConnectProxy is an internal loopback HTTP CONNECT proxy passed solely via
// HTTPS_PROXY/HTTP_PROXY to agy child processes. It permits outbound HTTPS
// (port 443) exclusively to hosts listed in the active policy's L7 egress
// allowlist (Antigravity and Google OAuth endpoints).
type ConnectProxy struct {
	policy *PolicyStore
	log    *slog.Logger
	dial   func(ctx context.Context, network, addr string) (net.Conn, error)

	ln   net.Listener
	srv  *http.Server
	addr string

	allowed atomic.Int64
	blocked atomic.Int64

	closeOnce sync.Once
	done      chan struct{}
}

// ConnectProxyStats reports L7 proxy admission metrics.
type ConnectProxyStats struct {
	AllowedConnects int64 `json:"allowed_connects"`
	BlockedConnects int64 `json:"blocked_connects"`
}

// StartConnectProxy listens on 127.0.0.1:0 and starts enforcing the policy's
// L7 CONNECT allowlist. dial may be nil to use the standard net.Dialer.
func StartConnectProxy(ctx context.Context, policy *PolicyStore, dial func(ctx context.Context, network, addr string) (net.Conn, error), log *slog.Logger) (*ConnectProxy, error) {
	if policy == nil {
		return nil, errors.New("acp-gateway proxy: policy store is required")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if dial == nil {
		dial = httpx.SafeDialContext(httpx.OutboundPolicy{
			AllowPrivateNetworks: false,
			AllowLoopback:        false,
			DialTimeout:          15 * time.Second,
			KeepAlive:            30 * time.Second,
		})
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &ConnectProxy{
		policy: policy,
		log:    log,
		dial:   dial,
		ln:     ln,
		addr:   ln.Addr().String(),
		done:   make(chan struct{}),
	}
	p.srv = httpx.NewServer("", p, httpx.ServerOptions{
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    32 << 10,
		Streaming:         true,
	})
	go func() {
		defer close(p.done)
		_ = p.srv.Serve(ln)
	}()
	return p, nil
}

// URL returns the loopback proxy URL for HTTPS_PROXY/HTTP_PROXY.
func (p *ConnectProxy) URL() string {
	if p == nil {
		return ""
	}
	return "http://" + p.addr
}

// Stats returns the current allowed and blocked CONNECT counts.
func (p *ConnectProxy) Stats() ConnectProxyStats {
	if p == nil {
		return ConnectProxyStats{}
	}
	return ConnectProxyStats{
		AllowedConnects: p.allowed.Load(),
		BlockedConnects: p.blocked.Load(),
	}
}

// Close stops the loopback CONNECT proxy cleanly.
func (p *ConnectProxy) Close() error {
	if p == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		_ = p.srv.Close()
		<-p.done
	})
	return nil
}

// ServeHTTP enforces CONNECT-only port-443 L7 allowlisting against the active
// policy's PermittedEgressHosts subset.
func (p *ConnectProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: rejected non-CONNECT request",
			slog.String("method", r.Method),
		)
		http.Error(w, "acp-gateway proxy permits HTTPS CONNECT only", http.StatusMethodNotAllowed)
		return
	}

	if r.URL.Host != "" && r.Host != "" && !strings.EqualFold(r.URL.Host, r.Host) {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: rejected mismatched CONNECT authority and Host header")
		http.Error(w, "mismatched CONNECT target", http.StatusBadRequest)
		return
	}
	authority := cmp.Or(r.URL.Host, r.Host)
	host, port, err := net.SplitHostPort(authority)
	if err != nil || host == "" || port == "" {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: rejected malformed CONNECT target")
		http.Error(w, "invalid CONNECT target", http.StatusBadRequest)
		return
	}

	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if port != "443" {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: blocked non-443 CONNECT",
			slog.String("host", host),
			slog.String("port", port),
		)
		http.Error(w, "only HTTPS port 443 is permitted", http.StatusForbidden)
		return
	}
	if net.ParseIP(host) != nil {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: blocked IP literal CONNECT",
			slog.String("host", host),
		)
		http.Error(w, "IP literals are not permitted", http.StatusForbidden)
		return
	}
	pol := p.policy.Current()
	if pol == nil || !pol.HostAllowed(host) {
		p.blocked.Add(1)
		p.log.Warn("acp-gateway proxy: blocked disallowed egress host",
			slog.String("host", host),
		)
		http.Error(w, "egress host is not in the configured provider allowlist", http.StatusForbidden)
		return
	}

	target := net.JoinHostPort(host, port)
	upstream, err := p.dial(r.Context(), "tcp", target)
	if err != nil {
		if errors.Is(err, httpx.ErrBlockedIP) || errors.Is(err, httpx.ErrDisallowedHost) {
			p.blocked.Add(1)
			p.log.Warn("acp-gateway proxy: blocked resolved IP",
				slog.String("host", host),
				slog.String("error", err.Error()),
			)
			http.Error(w, "destination IP is forbidden", http.StatusForbidden)
			return
		}
		p.log.Warn("acp-gateway proxy: upstream dial failed",
			slog.String("host", host),
			slog.String("error", err.Error()),
		)
		http.Error(w, "upstream dial failed", http.StatusBadGateway)
		return
	}

	clientConn, clientBuf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		_ = upstream.Close()
		http.Error(w, "connection hijack failed", http.StatusInternalServerError)
		return
	}

	p.allowed.Add(1)
	if _, err := clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		_ = clientConn.Close()
		_ = upstream.Close()
		return
	}

	pipeBidirectional(clientConn, clientBuf.Reader, upstream, upstream)
}

func pipeBidirectional(a net.Conn, aRead io.Reader, b net.Conn, bRead io.Reader) {
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			_ = a.Close()
			_ = b.Close()
		})
	}
	go func() {
		_, _ = io.Copy(b, aRead)
		closeBoth()
	}()
	_, _ = io.Copy(a, bRead)
	closeBoth()
}
