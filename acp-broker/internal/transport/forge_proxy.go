package transport

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	maxForgeProxyConcurrent = 64
	forgeProxyIdleTimeout   = 10 * time.Minute
)

// ForgeProxy is a pod-local loopback proxy started by acp-broker.
// It injects the session's short-lived AO_EGRESS_TOKEN strictly toward the
// configured ao-egress endpoint for:
//   - CONNECT tunnels to configured forge hosts (when forge CONNECT is enabled)
//   - HTTP/HTTPS LLM API calls under /v1/llm*
//
// This keeps even the session egress token out of child shell/git/gh/agent
// environments.
type ForgeProxy struct {
	ln                net.Listener
	srv               *http.Server
	egressURL         *url.URL
	egressAddr        string
	egressUseTLS      bool
	egressServerName  string
	egressToken       secret.Secret
	allowedHosts      map[string]struct{}
	allowForgeConnect bool
	llmProxy          *httputil.ReverseProxy
	sem               chan struct{}
	log               *slog.Logger
	wg                sync.WaitGroup

	connMu      sync.Mutex
	activeConns map[net.Conn]struct{}
}

// StartForgeProxy starts a loopback CONNECT + LLM proxy forwarding allowed
// forge CONNECT hosts (from AO_FORGE_HOSTS or default GitHub hosts) and /v1/llm
// traffic to egressURL authenticated with token.
func StartForgeProxy(ctx context.Context, egressURL string, token secret.Secret, log *slog.Logger) (*ForgeProxy, error) {
	return StartLoopbackEgressProxy(ctx, egressURL, token, true, parseAllowedForgeHosts(os.Getenv("AO_FORGE_HOSTS")), log)
}

// StartLoopbackEgressProxy starts the pod-local loopback proxy with explicit
// forge CONNECT enablement and allowed host:port list.
func StartLoopbackEgressProxy(
	ctx context.Context,
	egressURL string,
	token secret.Secret,
	allowForgeConnect bool,
	allowedHosts []string,
	log *slog.Logger,
) (*ForgeProxy, error) {
	rawURL := strings.TrimSpace(egressURL)
	if rawURL == "" {
		return nil, errors.New("forge proxy: egress URL is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("forge proxy: invalid egress URL %q", egressURL)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("forge proxy: unsupported egress scheme %q", u.Scheme)
	}
	useTLS := scheme == "https"
	egressAddr := u.Host
	if u.Port() == "" {
		if useTLS {
			egressAddr = net.JoinHostPort(u.Hostname(), "443")
		} else {
			egressAddr = net.JoinHostPort(u.Hostname(), "80")
		}
	}
	cleanTok := strings.TrimSpace(token.Expose())
	if cleanTok == "" {
		return nil, errors.New("forge proxy: egress session token is required")
	}
	for i := 0; i < len(cleanTok); i++ {
		if cleanTok[i] < 0x21 || cleanTok[i] > 0x7e {
			return nil, errors.New("forge proxy: egress session token contains invalid characters")
		}
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	hostSet := make(map[string]struct{}, len(allowedHosts))
	for _, h := range allowedHosts {
		cleanH := strings.ToLower(strings.TrimSpace(h))
		if cleanH != "" && !strings.ContainsAny(cleanH, " \t\r\n/") {
			hostSet[cleanH] = struct{}{}
		}
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("forge proxy: listen loopback: %w", err)
	}

	llmTransport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		ResponseHeaderTimeout: 2 * time.Minute,
		IdleConnTimeout:       90 * time.Second,
	}
	baseTarget := &url.URL{
		Scheme: scheme,
		Host:   u.Host,
		Path:   strings.TrimRight(u.Path, "/"),
	}
	tokSecret := secret.New(cleanTok)
	llmProxy := &httputil.ReverseProxy{
		Transport: llmTransport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(baseTarget)
			pr.Out.Header.Set("Authorization", "Bearer "+tokSecret.Expose())
			pr.Out.Header.Set("X-Session-Token", tokSecret.Expose())
			pr.Out.Header.Del("x-api-key")
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, perr error) {
			log.Warn("loopback llm proxy upstream error", slog.String("error", perr.Error()))
			http.Error(w, "egress LLM upstream unavailable", http.StatusBadGateway)
		},
	}

	fp := &ForgeProxy{
		ln:                ln,
		egressURL:         baseTarget,
		egressAddr:        egressAddr,
		egressUseTLS:      useTLS,
		egressServerName:  u.Hostname(),
		egressToken:       tokSecret,
		allowedHosts:      hostSet,
		allowForgeConnect: allowForgeConnect,
		llmProxy:          llmProxy,
		sem:               make(chan struct{}, maxForgeProxyConcurrent),
		log:               log,
		activeConns:       make(map[net.Conn]struct{}),
	}
	fp.srv = &http.Server{
		Handler:           fp,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	fp.wg.Go(func() {
		defer func() {
			if rec := recover(); rec != nil {
				fp.log.Error("forge proxy server panic", slog.Any("panic", rec))
			}
		}()
		if err := fp.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fp.log.Warn("forge proxy stopped", slog.String("error", err.Error()))
		}
	})

	context.AfterFunc(ctx, func() {
		_ = fp.srv.Close()
		fp.closeAllActiveConns()
	})

	return fp, nil
}

func parseAllowedForgeHosts(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return []string{"github.com:443", "api.github.com:443"}
	}
	var out []string
	for part := range strings.SplitSeq(trimmed, ",") {
		if h := strings.TrimSpace(part); h != "" {
			out = append(out, h)
		}
	}
	return out
}

// ProxyURL returns the loopback http://127.0.0.1:<port> URL suitable for
// HTTP_PROXY / HTTPS_PROXY and /v1/llm base URLs in sandbox child processes.
func (fp *ForgeProxy) ProxyURL() string {
	if fp == nil || fp.ln == nil {
		return ""
	}
	return "http://" + fp.ln.Addr().String()
}

// Close shuts down the loopback listener, closes all active hijacked tunnels,
// and waits for active goroutines to exit.
func (fp *ForgeProxy) Close() error {
	if fp == nil || fp.srv == nil {
		return nil
	}
	err := fp.srv.Close()
	fp.closeAllActiveConns()
	fp.wg.Wait()
	return err
}

func (fp *ForgeProxy) trackConn(c net.Conn) {
	fp.connMu.Lock()
	fp.activeConns[c] = struct{}{}
	fp.connMu.Unlock()
}

func (fp *ForgeProxy) untrackConn(c net.Conn) {
	fp.connMu.Lock()
	delete(fp.activeConns, c)
	fp.connMu.Unlock()
}

func (fp *ForgeProxy) closeAllActiveConns() {
	fp.connMu.Lock()
	conns := make([]net.Conn, 0, len(fp.activeConns))
	for c := range fp.activeConns {
		conns = append(conns, c)
		delete(fp.activeConns, c)
	}
	fp.connMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (fp *ForgeProxy) isAllowedForgeConnectHost(host string) bool {
	if !fp.allowForgeConnect || len(fp.allowedHosts) == 0 {
		return false
	}
	_, ok := fp.allowedHosts[strings.ToLower(strings.TrimSpace(host))]
	return ok
}

func (fp *ForgeProxy) dialEgress(ctx context.Context) (net.Conn, error) {
	baseDialer := &net.Dialer{Timeout: 10 * time.Second}
	if fp.egressUseTLS {
		td := &tls.Dialer{
			NetDialer: baseDialer,
			Config: &tls.Config{
				MinVersion: tls.VersionTLS12,
				ServerName: fp.egressServerName,
			},
		}
		return td.DialContext(ctx, "tcp", fp.egressAddr)
	}
	return baseDialer.DialContext(ctx, "tcp", fp.egressAddr)
}

// ServeHTTP forwards CONNECT requests for allowed forge hosts (when enabled)
// and /v1/llm* requests to ao-egress with the session token injected outside
// child process environments. All other hosts/paths/methods fail closed.
func (fp *ForgeProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		if r.URL != nil && (r.URL.Path == "/v1/llm" || strings.HasPrefix(r.URL.Path, "/v1/llm/")) {
			fp.llmProxy.ServeHTTP(w, r)
			return
		}
		http.Error(w, "CONNECT or /v1/llm only", http.StatusMethodNotAllowed)
		return
	}
	target := strings.TrimSpace(r.Host)
	if !fp.isAllowedForgeConnectHost(target) {
		http.Error(w, "host not permitted by sandbox forge proxy", http.StatusForbidden)
		return
	}

	select {
	case fp.sem <- struct{}{}:
		defer func() { <-fp.sem }()
	default:
		http.Error(w, "sandbox forge proxy concurrency limit reached", http.StatusTooManyRequests)
		return
	}

	upstream, err := fp.dialEgress(r.Context())
	if err != nil {
		fp.log.Warn("forge proxy dial egress failed", slog.String("error", err.Error()))
		http.Error(w, "egress unreachable", http.StatusBadGateway)
		return
	}

	_ = upstream.SetDeadline(time.Now().Add(20 * time.Second))
	_, err = fmt.Fprintf(upstream, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Bearer %s\r\n\r\n",
		target, target, fp.egressToken.Expose())
	if err != nil {
		_ = upstream.Close()
		http.Error(w, "egress write failed", http.StatusBadGateway)
		return
	}

	upBR := bufio.NewReader(upstream)
	resp, err := http.ReadResponse(upBR, &http.Request{Method: http.MethodConnect})
	if err != nil {
		_ = upstream.Close()
		http.Error(w, "egress handshake failed", http.StatusBadGateway)
		return
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		_ = upstream.Close()
		http.Error(w, fmt.Sprintf("egress refused forge tunnel (HTTP %d)", resp.StatusCode), resp.StatusCode)
		return
	}
	_ = resp.Body.Close()
	_ = upstream.SetDeadline(time.Now().Add(forgeProxyIdleTimeout))

	client, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		_ = upstream.Close()
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		_ = client.Close()
		_ = upstream.Close()
		return
	}

	fp.trackConn(client)
	fp.trackConn(upstream)
	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			fp.untrackConn(client)
			fp.untrackConn(upstream)
			_ = client.Close()
			_ = upstream.Close()
		})
	}
	defer closeBoth()

	fp.wg.Add(1)
	defer fp.wg.Done()

	var tunnelWG sync.WaitGroup
	tunnelWG.Go(func() {
		defer func() {
			_ = recover()
			closeBoth()
		}()
		_, _ = io.Copy(upstream, buf.Reader)
	})
	func() {
		defer func() {
			_ = recover()
			closeBoth()
		}()
		_, _ = io.Copy(client, upBR)
	}()
	tunnelWG.Wait()
}
