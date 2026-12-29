package transport

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// ForgeProxy is a pod-local loopback HTTP CONNECT forwarder started by
// acp-broker ONLY when AO_FORGE_ENABLED=1. It injects the session's short-lived
// AO_EGRESS_TOKEN via Proxy-Authorization strictly toward the configured
// ao-egress endpoint for GitHub forge hosts (github.com:443, api.github.com:443),
// keeping even the session egress token out of child shell/git/gh environments.
type ForgeProxy struct {
	ln          net.Listener
	srv         *http.Server
	egressAddr  string
	egressToken secret.Secret
	log         *slog.Logger
	wg          sync.WaitGroup
}

// StartForgeProxy starts a loopback CONNECT proxy forwarding GitHub forge
// traffic to egressURL authenticated with token.
func StartForgeProxy(ctx context.Context, egressURL string, token secret.Secret, log *slog.Logger) (*ForgeProxy, error) {
	rawURL := strings.TrimSpace(egressURL)
	if rawURL == "" {
		return nil, errors.New("forge proxy: egress URL is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("forge proxy: invalid egress URL %q", egressURL)
	}
	egressAddr := u.Host
	if u.Port() == "" {
		if strings.EqualFold(u.Scheme, "https") {
			egressAddr = net.JoinHostPort(u.Hostname(), "443")
		} else {
			egressAddr = net.JoinHostPort(u.Hostname(), "80")
		}
	}
	if strings.TrimSpace(token.Expose()) == "" {
		return nil, errors.New("forge proxy: egress session token is required")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("forge proxy: listen loopback: %w", err)
	}

	fp := &ForgeProxy{
		ln:          ln,
		egressAddr:  egressAddr,
		egressToken: token,
		log:         log,
	}
	fp.srv = &http.Server{
		Handler:           fp,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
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
	})

	return fp, nil
}

// ProxyURL returns the loopback http://127.0.0.1:<port> URL suitable for
// HTTP_PROXY / HTTPS_PROXY in sandbox child processes.
func (fp *ForgeProxy) ProxyURL() string {
	if fp == nil || fp.ln == nil {
		return ""
	}
	return "http://" + fp.ln.Addr().String()
}

// Close shuts down the loopback listener and waits for active goroutines to exit.
func (fp *ForgeProxy) Close() error {
	if fp == nil || fp.srv == nil {
		return nil
	}
	err := fp.srv.Close()
	fp.wg.Wait()
	return err
}

func isAllowedForgeConnectHost(host string) bool {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "github.com:443", "api.github.com:443":
		return true
	default:
		return false
	}
}

// ServeHTTP forwards CONNECT requests for GitHub forge hosts to ao-egress with
// Proxy-Authorization: Bearer <AO_EGRESS_TOKEN>. All other hosts/methods fail closed.
func (fp *ForgeProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
		return
	}
	target := strings.TrimSpace(r.Host)
	if !isAllowedForgeConnectHost(target) {
		http.Error(w, "host not permitted by sandbox forge proxy", http.StatusForbidden)
		return
	}

	upstream, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(r.Context(), "tcp", fp.egressAddr)
	if err != nil {
		fp.log.Warn("forge proxy dial egress failed", slog.String("error", err.Error()))
		http.Error(w, "egress unreachable", http.StatusBadGateway)
		return
	}

	_ = upstream.SetDeadline(time.Now().Add(20 * time.Second))
	_, err = fmt.Fprintf(upstream, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Bearer %s\r\n\r\n",
		target, target, strings.TrimSpace(fp.egressToken.Expose()))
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
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = upstream.Close()
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		return
	}
	_ = resp.Body.Close()
	_ = upstream.SetDeadline(time.Time{})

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

	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			_ = client.Close()
			_ = upstream.Close()
		})
	}
	defer closeBoth()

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
