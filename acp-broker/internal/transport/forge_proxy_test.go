package transport_test

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transport"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestForgeProxyInjectsBearerAndRestrictsHosts(t *testing.T) {
	t.Parallel()

	var gotProxyAuth, gotTarget string
	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect only", http.StatusMethodNotAllowed)
			return
		}
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		gotTarget = r.Host
		c, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		_, _ = c.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
		line, _ := buf.ReadString('\n')
		_, _ = io.WriteString(c, "UPSTREAM:"+line)
	}))
	defer fakeEgress.Close()

	fp, err := transport.StartForgeProxy(t.Context(), fakeEgress.URL, secret.New("ao_tok_session_123"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("StartForgeProxy: %v", err)
	}
	defer func() { _ = fp.Close() }()

	proxyAddr := strings.TrimPrefix(fp.ProxyURL(), "http://")

	// 1. Non-GitHub host MUST fail closed with 403.
	cBad, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(t.Context(), "tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fmt.Fprint(cBad, "CONNECT evil.example.com:443 HTTP/1.1\r\nHost: evil.example.com:443\r\n\r\n")
	respBad, err := http.ReadResponse(bufio.NewReader(cBad), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	_ = respBad.Body.Close()
	_ = cBad.Close()
	if respBad.StatusCode != http.StatusForbidden {
		t.Fatalf("non-github CONNECT status = %d, want 403", respBad.StatusCode)
	}

	// 2. GitHub host tunnels to fakeEgress with injected Bearer token.
	cOK, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(t.Context(), "tcp", proxyAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cOK.Close() }()
	_, _ = fmt.Fprint(cOK, "CONNECT github.com:443 HTTP/1.1\r\nHost: github.com:443\r\n\r\n")
	br := bufio.NewReader(cOK)
	respOK, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("github CONNECT status = %d, want 200", respOK.StatusCode)
	}
	_, _ = io.WriteString(cOK, "hello-git\n")
	reply, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if reply != "UPSTREAM:hello-git\n" {
		t.Fatalf("tunnel reply = %q, want UPSTREAM:hello-git\\n", reply)
	}
	if gotProxyAuth != "Bearer ao_tok_session_123" || gotTarget != "github.com:443" {
		t.Fatalf("egress saw auth=%q target=%q", gotProxyAuth, gotTarget)
	}
}
