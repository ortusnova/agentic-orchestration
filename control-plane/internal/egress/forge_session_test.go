package egress

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSessionTokenForgeConnectFailClosedAndPolicyEnforcement(t *testing.T) {
	t.Parallel()

	ca := newTestCA(t)
	certPath, keyPath := writeTestCAFiles(t, ca)

	cp := newFakeControlPlaneTokenServer(t)
	// Session 1: carries an explicit read-only grant for ortusnova/agentic-orchestration.
	cp.grants["sess-tok-ro"] = Grant{
		TenantID:  "tenant-a",
		Job:       "interactive-s1",
		Attempt:   1,
		Flow:      SessionFlow,
		Principal: "user:alice",
		SessionID: "s1",
		Forge: &GrantForge{
			Repositories: []ForgeRepository{{
				Repository: "ortusnova/agentic-orchestration",
				Access:     ForgeAccessRead,
				Permissions: map[string]string{
					"contents":      "read",
					"pull_requests": "read",
				},
			}},
		},
	}
	cp.forgeTokens["sess-tok-ro"] = struct {
		repos     []ForgeRepository
		expiresAt time.Time
	}{
		expiresAt: time.Now().Add(time.Hour),
		repos: []ForgeRepository{{
			Repository: "ortusnova/agentic-orchestration",
			Access:     ForgeAccessRead,
			Permissions: map[string]string{
				"contents":      "read",
				"pull_requests": "read",
			},
			Token: "ghp_hydrated_ro_token",
		}},
	}

	// Session 2: NO forge grants -> must fail closed with 407 on CONNECT.
	cp.grants["sess-tok-none"] = Grant{
		TenantID:  "tenant-a",
		Job:       "interactive-s2",
		Attempt:   1,
		Flow:      SessionFlow,
		Principal: "user:alice",
		SessionID: "s2",
	}

	dir := t.TempDir()
	ctrlFile := filepath.Join(dir, "ctrl")
	passFile := filepath.Join(dir, "pass")
	if err := os.WriteFile(ctrlFile, []byte(controlToken), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passFile, []byte("test-nono-pass"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Fake upstream GitHub API behind the attempt's nono, signed by the test CA.
	leafCert, err := ca.leaf("api.github.com")
	if err != nil {
		t.Fatal(err)
	}
	upstreamAPI := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"ok":true,"path":%q}`, r.URL.Path)
	}))
	upstreamAPI.TLS = &tls.Config{Certificates: []tls.Certificate{*leafCert}, MinVersion: tls.VersionTLS12}
	upstreamAPI.StartTLS()
	defer upstreamAPI.Close()

	// Fake per-attempt nono CONNECT proxy forwarding directly to upstreamAPI.
	fakeNono := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "connect only", http.StatusMethodNotAllowed)
			return
		}
		target := strings.TrimPrefix(upstreamAPI.URL, "https://")
		up, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(r.Context(), "tcp", target)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		c, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		_, _ = c.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
		pipe(c, buf.Reader, up, up)
	}))
	defer fakeNono.Close()

	gate, err := New(Config{
		ControlPlane:       cp.URL,
		ControlTokenFile:   ctrlFile,
		Nono:               strings.TrimPrefix(fakeNono.URL, "http://"),
		NonoPassFile:       passFile,
		AllowSessionTokens: true,
		ForgeTokens: &ForgeTokens{
			Nono:    "nono",
			CACert:  certPath,
			CAKey:   keyPath,
			Dir:     filepath.Join(dir, "forge"),
			Capture: []string{"ao-control", CredentialCommand},
		},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New gate: %v", err)
	}
	gate.forge.start = func(_ *attemptNono, _ string) (string, func(), error) {
		return strings.TrimPrefix(fakeNono.URL, "http://"), func() {}, nil
	}
	gateSrv := httptest.NewServer(gate)
	defer gateSrv.Close()

	connectStatus := func(token, host string) (int, net.Conn) {
		t.Helper()
		conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", strings.TrimPrefix(gateSrv.URL, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Bearer %s\r\n\r\n", host, host, token)
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode, conn
	}

	// 1. Session token WITHOUT forge grants MUST fail closed with 407.
	status, c1 := connectStatus("sess-tok-none", "api.github.com:443")
	_ = c1.Close()
	if status != http.StatusProxyAuthRequired {
		t.Fatalf("session token without forge grants status = %d, want 407", status)
	}

	// 2. Session token WITH forge grants targeting non-forge host MUST fail closed with 407.
	status, c2 := connectStatus("sess-tok-ro", "example.com:443")
	_ = c2.Close()
	if status != http.StatusProxyAuthRequired {
		t.Fatalf("session token targeting non-forge host status = %d, want 407", status)
	}

	// 3. Session token WITH read-only grant targeting api.github.com:443 connects,
	//    allows GET on granted repo, blocks POST (write) on granted repo with 403,
	//    and blocks GET on ungranted repo with 403!
	status, c3 := connectStatus("sess-tok-ro", "api.github.com:443")
	if status != http.StatusOK {
		_ = c3.Close()
		t.Fatalf("session token with forge grant CONNECT status = %d, want 200", status)
	}
	tlsConn := tls.Client(c3, &tls.Config{
		ServerName: "api.github.com",
		RootCAs:    ca.pool,
		MinVersion: tls.VersionTLS12,
	})
	defer func() { _ = tlsConn.Close() }()
	if err := tlsConn.HandshakeContext(t.Context()); err != nil {
		t.Fatalf("TLS handshake through forge policy proxy: %v", err)
	}
	br := bufio.NewReader(tlsConn)

	doTLSReq := func(method, path string) int {
		t.Helper()
		_, err := fmt.Fprintf(tlsConn, "%s %s HTTP/1.1\r\nHost: api.github.com\r\nContent-Length: 0\r\n\r\n", method, path)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(br, &http.Request{Method: method})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if code := doTLSReq(http.MethodGet, "/repos/ortusnova/agentic-orchestration/pulls"); code != http.StatusOK {
		t.Fatalf("GET granted repo pulls = %d, want 200", code)
	}
	if code := doTLSReq(http.MethodPost, "/repos/ortusnova/agentic-orchestration/pulls"); code != http.StatusForbidden {
		t.Fatalf("POST granted RO repo pulls = %d, want 403", code)
	}
	if code := doTLSReq(http.MethodGet, "/repos/other-org/secret-repo/pulls"); code != http.StatusForbidden {
		t.Fatalf("GET ungranted repo pulls = %d, want 403", code)
	}
}
