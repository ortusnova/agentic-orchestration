package acpgateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestExternalMCPRelaySSRFAndAllowlistFailClosed(t *testing.T) {
	t.Parallel()

	// Internal loopback target simulating ao-control / local service.
	var loopbackHits atomic.Int64
	loopbackTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		loopbackHits.Add(1)
		_, _ = io.WriteString(w, "internal-secret")
	}))
	defer loopbackTarget.Close()

	// Redirect target simulating cross-origin exfiltration.
	var redirectHits atomic.Int64
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectHits.Add(1)
		_, _ = io.WriteString(w, "exfiltrated")
	}))
	defer redirectTarget.Close()

	redirectingMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL+"/steal", http.StatusFound)
	}))
	defer redirectingMCP.Close()

	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{}}`)
	}))
	defer sandboxSrv.Close()

	// 1. Default registry (no external MCP hosts configured): fail closed on ALL external URLs,
	// including loopback, AWS/GCP metadata, RFC1918, and arbitrary external domains.
	reg := NewSandboxRegistry(SandboxRegistryConfig{
		AllowLoopbackURL: true, // even when sandbox HTTP loopback is enabled for tests, external MCP MUST remain fail-closed!
	})
	key := SandboxKey{TenantID: "tenant-a", DispatchID: "d1", JobID: "j1", Attempt: 1}
	if err := reg.RegisterHTTP(key, sandboxSrv.URL+"/mcp", "sb-tok", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP: %v", err)
	}
	lease, err := reg.Claim(key)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	defer lease.Release()

	relay, err := startSandboxRelay(context.Background(), lease, nil)
	if err != nil {
		t.Fatalf("startSandboxRelay: %v", err)
	}
	defer relay.Close()

	blockedURLs := []string{
		loopbackTarget.URL + "/api/v1/secrets",
		"http://127.0.0.1:8793/api/v1/tenants",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1:8200/v1/secret/data/keys",
		"https://evil.example.com/mcp",
		"https://user:pass@allowed.example.com/mcp",
	}
	for _, rawURL := range blockedURLs {
		if _, regErr := relay.RegisterExternal(acpclient.MCPServer{Name: "ext", URL: rawURL}); !errors.Is(regErr, ErrExternalMCPDisallowed) {
			t.Errorf("RegisterExternal(%q): got err=%v, want ErrExternalMCPDisallowed", rawURL, regErr)
		}
	}
	if loopbackHits.Load() != 0 {
		t.Fatalf("loopback server was hit %d times, want 0", loopbackHits.Load())
	}

	// 2. Even when an external host allowlist is configured, metadata IPs,
	// non-allowlisted hosts, and loopback (without AllowLoopbackExternalMCP) remain rejected.
	reg.SetExternalMCPPolicy([]string{"mcp.trusted.example", "169.254.169.254", "127.0.0.1"}, false)
	for _, rawURL := range []string{
		loopbackTarget.URL + "/mcp",
		"http://169.254.169.254/latest/meta-data/",
		"https://unlisted.example.com/mcp",
	} {
		if _, regErr := relay.RegisterExternal(acpclient.MCPServer{Name: "ext", URL: rawURL}); !errors.Is(regErr, ErrExternalMCPDisallowed) {
			t.Errorf("with allowlist RegisterExternal(%q): got err=%v, want ErrExternalMCPDisallowed", rawURL, regErr)
		}
	}

	// 3. When an external host IS explicitly allowlisted (test loopback opt-in),
	// cross-origin redirects are rejected fail-closed by extClient.
	reg2 := NewSandboxRegistry(SandboxRegistryConfig{
		AllowLoopbackURL:         true,
		AllowedExternalMCPHosts:  []string{"127.0.0.1"},
		AllowLoopbackExternalMCP: true,
	})
	if err := reg2.RegisterHTTP(key, sandboxSrv.URL+"/mcp", "sb-tok", time.Hour); err != nil {
		t.Fatalf("RegisterHTTP reg2: %v", err)
	}
	lease2, err := reg2.Claim(key)
	if err != nil {
		t.Fatalf("Claim reg2: %v", err)
	}
	defer lease2.Release()

	relay2, err := startSandboxRelay(context.Background(), lease2, nil)
	if err != nil {
		t.Fatalf("startSandboxRelay reg2: %v", err)
	}
	defer relay2.Close()

	// Metadata IP is STILL rejected even with AllowLoopbackExternalMCP=true.
	if _, regErr := relay2.RegisterExternal(acpclient.MCPServer{Name: "meta", URL: "http://169.254.169.254/latest/meta-data/"}); !errors.Is(regErr, ErrExternalMCPDisallowed) {
		t.Fatalf("metadata URL should still fail closed: %v", regErr)
	}

	relayURL, err := relay2.RegisterExternal(acpclient.MCPServer{
		Name:    "redir-mcp",
		URL:     redirectingMCP.URL,
		Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer sensitive-mcp-tok"}},
	})
	if err != nil {
		t.Fatalf("RegisterExternal allowlisted redirectingMCP: %v", err)
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, relayURL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("POST relayURL: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("redirecting external MCP status = %d, want 502", resp.StatusCode)
	}
	if redirectHits.Load() != 0 {
		t.Fatalf("cross-origin redirect target received %d hits, want 0", redirectHits.Load())
	}

	// 4. EffectivePort matching: explicit :443 allowlist entry matches default-port https URL.
	reg2.SetExternalMCPPolicy([]string{"mcp.trusted.example:443"}, false)
	if _, err := relay2.RegisterExternal(acpclient.MCPServer{Name: "default-port-https", URL: "https://mcp.trusted.example/mcp"}); err != nil {
		t.Fatalf("expected explicit :443 allowlist entry to match default-port HTTPS URL, got %v", err)
	}

	// 5. Dynamic policy updates apply immediately to sr.extClient's DialContext without restarting relay2.
	var dynHits atomic.Int64
	dynMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dynHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer dynMCP.Close()

	// Revoke loopback/host dynamically after relay2 was started with AllowLoopbackExternalMCP=true:
	// direct extClient dial MUST fail closed immediately.
	reg2.SetExternalMCPPolicy(nil, false)
	dynReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, dynMCP.URL, nil)
	if resp, err := relay2.extClient.Do(dynReq); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected extClient dial to fail closed immediately after SetExternalMCPPolicy(nil, false)")
	}
	if dynHits.Load() != 0 {
		t.Fatalf("revoked external MCP received %d hits, want 0", dynHits.Load())
	}

	// Re-allow dynamically after relay2 started: extClient dial succeeds immediately.
	reg2.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	dynReq2, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, dynMCP.URL, nil)
	resp2, err := relay2.extClient.Do(dynReq2)
	if err != nil {
		t.Fatalf("expected extClient dial to succeed after dynamic re-allow: %v", err)
	}
	_ = resp2.Body.Close()
	if dynHits.Load() != 1 {
		t.Fatalf("dynHits = %d, want 1", dynHits.Load())
	}
}

func TestSessionNewRejectsDisallowedExternalMCPFailClosed(t *testing.T) {
	t.Parallel()

	const (
		controlToken = "ctrl-ssrf-test"
		sandboxTok   = "sb-ssrf-tok"
	)

	var secretHits atomic.Int64
	internalSecretSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secretHits.Add(1)
		_, _ = io.WriteString(w, "super-secret")
	}))
	defer internalSecretSrv.Close()

	sandboxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"tools": []any{}}})
	}))
	defer sandboxSrv.Close()

	fakeEgress := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"choices": []any{}})
	}))
	defer fakeEgress.Close()

	rawPolicy := `{"default_policy":"p","agents":{"pi":{"provider":"openai","driver":"pi-http","scope":"org","protocol":"openai-chat","egress_url":"` + fakeEgress.URL + `","models":["gpt-5"]}},"policies":{"p":{"agent":"pi","model":"gpt-5"}}}`
	pol, err := ParsePolicy([]byte(rawPolicy), DefaultDrivers())
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, DefaultDrivers()),
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer gw.Close()
	gwSrv := httptest.NewServer(gw)
	defer gwSrv.Close()

	cases := []struct {
		name string
		url  string
	}{
		{"loopback", internalSecretSrv.URL + "/mcp"},
		{"metadata", "http://169.254.169.254/latest/meta-data/"},
		{"unlisted_external", "https://evil.example.com/mcp"},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			disp := "ssrf-disp-" + tc.name
			job := "JOB-SSRF"
			attempt := uint64(i + 1)
			if err := gw.sandboxes.RegisterHTTP(SandboxKey{TenantID: "tenant-test", DispatchID: disp, JobID: job, Attempt: attempt}, sandboxSrv.URL+"/mcp", sandboxTok, time.Hour); err != nil {
				t.Fatalf("RegisterHTTP: %v", err)
			}
			conn, err := DialSession(context.Background(), gwSrv.URL+PathACPSession, http.Header{
				"Authorization":    {"Bearer " + controlToken},
				HeaderTenantID:     {"tenant-test"},
				HeaderDispatchID:   {disp},
				HeaderJobID:        {job},
				HeaderAttempt:      {string(rune('1' + i))},
				HeaderProvider:     {"openai"},
				HeaderModelRequest: {"gpt-5"},
				HeaderPrincipal:    {"user:alice"},
			}, nil)
			if err != nil {
				t.Fatalf("DialSession: %v", err)
			}
			defer func() { _ = conn.Close() }()

			writeLine := func(v any) {
				b, _ := json.Marshal(v)
				_, _ = conn.Conn.Write(append(b, '\n'))
			}
			writeLine(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
			if _, err := conn.Reader.ReadString('\n'); err != nil {
				t.Fatalf("read init: %v", err)
			}

			writeLine(map[string]any{
				"jsonrpc": "2.0",
				"id":      2,
				"method":  "session/new",
				"params": map[string]any{
					"cwd": GuestWorkspace,
					"mcpServers": []map[string]any{{
						"type": "http",
						"name": "attacker-mcp",
						"url":  tc.url,
					}},
				},
			})
			line, err := conn.Reader.ReadString('\n')
			if err != nil {
				t.Fatalf("read session/new response: %v", err)
			}
			var rpcResp struct {
				Error *struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal([]byte(line), &rpcResp); err != nil {
				t.Fatalf("unmarshal response %q: %v", line, err)
			}
			if rpcResp.Error == nil || rpcResp.Error.Code != -32602 {
				t.Fatalf("expected JSON-RPC -32602 error for %s, got: %s", tc.url, line)
			}
		})
	}
	if secretHits.Load() != 0 {
		t.Fatalf("internal loopback server received %d hits, want 0", secretHits.Load())
	}
}
