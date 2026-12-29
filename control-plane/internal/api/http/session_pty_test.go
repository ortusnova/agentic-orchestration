package apihttp

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func TestSessionPTYProxyRoundTripAndAuth(t *testing.T) {
	t.Parallel()

	// Fake upstream acp-broker GET /pty WebSocket server.
	var gotUpstreamAuth, gotUpstreamCmd string
	var gotUpstreamArgs []string
	brokerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pty" {
			http.NotFound(w, r)
			return
		}
		gotUpstreamAuth = r.Header.Get("Authorization")
		gotUpstreamCmd = r.URL.Query().Get("cmd")
		gotUpstreamArgs = r.URL.Query()["arg"]
		ws, err := upgradeACPWebSocket(w, r, ptyProxyMaxFrameBytes, ptyProxyMaxFrameBytes)
		if err != nil {
			return
		}
		defer func() { _ = ws.Close() }()

		// Expect resize text frame, then binary stdin frame, then reply with binary stdout + exit text frame.
		op1, p1, err := ws.readMessageWithOpcode()
		if err != nil || op1 != wsOpcodeText || !strings.Contains(string(p1), `"resize"`) {
			return
		}
		op2, p2, err := ws.readMessageWithOpcode()
		if err != nil || op2 != wsOpcodeBinary {
			return
		}
		_ = ws.writeFrame(wsOpcodeBinary, append([]byte("ECHO:"), p2...))
		_ = ws.writeFrame(wsOpcodeText, []byte(`{"type":"exit","code":0}`))
		ws.sendClose(wsCloseNormal)
	}))
	defer brokerSrv.Close()

	st, err := store.Open(t.Context(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, "tenant-a", "tenant-b")

	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	fpEng, err := filespolicy.NewEngine(filespolicy.EngineConfig{
		Policy:        filespolicy.PolicyConfig{SessionProfiles: filespolicy.DefaultSessionProfiles()},
		Catalog:       cat,
		SigningSecret: "test-secret",
	})
	if err != nil {
		t.Fatalf("filespolicy.NewEngine: %v", err)
	}
	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:        st,
		FilesPolicy:  fpEng,
		Catalog:      cat,
		Hatchet:      NewLocalHatchetLeaseClient(),
		BrokerClient: brokerSrv.Client(),
		DeployEnv:    "dev",
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	alice, err := domain.NewVerifiedPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   "tenant-a",
		Issuer:     TokenIssuer,
		Subject:    "alice",
		Username:   "alice",
		Roles:      []domain.Role{domain.RoleOperator},
		AuthMethod: domain.AuthMethodBearerToken,
	})
	if err != nil {
		t.Fatal(err)
	}

	auth, err := NewAuthenticator(AuthConfig{
		BearerTokens: []BearerTokenConfig{
			{
				Token:    "tok-alice",
				Subject:  "alice",
				Username: "alice",
				TenantID: "tenant-a",
				Roles:    []domain.Role{domain.RoleOperator},
			},
			{
				Token:    "tok-bob",
				Subject:  "bob",
				Username: "bob",
				TenantID: "tenant-b",
				Roles:    []domain.Role{domain.RoleOperator},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	mux := http.NewServeMux()
	RegisterInteractiveSessionRoutes(mux, auth, InteractiveSessionRouteDeps{
		Manager: mgr,
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()

	aliceCtx := ContextWithTenantID(t.Context(), alice.TenantID)
	created, err := mgr.Create(aliceCtx, alice, CreateSessionRequest{
		Profile:      "standard",
		WorkspaceURI: "scratch://pty-test",
	})
	if err != nil {
		t.Fatalf("Create session: %v", err)
	}
	sid := created.Session.ID

	if _, err := mgr.HandleBrokerCallback(aliceCtx, sid, BrokerCallbackRequest{
		BrokerURL:   brokerSrv.URL,
		ViewerToken: "broker-viewer-secret-xyz",
		State:       "running",
	}); err != nil {
		t.Fatalf("HandleBrokerCallback: %v", err)
	}

	// Unauthenticated client must be rejected before upgrade.
	unauthReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/sessions/"+sid+"/pty", nil)
	if err != nil {
		t.Fatal(err)
	}
	unauthResp, err := ts.Client().Do(unauthReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /pty status = %d, want 401", unauthResp.StatusCode)
	}

	// Cross-tenant operator (bob in tenant-b) must be rejected before upgrade.
	bobReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/api/v1/sessions/"+sid+"/pty", nil)
	if err != nil {
		t.Fatal(err)
	}
	bobReq.Header.Set("Authorization", "Bearer tok-bob")
	bobResp, err := ts.Client().Do(bobReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = bobResp.Body.Close()
	if bobResp.StatusCode != http.StatusNotFound && bobResp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant GET /pty status = %d, want 404 or 403", bobResp.StatusCode)
	}

	// Authenticated owner connects via WebSocket through ao-control to fake broker.
	wsURL := strings.Replace(ts.URL, "http://", "ws://", 1) + "/api/v1/sessions/" + sid + "/pty?cmd=bash&arg=-lc&arg=pwd&cols=90&rows=30"
	testDial := (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	client, err := dialUpstreamPTYWSWithDialer(t.Context(), wsURL, "tok-alice", testDial)
	if err != nil {
		t.Fatalf("dialUpstreamPTYWS: %v", err)
	}
	defer func() { _ = client.Close() }()

	if err := client.writeMaskedFrame(wsOpcodeText, []byte(`{"type":"resize","cols":120,"rows":40}`)); err != nil {
		t.Fatalf("write resize: %v", err)
	}
	if err := client.writeMaskedFrame(wsOpcodeBinary, []byte("ping-sandbox\n")); err != nil {
		t.Fatalf("write stdin: %v", err)
	}

	_ = client.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	opOut, outBytes, err := client.readMessageWithOpcode()
	if err != nil {
		t.Fatalf("read stdout frame: %v", err)
	}
	if opOut != wsOpcodeBinary || string(outBytes) != "ECHO:ping-sandbox\n" {
		t.Fatalf("stdout frame = (op=%d, %q), want binary ECHO:ping-sandbox", opOut, string(outBytes))
	}

	opExit, exitBytes, err := client.readMessageWithOpcode()
	if err != nil {
		t.Fatalf("read exit frame: %v", err)
	}
	var exitMsg map[string]any
	if opExit != wsOpcodeText || json.Unmarshal(exitBytes, &exitMsg) != nil || exitMsg["type"] != "exit" || exitMsg["code"] != float64(0) {
		t.Fatalf("exit frame = (op=%d, %q), want exit code 0", opExit, string(exitBytes))
	}

	if gotUpstreamAuth != "Bearer broker-viewer-secret-xyz" {
		t.Fatalf("upstream broker Authorization = %q, want Bearer broker-viewer-secret-xyz", gotUpstreamAuth)
	}
	if gotUpstreamCmd != "bash" || len(gotUpstreamArgs) != 2 || gotUpstreamArgs[0] != "-lc" || gotUpstreamArgs[1] != "pwd" {
		t.Fatalf("upstream query cmd=%q args=%v, want bash [-lc pwd]", gotUpstreamCmd, gotUpstreamArgs)
	}

	// Security regression checks:
	// 1. Human operator must be forbidden from injecting broker_url or viewer_token via POST /broker.
	smuggleReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/sessions/"+sid+"/broker",
		strings.NewReader(`{"broker_url":"http://169.254.169.254/latest/meta-data/","viewer_token":"ok"}`))
	if err != nil {
		t.Fatal(err)
	}
	smuggleReq.Header.Set("Authorization", "Bearer tok-alice")
	smuggleReq.Header.Set("Content-Type", "application/json")
	smuggleResp, err := ts.Client().Do(smuggleReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = smuggleResp.Body.Close()
	if smuggleResp.StatusCode != http.StatusForbidden {
		t.Fatalf("human operator POST /broker with broker_url status = %d, want 403", smuggleResp.StatusCode)
	}

	// 2. CRLF viewer_token must fail closed in both HandleBrokerCallback and dialUpstreamPTYWS.
	if _, err := mgr.HandleBrokerCallback(aliceCtx, sid, BrokerCallbackRequest{
		ViewerToken: "bad\r\nX-Injected: yes",
	}); err == nil {
		t.Fatal("expected CRLF viewer_token to fail closed in HandleBrokerCallback")
	}
	if _, err := dialUpstreamPTYWS(t.Context(), "ws://169.254.169.254:80/pty", "tok"); err == nil {
		t.Fatal("expected metadata IP 169.254.169.254 to be blocked by default SSRF dialer")
	}
	if _, err := dialUpstreamPTYWSWithDialer(t.Context(), wsURL, "bad\r\nInjected: 1", testDial); err == nil {
		t.Fatal("expected CRLF bearer token to fail closed in dialUpstreamPTYWS")
	}
}
