package acpgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func newCustodyTestGateway(t *testing.T, bao *fakeOpenBaoServer, logBuf *bytes.Buffer, requireStatusAuth bool) (*Gateway, *httptest.Server, string) {
	t.Helper()
	drivers := NewDriverRegistry()
	drivers.Register(&fakePoolDriver{name: "agy"})
	drivers.Register(&fakePoolDriver{name: "claude"})

	pol, err := ParsePolicy([]byte(`{
		"default_policy": "personal",
		"agents": {
			"agy-personal": {
				"provider": "agy-sub",
				"driver": "agy",
				"scope": "personal",
				"credential_provider": "agy",
				"models": ["gemini-2.5-pro"]
			},
			"claude-personal": {
				"provider": "claude-sub",
				"driver": "claude",
				"scope": "personal",
				"models": ["claude-opus-4-6"]
			}
		},
		"policies": {
			"personal": {"agent": "agy-personal", "model": "gemini-2.5-pro"}
		}
	}`), drivers)
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}

	var openBaoCfg OpenBaoConfig
	if bao != nil {
		openBaoCfg = OpenBaoConfig{
			Addr:             bao.srv.URL,
			Token:            secret.New(bao.token),
			AllowHTTP:        true,
			HydrationBaseDir: filepath.Join(t.TempDir(), "hydrated"),
		}
	}

	logger := slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	const ctrlToken = "custody-control-secret-token"
	gw, err := New(Config{
		PolicyStore:             NewPolicyStore(pol, drivers),
		Drivers:                 drivers,
		ControlPlaneURL:         "http://127.0.0.1:1",
		ControlToken:            secret.New(ctrlToken),
		OpenBao:                 openBaoCfg,
		RequireStatusAuth:       requireStatusAuth,
		AllowLoopbackSandboxURL: true,
	}, logger)
	if err != nil {
		t.Fatalf("New Gateway: %v", err)
	}
	t.Cleanup(gw.Close)
	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)
	return gw, srv, ctrlToken
}

func TestAuthProviderConnectAndRevokeWithOpenBaoCustody(t *testing.T) {
	bao := newFakeOpenBaoServer(t, "s.bao-custody-token")
	var logBuf bytes.Buffer
	gw, srv, ctrlToken := newCustodyTestGateway(t, bao, &logBuf, true)

	const secretCred = "sk-ant-super-secret-oauth-token-99887766"

	// Before connect, alice's catalog does not list claude-sub.
	catReq, _ := http.NewRequest(http.MethodGet, srv.URL+PathProviders, nil)
	catReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	catReq.Header.Set(HeaderTenantID, "tenant-test")
	catReq.Header.Set(HeaderPrincipal, "user:alice")
	catResp, err := http.DefaultClient.Do(catReq)
	if err != nil {
		t.Fatal(err)
	}
	var catBefore CatalogResponse
	if err := json.NewDecoder(catResp.Body).Decode(&catBefore); err != nil {
		t.Fatal(err)
	}
	_ = catResp.Body.Close()
	if _, ok := catBefore.Providers["claude-sub"]; ok {
		t.Fatalf("claude-sub should not appear before connect: %+v", catBefore.Providers)
	}

	// Connect claude-sub for alice.
	connectBody := `{"principal":"user:alice","provider":"claude-sub","credential":"` + secretCred + `","account":"alice-pro","opt_in_autonomous":true,"scopes":["chat","code"]}`
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/auth/providers/claude-sub/connect", strings.NewReader(connectBody))
	req.Header.Set("Authorization", "Bearer "+ctrlToken)
	req.Header.Set(HeaderTenantID, "tenant-test")
	req.Header.Set(HeaderPrincipal, "user:alice")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	rawResp, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST connect status = %d, body = %s", resp.StatusCode, rawResp)
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", resp.Header.Get("Cache-Control"))
	}
	// Secret MUST never be echoed in HTTP response or logs.
	if strings.Contains(string(rawResp), secretCred) {
		t.Fatalf("connect response leaked credential secret!")
	}
	if strings.Contains(logBuf.String(), secretCred) {
		t.Fatalf("gateway logs leaked credential secret!")
	}

	var receipt ProviderCredentialReceipt
	if err := json.Unmarshal(rawResp, &receipt); err != nil {
		t.Fatalf("decode connect receipt: %v", err)
	}
	if receipt.Status != "connected" || receipt.Principal != "user:alice" || receipt.UID != "alice" || receipt.Provider != "claude-sub" || receipt.Account != "alice-pro" || !receipt.OptInAutonomous || receipt.Version != 1 {
		t.Fatalf("unexpected connect receipt: %+v", receipt)
	}

	// Verify stored in fake OpenBao KV v2 at tenants/tenant-test/users/alice/claude-sub.
	entry, ok := bao.GetForTenant("tenant-test", "alice", "claude-sub")
	if !ok {
		t.Fatal("expected credential to be stored in OpenBao at tenants/tenant-test/users/alice/claude-sub")
	}
	if entry.data["credential"] != secretCred {
		t.Fatal("stored OpenBao credential mismatch")
	}
	if allow, _ := entry.data["allow_delegation"].(bool); !allow {
		t.Fatalf("allow_delegation = %v, want true", entry.data["allow_delegation"])
	}

	// Verify Hydrate succeeds immediately after connect.
	hydrated, err := gw.openBaoStore().HydrateForTenant(context.Background(), "tenant-test", "alice", "claude-sub")
	if err != nil {
		t.Fatalf("Hydrate after connect: %v", err)
	}
	defer func() { _ = hydrated.Cleanup() }()
	if _, err := os.Stat(filepath.Join(hydrated.Dir, "oauth_creds.json")); err != nil {
		t.Fatalf("expected hydrated oauth_creds.json: %v", err)
	}

	// Verify alice now sees claude-sub in /v1/providers, while bob does not (cross-user isolation).
	for _, tc := range []struct {
		principal string
		want      bool
	}{
		{"user:alice", true},
		{"user:bob", false},
	} {
		r, _ := http.NewRequest(http.MethodGet, srv.URL+PathProviders, nil)
		r.Header.Set("Authorization", "Bearer "+ctrlToken)
		r.Header.Set(HeaderTenantID, "tenant-test")
		r.Header.Set(HeaderPrincipal, tc.principal)
		cResp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		var cat CatalogResponse
		if err := json.NewDecoder(cResp.Body).Decode(&cat); err != nil {
			t.Fatal(err)
		}
		_ = cResp.Body.Close()
		_, has := cat.Providers["claude-sub"]
		if has != tc.want {
			t.Fatalf("principal %s claude-sub visible = %v, want %v", tc.principal, has, tc.want)
		}
	}

	// Also verify credential_provider mapping: agy-sub stores under tenants/tenant-test/users/alice/agy.
	agyReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/auth/providers/agy-sub/connect",
		strings.NewReader(`{"user_id":"alice","credential":"{\"access_token\":\"tok-a\",\"refresh_token\":\"ref-a\"}"}`))
	agyReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	agyReq.Header.Set(HeaderTenantID, "tenant-test")
	agyResp, err := http.DefaultClient.Do(agyReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = agyResp.Body.Close()
	if agyResp.StatusCode != http.StatusOK {
		t.Fatalf("POST agy-sub connect status = %d, want 200", agyResp.StatusCode)
	}
	if _, ok := bao.GetForTenant("tenant-test", "alice", "agy"); !ok {
		t.Fatal("expected agy-sub credential to be stored under credential_provider=agy")
	}

	// Revoke claude-sub for alice.
	revReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/auth/providers/claude-sub/revoke",
		strings.NewReader(`{"principal":"user:alice","provider":"claude-sub"}`))
	revReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	revReq.Header.Set(HeaderTenantID, "tenant-test")
	revReq.Header.Set(HeaderPrincipal, "user:alice")
	revResp, err := http.DefaultClient.Do(revReq)
	if err != nil {
		t.Fatal(err)
	}
	revBody, _ := io.ReadAll(revResp.Body)
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("POST revoke status = %d, body = %s", revResp.StatusCode, revBody)
	}
	if !strings.Contains(string(revBody), `"revoked":true`) || !strings.Contains(string(revBody), `"status":"revoked"`) {
		t.Fatalf("unexpected revoke response: %s", revBody)
	}
	if _, ok := bao.GetForTenant("tenant-test", "alice", "claude-sub"); ok {
		t.Fatal("expected credential to be deleted from OpenBao on revoke")
	}

	// Idempotent second revoke (empty body with header principal) still returns 200.
	rev2Req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/auth/providers/claude-sub/revoke", nil)
	rev2Req.Header.Set("Authorization", "Bearer "+ctrlToken)
	rev2Req.Header.Set(HeaderTenantID, "tenant-test")
	rev2Req.Header.Set(HeaderPrincipal, "user:alice")
	rev2Resp, err := http.DefaultClient.Do(rev2Req)
	if err != nil {
		t.Fatal(err)
	}
	_ = rev2Resp.Body.Close()
	if rev2Resp.StatusCode != http.StatusOK {
		t.Fatalf("idempotent revoke status = %d, want 200", rev2Resp.StatusCode)
	}
	if strings.Contains(logBuf.String(), secretCred) {
		t.Fatalf("gateway logs leaked credential secret after revoke!")
	}
}

func TestAuthProviderCustodyAuthValidationAndFailClosed(t *testing.T) {
	bao := newFakeOpenBaoServer(t, "s.bao-val-token")
	var logBuf bytes.Buffer
	_, srv, ctrlToken := newCustodyTestGateway(t, bao, &logBuf, true)

	const secretProbe = "super-secret-fail-closed-probe-12345"

	// 1. Missing or invalid bearer token -> 401 fail closed.
	for _, tc := range []struct {
		name string
		path string
		auth string
	}{
		{"connect_missing_auth", "/v1/auth/providers/claude-sub/connect", ""},
		{"connect_wrong_auth", "/v1/auth/providers/claude-sub/connect", "Bearer wrong-token"},
		{"revoke_missing_auth", "/v1/auth/providers/claude-sub/revoke", ""},
		{"revoke_wrong_auth", "/v1/auth/providers/claude-sub/revoke", "Bearer wrong-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+tc.path, strings.NewReader(`{"principal":"user:alice","credential":"`+secretProbe+`"}`))
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body=%s)", resp.StatusCode, body)
			}
			if !strings.Contains(resp.Header.Get("WWW-Authenticate"), "Bearer") {
				t.Fatalf("missing WWW-Authenticate header: %q", resp.Header.Get("WWW-Authenticate"))
			}
			if strings.Contains(string(body), secretProbe) {
				t.Fatal("401 response leaked secret")
			}
		})
	}

	// 2. Method not allowed -> 405.
	getReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/auth/providers/claude-sub/connect", nil)
	getReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET connect status = %d, want 405", getResp.StatusCode)
	}

	// 3. Malformed provider slugs / path traversal -> 400.
	badPaths := []string{
		"/v1/auth/providers/..%2fadmin/connect",
		"/v1/auth/providers/bad%2e%2e/connect",
		"/v1/auth/providers/UPPERCASE/connect",
		"/v1/auth/providers/-leading-dash/connect",
		"/v1/auth/providers/a..b/revoke",
	}
	for _, p := range badPaths {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+p, strings.NewReader(`{"principal":"user:alice","credential":"tok"}`))
		req.Header.Set("Authorization", "Bearer "+ctrlToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("path %q status = %d, want 400", p, resp.StatusCode)
		}
	}

	// 4. Empty credentials, malformed principals, provider mismatch, bad files/env -> 400; cross-user -> 403.
	cases := []struct {
		name      string
		path      string
		headerPri string
		body      string
		wantCode  int
	}{
		{"empty_credential", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"principal":"user:alice"}`, http.StatusBadRequest},
		{"whitespace_credential", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"principal":"user:alice","credential":"   "}`, http.StatusBadRequest},
		{"missing_principal", "/v1/auth/providers/claude-sub/connect", "", `{"credential":"tok"}`, http.StatusBadRequest},
		{"service_principal_rejected", "/v1/auth/providers/claude-sub/connect", "service:autonomous", `{"credential":"tok"}`, http.StatusBadRequest},
		{"traversal_user_id", "/v1/auth/providers/claude-sub/connect", "", `{"user_id":"../root","credential":"tok"}`, http.StatusBadRequest},
		{"provider_mismatch", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"provider":"other","credential":"tok"}`, http.StatusBadRequest},
		{"cross_user_header_vs_body", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"principal":"user:bob","credential":"` + secretProbe + `"}`, http.StatusForbidden},
		{"cross_user_revoke", "/v1/auth/providers/claude-sub/revoke", "user:alice", `{"user_id":"bob"}`, http.StatusForbidden},
		{"file_path_traversal", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"files":{"../escape":"` + secretProbe + `"}}`, http.StatusBadRequest},
		{"reserved_proxy_env", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"env":{"HTTPS_PROXY":"http://evil.invalid"}}`, http.StatusBadRequest},
		{"unknown_field_rejected", "/v1/auth/providers/claude-sub/connect", "user:alice", `{"credential":"tok","extra":1}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+ctrlToken)
			req.Header.Set(HeaderTenantID, "tenant-test")
			if tc.headerPri != "" {
				req.Header.Set(HeaderPrincipal, tc.headerPri)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Fatalf("%s: status = %d, want %d (body=%s)", tc.name, resp.StatusCode, tc.wantCode, b)
			}
			if strings.Contains(string(b), secretProbe) {
				t.Fatalf("%s: response leaked secret!", tc.name)
			}
		})
	}

	// 5. Unconfigured OpenBao -> 503 Service Unavailable.
	var uncfgLog bytes.Buffer
	_, uncfgSrv, uncfgTok := newCustodyTestGateway(t, nil, &uncfgLog, true)
	req, _ := http.NewRequest(http.MethodPost, uncfgSrv.URL+"/v1/auth/providers/claude-sub/connect",
		strings.NewReader(`{"principal":"user:alice","credential":"`+secretProbe+`"}`))
	req.Header.Set("Authorization", "Bearer "+uncfgTok)
	req.Header.Set(HeaderTenantID, "tenant-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured OpenBao status = %d, want 503 (body=%s)", resp.StatusCode, b)
	}
	if strings.Contains(string(b), secretProbe) || strings.Contains(uncfgLog.String(), secretProbe) {
		t.Fatal("503 path leaked secret!")
	}
}

func TestAuthProviderRevokeEvictsWarmPoolProcess(t *testing.T) {
	bao := newFakeOpenBaoServer(t, "s.bao-evict-token")
	bao.PutForTenant("tenant-test", "alice", "claude-sub", map[string]any{
		"files": map[string]any{
			"oauth_creds.json": `{"access_token":"tok-1"}`,
		},
	})
	var logBuf bytes.Buffer
	gw, srv, ctrlToken := newCustodyTestGateway(t, bao, &logBuf, true)

	pol := gw.policy.Current()
	agentCfg := pol.Agents["claude-personal"]
	drv, ok := gw.drivers.Lookup("claude")
	if !ok {
		t.Fatal("missing fake claude driver")
	}
	lease, err := gw.ACPSubPool().AcquireForTenant(context.Background(), "tenant-test", "alice", agentCfg, drv, gw.ProxyURL())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	credDir := lease.Credential().Dir
	lease.Release(context.Background(), false)

	if st := gw.ACPSubPool().Stats(); st.ActiveProcesses != 1 {
		t.Fatalf("active pool processes before revoke = %d, want 1", st.ActiveProcesses)
	}

	revReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/auth/providers/claude-sub/revoke", nil)
	revReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	revReq.Header.Set(HeaderTenantID, "tenant-test")
	revReq.Header.Set(HeaderPrincipal, "user:alice")
	revResp, err := http.DefaultClient.Do(revReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = revResp.Body.Close()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke status = %d, want 200", revResp.StatusCode)
	}

	if st := gw.ACPSubPool().Stats(); st.ActiveProcesses != 0 {
		t.Fatalf("active pool processes after revoke = %d, want 0", st.ActiveProcesses)
	}
	if _, err := os.Stat(credDir); !os.IsNotExist(err) {
		t.Fatalf("expected hydrated credential dir %s to be deleted on revoke, err=%v", credDir, err)
	}
	// Ensure revoke did NOT write the deleted credential back to OpenBao.
	if _, exists := bao.GetForTenant("tenant-test", "alice", "claude-sub"); exists {
		t.Fatal("revoked credential was unexpectedly written back to OpenBao")
	}
}

func TestACPStatusBearerAuthEnforcement(t *testing.T) {
	var logBuf bytes.Buffer
	_, srvStrict, ctrlToken := newCustodyTestGateway(t, nil, &logBuf, true)

	// Missing Authorization header -> 401 when RequireStatusAuth is true.
	resp, err := http.Get(srvStrict.URL + PathACPStatus)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /v1/acp/status without token = %d, want 401", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("WWW-Authenticate"), "Bearer") {
		t.Fatalf("missing WWW-Authenticate header: %q", resp.Header.Get("WWW-Authenticate"))
	}

	// Wrong bearer token -> 401.
	badReq, _ := http.NewRequest(http.MethodGet, srvStrict.URL+PathACPStatus, nil)
	badReq.Header.Set("Authorization", "Bearer wrong-token")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /v1/acp/status wrong token = %d, want 401", badResp.StatusCode)
	}

	// Valid bearer token -> 200 with StatusResponse JSON.
	okReq, _ := http.NewRequest(http.MethodGet, srvStrict.URL+PathACPStatus+"?tenant_id=tenant-test", nil)
	okReq.Header.Set("Authorization", "Bearer "+ctrlToken)
	okResp, err := http.DefaultClient.Do(okReq)
	if err != nil {
		t.Fatal(err)
	}
	var st StatusResponse
	if err := json.NewDecoder(okResp.Body).Decode(&st); err != nil {
		t.Fatalf("decode /v1/acp/status: %v", err)
	}
	_ = okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK || st.Policy.DefaultPolicy != "personal" {
		t.Fatalf("GET /v1/acp/status valid token = %d %+v", okResp.StatusCode, st.Policy)
	}

	// Even when RequireStatusAuth is false (legacy cmd/acp-gateway compat),
	// a malformed/wrong Authorization header still fails closed 401.
	_, srvLegacy, _ := newCustodyTestGateway(t, nil, &logBuf, false)
	badLegacyReq, _ := http.NewRequest(http.MethodGet, srvLegacy.URL+PathACPStatus, nil)
	badLegacyReq.Header.Set("Authorization", "Bearer invalid-token")
	badLegacyResp, err := http.DefaultClient.Do(badLegacyReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = badLegacyResp.Body.Close()
	if badLegacyResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /v1/acp/status legacy with bad auth = %d, want 401", badLegacyResp.StatusCode)
	}
}
