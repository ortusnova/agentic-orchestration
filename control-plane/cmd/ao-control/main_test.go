package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/admin"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func writeTempCA(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ao-control-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal CA key: %v", err)
	}
	certPath = filepath.Join(dir, "ca.crt")
	keyPath = filepath.Join(dir, "ca.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

const testValidACPPolicyJSON = `{
	"default_policy": "build",
	"agents": {
		"agy": {
			"driver": "agy",
			"binary": "/bin/true",
			"request_timeout": "30s",
			"stop_grace": "2s"
		}
	},
	"policies": {
		"build": {
			"agent": "agy",
			"model": "claude-sonnet-4"
		}
	}
}`

func writeTempSecret(t *testing.T, dir, name, value string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(value+"\n"), 0o600); err != nil {
		t.Fatalf("write secret %s: %v", name, err)
	}
	return p
}

const testPlatformTenantID = domain.TenantID("tenant-test")

func ensureBootstrappedSQLiteForTest(t *testing.T, args []string) {
	t.Helper()
	var sqlitePath string
	for i := range len(args) {
		if args[i] == "-sqlite-path" || args[i] == "--sqlite-path" {
			if i+1 < len(args) {
				sqlitePath = args[i+1]
			}
		} else if after, ok := strings.CutPrefix(args[i], "-sqlite-path="); ok {
			sqlitePath = after
		} else if after, ok := strings.CutPrefix(args[i], "--sqlite-path="); ok {
			sqlitePath = after
		}
	}
	if sqlitePath == "" || sqlitePath == ":memory:" {
		return
	}
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: sqlitePath})
	if err != nil {
		t.Fatalf("bootstrap check store.Open(%s): %v", sqlitePath, err)
	}
	_, verifyErr := admin.VerifyBootstrapped(ctx, st)
	_ = st.Close()
	if verifyErr == nil {
		return
	}
	var out, errBuf bytes.Buffer
	if err := admin.RunInstall(ctx, []string{
		"-sqlite-path", sqlitePath,
		"-tenant-id", string(testPlatformTenantID),
	}, &out, &errBuf); err != nil && !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("bootstrap test sqlite %s via admin.RunInstall: %v (%s)", sqlitePath, err, errBuf.String())
	}
}

func seedProxyMembershipsForTest(t *testing.T, sqlitePath string, tenantID domain.TenantID, subjects map[string][]domain.Role) {
	t.Helper()
	ensureBootstrappedSQLiteForTest(t, []string{"-sqlite-path=" + sqlitePath})
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{SQLitePath: sqlitePath})
	if err != nil {
		t.Fatalf("seedProxyMembershipsForTest store.Open(%s): %v", sqlitePath, err)
	}
	defer func() { _ = st.Close() }()
	if err := st.System(ctx, func(sys system.Repos) error {
		for sub, roles := range subjects {
			if _, err := sys.Tenants.UpsertMembership(ctx, domain.TenantMembership{
				TenantID: tenantID,
				Issuer:   apihttp.ProxyIssuer,
				Subject:  sub,
				Roles:    roles,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seedProxyMembershipsForTest: %v", err)
	}
}

func TestControlRoleStartupFailsClosedWhenUnbootstrapped(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "unbootstrapped.db")
	ctrlTok := writeTempSecret(t, dir, "ctrl-tok", "test-ctrl-tok")
	sessSec := writeTempSecret(t, dir, "sess-sec", "test-sess-sec-1234567890")
	var logBuf bytes.Buffer
	err := run(context.Background(), []string{
		"-role=control",
		"-control-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-control-token-file=" + ctrlTok,
		"-session-secret-file=" + sessSec,
	}, &logBuf, nil, nil)
	if !domain.IsCode(err, domain.ErrCodeFailedPrecondition) {
		t.Fatalf("unbootstrapped ao-control run err = %v, want ErrCodeFailedPrecondition", err)
	}
}

func startRole(t *testing.T, args []string) readyAddrs {
	t.Helper()
	ensureBootstrappedSQLiteForTest(t, args)
	ctx, cancel := context.WithCancel(context.Background())
	readyCh := make(chan readyAddrs, 1)
	errCh := make(chan error, 1)
	var logBuf bytes.Buffer

	go func() {
		errCh <- run(ctx, args, &logBuf, nil, func(a readyAddrs) {
			readyCh <- a
		})
	}()

	select {
	case addrs := <-readyCh:
		t.Cleanup(func() {
			cancel()
			select {
			case err := <-errCh:
				if err != nil {
					t.Errorf("ao-control shutdown error: %v\nlogs:\n%s", err, logBuf.String())
				}
			case <-time.After(10 * time.Second):
				t.Errorf("timed out waiting for ao-control graceful shutdown")
			}
		})
		return addrs
	case err := <-errCh:
		cancel()
		t.Fatalf("ao-control exited before ready: %v\nlogs:\n%s", err, logBuf.String())
		return readyAddrs{}
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for ao-control ready\nlogs:\n%s", logBuf.String())
		return readyAddrs{}
	}
}

func httpDoJSON(t *testing.T, method, targetURL string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, targetURL, rdr)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, targetURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	cl := &http.Client{Timeout: 5 * time.Second}
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatalf("do %s %s: %v", method, targetURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, targetURL, err)
	}
	return resp.StatusCode, raw
}

// TestWorkClassConfigFlagInvalidOverlayFailsClosed verifies that an invalid or
// missing -workclass-config overlay fails closed at startup across roles
// (preserving invariant.workclass_fail_closed for ao-control).
func TestWorkClassConfigFlagInvalidOverlayFailsClosed(t *testing.T) {
	dir := t.TempDir()
	badPath := filepath.Join(dir, "bad-overlay.json")
	content := `{"workclasses":{"autonomous-feature":{"gates":{"ship":"unknown_gate"}}}}`
	if err := os.WriteFile(badPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := parseFlags([]string{"-workclass-config", badPath}, io.Discard)
	if err == nil {
		t.Fatal("parseFlags with invalid -workclass-config succeeded, want fail-closed error")
	}
	if !strings.Contains(err.Error(), "unknown ship gate") {
		t.Fatalf("error = %q, want substring 'unknown ship gate'", err.Error())
	}

	_, err = parseFlags([]string{"-role=egress", "-workclass-config", badPath}, io.Discard)
	if err == nil {
		t.Fatal("parseFlags(-role=egress) with invalid -workclass-config succeeded, want fail-closed error")
	}

	_, err = parseFlags([]string{"-workclass-config", filepath.Join(dir, "missing.json")}, io.Discard)
	if err == nil {
		t.Fatal("parseFlags with missing -workclass-config succeeded, want fail-closed error")
	}

	validPath := filepath.Join(dir, "valid-overlay.json")
	validContent := `{
		"version": "v1",
		"node": "test-node",
		"planning_store": { "repo": "example-org/specs" },
		"workclasses": {
			"ops-triage": { "budget": { "concurrency": 5 } }
		}
	}`
	if err := os.WriteFile(validPath, []byte(validContent), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseFlags([]string{"-workclass-config", validPath}, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags with valid -workclass-config failed: %v", err)
	}
	if cfg.WorkClasses == nil || cfg.WorkClasses.Node() != "test-node" {
		t.Fatalf("unexpected WorkClasses catalog: %+v", cfg.WorkClasses)
	}
	wc, ok := cfg.WorkClasses.Get(workclass.PresetOpsTriage)
	if !ok || wc.Budget.Concurrency != 5 {
		t.Fatalf("ops-triage = %+v, want concurrency=5", wc)
	}
}

func TestParseRoleAndEnvFallbackFailClosed(t *testing.T) {
	t.Setenv("AO_ROLE", "")
	cfg, err := parseFlags(nil, io.Discard)
	if err != nil {
		t.Fatalf("parseFlags(nil): %v", err)
	}
	if cfg.Role != RoleAll {
		t.Fatalf("default Role = %q, want %q", cfg.Role, RoleAll)
	}
	if cfg.ControlListen != DefaultControlListen || cfg.EgressListen != DefaultEgressListen || cfg.ACPListen != DefaultACPListen {
		t.Fatalf("unexpected default listens: control=%q egress=%q acp=%q", cfg.ControlListen, cfg.EgressListen, cfg.ACPListen)
	}

	for _, want := range []Role{RoleAll, RoleControl, RoleEgress, RoleACP} {
		t.Setenv("AO_ROLE", string(want))
		got, err := parseFlags(nil, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags with AO_ROLE=%s: %v", want, err)
		}
		if got.Role != want {
			t.Fatalf("Role = %q, want %q", got.Role, want)
		}
	}

	// Unknown --role MUST fail closed.
	t.Setenv("AO_ROLE", "")
	if _, err := parseFlags([]string{"-role", "bogus"}, io.Discard); err == nil {
		t.Fatal("expected unknown --role=bogus to fail closed")
	}
	if err := run(context.Background(), []string{"-role=invalid-role"}, io.Discard, nil, nil); err == nil {
		t.Fatal("expected run(-role=invalid-role) to fail closed")
	}
}

func TestCredentialCommandFastPath(t *testing.T) {
	// Missing args fails with errCredentialUsage.
	var out bytes.Buffer
	if err := runCredentialHelper([]string{"only-one-arg"}, "owner", &out); err == nil {
		t.Fatal("expected usage error for wrong arg count")
	}

	// Valid credential directory returns scoped bearer and basic credentials.
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "tokens"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tokens", "example-org"), []byte("ghs_test_scoped_token_123"), 0o600); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	if err := runCredentialHelper([]string{dir, "bearer"}, "example-org", &out); err != nil {
		t.Fatalf("runCredentialHelper bearer: %v", err)
	}
	if got := strings.TrimSpace(out.String()); got != "ghs_test_scoped_token_123" {
		t.Fatalf("bearer credential = %q, want ghs_test_scoped_token_123", got)
	}

	out.Reset()
	if err := runCredentialHelper([]string{dir, "basic"}, "example-org", &out); err != nil {
		t.Fatalf("runCredentialHelper basic: %v", err)
	}
	if got := strings.TrimSpace(out.String()); got == "" || got == "ghs_test_scoped_token_123" {
		t.Fatalf("expected base64 basic credential, got %q", got)
	}
}

func TestProbeSubcommandHTTPAndTCP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/auth":
			if r.Header.Get("Authorization") != "Bearer probe-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("authorized"))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	// -url 200 OK with -print
	var stdout bytes.Buffer
	if err := runProbe([]string{"-url", srv.URL + "/healthz", "-print", "-timeout", "2s"}, &stdout, io.Discard); err != nil {
		t.Fatalf("probe -url /healthz failed: %v", err)
	}
	if !strings.Contains(stdout.String(), `"status":"ok"`) {
		t.Fatalf("probe -print stdout = %q", stdout.String())
	}

	// Non-2xx fails closed.
	if err := runProbe([]string{"-url", srv.URL + "/broken"}, io.Discard, io.Discard); err == nil {
		t.Fatal("expected non-2xx HTTP probe to fail")
	}

	// Bearer token file support.
	tokFile := writeTempSecret(t, t.TempDir(), "probe-tok", "probe-secret")
	if err := runProbe([]string{"-bearer-file", tokFile, srv.URL + "/auth"}, io.Discard, io.Discard); err != nil {
		t.Fatalf("probe with -bearer-file failed: %v", err)
	}

	// TCP probe via -tcp and positional tcp://HOST:PORT.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if err := runProbe([]string{"-tcp", ln.Addr().String(), "-timeout", "2s"}, io.Discard, io.Discard); err != nil {
		t.Fatalf("probe -tcp failed: %v", err)
	}
	if err := runProbe([]string{"tcp://" + ln.Addr().String()}, io.Discard, io.Discard); err != nil {
		t.Fatalf("probe tcp:// positional failed: %v", err)
	}

	// Invalid arguments fail closed.
	if err := runProbe(nil, io.Discard, io.Discard); err == nil {
		t.Fatal("expected empty probe args to fail")
	}
	if err := runProbe([]string{"-url", srv.URL, "-tcp", ln.Addr().String()}, io.Discard, io.Discard); err == nil {
		t.Fatal("expected conflicting -url and -tcp to fail")
	}
}

func TestEgressRoleStartsWithZeroDBOrHatchetCredentials(t *testing.T) {
	// Scrub all DB, Hatchet, OpenObserve, and K8s environment variables to prove
	// --role=egress runs strictly isolated with zero control-plane credentials.
	for _, k := range []string{
		"AO_DATABASE_URL", "DATABASE_URL", "AO_SQLITE_PATH",
		"CP_HATCHET_URL", "HATCHET_URL", "HATCHET_TOKEN", "CP_HATCHET_TOKEN_FILE",
		"CP_OPENOBSERVE_URL", "CP_K8S_API_URL", "CP_READONLY_MCP_ENABLE", "CP_EVENT_INTAKE_ENABLE",
	} {
		t.Setenv(k, "")
	}

	dir := t.TempDir()
	ctrlTokFile := writeTempSecret(t, dir, "control-token", "egress-ctrl-secret")
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-secret-pass")
	caCert, caKey := writeTempCA(t, dir)

	addrs := startRole(t, []string{
		"-role=egress",
		"-egress-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token-file=" + ctrlTokFile,
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})
	if addrs.Egress == "" || addrs.Control != "" || addrs.ACP != "" {
		t.Fatalf("unexpected bound listeners for --role=egress: %+v", addrs)
	}

	base := "http://" + addrs.Egress
	for _, p := range []string{egress.HealthzPath, egress.ReadyzPath} {
		status, _ := httpDoJSON(t, http.MethodGet, base+p, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", p, status)
		}
	}

	// /v1/usage requires control bearer token AND tenant_id fail-closed.
	status, _ := httpDoJSON(t, http.MethodGet, base+egress.UsagePath, nil, nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /v1/usage = %d, want 401", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, base+egress.UsagePath, map[string]string{
		"Authorization": "Bearer egress-ctrl-secret",
	}, nil)
	if status != http.StatusBadRequest {
		t.Fatalf("authenticated GET /v1/usage without tenant_id = %d, want 400", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, base+egress.UsagePath+"?tenant_id=default", map[string]string{
		"Authorization": "Bearer egress-ctrl-secret",
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("authenticated GET /v1/usage?tenant_id=default = %d, want 200", status)
	}

	// Control-plane / intake / MCP routes MUST NOT exist on --role=egress.
	for _, forbidden := range []string{"/v1/events/intake", "/mcp/workstream", "/mcp/ro/openobserve-ro", "/mcp/ro/factory-state", "/api/v1/stories"} {
		status, _ := httpDoJSON(t, http.MethodPost, base+forbidden, map[string]string{
			"Authorization": "Bearer egress-ctrl-secret",
		}, map[string]any{})
		if status != http.StatusMethodNotAllowed {
			t.Fatalf("POST %s on --role=egress = %d, want 405", forbidden, status)
		}
	}
}

func TestACPRoleIsolatedAndProtectsStatus(t *testing.T) {
	dir := t.TempDir()
	acpCfgPath := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(acpCfgPath, []byte(testValidACPPolicyJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	// Missing -acp-gateway-config in --role=acp must fail closed.
	if err := run(context.Background(), []string{
		"-role=acp",
		"-acp-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token=acp-secret",
	}, io.Discard, nil, nil); err == nil {
		t.Fatal("expected --role=acp without -acp-gateway-config to fail closed")
	}

	addrs := startRole(t, []string{
		"-role=acp",
		"-acp-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token=acp-secret",
		"-acp-gateway-config=" + acpCfgPath,
	})
	if addrs.ACP == "" || addrs.Control != "" || addrs.Egress != "" {
		t.Fatalf("unexpected bound listeners for --role=acp: %+v", addrs)
	}

	base := "http://" + addrs.ACP
	for _, p := range []string{"/healthz", "/readyz"} {
		status, _ := httpDoJSON(t, http.MethodGet, base+p, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", p, status)
		}
	}

	// GET /v1/acp/status MUST require control bearer token AND tenant header fail-closed.
	status, _ := httpDoJSON(t, http.MethodGet, base+"/v1/acp/status", nil, nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /v1/acp/status = %d, want 401", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, base+"/v1/acp/status", map[string]string{
		"Authorization": "Bearer acp-secret",
	}, nil)
	if status != http.StatusBadRequest {
		t.Fatalf("authenticated GET /v1/acp/status without tenant header = %d, want 400", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, base+"/v1/acp/status", map[string]string{
		"Authorization":     "Bearer acp-secret",
		"X-Ortus-Tenant-ID": "default",
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("authenticated GET /v1/acp/status with tenant header = %d, want 200", status)
	}
}

func TestControlRoleSplitModeWithHTTPEgressAndACP(t *testing.T) {
	dir := t.TempDir()
	ctrlTokFile := writeTempSecret(t, dir, "control-token", "split-ctrl-secret")
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-pass-secret")
	caCert, caKey := writeTempCA(t, dir)
	acpCfgPath := filepath.Join(dir, "acp-gateway.json")
	if err := os.WriteFile(acpCfgPath, []byte(testValidACPPolicyJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	egAddrs := startRole(t, []string{
		"-role=egress",
		"-egress-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token-file=" + ctrlTokFile,
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})
	acpAddrs := startRole(t, []string{
		"-role=acp",
		"-acp-listen=127.0.0.1:0",
		"-control-plane=http://127.0.0.1:18793",
		"-control-token-file=" + ctrlTokFile,
		"-acp-gateway-config=" + acpCfgPath,
	})
	ctrlAddrs := startRole(t, []string{
		"-role=control",
		"-control-listen=127.0.0.1:0",
		"-sqlite-path=" + filepath.Join(dir, "control.db"),
		"-control-token-file=" + ctrlTokFile,
		"-operator-token=split-op-token",
		"-operator-token-tenant=" + string(testPlatformTenantID),
		"-egress-url=http://" + egAddrs.Egress,
		"-acp-url=http://" + acpAddrs.ACP,
	})
	if ctrlAddrs.Control == "" || ctrlAddrs.Egress != "" || ctrlAddrs.ACP != "" {
		t.Fatalf("unexpected bound listeners for --role=control: %+v", ctrlAddrs)
	}

	base := "http://" + ctrlAddrs.Control
	status, raw := httpDoJSON(t, http.MethodGet, base+"/readyz", nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"dialect":"sqlite"`) {
		t.Fatalf("GET /readyz = %d %s", status, string(raw))
	}

	// Merged /api/egress/usage talks to split --role=egress and --role=acp over HTTP.
	status, raw = httpDoJSON(t, http.MethodGet, base+"/api/egress/usage", map[string]string{
		"Authorization": "Bearer split-op-token",
	}, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/egress/usage in split mode = %d %s", status, string(raw))
	}
	var merged map[string]any
	if err := json.Unmarshal(raw, &merged); err != nil {
		t.Fatalf("decode merged usage: %v", err)
	}
	if _, ok := merged["jobs"]; !ok {
		t.Fatalf("expected merged usage payload with jobs, got %s", string(raw))
	}
}

func TestAllRoleEndToEndIntegration(t *testing.T) {
	dir := t.TempDir()
	nonoPassFile := writeTempSecret(t, dir, "nono-pass", "nono-pass-all")
	caCert, caKey := writeTempCA(t, dir)
	bundlesDir := filepath.Join(dir, "bundles")

	fakeHatchet := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"metadata":{"id":"evt-e2e-1"}}`))
	}))
	defer fakeHatchet.Close()

	dbPath := filepath.Join(dir, "monolith.db")
	seedProxyMembershipsForTest(t, dbPath, testPlatformTenantID, map[string][]domain.Role{
		"alice": {domain.RoleOperator},
		"bob":   {domain.RoleOperator, domain.RoleApprover},
	})

	addrs := startRole(t, []string{
		"-role=all",
		"-control-listen=127.0.0.1:0",
		"-egress-listen=127.0.0.1:0",
		"-acp-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-control-token=all-ctrl-token",
		"-operator-token=all-operator-token",
		"-operator-token-tenant=" + string(testPlatformTenantID),
		"-operator-token-roles=operator,planner,approver",
		"-trust-proxy-headers",
		"-trusted-proxy-cidrs=127.0.0.1/32",
		"-proxy-auth-enable",
		"-proxy-operator-groups=operators",
		"-proxy-approver-groups=approvers",
		"-bundles-dir=" + bundlesDir,
		"-hatchet-url=" + fakeHatchet.URL,
		"-hatchet-tenant=tenant-e2e",
		"-hatchet-token=hatchet-e2e-tok",
		"-event-intake-enable",
		"-readonly-mcp-enable",
		"-nono=127.0.0.1:17690",
		"-nono-pass-file=" + nonoPassFile,
		"-llm-hosts=api.anthropic.com",
		"-llm-ca-cert=" + caCert,
		"-llm-ca-key=" + caKey,
	})
	if addrs.Control == "" || addrs.Egress == "" || addrs.ACP == "" {
		t.Fatalf("expected all 3 listeners bound in --role=all, got %+v", addrs)
	}

	ctrlBase := "http://" + addrs.Control
	egBase := "http://" + addrs.Egress
	acpBase := "http://" + addrs.ACP
	opAuth := map[string]string{"Authorization": "Bearer all-operator-token"}
	ctrlAuth := map[string]string{"Authorization": "Bearer all-ctrl-token"}

	// 1. Health & Readiness probes across all 3 listeners.
	for name, u := range map[string]string{
		"control /healthz": ctrlBase + "/healthz",
		"control /readyz":  ctrlBase + "/readyz",
		"egress /healthz":  egBase + "/healthz",
		"egress /readyz":   egBase + "/readyz",
		"acp /healthz":     acpBase + "/healthz",
		"acp /readyz":      acpBase + "/readyz",
	} {
		status, raw := httpDoJSON(t, http.MethodGet, u, nil, nil)
		if status != http.StatusOK {
			t.Fatalf("%s = %d %s, want 200", name, status, string(raw))
		}
	}

	// 2. Embedded Svelte SPA served at / and deep client-side routes.
	status, raw := httpDoJSON(t, http.MethodGet, ctrlBase+"/", nil, nil)
	if status != http.StatusOK || !strings.Contains(strings.ToLower(string(raw)), "<html") {
		t.Fatalf("GET / SPA = %d %s", status, string(raw))
	}
	status, raw = httpDoJSON(t, http.MethodGet, ctrlBase+"/projects/demo/stories", nil, nil)
	if status != http.StatusOK || !strings.Contains(strings.ToLower(string(raw)), "<html") {
		t.Fatalf("GET SPA deep route = %d %s", status, string(raw))
	}

	// 3. Auth endpoints (public mode/about + fail-closed /api/me + Bearer + Proxy auth).
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/auth/mode", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/auth/mode = %d", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/me", nil, nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /api/me = %d, want 401", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/me", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("bearer GET /api/me = %d, want 200", status)
	}

	// 4. Work ledger stories + fail-closed RBAC approval enforcement!
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories", opAuth, map[string]any{
		"id":         "story-e2e-1",
		"project":    "demo",
		"title":      "End-to-end monolith verification story",
		"repository": "example-org/demo",
	})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("POST /api/v1/stories = %d %s", status, string(raw))
	}
	// Operator-only proxy user MUST be denied 403 on approve.
	status, _ = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories/story-e2e-1/approve", map[string]string{
		"X-authentik-username": "alice",
		"X-authentik-groups":   "operators",
	}, map[string]any{"reason": "should be denied"})
	if status != http.StatusForbidden {
		t.Fatalf("operator-only approve = %d, want 403", status)
	}
	// Approver proxy user succeeds and records append-only approval_audit!
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/stories/story-e2e-1/approve", map[string]string{
		"Origin":               ctrlBase,
		"X-authentik-username": "bob",
		"X-authentik-groups":   "operators|approvers",
	}, map[string]any{"reason": "approved in e2e test"})
	if status != http.StatusOK {
		t.Fatalf("approver approve = %d %s", status, string(raw))
	}

	// 5. Remote tasks & unified /mcp/remote JSON-RPC.
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/remote-tasks", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/remote-tasks = %d", status)
	}
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/mcp/remote", opAuth, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	if status != http.StatusOK || !strings.Contains(string(raw), "dispatch_task") {
		t.Fatalf("POST /mcp/remote tools/list = %d %s", status, string(raw))
	}

	// 6. In-process merged egress + ACP usage at /api/egress/usage.
	status, raw = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/egress/usage", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/egress/usage = %d %s", status, string(raw))
	}

	// 7. Attempt tokens mint -> bundles upload -> read-only MCP factory-state (in-process PlanningStateProvider!).
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/api/v1/tokens/mint", ctrlAuth, map[string]any{
		"tenant_id":   string(testPlatformTenantID),
		"job":         "job-e2e-1",
		"attempt":     1,
		"flow":        "mcp",
		"allowed_mcp": []string{"factory-state"},
	})
	if status != http.StatusOK && status != http.StatusCreated {
		t.Fatalf("POST /api/v1/tokens/mint = %d %s", status, string(raw))
	}
	var minted struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &minted); err != nil || minted.Token == "" {
		t.Fatalf("decode minted token: %v body=%s", err, string(raw))
	}

	// Upload & read bundle authenticated with tenant-scoped minted token.
	putReq, err := http.NewRequestWithContext(context.Background(), http.MethodPut, ctrlBase+"/api/v1/bundles/demo/seed.bundle", strings.NewReader("bundle-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	putReq.Header.Set("Authorization", "Bearer "+minted.Token)
	putResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK && putResp.StatusCode != http.StatusCreated {
		t.Fatalf("PUT /api/v1/bundles/demo/seed.bundle = %d", putResp.StatusCode)
	}

	// Call /mcp/ro/factory-state get_goals using the minted attempt token (in-process tokens + PlanningStateProvider!).
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/mcp/ro/factory-state", map[string]string{
		"Authorization":              "Bearer " + minted.Token,
		egress.DefaultIdentityHeader: "worker-e2e",
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "get_goals",
			"arguments": map[string]any{},
		},
	})
	if status != http.StatusOK || !strings.Contains(string(raw), "goals") {
		t.Fatalf("POST /mcp/ro/factory-state get_goals = %d %s", status, string(raw))
	}

	// 8. Event intake (/v1/events/intake) on control role (never on egress!).
	status, raw = httpDoJSON(t, http.MethodPost, ctrlBase+"/v1/events/intake", map[string]string{
		"Authorization": "Bearer " + minted.Token,
	}, map[string]any{
		"event_type":    "cron.triggered",
		"schedule_name": "e2e-check",
	})
	if status != http.StatusOK && status != http.StatusAccepted {
		t.Fatalf("POST /v1/events/intake = %d %s", status, string(raw))
	}

	// 9. Interactive sessions & models catalog.
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/sessions", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/sessions = %d", status)
	}
	status, _ = httpDoJSON(t, http.MethodGet, ctrlBase+"/api/v1/models", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/models = %d", status)
	}
}

func TestOperatorTokenDefaultLeastPrivilegeAndRoleValidation(t *testing.T) {
	t.Setenv("AO_OPERATOR_TOKEN_ROLES", "")

	// Unknown -operator-token-roles MUST fail closed at startup.
	if _, err := parseFlags([]string{"-operator-token-roles=superadmin"}, io.Discard); err == nil {
		t.Fatal("expected unknown -operator-token-roles=superadmin to fail closed")
	}
	if err := run(context.Background(), []string{
		"-role=control",
		"-control-listen=127.0.0.1:0",
		"-operator-token=tok",
		"-operator-token-roles=operator,superadmin",
	}, io.Discard, nil, nil); err == nil {
		t.Fatal("expected run with invalid -operator-token-roles to fail closed")
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rbac.db")
	seedProxyMembershipsForTest(t, dbPath, testPlatformTenantID, map[string][]domain.Role{
		"planner-user": {domain.RolePlanner},
	})
	addrs := startRole(t, []string{
		"-role=control",
		"-control-listen=127.0.0.1:0",
		"-sqlite-path=" + dbPath,
		"-operator-token=default-op-token",
		"-operator-token-tenant=" + string(testPlatformTenantID),
		"-trust-proxy-headers",
		"-trusted-proxy-cidrs=127.0.0.1/32",
		"-proxy-auth-enable",
		"-proxy-planner-groups=planners",
	})
	base := "http://" + addrs.Control
	opAuth := map[string]string{"Authorization": "Bearer default-op-token"}

	// Create a story as a planner so we can test approval denial against it.
	status, raw := httpDoJSON(t, http.MethodPost, base+"/api/v1/stories", map[string]string{
		"Origin":               base,
		"X-authentik-username": "planner-user",
		"X-authentik-groups":   "planners",
	}, map[string]any{
		"id":         "story-rbac-1",
		"project":    "demo",
		"title":      "Least privilege approval guard",
		"repository": "example-org/demo",
	})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("POST /api/v1/stories as planner = %d %s", status, string(raw))
	}

	// Default --operator-token can read operator endpoints...
	status, _ = httpDoJSON(t, http.MethodGet, base+"/api/v1/stories", opAuth, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/stories with default operator token = %d, want 200", status)
	}

	// ...but MUST NOT approve stories (403 role_required).
	status, raw = httpDoJSON(t, http.MethodPost, base+"/api/v1/stories/story-rbac-1/approve", opAuth, map[string]any{
		"reason": "unauthorized static bearer approval attempt",
	})
	if status != http.StatusForbidden || !strings.Contains(string(raw), "role_required") {
		t.Fatalf("POST /api/v1/stories/story-rbac-1/approve with default --operator-token = %d %s, want 403 role_required", status, string(raw))
	}
}

func TestSpecStoreGitTokenHostScoping(t *testing.T) {
	ghCfg := Config{
		ForgeKind:  "github",
		ForgeURL:   "https://api.github.com",
		ForgeToken: secret.New("ghp_secret_for_github"),
	}
	if got, err := specStoreGitToken(ghCfg, "https://github.com/example-org/specs.git"); err != nil || got != "ghp_secret_for_github" {
		t.Fatalf("github spec store token = %q, %v; want ghp_secret_for_github", got, err)
	}
	if got, err := specStoreGitToken(ghCfg, "https://git.example.test/org/specs.git"); err != nil || got != "" {
		t.Fatalf("cross-host spec store leaked token = %q, %v; want empty", got, err)
	}
	if got, err := specStoreGitToken(ghCfg, "/tmp/local-bare.git"); err != nil || got != "" {
		t.Fatalf("local path spec store token = %q, %v; want empty", got, err)
	}
	forgejoCfg := Config{
		ForgeKind:  "forgejo",
		ForgeURL:   "https://git.example.test",
		ForgeToken: secret.New("fj_secret_for_forgejo"),
	}
	if got, err := specStoreGitToken(forgejoCfg, "https://git.example.test/org/specs.git"); err != nil || got != "fj_secret_for_forgejo" {
		t.Fatalf("matching forgejo host token = %q, %v; want fj_secret_for_forgejo", got, err)
	}
}

func TestParseFlagsRejectsRedactedPlaceholderFromEnvAndCLI(t *testing.T) {
	t.Run("env var rejected", func(t *testing.T) {
		t.Setenv("AO_SESSION_SECRET", secret.Redacted)
		_, err := parseFlags(nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), secret.Redacted) {
			t.Fatalf("parseFlags with AO_SESSION_SECRET=[REDACTED] = %v, want rejection error", err)
		}
	})

	t.Run("cli flag rejected", func(t *testing.T) {
		_, err := parseFlags([]string{"-session-secret=" + secret.Redacted}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), secret.Redacted) {
			t.Fatalf("parseFlags with -session-secret=[REDACTED] = %v, want rejection error", err)
		}
	})

	t.Run("cli flag overrides redacted env var", func(t *testing.T) {
		t.Setenv("AO_SESSION_SECRET", secret.Redacted)
		cfg, err := parseFlags([]string{"-session-secret=real-session-secret"}, io.Discard)
		if err != nil {
			t.Fatalf("parseFlags override failed: %v", err)
		}
		if got := cfg.SessionSecret.Expose(); got != "real-session-secret" {
			t.Fatalf("SessionSecret = %q, want real-session-secret", got)
		}
	})
}
