package egress

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeControlPlaneTokenServer speaks the exact /api/v1/tokens/introspect and
// /api/v1/tokens/forge-token wire contract implemented by internal/tokens.
type fakeControlPlaneTokenServer struct {
	*httptest.Server
	mu          sync.Mutex
	grants      map[string]Grant
	forgeTokens map[string]struct {
		repos     []ForgeRepository
		expiresAt time.Time
	}
	forgeCalls atomic.Int32
	failForge  atomic.Bool
}

func newFakeControlPlaneTokenServer(t *testing.T) *fakeControlPlaneTokenServer {
	t.Helper()
	cp := &fakeControlPlaneTokenServer{
		grants: map[string]Grant{},
		forgeTokens: map[string]struct {
			repos     []ForgeRepository
			expiresAt time.Time
		}{},
	}
	cp.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+controlToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case introspectPath:
			cp.mu.Lock()
			gr, ok := cp.grants[req.Token]
			cp.mu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(gr)
		case forgeTokenPath:
			cp.forgeCalls.Add(1)
			if cp.failForge.Load() {
				http.Error(w, "minter unavailable", http.StatusServiceUnavailable)
				return
			}
			cp.mu.Lock()
			gr, ok := cp.grants[req.Token]
			ft, hasFT := cp.forgeTokens[req.Token]
			cp.mu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if !hasFT || len(ft.repos) == 0 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job":          gr.Job,
				"attempt":      gr.Attempt,
				"expires_at":   ft.expiresAt.UTC().Format(time.RFC3339),
				"repositories": ft.repos,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(cp.Close)
	return cp
}

func writeTestCAFiles(t *testing.T, ca *testCA) (certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()
	certPath = filepath.Join(dir, "ca.crt")
	keyPath = filepath.Join(dir, "ca.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
	keyDER, err := x509.MarshalECPrivateKey(ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

type haForgeReplica struct {
	gate *httptest.Server
	g    *Gate
	fh   *forgeHarness
	ca   *testCA
}

func newHAForgeReplica(t *testing.T, cpURL string, ca *testCA, caCertPath, caKeyPath string, ttl time.Duration, nowFn func() time.Time) *haForgeReplica {
	t.Helper()
	dir := t.TempDir()
	controlFile := filepath.Join(dir, "control-token")
	nonoPassFile := filepath.Join(dir, "nono-pass")
	if err := os.WriteFile(controlFile, []byte(controlToken), 0o600); err != nil {
		t.Fatal(err)
	}
	nono := startFakeNono(t, ca)
	if err := os.WriteFile(nonoPassFile, []byte(nono.pass), 0o600); err != nil {
		t.Fatal(err)
	}

	forgeDir := filepath.Join(dir, "forge")
	g, err := New(Config{
		ControlPlane:     cpURL,
		ControlTokenFile: controlFile,
		Nono:             nono.addr,
		NonoPassFile:     nonoPassFile,
		ForgeHydrateTTL:  ttl,
		ForgeTokens: &ForgeTokens{
			Nono:    "nono",
			CACert:  caCertPath,
			CAKey:   caKeyPath,
			Dir:     forgeDir,
			Capture: []string{"cp-egress", CredentialCommand},
			Now:     nowFn,
		},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)

	fh := &forgeHarness{
		harness: &harness{t: t, ca: ca, nono: nono, g: g},
		dir:     forgeDir,
		nonos:   map[string]*forgeNono{},
	}
	g.forge.start = fh.start
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	fh.gate = srv

	return &haForgeReplica{gate: srv, g: g, fh: fh, ca: ca}
}

func TestTwoReplicaHAForgeHydrationWithoutPush(t *testing.T) {
	ca := newTestCA(t)
	caCertPath, caKeyPath := writeTestCAFiles(t, ca)
	cp := newFakeControlPlaneTokenServer(t)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	// Two completely independent egress replicas pointing at one control-plane.
	// Neither replica receives any stateful POST /v1/forge-tokens push.
	replica1 := newHAForgeReplica(t, cp.URL, ca, caCertPath, caKeyPath, 5*time.Minute, nowFn)
	replica2 := newHAForgeReplica(t, cp.URL, ca, caCertPath, caKeyPath, 5*time.Minute, nowFn)

	tok := "ao_tok_ha_attempt_1"
	cp.mu.Lock()
	cp.grants[tok] = Grant{
		TenantID: "tenant-test",
		Job:      "ONS-HA-1",
		Attempt:  1,
		Flow:     Flow,
		Forge: &GrantForge{
			Repositories: []ForgeRepository{
				{Repository: "acme/specs", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "read"}},
				{Repository: "acme/app", Access: ForgeAccessWrite, Permissions: map[string]string{"contents": "write", "pull_requests": "write"}},
			},
		},
	}
	cp.forgeTokens[tok] = struct {
		repos     []ForgeRepository
		expiresAt time.Time
	}{
		expiresAt: now.Add(time.Hour),
		repos: []ForgeRepository{
			{Repository: "acme/specs", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "read"}, Token: "ghs_specs_ro"},
			{Repository: "acme/app", Access: ForgeAccessWrite, Permissions: map[string]string{"contents": "write", "pull_requests": "write"}, Token: "ghs_app_rw"},
		},
	}
	cp.mu.Unlock()

	doReq := func(r *haForgeReplica, method, rawURL string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, rawURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := r.fh.agent(tok).Do(req)
		if err != nil {
			t.Fatalf("%s %s via replica failed: %v", method, rawURL, err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// 1. Replica 1 hydrates on demand and injects the RO token for acme/specs.
	st, body := doReq(replica1, http.MethodGet, "https://api.github.com/repos/acme/specs/contents/README.md")
	if st != http.StatusOK || body != "Bearer ghs_specs_ro" {
		t.Fatalf("replica1 RO GET = (%d, %q), want (200, Bearer ghs_specs_ro)", st, body)
	}

	// 2. Replica 1 enforces per-repository RO policy fail-closed on acme/specs write.
	st, body = doReq(replica1, http.MethodPost, "https://api.github.com/repos/acme/specs/pulls")
	if st != http.StatusForbidden || !strings.Contains(body, "read_only_repository") {
		t.Fatalf("replica1 RO POST = (%d, %q), want 403 read_only_repository", st, body)
	}

	// 3. Replica 2 (zero prior push or state!) hydrates on demand and serves acme/app RW.
	st, body = doReq(replica2, http.MethodPost, "https://api.github.com/repos/acme/app/pulls")
	if st != http.StatusOK || body != "Bearer ghs_app_rw" {
		t.Fatalf("replica2 RW POST = (%d, %q), want (200, Bearer ghs_app_rw)", st, body)
	}

	// Both replicas hydrated once each (2 total calls).
	if got := cp.forgeCalls.Load(); got != 2 {
		t.Fatalf("forge-token hydration calls = %d, want 2 (1 per replica)", got)
	}

	// 4. Revoke attempt token -> both replicas immediately refuse fail-closed.
	cp.mu.Lock()
	delete(cp.grants, tok)
	cp.mu.Unlock()

	for name, rep := range map[string]*haForgeReplica{"replica1": replica1, "replica2": replica2} {
		req, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/acme/app/pulls", nil)
		resp, err := rep.fh.agent(tok).Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "Proxy Authentication Required") {
			t.Fatalf("%s after revoke: err = %v, want 407 Proxy Authentication Required", name, err)
		}
	}
}

func TestForgeHydrationTTLRefreshAndUpstreamFailureFailsClosed(t *testing.T) {
	ca := newTestCA(t)
	caCertPath, caKeyPath := writeTestCAFiles(t, ca)
	cp := newFakeControlPlaneTokenServer(t)

	var clockMu sync.Mutex
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	replica := newHAForgeReplica(t, cp.URL, ca, caCertPath, caKeyPath, 2*time.Minute, nowFn)

	tok := "ao_tok_ha_ttl"
	setToken := func(ghTok string) {
		cp.mu.Lock()
		cp.grants[tok] = Grant{
			TenantID: "tenant-test",
			Job:      "ONS-HA-TTL",
			Attempt:  1,
			Flow:     Flow,
			Forge: &GrantForge{
				Repositories: []ForgeRepository{
					{Repository: "acme/app", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "read"}},
				},
			},
		}
		cp.forgeTokens[tok] = struct {
			repos     []ForgeRepository
			expiresAt time.Time
		}{
			expiresAt: nowFn().Add(time.Hour),
			repos: []ForgeRepository{
				{Repository: "acme/app", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "read"}, Token: ghTok},
			},
		}
		cp.mu.Unlock()
	}

	// Upstream 503 on forge hydration must fail closed (503 retryable, never shared nono).
	setToken("ghs_v1")
	cp.failForge.Store(true)
	reqFail, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/acme/app/contents/a", nil)
	respFail, err := replica.fh.agent(tok).Do(reqFail)
	if respFail != nil {
		_ = respFail.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "Service Unavailable") {
		t.Fatalf("hydration 503: err = %v, want Service Unavailable", err)
	}
	cp.failForge.Store(false)

	// Hydrate v1.
	req1, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/acme/app/contents/a", nil)
	resp1, err := replica.fh.agent(tok).Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK || string(b1) != "Bearer ghs_v1" {
		t.Fatalf("v1 = (%d, %q)", resp1.StatusCode, string(b1))
	}

	// Rotate token on control-plane; advance past 2m local TTL -> refreshes to v2!
	setToken("ghs_v2")
	advance(3 * time.Minute)
	req2, _ := http.NewRequest(http.MethodGet, "https://api.github.com/repos/acme/app/contents/a", nil)
	resp2, err := replica.fh.agent(tok).Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || string(b2) != "Bearer ghs_v2" {
		t.Fatalf("v2 after TTL refresh = (%d, %q), want (200, Bearer ghs_v2)", resp2.StatusCode, string(b2))
	}
}
