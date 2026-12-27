package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeOpenBaoKV struct {
	mu       sync.Mutex
	token    string
	secret   map[string]any
	reads    atomic.Int64
	writes   atomic.Int64
	lastBody map[string]any
	srv      *httptest.Server
}

func newFakeOpenBaoKV(t *testing.T, token string, initial map[string]any) *fakeOpenBaoKV {
	t.Helper()
	fb := &fakeOpenBaoKV{
		token:  token,
		secret: initial,
	}
	fb.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Vault-Token") != fb.token {
			http.Error(w, "permission denied", http.StatusForbidden)
			return
		}
		fb.mu.Lock()
		defer fb.mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			fb.reads.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data":     fb.secret,
					"metadata": map[string]any{"version": 1},
				},
			})
		case http.MethodPost:
			fb.writes.Add(1)
			var payload struct {
				Data map[string]any `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			fb.secret = payload.Data
			fb.lastBody = payload.Data
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"version": 2}})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(fb.srv.Close)
	return fb
}

func TestOAuthRefreshManagerProactiveRefreshWritebackAndSingleflight(t *testing.T) {
	const (
		baoSecretToken = "s.openbao-super-secret"
		clientSecret   = "oauth-client-secret-xyz"
		initialRT      = "rt-initial-secret"
		rotatedRT      = "rt-rotated-secret"
		newAT          = "at-fresh-secret-token"
	)

	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	var tokenCalls atomic.Int64
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(b))
		if vals.Get("grant_type") != "refresh_token" || vals.Get("refresh_token") != initialRT || vals.Get("client_secret") != clientSecret {
			http.Error(w, "invalid_grant", http.StatusBadRequest)
			return
		}
		tokenCalls.Add(1)
		// Small delay so concurrent callers hit the per-backend mutex together.
		time.Sleep(20 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  newAT,
			"refresh_token": rotatedRT,
			"expires_in":    3600,
			"token_type":    "Bearer",
		})
	}))
	defer oauthSrv.Close()

	bao := newFakeOpenBaoKV(t, baoSecretToken, map[string]any{
		"access_token":  "at-expired",
		"refresh_token": initialRT,
		"expires_at":    now.Add(-5 * time.Minute).Format(time.RFC3339),
		"client_id":     "cid-sub",
		"client_secret": clientSecret,
		"token_url":     oauthSrv.URL + "/oauth/token",
	})
	tokFile := filepath.Join(t.TempDir(), "bao-token")
	if err := os.WriteFile(tokFile, []byte(baoSecretToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	mgr := newOAuthRefreshManager(nowFn, nil, slog.New(slog.NewTextHandler(&logBuf, nil)))
	defer mgr.close()

	be := GatewayBackend{
		Name: "oauth-sub",
		OAuth: &GatewayOAuthConfig{
			OpenBaoAddr:       bao.srv.URL,
			OpenBaoTokenFile:  tokFile,
			OpenBaoSecretPath: "secret/data/llm/oauth-sub",
			AllowHTTPOpenBao:  true,
			AllowHTTPTokenURL: true,
			Scopes:            []string{"model.request"},
			RefreshLeeway:     2 * time.Minute,
		},
	}

	// Launch 8 concurrent goroutines against the expired token; singleflight
	// must execute only ONE OAuth refresh and ONE OpenBao write-back.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	tokens := make(chan string, 8)
	for range 8 {
		wg.Go(func() {
			tok, err := mgr.accessToken(context.Background(), be, false)
			if err != nil {
				errs <- err
				return
			}
			tokens <- tok.Expose()
		})
	}
	wg.Wait()
	close(errs)
	close(tokens)

	for err := range errs {
		t.Fatalf("concurrent accessToken error: %v", err)
	}
	for tok := range tokens {
		if tok != newAT {
			t.Fatalf("token = %q, want %q", tok, newAT)
		}
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("oauth token endpoint called %d times, want 1", got)
	}
	if got := bao.writes.Load(); got != 1 {
		t.Fatalf("openbao writeback count = %d, want 1", got)
	}

	// Verify OpenBao write-back preserved client_secret and stored rotated refresh_token.
	bao.mu.Lock()
	if bao.lastBody["access_token"] != newAT || bao.lastBody["refresh_token"] != rotatedRT || bao.lastBody["client_secret"] != clientSecret {
		t.Fatalf("openbao writeback body = %+v", bao.lastBody)
	}
	bao.mu.Unlock()

	// Verify zero secret leakage in logs.
	logs := logBuf.String()
	for _, secret := range []string{baoSecretToken, clientSecret, initialRT, rotatedRT, newAT} {
		if strings.Contains(logs, secret) {
			t.Fatalf("oauth manager log leaked secret %q:\n%s", secret, logs)
		}
	}
}

func TestOAuthConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "missing_oauth_block",
			raw:  `{"backends":{"b":{"base_url":"https://api.example.com/v1","transport":"oauth-refresh","billing_mode":"subscription"}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "requires an oauth configuration block",
		},
		{
			name: "missing_openbao_fields",
			raw:  `{"backends":{"b":{"base_url":"https://api.example.com/v1","transport":"oauth-refresh","oauth":{"openbao_addr":"https://bao.internal:8200"}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "requires openbao_addr, openbao_token_file, and openbao_secret_path",
		},
		{
			name: "plain_http_openbao_rejected",
			raw:  `{"backends":{"b":{"base_url":"https://api.example.com/v1","transport":"oauth-refresh","oauth":{"openbao_addr":"http://bao.internal:8200","openbao_token_file":"/tmp/tok","openbao_secret_path":"secret/data/x"}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: "is plain http",
		},
		{
			name: "rejects_raw_refresh_token_in_oauth_block",
			raw:  `{"backends":{"b":{"base_url":"https://api.example.com/v1","transport":"oauth-refresh","oauth":{"openbao_addr":"https://bao.internal:8200","openbao_token_file":"/tmp/tok","openbao_secret_path":"secret/data/x","refresh_token":"secret"}}},"aliases":{"a":[{"backend":"b","model":"m"}]}}`,
			want: `unknown field "refresh_token"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLLMGatewayConfig([]byte(tc.raw))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestOAuthRefreshManagerTenantIsolationAndRedirectBlocking(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	// Two separate OpenBao servers simulating per-tenant credentials behind the same backend name.
	baoA := newFakeOpenBaoKV(t, "bao-tok-a", map[string]any{
		"access_token": "at-tenant-a",
		"expires_at":   now.Add(time.Hour).Format(time.RFC3339),
	})
	baoB := newFakeOpenBaoKV(t, "bao-tok-b", map[string]any{
		"access_token": "at-tenant-b",
		"expires_at":   now.Add(time.Hour).Format(time.RFC3339),
	})
	tokFileA := filepath.Join(t.TempDir(), "tok-a")
	tokFileB := filepath.Join(t.TempDir(), "tok-b")
	_ = os.WriteFile(tokFileA, []byte("bao-tok-a\n"), 0o600)
	_ = os.WriteFile(tokFileB, []byte("bao-tok-b\n"), 0o600)

	mgr := newOAuthRefreshManager(nowFn, nil, nil)
	defer mgr.close()

	beA := GatewayBackend{
		Name: "shared-oauth",
		OAuth: &GatewayOAuthConfig{
			OpenBaoAddr:       baoA.srv.URL,
			OpenBaoTokenFile:  tokFileA,
			OpenBaoSecretPath: "secret/data/llm/shared",
			AllowHTTPOpenBao:  true,
		},
	}
	beB := GatewayBackend{
		Name: "shared-oauth",
		OAuth: &GatewayOAuthConfig{
			OpenBaoAddr:       baoB.srv.URL,
			OpenBaoTokenFile:  tokFileB,
			OpenBaoSecretPath: "secret/data/llm/shared",
			AllowHTTPOpenBao:  true,
		},
	}

	gotA, err := mgr.accessToken(withGatewayTenantID(context.Background(), "tenant-a"), beA, false)
	if err != nil || gotA.Expose() != "at-tenant-a" {
		t.Fatalf("tenant-a token = %q, err = %v", gotA, err)
	}
	gotB, err := mgr.accessToken(withGatewayTenantID(context.Background(), "tenant-b"), beB, false)
	if err != nil || gotB.Expose() != "at-tenant-b" {
		t.Fatalf("tenant-b token = %q, err = %v (cross-tenant cache collision!)", gotB, err)
	}

	// Cross-origin redirect on OpenBao is refused without leaking X-Vault-Token.
	var stolen atomic.Int64
	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		stolen.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evil.Close()
	redirBao := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
	}))
	defer redirBao.Close()

	beRedir := GatewayBackend{
		Name: "redir-oauth",
		OAuth: &GatewayOAuthConfig{
			OpenBaoAddr:       redirBao.URL,
			OpenBaoTokenFile:  tokFileA,
			OpenBaoSecretPath: "secret/data/llm/shared",
			AllowHTTPOpenBao:  true,
		},
	}
	if _, err := mgr.accessToken(withGatewayTenantID(context.Background(), "tenant-a"), beRedir, false); err == nil {
		t.Fatal("expected OpenBao redirect to fail closed")
	}
	if stolen.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", stolen.Load())
	}

	// Cloud metadata IP is blocked even with AllowHTTPOpenBao=true.
	beMeta := GatewayBackend{
		Name: "meta-oauth",
		OAuth: &GatewayOAuthConfig{
			OpenBaoAddr:       "http://169.254.169.254",
			OpenBaoTokenFile:  tokFileA,
			OpenBaoSecretPath: "latest/meta-data/",
			AllowHTTPOpenBao:  true,
		},
	}
	if _, err := mgr.accessToken(withGatewayTenantID(context.Background(), "tenant-a"), beMeta, false); err == nil {
		t.Fatal("expected metadata IP OpenBaoAddr to fail closed")
	}
}
