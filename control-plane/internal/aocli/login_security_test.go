package aocli

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestVerifyAndParseIDTokenFailClosedSecurity(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	otherPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_750_000_000, 0)
	nowFn := func() time.Time { return now }

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []any{rsaPublicJWK(&priv.PublicKey, "k1")},
		})
	}))
	defer jwksSrv.Close()

	validClaims := func() map[string]any {
		return map[string]any{
			"iss":   "https://idp.example.com",
			"aud":   "ao-cli",
			"sub":   "user-1",
			"nonce": "nonce-123",
			"iat":   now.Unix(),
			"exp":   now.Add(time.Hour).Unix(),
		}
	}

	// 1. Missing jwks_uri MUST fail closed (never skip signature verification).
	validJWT := signTestRS256JWT(t, priv, "k1", validClaims())
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), "", validJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "jwks_uri") {
		t.Fatalf("missing jwks_uri error = %v, want fail-closed jwks_uri error", err)
	}

	// 2. alg: "none" MUST be rejected explicitly.
	noneHdr, _ := json.Marshal(map[string]any{"alg": "none", "typ": "JWT"})
	nonePay, _ := json.Marshal(validClaims())
	noneJWT := base64.RawURLEncoding.EncodeToString(noneHdr) + "." + base64.RawURLEncoding.EncodeToString(nonePay) + "."
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, noneJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "unsupported JWT signing algorithm") {
		t.Fatalf("alg:none error = %v, want unsupported algorithm error", err)
	}

	// 3. Forged signature (signed by wrong private key) MUST be rejected.
	forgedJWT := signTestRS256JWT(t, otherPriv, "k1", validClaims())
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, forgedJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("forged signature error = %v, want signature verification error", err)
	}

	// 4. Expired exp MUST be rejected.
	expClaims := validClaims()
	expClaims["exp"] = now.Add(-10 * time.Minute).Unix()
	expJWT := signTestRS256JWT(t, priv, "k1", expClaims)
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, expJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired exp error = %v, want expired error", err)
	}

	// 5. Wrong iss MUST be rejected.
	issClaims := validClaims()
	issClaims["iss"] = "https://evil-idp.example.com"
	issJWT := signTestRS256JWT(t, priv, "k1", issClaims)
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, issJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "issuer") {
		t.Fatalf("wrong iss error = %v, want issuer error", err)
	}

	// 6. Wrong aud MUST be rejected.
	audClaims := validClaims()
	audClaims["aud"] = "other-client"
	audJWT := signTestRS256JWT(t, priv, "k1", audClaims)
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, audJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "client") {
		t.Fatalf("wrong aud error = %v, want client error", err)
	}

	// 7. Wrong nonce MUST be rejected.
	nonceClaims := validClaims()
	nonceClaims["nonce"] = "wrong-nonce"
	nonceJWT := signTestRS256JWT(t, priv, "k1", nonceClaims)
	if _, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, nonceJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err == nil || !strings.Contains(err.Error(), "sign-in") {
		t.Fatalf("wrong nonce error = %v, want nonce mismatch error", err)
	}

	// 8. Valid JWT passes cleanly.
	if claims, err := verifyAndParseIDToken(context.Background(), jwksSrv.Client(), jwksSrv.URL, validJWT, "https://idp.example.com", "ao-cli", "nonce-123", nowFn); err != nil || claims["sub"] != "user-1" {
		t.Fatalf("valid JWT failed: claims=%v err=%v", claims, err)
	}
}

func TestPKCEManualCodeWithoutStateFailsClosed(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                 srvURL,
				"authorization_endpoint": srvURL + "/authorize",
				"token_endpoint":         srvURL + "/token",
				"jwks_uri":               srvURL + "/jwks",
			})
		case "/token":
			t.Errorf("token endpoint must never be called when --state is missing")
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	_, err := RunOIDCPKCELogin(context.Background(), LoginOptions{
		Issuer:          srv.URL,
		ClientID:        "ao-cli",
		ManualCode:      "code-without-state",
		ManualState:     "",
		CredentialsPath: filepath.Join(t.TempDir(), "creds.json"),
		HTTPClient:      srv.Client(),
	})
	if err == nil || !strings.Contains(err.Error(), "--state") {
		t.Fatalf("manual --code without --state error = %v, want fail-closed --state error", err)
	}
}

func TestOAuth2RefreshTokenAutoExchangeAndLoginStatusExpiry(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_750_000_000, 0)
	var idpURL string
	var refreshCalls int
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/jwks":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []any{rsaPublicJWK(&priv.PublicKey, "rk1")},
			})
		case "/token":
			refreshCalls++
			if err := r.ParseForm(); err != nil {
				t.Fatal(err)
			}
			if r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != "rt-initial" {
				http.Error(w, "invalid grant", http.StatusBadRequest)
				return
			}
			freshID := signTestRS256JWT(t, priv, "rk1", map[string]any{
				"iss": idpURL,
				"aud": "ao-cli",
				"sub": "user-refresh",
				"iat": now.Unix(),
				"exp": now.Add(2 * time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id_token":      freshID,
				"access_token":  "fresh-access-tok",
				"refresh_token": "rt-rotated",
				"token_type":    "Bearer",
				"expires_in":    7200,
			})
		}
	}))
	defer idp.Close()
	idpURL = idp.URL

	credsPath := filepath.Join(t.TempDir(), "credentials.json")
	expiredCreds := Credentials{
		Flow:          "device",
		Issuer:        idp.URL,
		ClientID:      "ao-cli",
		TokenEndpoint: idp.URL + "/token",
		JWKSURI:       idp.URL + "/jwks",
		IDToken:       "stale-expired-id-token",
		AccessToken:   "stale-expired-access-token",
		RefreshToken:  "rt-initial",
		Username:      "alice",
		ExpiresAt:     float64(now.Add(-5 * time.Minute).Unix()),
		SavedAt:       float64(now.Add(-65 * time.Minute).Unix()),
	}
	if err := SaveCredentials(credsPath, expiredCreds); err != nil {
		t.Fatal(err)
	}

	// 1. `ao login --status --json` reports expired token as authenticated=false, expired=true.
	var stdout, stderr bytes.Buffer
	rc := Run(context.Background(), []string{"--credentials-file", credsPath, "--json", "login", "--status"}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
		Now:    func() time.Time { return now },
	})
	if rc != ExitOK {
		t.Fatalf("ao login --status rc=%d stderr=%s", rc, stderr.String())
	}
	var statusDoc map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &statusDoc); err != nil {
		t.Fatalf("decode status json: %v (%s)", err, stdout.String())
	}
	if auth, _ := statusDoc["authenticated"].(bool); auth {
		t.Fatalf("expired credentials reported authenticated=true: %+v", statusDoc)
	}
	if exp, _ := statusDoc["expired"].(bool); !exp {
		t.Fatalf("expired credentials missing expired=true: %+v", statusDoc)
	}

	// 2. Human-readable `ao login --status` also reports session expired.
	stdout.Reset()
	rc = Run(context.Background(), []string{"--credentials-file", credsPath, "login", "--status"}, Options{
		Env:    func(string) string { return "" },
		Stdout: &stdout,
		Stderr: &stderr,
		Now:    func() time.Time { return now },
	})
	if rc != ExitOK || !strings.Contains(stdout.String(), "expired") {
		t.Fatalf("human login --status = rc=%d out=%q", rc, stdout.String())
	}

	// 3. Automatic refresh-token exchange when invoking an API command with expired stored token.
	var gotAuth string
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(map[string]any{"workstreams": []any{}})
	}))
	defer cp.Close()

	stdout.Reset()
	stderr.Reset()
	rc = Run(context.Background(), []string{"--url", cp.URL, "--credentials-file", credsPath, "--json", "workstream", "list"}, Options{
		Env:        func(string) string { return "" },
		Stdout:     &stdout,
		Stderr:     &stderr,
		HTTPClient: idp.Client(),
		Now:        func() time.Time { return now },
	})
	if rc != ExitOK {
		t.Fatalf("workstream list after auto-refresh rc=%d stderr=%s", rc, stderr.String())
	}
	if refreshCalls != 1 {
		t.Fatalf("refreshCalls = %d, want 1", refreshCalls)
	}
	if !strings.HasPrefix(gotAuth, "Bearer ") || strings.Contains(gotAuth, "stale-expired") {
		t.Fatalf("control plane did not receive refreshed token: %q", gotAuth)
	}
	// Verify updated credentials were persisted with rotated refresh token and new expiry.
	persisted, ok := LoadCredentials(credsPath)
	if !ok || persisted.RefreshToken != "rt-rotated" || persisted.IsExpired(now) {
		t.Fatalf("persisted refreshed credentials unexpected: ok=%v creds=%+v", ok, persisted)
	}
}

func TestLogoutTenantHeaderWorkstreamBudgetOverrideAndCatalogCommands(t *testing.T) {
	type capturedReq struct {
		Method   string
		Path     string
		Query    string
		TenantID string
		Body     map[string]any
	}
	var (
		mu   sync.Mutex
		reqs []capturedReq
	)
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		reqs = append(reqs, capturedReq{
			Method:   r.Method,
			Path:     r.URL.Path,
			Query:    r.URL.RawQuery,
			TenantID: r.Header.Get("X-Tenant-ID"),
			Body:     body,
		})
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"id":          "res-1",
			"workstreams": []any{map[string]any{"id": "ws-1", "status": "running", "workclass": "ops-triage", "title": "Fix alerts"}},
		})
	}))
	defer cp.Close()

	credsPath := filepath.Join(t.TempDir(), "credentials.json")
	if err := SaveCredentials(credsPath, Credentials{
		Flow:            "token",
		AccessToken:     "tok-cli",
		ControlPlaneURL: cp.URL,
	}); err != nil {
		t.Fatal(err)
	}

	runCLI := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		rc := Run(context.Background(), args, Options{
			Env:        func(string) string { return "" },
			Stdout:     &out,
			Stderr:     &errBuf,
			HTTPClient: cp.Client(),
		})
		return rc, out.String(), errBuf.String()
	}

	base := []string{"--url", cp.URL, "--token", "tok-cli", "--tenant", "acme-corp"}

	// Workstream list/get/create/cancel with --tenant sending X-Tenant-ID.
	if rc, out, errStr := runCLI(append(append([]string{}, base...), "workstream", "list", "--status", "running")...); rc != ExitOK || !strings.Contains(out, "ws-1") {
		t.Fatalf("workstream list rc=%d out=%q err=%q", rc, out, errStr)
	}
	if rc, _, errStr := runCLI(append(append([]string{}, base...), "workstream", "get", "ws-1")...); rc != ExitOK {
		t.Fatalf("workstream get rc=%d err=%q", rc, errStr)
	}
	if rc, _, errStr := runCLI(append(append([]string{}, base...), "workstream", "create", "--title", "Ship release", "--workclass", "ops-repair", "--flow", "feature-dev")...); rc != ExitOK {
		t.Fatalf("workstream create rc=%d err=%q", rc, errStr)
	}
	if rc, _, errStr := runCLI(append(append([]string{}, base...), "workstream", "cancel", "ws-1", "--reason", "superseded")...); rc != ExitOK {
		t.Fatalf("workstream cancel rc=%d err=%q", rc, errStr)
	}

	// Budget override validation and execution.
	if rc, _, _ := runCLI(append(append([]string{}, base...), "budget-override", "--job", "j1")...); rc != ExitUsage {
		t.Fatalf("budget-override missing --reason rc=%d, want ExitUsage", rc)
	}
	if rc, _, errStr := runCLI(append(append([]string{}, base...), "budget-override", "--job", "j1", "--add-usd", "12.5", "--reset-runaway", "--reason", "approved")...); rc != ExitOK {
		t.Fatalf("budget-override rc=%d err=%q", rc, errStr)
	}

	// Catalog flows, workclasses, projects, repos, quotas (list/get/create/delete).
	for _, tc := range []struct {
		resource string
		wantPath string
		createOp string
	}{
		{"flows", "/api/v1/flows", http.MethodPost},
		{"workclasses", "/api/v1/catalog/workclasses", http.MethodPost},
		{"projects", "/api/v1/catalog/projects", http.MethodPost},
		{"repos", "/api/v1/catalog/repositories", http.MethodPost},
		{"quotas", "/api/v1/metering/quotas", http.MethodPut},
	} {
		if rc, _, errStr := runCLI(append(append([]string{}, base...), "catalog", tc.resource, "list")...); rc != ExitOK {
			t.Fatalf("catalog %s list rc=%d err=%q", tc.resource, rc, errStr)
		}
		if rc, _, errStr := runCLI(append(append([]string{}, base...), "catalog", tc.resource, "get", "id-1")...); rc != ExitOK {
			t.Fatalf("catalog %s get rc=%d err=%q", tc.resource, rc, errStr)
		}
		if rc, _, errStr := runCLI(append(append([]string{}, base...), "catalog", tc.resource, "create", "--data", `{"name":"demo"}`)...); rc != ExitOK {
			t.Fatalf("catalog %s create rc=%d err=%q", tc.resource, rc, errStr)
		}
		if rc, _, errStr := runCLI(append(append([]string{}, base...), "catalog", tc.resource, "delete", "id-1")...); rc != ExitOK {
			t.Fatalf("catalog %s delete rc=%d err=%q", tc.resource, rc, errStr)
		}
	}

	// Logout clears stored credentials file and calls POST /api/logout.
	if rc, out, errStr := runCLI("--credentials-file", credsPath, "--tenant", "acme-corp", "--json", "logout"); rc != ExitOK || !strings.Contains(out, `"logged_out": true`) {
		t.Fatalf("logout rc=%d out=%q err=%q", rc, out, errStr)
	}
	if _, err := os.Stat(credsPath); !os.IsNotExist(err) {
		t.Fatalf("credentials file still exists after ao logout: err=%v", err)
	}

	// Verify X-Tenant-ID was sent on every request and key routes were hit.
	mu.Lock()
	defer mu.Unlock()
	var sawBudgetOverride, sawLogout, sawQuotaPut, sawWorkstreamCancel bool
	for _, r := range reqs {
		if r.TenantID != "acme-corp" {
			t.Fatalf("request %s %s missing X-Tenant-ID=acme-corp, got %q", r.Method, r.Path, r.TenantID)
		}
		switch {
		case r.Method == http.MethodPost && r.Path == "/api/egress/budget-override":
			sawBudgetOverride = true
		case r.Method == http.MethodPost && r.Path == "/api/logout":
			sawLogout = true
		case r.Method == http.MethodPut && r.Path == "/api/v1/metering/quotas":
			sawQuotaPut = true
		case r.Method == http.MethodPost && r.Path == "/api/v1/workstreams/ws-1/cancel":
			sawWorkstreamCancel = true
		}
	}
	if !sawBudgetOverride || !sawLogout || !sawQuotaPut || !sawWorkstreamCancel {
		t.Fatalf("missing expected requests: budget=%v logout=%v quotaPut=%v wsCancel=%v",
			sawBudgetOverride, sawLogout, sawQuotaPut, sawWorkstreamCancel)
	}
}
