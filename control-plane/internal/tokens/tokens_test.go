package tokens

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func generateTestRSAKeyPEM(t *testing.T, bits int, pkcs8 bool) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	var block *pem.Block
	if pkcs8 {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatalf("marshal pkcs8: %v", err)
		}
		block = &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	} else {
		block = &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}
	}
	return key, string(pem.EncodeToMemory(block))
}

func verifyRS256JWT(t *testing.T, jwtStr string, pub *rsa.PublicKey, wantIss string) {
	t.Helper()
	parts := strings.Split(jwtStr, ".")
	if len(parts) != 3 {
		t.Fatalf("jwt has %d parts, want 3", len(parts))
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var hdr struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		t.Fatalf("unmarshal header: %v", err)
	}
	if hdr.Alg != "RS256" || hdr.Typ != "JWT" {
		t.Fatalf("unexpected jwt header: %+v", hdr)
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	var claims struct {
		IAT int64  `json:"iat"`
		EXP int64  `json:"exp"`
		ISS string `json:"iss"`
	}
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if claims.ISS != wantIss {
		t.Fatalf("jwt iss = %q, want %q", claims.ISS, wantIss)
	}
	if claims.EXP <= claims.IAT {
		t.Fatalf("jwt exp %d <= iat %d", claims.EXP, claims.IAT)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decode sig: %v", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("RS256 signature verification failed: %v", err)
	}
}

func TestServiceFailClosedAuthAndConfig(t *testing.T) {
	if _, err := NewService(Config{}); err == nil {
		t.Fatal("NewService with no control tokens must fail closed")
	}

	svc, err := NewService(Config{ControlTokens: []string{"secret-control-tok"}})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(svc)
	t.Cleanup(srv.Close)

	for _, path := range []string{PathMint, PathRevoke, PathIntrospect, PathForgeToken} {
		resp, err := http.Post(srv.URL+path, "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s without auth = %d, want 401", path, resp.StatusCode)
		}
	}
}

func TestServiceMintIntrospectRevokeAndExpiry(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tokFile := filepath.Join(t.TempDir(), "control-token")
	if err := os.WriteFile(tokFile, []byte("file-control-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	svc, err := NewService(Config{
		ControlTokenFile: tokFile,
		Now:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	svc.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	doJSON := func(path string, body any) *http.Response {
		t.Helper()
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer file-control-token")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// Mint full claim set matching egress.Grant and acpgateway.SortieGrant + ForgeGrant.
	mintResp := doJSON(PathMint, MintRequest{
		Job:                "ONS-42",
		Attempt:            2,
		Flow:               "egress",
		WorkstreamID:       "ws-42",
		WorkClass:          "autonomous-feature",
		SpawnDepth:         1,
		AllowedMCP:         []string{"openobserve-ro", "factory-state"},
		Principal:          "alice@example.org",
		DelegatedBy:        "bob@example.org",
		SessionID:          "sess-42",
		SessionMode:        "autonomous",
		SessionMaxUSD:      12.5,
		SessionMaxTokens:   500000,
		PrincipalMaxUSD:    100.0,
		PrincipalMaxTokens: 2000000,
		TTLSeconds:         1800,
		Forge: &ForgeGrant{
			Repositories: []ForgeRepoGrant{
				{Repository: "acme/spec-repo", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "read"}},
				{Repository: "acme/app-repo", Access: ForgeAccessWrite, Permissions: map[string]string{"contents": "write", "pull_requests": "write"}},
			},
		},
	})
	defer func() { _ = mintResp.Body.Close() }()
	if mintResp.StatusCode != http.StatusCreated {
		t.Fatalf("mint status = %d, want 201", mintResp.StatusCode)
	}
	var minted MintResponse
	if err := json.NewDecoder(mintResp.Body).Decode(&minted); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(minted.Token, tokenPrefix) {
		t.Fatalf("unexpected token prefix: %q", minted.Token)
	}

	// Introspect returns all claims faithfully.
	inResp := doJSON(PathIntrospect, IntrospectRequest{Token: minted.Token})
	defer func() { _ = inResp.Body.Close() }()
	if inResp.StatusCode != http.StatusOK {
		t.Fatalf("introspect status = %d, want 200", inResp.StatusCode)
	}
	var got Grant
	if err := json.NewDecoder(inResp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Job != "ONS-42" || got.Attempt != 2 || got.Flow != "egress" || got.WorkstreamID != "ws-42" ||
		got.WorkClass != "autonomous-feature" || got.SpawnDepth != 1 || len(got.AllowedMCP) != 2 ||
		got.Principal != "alice@example.org" || got.DelegatedBy != "bob@example.org" ||
		got.SessionID != "sess-42" || got.SessionMode != "autonomous" ||
		got.SessionMaxUSD != 12.5 || got.SessionMaxTokens != 500000 ||
		got.PrincipalMaxUSD != 100.0 || got.PrincipalMaxTokens != 2000000 ||
		got.Forge == nil || len(got.Forge.Repositories) != 2 {
		t.Fatalf("introspect returned incomplete grant: %+v", got)
	}

	// Revoke by job + attempt.
	revResp := doJSON(PathRevoke, RevokeRequest{Job: "ONS-42", Attempt: 2})
	defer func() { _ = revResp.Body.Close() }()
	if revResp.StatusCode != http.StatusOK {
		t.Fatalf("revoke status = %d, want 200", revResp.StatusCode)
	}
	var revoked RevokeResponse
	if err := json.NewDecoder(revResp.Body).Decode(&revoked); err != nil {
		t.Fatal(err)
	}
	if revoked.Revoked != 1 {
		t.Fatalf("revoked = %d, want 1", revoked.Revoked)
	}

	// Introspect after revoke fails closed with 404.
	afterResp := doJSON(PathIntrospect, IntrospectRequest{Token: minted.Token})
	_ = afterResp.Body.Close()
	if afterResp.StatusCode != http.StatusNotFound {
		t.Fatalf("introspect after revoke = %d, want 404", afterResp.StatusCode)
	}

	// Mint session-flow token and verify TTL expiry.
	sessMint := doJSON(PathMint, MintRequest{
		Flow:       "session",
		SessionID:  "sess-live",
		Principal:  "carol@example.org",
		TTLSeconds: 60,
	})
	var sessOut MintResponse
	if err := json.NewDecoder(sessMint.Body).Decode(&sessOut); err != nil {
		t.Fatal(err)
	}
	_ = sessMint.Body.Close()
	if sessMint.StatusCode != http.StatusCreated {
		t.Fatalf("session mint status = %d, want 201", sessMint.StatusCode)
	}
	now = now.Add(61 * time.Second)
	expResp := doJSON(PathIntrospect, IntrospectRequest{Token: sessOut.Token})
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusNotFound {
		t.Fatalf("introspect after expiry = %d, want 404", expResp.StatusCode)
	}
}

func TestGitHubAppMinterAndForgeHydration(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t, 2048, true)

	// Invalid config checks fail closed.
	if _, err := NewGitHubAppMinter(GitHubAppConfig{InstallationID: 1, PrivateKeyPEM: keyPEM}); err == nil {
		t.Fatal("missing app_id must fail")
	}
	if _, err := NewGitHubAppMinter(GitHubAppConfig{AppID: "12345", PrivateKeyPEM: keyPEM}); err == nil {
		t.Fatal("missing installation_id must fail")
	}
	if _, err := NewGitHubAppMinter(GitHubAppConfig{AppID: "12345", InstallationID: 99, PrivateKeyPEM: "not-a-pem"}); err == nil {
		t.Fatal("invalid pem must fail")
	}

	var (
		mu       sync.Mutex
		requests []struct {
			Repos []string          `json:"repositories"`
			Perms map[string]string `json:"permissions"`
		}
		callCount int
	)

	fakeGH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/app/installations/98765/access_tokens" {
			http.NotFound(w, r)
			return
		}
		jwtStr := bearerToken(r.Header.Get("Authorization"))
		verifyRS256JWT(t, jwtStr, &privKey.PublicKey, "12345")
		if r.Header.Get("X-GitHub-Api-Version") != githubAPIVersion {
			t.Errorf("missing api version header: %q", r.Header.Get("X-GitHub-Api-Version"))
		}
		var reqBody struct {
			Repos []string          `json:"repositories"`
			Perms map[string]string `json:"permissions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		callCount++
		n := callCount
		requests = append(requests, reqBody)
		mu.Unlock()

		repoName := ""
		if len(reqBody.Repos) > 0 {
			repoName = reqBody.Repos[0]
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "ghs_" + repoName + "_" + string(rune('0'+n)),
			"expires_at": now.Add(time.Hour).Format(time.RFC3339),
		})
	}))
	t.Cleanup(fakeGH.Close)

	minter, err := NewGitHubAppMinter(GitHubAppConfig{
		AppID:          "12345",
		InstallationID: 98765,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        fakeGH.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	svc, err := NewService(Config{
		ControlTokens:      []string{"ctrl"},
		ForgeMinter:        minter,
		ForgeRefreshLeeway: 5 * time.Minute,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(svc)
	t.Cleanup(srv.Close)

	minted, err := svc.Mint(t.Context(), MintRequest{
		Job:        "ONS-77",
		Attempt:    1,
		Flow:       "egress",
		TTLSeconds: 7200,
		Forge: &ForgeGrant{
			Repositories: []ForgeRepoGrant{
				{Repository: "acme/specs", Access: ForgeAccessRead},
				{Repository: "acme/runtime", Access: ForgeAccessWrite, Permissions: map[string]string{"contents": "write", "pull_requests": "write"}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	callForge := func(tok string) *http.Response {
		b, _ := json.Marshal(ForgeTokenRequest{Token: tok})
		req, _ := http.NewRequest(http.MethodPost, srv.URL+PathForgeToken, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer ctrl")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// First hydration hits GitHub App API once per repository with least-privilege permissions.
	r1 := callForge(minted.Token)
	var f1 ForgeTokenResponse
	if err := json.NewDecoder(r1.Body).Decode(&f1); err != nil {
		t.Fatal(err)
	}
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Fatalf("forge-token status = %d, want 200", r1.StatusCode)
	}
	if len(f1.Repositories) != 2 || f1.Repositories[0].Token == f1.Repositories[1].Token {
		t.Fatalf("expected distinct per-repo tokens: %+v", f1.Repositories)
	}
	mu.Lock()
	if callCount != 2 || len(requests) != 2 {
		t.Fatalf("github calls = %d, want 2", callCount)
	}
	if requests[0].Perms["contents"] != "read" || requests[1].Perms["contents"] != "write" || requests[1].Perms["pull_requests"] != "write" {
		t.Fatalf("unexpected github permissions: %+v", requests)
	}
	mu.Unlock()

	// Second hydration within TTL uses cache (zero extra GitHub API calls).
	r2 := callForge(minted.Token)
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusOK {
		t.Fatalf("cached forge-token status = %d, want 200", r2.StatusCode)
	}
	mu.Lock()
	if callCount != 2 {
		t.Fatalf("expected cached hydration, got %d github calls", callCount)
	}
	mu.Unlock()

	// Advance clock into refresh leeway -> refreshes cleanly.
	now = now.Add(56 * time.Minute)
	r3 := callForge(minted.Token)
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusOK {
		t.Fatalf("refreshed forge-token status = %d, want 200", r3.StatusCode)
	}
	mu.Lock()
	if callCount != 4 {
		t.Fatalf("expected refreshed hydration (4 calls), got %d", callCount)
	}
	mu.Unlock()

	// Revoke attempt -> forge-token fails closed with 404.
	if _, err := svc.Revoke(t.Context(), RevokeRequest{Token: minted.Token}); err != nil {
		t.Fatal(err)
	}
	r4 := callForge(minted.Token)
	_ = r4.Body.Close()
	if r4.StatusCode != http.StatusNotFound {
		t.Fatalf("revoked forge-token status = %d, want 404", r4.StatusCode)
	}
}

func TestNormalizeForgeGrantFailClosed(t *testing.T) {
	cases := []struct {
		name  string
		grant *ForgeGrant
	}{
		{"empty repos", &ForgeGrant{}},
		{"traversal repo", &ForgeGrant{Repositories: []ForgeRepoGrant{{Repository: "acme/.."}}}},
		{"git suffix", &ForgeGrant{Repositories: []ForgeRepoGrant{{Repository: "acme/app.git"}}}},
		{"duplicate repo", &ForgeGrant{Repositories: []ForgeRepoGrant{{Repository: "acme/app"}, {Repository: "ACME/APP"}}}},
		{"read with write perm", &ForgeGrant{Repositories: []ForgeRepoGrant{{Repository: "acme/app", Access: ForgeAccessRead, Permissions: map[string]string{"contents": "write"}}}}},
		{"write with only read perm", &ForgeGrant{Repositories: []ForgeRepoGrant{{Repository: "acme/app", Access: ForgeAccessWrite, Permissions: map[string]string{"contents": "read"}}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NormalizeForgeGrant(tc.grant); err == nil {
				t.Fatalf("NormalizeForgeGrant(%s) succeeded, want error", tc.name)
			}
		})
	}
}
