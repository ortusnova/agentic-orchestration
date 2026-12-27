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

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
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

	// Mint full claim set matching egress.Grant and acpgateway.TokenGrant + ForgeGrant.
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
	if got.TenantID != string(domain.DefaultTenantID) || got.Job != "ONS-42" || got.Attempt != 2 || got.Flow != "egress" || got.WorkstreamID != "ws-42" ||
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
		HTTPClient:     fakeGH.Client(),
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Default minter (without test HTTPClient) blocks loopback and metadata SSRF targets.
	ssrfMinter, err := NewGitHubAppMinter(GitHubAppConfig{
		AppID:          "12345",
		InstallationID: 98765,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        fakeGH.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ssrfMinter.MintRepositoryToken(t.Context(), ForgeRepoGrant{Repository: "acme/app", Access: ForgeAccessRead}); err == nil {
		t.Fatal("expected default GitHubAppMinter to block loopback SSRF target")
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

func openTestSQLStore(t *testing.T, extraTenants ...string) *SQLStore {
	t.Helper()
	ctx := t.Context()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if len(extraTenants) > 0 {
		if err := st.System(ctx, func(sys store.SystemRepos) error {
			for _, id := range extraTenants {
				if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
					ID:     domain.TenantID(id),
					Slug:   id,
					Name:   id,
					Status: domain.TenantStatusActive,
				}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed tenants: %v", err)
		}
	}
	return NewSQLStore(st)
}

func TestSQLStoreLifecycleWithRealStore(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)

	// Nil runner fails closed across all methods.
	nilStore := NewSQLStore(nil)
	zeroHash := sha256.Sum256([]byte("tok"))
	if err := nilStore.Put(ctx, TokenRecord{Hash: zeroHash, Grant: Grant{TenantID: "default"}}); err == nil {
		t.Fatal("nilStore.Put must fail closed")
	}
	if _, err := nilStore.Lookup(ctx, zeroHash, now); err == nil {
		t.Fatal("nilStore.Lookup must fail closed")
	}
	if _, err := nilStore.RevokeByHash(ctx, zeroHash); err == nil {
		t.Fatal("nilStore.RevokeByHash must fail closed")
	}
	if _, err := nilStore.RevokeByJob(ctx, "default", "job-1", 1); err == nil {
		t.Fatal("nilStore.RevokeByJob must fail closed")
	}
	if _, err := nilStore.RevokeBySession(ctx, "default", "sess-1"); err == nil {
		t.Fatal("nilStore.RevokeBySession must fail closed")
	}
	if _, err := nilStore.SweepExpired(ctx, now); err == nil {
		t.Fatal("nilStore.SweepExpired must fail closed")
	}

	sqlStore := openTestSQLStore(t, "tenant-a")

	// Empty tenant fails closed on Put, RevokeByJob, RevokeBySession.
	if err := sqlStore.Put(ctx, TokenRecord{Hash: zeroHash, Grant: Grant{Job: "j1", Attempt: 1}}); err == nil {
		t.Fatal("Put with empty tenant_id must fail closed")
	}
	if _, err := sqlStore.RevokeByJob(ctx, "", "j1", 1); err == nil {
		t.Fatal("RevokeByJob with empty tenant_id must fail closed")
	}
	if _, err := sqlStore.RevokeBySession(ctx, "", "s1"); err == nil {
		t.Fatal("RevokeBySession with empty tenant_id must fail closed")
	}

	h1 := sha256.Sum256([]byte("tok-a-1"))
	h2 := sha256.Sum256([]byte("tok-a-2"))
	hSess := sha256.Sum256([]byte("tok-a-sess"))
	hExp := sha256.Sum256([]byte("tok-a-exp"))

	rec1 := TokenRecord{
		Hash: h1,
		Grant: Grant{
			TenantID: "tenant-a",
			Job:      "story-10",
			Attempt:  1,
			Flow:     "egress",
			Forge: &ForgeGrant{
				Repositories: []ForgeRepoGrant{{Repository: "acme/app", Access: ForgeAccessRead}},
			},
		},
		CreatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	rec2 := TokenRecord{
		Hash:      h2,
		Grant:     Grant{TenantID: "tenant-a", Job: "story-10", Attempt: 2, Flow: "egress"},
		CreatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	recSess := TokenRecord{
		Hash:      hSess,
		Grant:     Grant{TenantID: "tenant-a", SessionID: "sess-10", Flow: "session", Principal: "alice"},
		CreatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	recExp := TokenRecord{
		Hash:      hExp,
		Grant:     Grant{TenantID: "tenant-a", Job: "story-exp", Attempt: 1, Flow: "egress"},
		CreatedAt: now,
		ExpiresAt: now.Add(30 * time.Second),
	}

	for _, rec := range []TokenRecord{rec1, rec2, recSess, recExp} {
		if err := sqlStore.Put(ctx, rec); err != nil {
			t.Fatalf("Put(%+v): %v", rec.Grant.Job, err)
		}
	}

	// Lookup round-trips full Grant including TenantID and Forge.
	got1, err := sqlStore.Lookup(ctx, h1, now)
	if err != nil || got1 == nil {
		t.Fatalf("Lookup(h1) = (%+v, %v), want active record", got1, err)
	}
	if got1.Grant.TenantID != "tenant-a" || got1.Grant.Job != "story-10" || got1.Grant.Attempt != 1 ||
		got1.Grant.Forge == nil || len(got1.Grant.Forge.Repositories) != 1 {
		t.Fatalf("Lookup(h1) grant mismatch: %+v", got1.Grant)
	}

	// Expiry: advancing past recExp's ExpiresAt causes Lookup to delete and return nil.
	gotExp, err := sqlStore.Lookup(ctx, hExp, now.Add(31*time.Second))
	if err != nil || gotExp != nil {
		t.Fatalf("Lookup(expired) = (%+v, %v), want (nil, nil)", gotExp, err)
	}

	// RevokeByJob attempt-specific leaves attempt 2 active.
	if n, err := sqlStore.RevokeByJob(ctx, "tenant-a", "story-10", 1); err != nil || n != 1 {
		t.Fatalf("RevokeByJob(attempt=1) = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := sqlStore.Lookup(ctx, h1, now); err != nil || got != nil {
		t.Fatalf("h1 after revoke = (%+v, %v), want (nil, nil)", got, err)
	}
	if got, err := sqlStore.Lookup(ctx, h2, now); err != nil || got == nil {
		t.Fatalf("h2 after attempt-1 revoke = (%+v, %v), want active", got, err)
	}

	// RevokeByJob with attempt=0 revokes remaining attempts.
	if n, err := sqlStore.RevokeByJob(ctx, "tenant-a", "story-10", 0); err != nil || n != 1 {
		t.Fatalf("RevokeByJob(attempt=0) = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := sqlStore.Lookup(ctx, h2, now); err != nil || got != nil {
		t.Fatalf("h2 after all-attempt revoke = (%+v, %v), want (nil, nil)", got, err)
	}

	// RevokeBySession removes only matching session token.
	if n, err := sqlStore.RevokeBySession(ctx, "tenant-a", "sess-10"); err != nil || n != 1 {
		t.Fatalf("RevokeBySession = (%d, %v), want (1, nil)", n, err)
	}
	if got, err := sqlStore.Lookup(ctx, hSess, now); err != nil || got != nil {
		t.Fatalf("hSess after revoke = (%+v, %v), want (nil, nil)", got, err)
	}

	// RevokeByHash and SweepExpired.
	hHash := sha256.Sum256([]byte("tok-a-hash"))
	hSweep := sha256.Sum256([]byte("tok-a-sweep"))
	if err := sqlStore.Put(ctx, TokenRecord{
		Hash:      hHash,
		Grant:     Grant{TenantID: "tenant-a", Job: "story-h", Attempt: 1, Flow: "egress"},
		CreatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := sqlStore.Put(ctx, TokenRecord{
		Hash:      hSweep,
		Grant:     Grant{TenantID: "tenant-a", Job: "story-sw", Attempt: 1, Flow: "egress"},
		CreatedAt: now,
		ExpiresAt: now.Add(10 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := sqlStore.RevokeByHash(ctx, hHash); err != nil || n != 1 {
		t.Fatalf("RevokeByHash = (%d, %v), want (1, nil)", n, err)
	}
	if n, err := sqlStore.RevokeByHash(ctx, hHash); err != nil || n != 0 {
		t.Fatalf("second RevokeByHash = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := sqlStore.SweepExpired(ctx, now.Add(15*time.Second)); err != nil || n != 1 {
		t.Fatalf("SweepExpired = (%d, %v), want (1, nil)", n, err)
	}
}

func TestCrossTenantTokenRevocationIsolation(t *testing.T) {
	backends := []struct {
		name      string
		makeStore func(t *testing.T) TokenStore
	}{
		{
			name:      "memory",
			makeStore: func(*testing.T) TokenStore { return NewMemoryStore() },
		},
		{
			name: "sqlite_sqlstore",
			makeStore: func(t *testing.T) TokenStore {
				sqlStore := openTestSQLStore(t, "tenant-a", "tenant-b")
				return sqlStore
			},
		},
	}

	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)

			svc, err := NewService(Config{
				ControlTokens: []string{"ctrl"},
				Store:         backend.makeStore(t),
				MultiTenant:   true,
				Now:           func() time.Time { return now },
			})
			if err != nil {
				t.Fatal(err)
			}

			// Mint identical job/attempt and session_id tokens under Tenant A and Tenant B.
			tokA1, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-a", Job: "story-1", Attempt: 1, Flow: "egress"})
			if err != nil {
				t.Fatal(err)
			}
			tokA2, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-a", Job: "story-1", Attempt: 2, Flow: "egress"})
			if err != nil {
				t.Fatal(err)
			}
			tokB1, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-b", Job: "story-1", Attempt: 1, Flow: "egress"})
			if err != nil {
				t.Fatal(err)
			}
			tokB2, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-b", Job: "story-1", Attempt: 2, Flow: "egress"})
			if err != nil {
				t.Fatal(err)
			}
			sessA, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-a", Flow: "session", SessionID: "sess-1", Principal: "alice"})
			if err != nil {
				t.Fatal(err)
			}
			sessB, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-b", Flow: "session", SessionID: "sess-1", Principal: "bob"})
			if err != nil {
				t.Fatal(err)
			}

			// Tenant A revokes story-1 attempt 1 -> only tokA1 is revoked.
			if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "tenant-a", Job: "story-1", Attempt: 1}); err != nil || res.Revoked != 1 {
				t.Fatalf("Revoke(tenant-a, story-1, 1) = (%+v, %v), want 1", res, err)
			}
			if g, err := svc.Introspect(ctx, tokA1.Token); err != nil || g != nil {
				t.Fatalf("tokA1 must be revoked, got (%+v, %v)", g, err)
			}
			for name, tok := range map[string]string{"tokA2": tokA2.Token, "tokB1": tokB1.Token, "tokB2": tokB2.Token} {
				if g, err := svc.Introspect(ctx, tok); err != nil || g == nil {
					t.Fatalf("%s must remain active, got (%+v, %v)", name, g, err)
				}
			}

			// Tenant A revokes all attempts of story-1 -> tokA2 revoked, Tenant B untouched.
			if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "tenant-a", Job: "story-1"}); err != nil || res.Revoked != 1 {
				t.Fatalf("Revoke(tenant-a, story-1, all) = (%+v, %v), want 1", res, err)
			}
			if g, err := svc.Introspect(ctx, tokA2.Token); err != nil || g != nil {
				t.Fatalf("tokA2 must be revoked, got (%+v, %v)", g, err)
			}
			for name, tok := range map[string]string{"tokB1": tokB1.Token, "tokB2": tokB2.Token} {
				g, err := svc.Introspect(ctx, tok)
				if err != nil || g == nil || g.TenantID != "tenant-b" {
					t.Fatalf("%s must remain active for tenant-b, got (%+v, %v)", name, g, err)
				}
			}

			// Tenant A revokes sess-1 -> sessA revoked, sessB untouched.
			if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "tenant-a", SessionID: "sess-1"}); err != nil || res.Revoked != 1 {
				t.Fatalf("Revoke(tenant-a, sess-1) = (%+v, %v), want 1", res, err)
			}
			if g, err := svc.Introspect(ctx, sessA.Token); err != nil || g != nil {
				t.Fatalf("sessA must be revoked, got (%+v, %v)", g, err)
			}
			if g, err := svc.Introspect(ctx, sessB.Token); err != nil || g == nil || g.TenantID != "tenant-b" {
				t.Fatalf("sessB must remain active for tenant-b, got (%+v, %v)", g, err)
			}

			// Cross-tenant RevokeByToken: Tenant A cannot revoke Tenant B's raw token.
			if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "tenant-a", Token: tokB1.Token}); err != nil || res.Revoked != 0 {
				t.Fatalf("cross-tenant Revoke(tenant-a, tokB1) = (%+v, %v), want 0", res, err)
			}
			if g, err := svc.Introspect(ctx, tokB1.Token); err != nil || g == nil || g.TenantID != "tenant-b" {
				t.Fatalf("tokB1 must survive cross-tenant RevokeByToken, got (%+v, %v)", g, err)
			}

			// Tenant B revokes its own raw token -> succeeds.
			if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "tenant-b", Token: tokB1.Token}); err != nil || res.Revoked != 1 {
				t.Fatalf("same-tenant Revoke(tenant-b, tokB1) = (%+v, %v), want 1", res, err)
			}
			if g, err := svc.Introspect(ctx, tokB1.Token); err != nil || g != nil {
				t.Fatalf("tokB1 must be revoked after owner revoke, got (%+v, %v)", g, err)
			}
		})
	}
}

func TestMultiTenantFailClosedAndSingleTenantCompat(t *testing.T) {
	now := time.Date(2026, 7, 1, 14, 0, 0, 0, time.UTC)

	t.Run("invalid default tenant fails NewService", func(t *testing.T) {
		if _, err := NewService(Config{
			ControlTokens:   []string{"ctrl"},
			DefaultTenantID: "bad/tenant",
		}); err == nil {
			t.Fatal("NewService with invalid DefaultTenantID must fail closed")
		}
	})

	t.Run("multi_tenant fail closed over HTTP", func(t *testing.T) {
		sqlStore := openTestSQLStore(t, "tenant-a", "tenant-b")
		svc, err := NewService(Config{
			ControlTokens: []string{"ctrl"},
			Store:         sqlStore,
			MultiTenant:   true,
			Now:           func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(svc)
		t.Cleanup(srv.Close)

		post := func(path string, body any) *http.Response {
			t.Helper()
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(b))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer ctrl")
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			return resp
		}

		// Mint without tenant_id -> 400.
		r := post(PathMint, MintRequest{Job: "story-1", Attempt: 1, Flow: "egress"})
		_ = r.Body.Close()
		if r.StatusCode != http.StatusBadRequest {
			t.Fatalf("multi-tenant mint without tenant_id = %d, want 400", r.StatusCode)
		}

		// Mint with invalid tenant_id -> 400.
		r = post(PathMint, MintRequest{TenantID: "bad/tenant", Job: "story-1", Attempt: 1, Flow: "egress"})
		_ = r.Body.Close()
		if r.StatusCode != http.StatusBadRequest {
			t.Fatalf("multi-tenant mint with invalid tenant_id = %d, want 400", r.StatusCode)
		}

		// Mint with valid tenant_id -> 201 and Grant.TenantID persisted.
		r = post(PathMint, MintRequest{TenantID: "tenant-a", Job: "story-1", Attempt: 1, Flow: "egress"})
		var minted MintResponse
		if err := json.NewDecoder(r.Body).Decode(&minted); err != nil {
			t.Fatal(err)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusCreated || minted.Grant.TenantID != "tenant-a" {
			t.Fatalf("multi-tenant mint = (%d, %+v), want 201 with tenant-a", r.StatusCode, minted.Grant)
		}

		// Revoke without tenant_id fails closed with 400 for job, session_id, and token.
		for _, req := range []RevokeRequest{
			{Job: "story-1", Attempt: 1},
			{SessionID: "sess-1"},
			{Token: minted.Token},
		} {
			rr := post(PathRevoke, req)
			_ = rr.Body.Close()
			if rr.StatusCode != http.StatusBadRequest {
				t.Fatalf("multi-tenant revoke %+v without tenant_id = %d, want 400", req, rr.StatusCode)
			}
		}

		// Introspect confirms token is still active after rejected revokes.
		ir := post(PathIntrospect, IntrospectRequest{Token: minted.Token})
		var got Grant
		if err := json.NewDecoder(ir.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		_ = ir.Body.Close()
		if ir.StatusCode != http.StatusOK || got.TenantID != "tenant-a" {
			t.Fatalf("introspect = (%d, %+v), want 200 tenant-a", ir.StatusCode, got)
		}

		// Cross-tenant revoke by raw token returns 200 with revoked=0 and leaves token active.
		rr := post(PathRevoke, RevokeRequest{TenantID: "tenant-b", Token: minted.Token})
		var revOut RevokeResponse
		if err := json.NewDecoder(rr.Body).Decode(&revOut); err != nil {
			t.Fatal(err)
		}
		_ = rr.Body.Close()
		if rr.StatusCode != http.StatusOK || revOut.Revoked != 0 {
			t.Fatalf("cross-tenant revoke by token = (%d, %+v), want 200 revoked=0", rr.StatusCode, revOut)
		}

		// Same-tenant revoke succeeds.
		rr = post(PathRevoke, RevokeRequest{TenantID: "tenant-a", Token: minted.Token})
		if err := json.NewDecoder(rr.Body).Decode(&revOut); err != nil {
			t.Fatal(err)
		}
		_ = rr.Body.Close()
		if rr.StatusCode != http.StatusOK || revOut.Revoked != 1 {
			t.Fatalf("same-tenant revoke by token = (%d, %+v), want 200 revoked=1", rr.StatusCode, revOut)
		}
	})

	t.Run("single_tenant compatibility defaults to default tenant", func(t *testing.T) {
		ctx := t.Context()
		sqlStore := openTestSQLStore(t, string(domain.DefaultTenantID), "tenant-b")
		svc, err := NewService(Config{
			ControlTokens: []string{"ctrl"},
			Store:         sqlStore,
			MultiTenant:   false,
			Now:           func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		// Omitted tenant_id binds to "default".
		defMint, err := svc.Mint(ctx, MintRequest{Job: "story-compat", Attempt: 1, Flow: "egress"})
		if err != nil {
			t.Fatal(err)
		}
		if defMint.Grant.TenantID != string(domain.DefaultTenantID) {
			t.Fatalf("default tenant_id = %q, want %q", defMint.Grant.TenantID, domain.DefaultTenantID)
		}

		// Explicit tenant_id on another tenant stays isolated from omitted-tenant revoke.
		otherMint, err := svc.Mint(ctx, MintRequest{TenantID: "tenant-b", Job: "story-compat", Attempt: 1, Flow: "egress"})
		if err != nil {
			t.Fatal(err)
		}
		if otherMint.Grant.TenantID != "tenant-b" {
			t.Fatalf("explicit tenant_id = %q, want tenant-b", otherMint.Grant.TenantID)
		}

		// Revoke by job without tenant_id revokes only "default", leaving tenant-b intact.
		if res, err := svc.Revoke(ctx, RevokeRequest{Job: "story-compat", Attempt: 1}); err != nil || res.Revoked != 1 {
			t.Fatalf("single-tenant revoke by job = (%+v, %v), want 1", res, err)
		}
		if g, err := svc.Introspect(ctx, defMint.Token); err != nil || g != nil {
			t.Fatalf("default token must be revoked, got (%+v, %v)", g, err)
		}
		if g, err := svc.Introspect(ctx, otherMint.Token); err != nil || g == nil || g.TenantID != "tenant-b" {
			t.Fatalf("tenant-b token must remain active, got (%+v, %v)", g, err)
		}

		// Revoke by token with mismatched tenant_id in single-tenant mode does NOT revoke.
		if res, err := svc.Revoke(ctx, RevokeRequest{TenantID: "default", Token: otherMint.Token}); err != nil || res.Revoked != 0 {
			t.Fatalf("mismatched tenant revoke by token = (%+v, %v), want 0", res, err)
		}
		// Revoke by token without tenant_id in single-tenant mode revokes cleanly.
		if res, err := svc.Revoke(ctx, RevokeRequest{Token: otherMint.Token}); err != nil || res.Revoked != 1 {
			t.Fatalf("single-tenant revoke by token = (%+v, %v), want 1", res, err)
		}
	})
}
