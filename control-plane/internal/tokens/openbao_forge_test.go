package tokens

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestOpenBaoForgeMinterTenantAndPrincipalIsolation(t *testing.T) {
	t.Parallel()

	var gotPath, gotVaultTok string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotVaultTok = r.Header.Get("X-Vault-Token")
		if r.URL.Path == "/v1/secret/data/tenants/tenant-a/users/alice/github" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data": map[string]any{
						"credential": "ghp_alice_secret_token_12345",
					},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	minter, err := NewOpenBaoForgeMinter(OpenBaoForgeConfig{
		Addr:       srv.URL,
		Token:      secret.New("vault-root-test"),
		AllowHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewOpenBaoForgeMinter: %v", err)
	}

	// Owner in tenant-a resolves her OpenBao github credential.
	tok, err := minter.MintRepositoryTokenForContext(t.Context(), ForgeMintContext{
		TenantID:  "tenant-a",
		Principal: "user:alice",
	}, ForgeRepoGrant{Repository: "ortusnova/agentic-orchestration", Access: ForgeAccessWrite})
	if err != nil {
		t.Fatalf("MintRepositoryTokenForContext alice: %v", err)
	}
	if tok.Token != "ghp_alice_secret_token_12345" {
		t.Fatalf("token = %q, want ghp_alice_secret_token_12345", tok.Token)
	}
	if gotPath != "/v1/secret/data/tenants/tenant-a/users/alice/github" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotVaultTok != "vault-root-test" {
		t.Fatalf("vault token = %q", gotVaultTok)
	}

	// Same username in tenant-b MUST NOT read tenant-a's credential (404 fail closed).
	if _, err := minter.MintRepositoryTokenForContext(t.Context(), ForgeMintContext{
		TenantID:  "tenant-b",
		Principal: "user:alice",
	}, ForgeRepoGrant{Repository: "ortusnova/agentic-orchestration", Access: ForgeAccessRead}); err == nil {
		t.Fatal("expected tenant-b lookup to fail closed")
	}

	// Non-user or traversal principal MUST fail closed before hitting OpenBao.
	if _, err := minter.MintRepositoryTokenForContext(t.Context(), ForgeMintContext{
		TenantID:  "tenant-a",
		Principal: "user:../bob",
	}, ForgeRepoGrant{Repository: "ortusnova/agentic-orchestration", Access: ForgeAccessRead}); err == nil {
		t.Fatal("expected traversal principal to fail closed")
	}

	// Unsafe mount or path_prefix segments MUST fail closed on construction.
	if _, err := NewOpenBaoForgeMinter(OpenBaoForgeConfig{
		Addr:      srv.URL,
		Token:     secret.New("vault-root-test"),
		Mount:     "secret/../other",
		AllowHTTP: true,
	}); err == nil {
		t.Fatal("expected traversal mount to fail closed")
	}
	if _, err := NewOpenBaoForgeMinter(OpenBaoForgeConfig{
		Addr:       srv.URL,
		Token:      secret.New("vault-root-test"),
		PathPrefix: "users?foo=bar",
		AllowHTTP:  true,
	}); err == nil {
		t.Fatal("expected query-injected path_prefix to fail closed")
	}
}

type stubStaticForgeMinter struct {
	tok string
}

func (s stubStaticForgeMinter) MintRepositoryToken(_ context.Context, _ ForgeRepoGrant) (MintedForgeToken, error) {
	return MintedForgeToken{Token: s.tok, ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func TestCompositeForgeMinterPrefersOpenBaoThenFallsBackToGitHubApp(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/secret/data/tenants/tenant-a/users/alice/github" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"data": map[string]any{"credential": "ghp_personal_alice"}},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bao, err := NewOpenBaoForgeMinter(OpenBaoForgeConfig{
		Addr:       srv.URL,
		Token:      secret.New("vault-test"),
		AllowHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	comp := NewCompositeForgeMinter(bao, stubStaticForgeMinter{tok: "ghs_app_fallback"})

	svc, err := NewService(Config{
		ControlTokens: []secret.Secret{secret.New("ctrl-secret")},
		ForgeMinter:   comp,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Alice (has OpenBao github token) gets her personal OpenBao credential.
	aliceMint, err := svc.Mint(t.Context(), MintRequest{
		TenantID:  "tenant-a",
		Job:       "interactive-s1",
		Attempt:   1,
		Flow:      "session",
		Principal: "user:alice",
		SessionID: "s1",
		Forge: &ForgeGrant{Repositories: []ForgeRepoGrant{{
			Repository: "ortusnova/agentic-orchestration",
			Access:     ForgeAccessWrite,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	aliceForge, err := svc.ForgeTokens(t.Context(), aliceMint.Token)
	if err != nil {
		t.Fatalf("alice ForgeTokens: %v", err)
	}
	if len(aliceForge.Repositories) != 1 || aliceForge.Repositories[0].Token != "ghp_personal_alice" {
		t.Fatalf("alice token = %+v, want ghp_personal_alice", aliceForge.Repositories)
	}

	// Bob (no OpenBao github token) in an interactive session MUST fail closed
	// and NEVER fall back to the unscoped global GitHubAppMinter.
	bobMint, err := svc.Mint(t.Context(), MintRequest{
		TenantID:  "tenant-b",
		Job:       "interactive-s2",
		Attempt:   1,
		Flow:      "session",
		Principal: "user:bob",
		SessionID: "s2",
		Forge: &ForgeGrant{Repositories: []ForgeRepoGrant{{
			Repository: "ortusnova/agentic-orchestration",
			Access:     ForgeAccessRead,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ForgeTokens(t.Context(), bobMint.Token); err == nil {
		t.Fatal("expected session without personal OpenBao credential to fail closed rather than falling back to global GitHubAppMinter")
	}

	// Autonomous egress job tokens (no user Principal) still use the configured
	// GitHubAppMinter cleanly.
	jobMint, err := svc.Mint(t.Context(), MintRequest{
		TenantID: "tenant-a",
		Job:      "job-ci-1",
		Attempt:  1,
		Flow:     "egress",
		Forge: &ForgeGrant{Repositories: []ForgeRepoGrant{{
			Repository: "ortusnova/agentic-orchestration",
			Access:     ForgeAccessRead,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	jobForge, err := svc.ForgeTokens(t.Context(), jobMint.Token)
	if err != nil {
		t.Fatalf("job ForgeTokens: %v", err)
	}
	if len(jobForge.Repositories) != 1 || jobForge.Repositories[0].Token != "ghs_app_fallback" {
		t.Fatalf("job token = %+v, want ghs_app_fallback", jobForge.Repositories)
	}

	// Revoking by session_id must immediately evict cached forge tokens.
	if _, err := svc.Revoke(t.Context(), RevokeRequest{TenantID: "tenant-a", SessionID: "s1"}); err != nil {
		t.Fatalf("Revoke by session_id: %v", err)
	}
	svc.forgeMu.Lock()
	for _, cached := range svc.forgeCache {
		if cached.sessionID == "s1" {
			svc.forgeMu.Unlock()
			t.Fatal("expected forgeCache entry for session s1 to be evicted on Revoke")
		}
	}
	svc.forgeMu.Unlock()
}
