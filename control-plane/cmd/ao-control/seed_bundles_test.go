package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestOnDemandBundleSeederMaterializesRealGitBundle(t *testing.T) {
	ctx := context.Background()

	// Create a real local source git repo with 2 commits on main.
	srcRepo := filepath.Join(t.TempDir(), "src-repo")
	runTestGit(t, "", "init", "-q", "-b", "main", srcRepo)
	runTestGit(t, srcRepo, "config", "user.email", "test@example.com")
	runTestGit(t, srcRepo, "config", "user.name", "Test User")
	if err := os.WriteFile(filepath.Join(srcRepo, "README.md"), []byte("# demo\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, srcRepo, "add", "README.md")
	runTestGit(t, srcRepo, "commit", "-q", "-m", "initial commit")
	if err := os.WriteFile(filepath.Join(srcRepo, "README.md"), []byte("# demo v2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, srcRepo, "add", "README.md")
	runTestGit(t, srcRepo, "commit", "-q", "-m", "second commit")

	st, err := store.Open(ctx, store.Config{SQLitePath: filepath.Join(t.TempDir(), "ao.db")})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{ID: testPlatformTenantID, Slug: "default", Name: "Default", Status: domain.TenantStatusActive})
		return err
	}); err != nil {
		t.Fatalf("provision default tenant: %v", err)
	}
	if err := st.WithTx(ctx, testPlatformTenantID, func(repos store.Repos) error {
		_, upErr := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:     "rtask-demo-1",
			Kind:   "remote-task",
			Status: domain.WorkstreamStatusQueued,
			Metadata: map[string]any{
				"repository": "example/demo",
				"branch":     "main",
			},
		})
		return upErr
	}); err != nil {
		t.Fatalf("UpsertWorkstream: %v", err)
	}

	bStore, err := bundles.NewLocalStore(bundles.LocalStoreConfig{RootDir: filepath.Join(t.TempDir(), "bundles")})
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}
	seeder := &onDemandBundleSeeder{
		cfg:       Config{},
		workStore: st,
		bStore:    bStore,
		gitBin:    "git",
		cloneURLFn: func(_ Config, _ string) string {
			return "file://" + srcRepo
		},
	}

	h, err := bundles.NewHandler(bundles.HandlerConfig{
		Store:               bStore,
		AuthTokens:          []secret.Secret{secret.New("test-bundle-tok")},
		StaticTokenTenantID: string(testPlatformTenantID),
		SeedOnDemand:        seeder.Seed,
	})
	if err != nil {
		t.Fatalf("bundles.NewHandler: %v", err)
	}
	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Fetch seed.bundle resolved from CNPG workstream ledger -> 200 OK with valid git bundle.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/bundles/rtask-demo-1/seed.bundle", nil)
	req.Header.Set("Authorization", "Bearer test-bundle-tok")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("GET seed.bundle: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET seed.bundle status = %d, want 200", resp.StatusCode)
	}
	if resp.Header.Get(bundles.HeaderContentSHA256) == "" {
		t.Fatal("missing X-Content-SHA256 header on generated seed bundle")
	}

	// Verify the returned bundle can be fetched cleanly into a fresh git repo.
	bundleFile := filepath.Join(t.TempDir(), "fetched.bundle")
	raw := make([]byte, 0, 4096)
	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			raw = append(raw, buf[:n]...)
		}
		if rerr != nil {
			break
		}
	}
	if err := os.WriteFile(bundleFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	dstRepo := filepath.Join(t.TempDir(), "dst")
	runTestGit(t, "", "init", "-q", dstRepo)
	runTestGit(t, dstRepo, "fetch", "-q", "--update-head-ok", bundleFile, "+refs/*:refs/*")

	// 2. Query-param repo not registered in tenant DB catalog is refused fail-closed.
	tenantCtx := bundles.ContextWithTenant(ctx, string(testPlatformTenantID))
	q := url.Values{"repo": {"evil/repo"}, "base_branch": {"main"}}
	if _, err := seeder.Seed(tenantCtx, "ws-unlisted/seed.bundle", q); err == nil {
		t.Fatal("expected unregistered repo to fail closed")
	}

	// 3. Non-seed snapshot key returns (false, nil) so 404 is preserved.
	if seeded, err := seeder.Seed(tenantCtx, "rtask-demo-1/snapshots/s1.bundle", nil); err != nil || seeded {
		t.Fatalf("snapshot key Seed = (%v, %v), want (false, nil)", seeded, err)
	}

	// 4. Unregistered repo FAILS CLOSED unconditionally.
	emptyAllowSeeder := &onDemandBundleSeeder{
		cfg:       Config{},
		workStore: st,
		bStore:    bStore,
		gitBin:    "git",
		cloneURLFn: func(_ Config, _ string) string {
			return "file://" + srcRepo
		},
	}
	if _, err := emptyAllowSeeder.Seed(tenantCtx, "ws-unregistered/seed.bundle", url.Values{"repo": {"evil/unregistered"}}); err == nil {
		t.Fatal("expected unregistered repo to fail closed")
	}

	// Register repo in DB catalog -> now allowed for that tenant, still denied for another tenant.
	if err := st.WithTx(ctx, testPlatformTenantID, func(repos store.Repos) error {
		proj, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{Slug: "demo-proj", Name: "Demo"})
		if err != nil {
			return err
		}
		_, err = repos.Catalog.CreateRepository(ctx, domain.RepositoryRecord{
			ProjectID: proj.ID,
			ForgeKind: domain.ForgeKindGitHub,
			Slug:      "tenant-org/registered-repo",
		})
		return err
	}); err != nil {
		t.Fatalf("register repo in catalog: %v", err)
	}
	if !emptyAllowSeeder.repoAllowed(tenantCtx, testPlatformTenantID, "tenant-org/registered-repo") {
		t.Fatal("expected registered tenant DB repo to be allowed")
	}
	if emptyAllowSeeder.repoAllowed(tenantCtx, domain.TenantID("other-tenant"), "tenant-org/registered-repo") {
		t.Fatal("other tenant must not inherit default tenant registered repo")
	}
	// Verify keyLocks map cleans up entries after unlock (zero memory leak).
	unlock := emptyAllowSeeder.acquireKeyLock("k1")
	unlock()
	emptyAllowSeeder.keyMu.Lock()
	leaked := len(emptyAllowSeeder.keyLocks)
	emptyAllowSeeder.keyMu.Unlock()
	if leaked != 0 {
		t.Fatalf("expected keyLocks map to evict released key, got %d entries", leaked)
	}
}

func runTestGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	var full []string
	if dir != "" {
		full = append(full, "-C", dir)
	}
	full = append(full, args...)
	cmd := exec.Command("git", full...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", full, err, string(out))
	}
}

func TestForgeGitCloneURLAndSpecStoreRemote(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		repo string
		want string
	}{
		{
			name: "default github empty forge url",
			cfg:  Config{ForgeKind: "github"},
			repo: "demo/sample-app",
			want: "https://github.com/demo/sample-app.git",
		},
		{
			name: "github api.github.com preserves github.com clone",
			cfg:  Config{ForgeKind: "github", ForgeURL: "https://api.github.com/"},
			repo: "demo/sample-app",
			want: "https://github.com/demo/sample-app.git",
		},
		{
			name: "github custom forge url uses configured host",
			cfg:  Config{ForgeKind: "github", ForgeURL: "http://fake-git:8091/"},
			repo: "demo/sample-app",
			want: "http://fake-git:8091/demo/sample-app.git",
		},
		{
			name: "forgejo custom forge url uses configured host",
			cfg:  Config{ForgeKind: "forgejo", ForgeURL: "https://git.example.test"},
			repo: "demo/sample-app.git",
			want: "https://git.example.test/demo/sample-app.git",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := forgeGitCloneURL(tc.cfg, tc.repo); got != tc.want {
				t.Fatalf("forgeGitCloneURL() = %q, want %q", got, tc.want)
			}
			specCfg := tc.cfg
			specCfg.SpecStoreRepo = tc.repo
			gotRemote, gotBranch := resolveSpecStoreRemote(specCfg, nil)
			if gotRemote != tc.want || gotBranch != "main" {
				t.Fatalf("resolveSpecStoreRemote() = (%q, %q), want (%q, main)", gotRemote, gotBranch, tc.want)
			}
		})
	}
}
