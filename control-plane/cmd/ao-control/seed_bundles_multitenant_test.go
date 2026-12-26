package main

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/bundles"
)

func TestOnDemandBundleSeederMultiTenantBlocksGlobalForgeReposAndCrossTenantRepos(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.System(ctx, func(sys system.Repos) error {
		for _, id := range []domain.TenantID{"tenant-a", "tenant-b"} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     id,
				Slug:   string(id),
				Name:   string(id),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	// Register acme/repo-a ONLY in tenant-a, and beta/repo-b ONLY in tenant-b.
	seedRepo := func(tid domain.TenantID, slug string) {
		t.Helper()
		if err := st.WithTx(ctx, tid, func(repos store.Repos) error {
			proj, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
				Slug: "proj-" + string(tid),
				Name: "Project " + string(tid),
			})
			if err != nil {
				return err
			}
			_, err = repos.Catalog.CreateRepository(ctx, domain.RepositoryRecord{
				ProjectID: proj.ID,
				ForgeKind: domain.ForgeKindGitHub,
				Slug:      slug,
			})
			return err
		}); err != nil {
			t.Fatalf("seedRepo(%s, %s): %v", tid, slug, err)
		}
	}
	seedRepo("tenant-a", "acme/repo-a")
	seedRepo("tenant-b", "beta/repo-b")

	bStore, err := bundles.NewLocalStore(bundles.LocalStoreConfig{
		RootDir:       t.TempDir(),
		RequireTenant: true,
	})
	if err != nil {
		t.Fatalf("NewLocalStore: %v", err)
	}

	// Multi-tenant mode WITH global ForgeRepos populated: global ForgeRepos MUST NOT
	// authorize cross-tenant cloning!
	mtSeeder := &onDemandBundleSeeder{
		cfg: Config{
			MultiTenant: true,
			ForgeURL:    "https://forge.example.test",
			ForgeRepos:  []string{"org/global-secret", "beta/repo-b"},
		},
		workStore:  st,
		bStore:     bStore,
		gitBin:     "git",
		cloneURLFn: forgeGitCloneURL,
		keyLocks:   make(map[string]*seedKeyLock),
	}

	// 1. Global ForgeRepos entry MUST be denied for tenant-a in MultiTenant mode.
	if mtSeeder.repoAllowed(ctx, "tenant-a", "org/global-secret") {
		t.Fatal("multi-tenant repoAllowed MUST reject global ForgeRepos entry org/global-secret for tenant-a")
	}
	// 2. Tenant-b's repo MUST be denied for tenant-a even when also listed in global ForgeRepos.
	if mtSeeder.repoAllowed(ctx, "tenant-a", "beta/repo-b") {
		t.Fatal("multi-tenant repoAllowed MUST reject tenant-b's repo for tenant-a")
	}
	// 3. Tenant-a's own DB-registered repository MUST be allowed.
	if !mtSeeder.repoAllowed(ctx, "tenant-a", "acme/repo-a") {
		t.Fatal("multi-tenant repoAllowed should allow tenant-a's DB-registered acme/repo-a")
	}
	// 4. End-to-end Seed call for sibling repo in global ForgeRepos MUST fail closed before git clone.
	ctxA := bundles.ContextWithTenant(ctx, "tenant-a")
	_, err = mtSeeder.Seed(ctxA, "ws-1/siblings/org/global-secret.bundle", url.Values{})
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("Seed(org/global-secret) err = %v, want not allowed", err)
	}
	_, err = mtSeeder.Seed(ctxA, "ws-1/siblings/beta/repo-b.bundle", url.Values{})
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("Seed(beta/repo-b) err = %v, want not allowed", err)
	}

	// 5. Single-tenant mode uses the exact same DB-only configuration plane:
	// static ForgeRepos MUST be ignored, while DB-registered repos on default tenant are allowed.
	if err := st.System(ctx, func(sys system.Repos) error {
		_, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
			ID:     domain.DefaultTenantID,
			Slug:   string(domain.DefaultTenantID),
			Name:   "Default Test Tenant",
			Status: domain.TenantStatusActive,
		})
		return err
	}); err != nil {
		t.Fatalf("provision default tenant: %v", err)
	}
	seedRepo(domain.DefaultTenantID, "acme/default-repo")
	stSeeder := &onDemandBundleSeeder{
		cfg: Config{
			MultiTenant: false,
			ForgeURL:    "https://forge.example.test",
			ForgeRepos:  []string{"org/global-secret"},
		},
		workStore:  st,
		bStore:     bStore,
		gitBin:     "git",
		cloneURLFn: forgeGitCloneURL,
		keyLocks:   make(map[string]*seedKeyLock),
	}
	if stSeeder.repoAllowed(ctx, domain.DefaultTenantID, "org/global-secret") {
		t.Fatal("single-tenant repoAllowed MUST ignore deprecated static ForgeRepos entry")
	}
	if !stSeeder.repoAllowed(ctx, domain.DefaultTenantID, "acme/default-repo") {
		t.Fatal("single-tenant repoAllowed should allow DB-registered default tenant repo")
	}
	if stSeeder.repoAllowed(ctx, domain.DefaultTenantID, "org/unlisted") {
		t.Fatal("single-tenant repoAllowed should reject unlisted repo")
	}
}
