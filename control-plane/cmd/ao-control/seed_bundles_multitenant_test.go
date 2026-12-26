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

	// Always multi-tenant: authorization checks strictly the verified tenant's DB catalog.
	mtSeeder := &onDemandBundleSeeder{
		cfg: Config{
			ForgeURL: "https://forge.example.test",
		},
		workStore:  st,
		bStore:     bStore,
		gitBin:     "git",
		cloneURLFn: forgeGitCloneURL,
		keyLocks:   make(map[string]*seedKeyLock),
	}

	// 1. Unregistered repo MUST be denied for tenant-a.
	if mtSeeder.repoAllowed(ctx, "tenant-a", "org/global-secret") {
		t.Fatal("repoAllowed MUST reject unregistered org/global-secret for tenant-a")
	}
	// 2. Tenant-b's repo MUST be denied for tenant-a.
	if mtSeeder.repoAllowed(ctx, "tenant-a", "beta/repo-b") {
		t.Fatal("repoAllowed MUST reject tenant-b's repo for tenant-a")
	}
	// 3. Tenant-a's own DB-registered repository MUST be allowed.
	if !mtSeeder.repoAllowed(ctx, "tenant-a", "acme/repo-a") {
		t.Fatal("repoAllowed should allow tenant-a's DB-registered acme/repo-a")
	}
	// 4. End-to-end Seed call for unregistered/cross-tenant sibling repos MUST fail closed before git clone.
	ctxA := bundles.ContextWithTenant(ctx, "tenant-a")
	_, err = mtSeeder.Seed(ctxA, "ws-1/siblings/org/global-secret.bundle", url.Values{})
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("Seed(org/global-secret) err = %v, want not allowed", err)
	}
	_, err = mtSeeder.Seed(ctxA, "ws-1/siblings/beta/repo-b.bundle", url.Values{})
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("Seed(beta/repo-b) err = %v, want not allowed", err)
	}
	// 5. Missing tenant context fails closed unconditionally.
	if _, err := mtSeeder.Seed(ctx, "ws-1/siblings/acme/repo-a.bundle", url.Values{}); err == nil {
		t.Fatal("Seed without verified tenant context MUST fail closed")
	}
}
