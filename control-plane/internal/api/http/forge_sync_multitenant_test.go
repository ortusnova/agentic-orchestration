package apihttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store/system"
)

func TestForgeSyncMultiTenantRunPollPassWithZeroStaticReposPollsDBCatalog(t *testing.T) {
	ctx := context.Background()
	st := newTestStore(t)

	if err := st.System(ctx, func(sys system.Repos) error {
		for _, tid := range []domain.TenantID{"tenant-a", "tenant-b"} {
			if _, err := sys.Tenants.UpsertTenant(ctx, domain.Tenant{
				ID:     tid,
				Slug:   string(tid),
				Name:   string(tid),
				Status: domain.TenantStatusActive,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}

	seedTenantRepo := func(tid domain.TenantID, slug string) {
		t.Helper()
		if err := st.WithTx(ctx, tid, func(repos store.Repos) error {
			proj, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
				Slug: "proj-" + string(tid),
				Name: "Proj " + string(tid),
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
			t.Fatalf("seedTenantRepo(%s, %s): %v", tid, slug, err)
		}
	}
	seedTenantRepo("tenant-a", "acme/app-a")
	seedTenantRepo("tenant-b", "beta/app-b")

	var (
		mu          sync.Mutex
		polledPaths []string
	)
	now := time.Now().UTC().Format(time.RFC3339)
	forgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		polledPaths = append(polledPaths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/repos/acme/app-a/pulls"):
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"number":     101,
				"title":      "feat: tenant-a delivery",
				"state":      "closed",
				"merged_at":  now,
				"updated_at": now,
				"html_url":   "https://github.com/acme/app-a/pull/101",
				"head":       map[string]any{"ref": "ao/plan-a--s1"},
			}})
		case strings.Contains(r.URL.Path, "/repos/beta/app-b/pulls"):
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"number":     202,
				"title":      "feat: tenant-b delivery",
				"state":      "closed",
				"merged_at":  now,
				"updated_at": now,
				"html_url":   "https://github.com/beta/app-b/pull/202",
				"head":       map[string]any{"ref": "ao/plan-b--s2"},
			}})
		default:
			_ = json.NewEncoder(w).Encode([]any{})
		}
	}))
	defer forgeSrv.Close()

	client, err := NewHTTPForgeClient(domain.ForgeKindGitHub, forgeSrv.URL, "ghp_test", forgeSrv.Client())
	if err != nil {
		t.Fatalf("NewHTTPForgeClient: %v", err)
	}

	// Zero static Repositories, MultiTenant=true, UseTenantCatalog=true.
	svc, err := NewForgeSyncService(ForgeSyncConfig{
		Store:            st,
		Client:           client,
		MultiTenant:      true,
		UseTenantCatalog: true,
		Repositories:     nil,
	})
	if err != nil {
		t.Fatalf("NewForgeSyncService: %v", err)
	}
	if !svc.HasDynamicTargets() {
		t.Fatal("HasDynamicTargets() = false, want true for multi-tenant DB catalog polling")
	}

	svc.runPollPass(ctx)

	mu.Lock()
	pathsCopy := slices.Clone(polledPaths)
	mu.Unlock()
	if !slices.Contains(pathsCopy, "/repos/acme/app-a/pulls") || !slices.Contains(pathsCopy, "/repos/beta/app-b/pulls") {
		t.Fatalf("expected runPollPass to poll both tenant DB repositories, got paths=%v", pathsCopy)
	}

	// Verify deliveries were recorded strictly in each tenant's own isolated DB.
	var delA, delB []domain.Delivery
	if err := st.Read(ctx, "tenant-a", func(repos store.Repos) error {
		var lerr error
		delA, lerr = repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{})
		return lerr
	}); err != nil {
		t.Fatalf("ListDeliveries(tenant-a): %v", err)
	}
	if err := st.Read(ctx, "tenant-b", func(repos store.Repos) error {
		var lerr error
		delB, lerr = repos.Execution.ListDeliveries(ctx, store.DeliveryFilter{})
		return lerr
	}); err != nil {
		t.Fatalf("ListDeliveries(tenant-b): %v", err)
	}
	if len(delA) != 1 || delA[0].PlanKey != "plan-a/s1" {
		t.Fatalf("tenant-a deliveries = %+v, want [plan-a/s1]", delA)
	}
	if len(delB) != 1 || delB[0].PlanKey != "plan-b/s2" {
		t.Fatalf("tenant-b deliveries = %+v, want [plan-b/s2]", delB)
	}
}
