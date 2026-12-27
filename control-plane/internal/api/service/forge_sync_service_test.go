package service_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestForgeSyncService_CatalogRoutingWebhookDedupDeliveriesAndIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	svc := service.NewForgeSyncService(st, nil)
	if !svc.HasSystemStore() {
		t.Fatal("expected HasSystemStore()=true when backed by *store.Store")
	}

	// Register acme/alpha in tenantA and acme/shared in both tenantA and tenantB.
	seedRepo := func(tid domain.TenantID, projSlug, repoSlug string) {
		t.Helper()
		if err := st.WithTx(ctx, tid, func(repos store.Repos) error {
			proj, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
				Slug:          projSlug,
				Name:          projSlug,
				DefaultBranch: "main",
			})
			if err != nil {
				return err
			}
			_, err = repos.Catalog.CreateRepository(ctx, domain.RepositoryRecord{
				ProjectID:     proj.ID,
				ForgeKind:     domain.ForgeKindGitHub,
				Slug:          repoSlug,
				DefaultBranch: "main",
			})
			return err
		}); err != nil {
			t.Fatalf("seedRepo(%s, %s): %v", tid, repoSlug, err)
		}
	}
	seedRepo(tenantA, "alpha", "acme/alpha")
	seedRepo(tenantA, "shared", "acme/shared")
	seedRepo(tenantB, "shared", "acme/shared")

	// ResolveTenantForRepository: unique match, ambiguous, and unbound.
	resolved, err := svc.ResolveTenantForRepository(ctx, domain.ForgeKindGitHub, "acme/alpha")
	if err != nil || resolved != tenantA {
		t.Fatalf("ResolveTenantForRepository(acme/alpha) = (%q, %v), want %q/nil", resolved, err, tenantA)
	}
	if _, err := svc.ResolveTenantForRepository(ctx, domain.ForgeKindGitHub, "acme/shared"); !errors.Is(err, service.ErrForgeRepoAmbiguous) {
		t.Fatalf("ResolveTenantForRepository(acme/shared) err = %v, want ErrForgeRepoAmbiguous", err)
	}
	if _, err := svc.ResolveTenantForRepository(ctx, domain.ForgeKindGitHub, "acme/unknown"); !errors.Is(err, service.ErrForgeRepoNotBound) {
		t.Fatalf("ResolveTenantForRepository(acme/unknown) err = %v, want ErrForgeRepoNotBound", err)
	}

	// ListActiveTenants & ListTenantRepositories
	activeTenants, err := svc.ListActiveTenants(ctx)
	if err != nil || len(activeTenants) < 3 {
		t.Fatalf("ListActiveTenants = (%d, %v), want >=3/nil", len(activeTenants), err)
	}
	reposA, err := svc.ListTenantRepositories(ctx, tenantA)
	if err != nil || len(reposA) != 2 {
		t.Fatalf("ListTenantRepositories(tenantA) = (%d, %v), want 2/nil", len(reposA), err)
	}
	reposB, err := svc.ListTenantRepositories(ctx, tenantB)
	if err != nil || len(reposB) != 1 {
		t.Fatalf("ListTenantRepositories(tenantB) = (%d, %v), want 1/nil", len(reposB), err)
	}

	// RecordWebhookEvent dedup is per-tenant.
	ev := domain.ForgeWebhookEvent{
		ForgeKind:     domain.ForgeKindGitHub,
		DeliveryID:    "deliv-1",
		EventType:     "pull_request",
		Repository:    "acme/alpha",
		PayloadSHA256: "deadbeef",
		Status:        "processed",
	}
	isNew1, err := svc.RecordWebhookEvent(ctx, tenantA, ev)
	if err != nil || !isNew1 {
		t.Fatalf("RecordWebhookEvent(1st) = (%v, %v), want true/nil", isNew1, err)
	}
	isNew2, err := svc.RecordWebhookEvent(ctx, tenantA, ev)
	if err != nil || isNew2 {
		t.Fatalf("RecordWebhookEvent(duplicate) = (%v, %v), want false/nil", isNew2, err)
	}

	// RecordWebhookDeliveries persists delivery and updates webhook receipt without advancing cursor.
	now := time.Now().UTC()
	recRes, err := svc.RecordWebhookDeliveries(ctx, tenantA, []domain.Delivery{
		{
			Project:        "alpha",
			PlanKey:        "c1/s1",
			ForgeKind:      domain.ForgeKindGitHub,
			Repository:     "acme/alpha",
			PRNumber:       10,
			MergeCommitSHA: "aaa111",
			Attribution:    domain.AttributionBranch,
			Source:         domain.DeliverySourceWebhook,
			DeliveryID:     "deliv-1",
		},
	}, domain.ForgeKindGitHub, "acme/alpha", "deliv-1", now)
	if err != nil || len(recRes.CreatedPlanKeys) != 1 {
		t.Fatalf("RecordWebhookDeliveries = (%+v, %v)", recRes, err)
	}

	stateA, found, err := svc.GetSyncState(ctx, tenantA, domain.ForgeKindGitHub, "acme/alpha")
	if err != nil || !found {
		t.Fatalf("GetSyncState(tenantA) = (%+v, found=%v, err=%v)", stateA, found, err)
	}
	if stateA.LastDeliveryID != "deliv-1" || stateA.CursorUpdatedAt != "" || stateA.LastPRNumber != 0 {
		t.Fatalf("webhook must not advance poll cursor: %+v", stateA)
	}
	_, foundB, err := svc.GetSyncState(ctx, tenantB, domain.ForgeKindGitHub, "acme/alpha")
	if err != nil || foundB {
		t.Fatalf("GetSyncState(tenantB) = (found=%v, err=%v), want false/nil", foundB, err)
	}

	// Poll deliveries + UpdateSyncState advances cursor and ListSyncStates returns it.
	pollRes, err := svc.RecordPollDeliveries(ctx, tenantA, []domain.Delivery{
		{
			Project:        "alpha",
			PlanKey:        "c1/s2",
			ForgeKind:      domain.ForgeKindGitHub,
			Repository:     "acme/alpha",
			PRNumber:       11,
			MergeCommitSHA: "bbb222",
			Attribution:    domain.AttributionTrailer,
			Source:         domain.DeliverySourcePoll,
		},
	})
	if err != nil || len(pollRes.CreatedPlanKeys) != 1 {
		t.Fatalf("RecordPollDeliveries = (%+v, %v)", pollRes, err)
	}
	cursor := "2026-12-27T00:00:00Z"
	prNum := 11
	updatedState, err := svc.UpdateSyncState(ctx, tenantA, store.ForgeSyncUpdate{
		ForgeKind:       domain.ForgeKindGitHub,
		Repository:      "acme/alpha",
		CursorUpdatedAt: &cursor,
		LastPRNumber:    &prNum,
		LastPollAt:      &now,
		SyncedDelta:     1,
	})
	if err != nil || updatedState.CursorUpdatedAt != cursor || updatedState.LastPRNumber != prNum {
		t.Fatalf("UpdateSyncState = (%+v, %v)", updatedState, err)
	}
	statesA, err := svc.ListSyncStates(ctx, tenantA, "", "")
	if err != nil || len(statesA) != 1 {
		t.Fatalf("ListSyncStates(tenantA) = (%d, %v), want 1/nil", len(statesA), err)
	}
	statesB, err := svc.ListSyncStates(ctx, tenantB, "", "")
	if err != nil || len(statesB) != 0 {
		t.Fatalf("ListSyncStates(tenantB) = (%d, %v), want 0/nil", len(statesB), err)
	}
}
