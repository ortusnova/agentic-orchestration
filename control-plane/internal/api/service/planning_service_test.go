package service_test

import (
	"context"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestPlanningService_QueriesInboxReconcileProjectGraphAndIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	svc := service.NewPlanningService(st)

	// Seed catalog project/repo, epic, stories, goal, delivery, workstream in tenantA.
	if err := st.WithTx(ctx, tenantA, func(repos store.Repos) error {
		proj, err := repos.Catalog.CreateProject(ctx, domain.ProjectRecord{
			Slug:          "core",
			Name:          "Core",
			DefaultBranch: "main",
		})
		if err != nil {
			return err
		}
		if _, err := repos.Catalog.CreateRepository(ctx, domain.RepositoryRecord{
			ProjectID:     proj.ID,
			ForgeKind:     domain.ForgeKindGitHub,
			Slug:          "acme/core",
			DefaultBranch: "main",
		}); err != nil {
			return err
		}
		if _, err := repos.Execution.CreateGoal(ctx, domain.Goal{
			Title:   "Ship v1",
			Project: "core",
		}); err != nil {
			return err
		}
		if _, err := repos.Work.CreateStory(ctx, domain.Story{
			ID:      "story-p1",
			PlanKey: "change/p1",
			Project: "core",
			Title:   "Plan story 1",
			Source:  domain.StorySourceNative,
			Status:  domain.StoryStatusDraft,
		}); err != nil {
			return err
		}
		if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:      "ws-plan-1",
			Project: "core",
			PlanKey: "change/p1",
			Status:  domain.WorkstreamStatusRunning,
		}); err != nil {
			return err
		}
		if _, _, err := repos.Execution.RecordDelivery(ctx, domain.Delivery{
			Project:        "core",
			PlanKey:        "change/p1",
			ForgeKind:      domain.ForgeKindGitHub,
			Repository:     "acme/core",
			PRNumber:       12,
			MergeCommitSHA: "abc1234",
			Attribution:    domain.AttributionBranch,
			Source:         domain.DeliverySourceWebhook,
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed planning fixtures: %v", err)
	}

	// Goals & PlanStatus
	goalsA, err := svc.ListGoals(ctx, tenantA, store.GoalFilter{Project: "core"})
	if err != nil || len(goalsA) != 1 {
		t.Fatalf("ListGoals(tenantA) = (%d, %v), want 1/nil", len(goalsA), err)
	}
	planA, err := svc.LoadPlanStatusData(ctx, tenantA, "core", "")
	if err != nil || len(planA.Stories) != 1 || len(planA.DeliveredPlanKeys) != 1 {
		t.Fatalf("LoadPlanStatusData(tenantA) = (stories=%d delivered=%d, err=%v)", len(planA.Stories), len(planA.DeliveredPlanKeys), err)
	}

	// ReconcileProjectBacklog + CreateInboxItem + ListInboxData
	snap, err := svc.ReconcileProjectBacklog(ctx, tenantA, "core", func(s service.BacklogSnapshot) ([]domain.AttentionItem, error) {
		return []domain.AttentionItem{
			{
				ID:       "backlog:core:sample",
				Kind:     domain.AttentionKindNeedsBreakdown,
				Category: domain.AttentionCategoryBacklog,
				Severity: domain.SeverityMedium,
				Title:    "Needs breakdown",
				Project:  "core",
			},
		}, nil
	})
	if err != nil || len(snap.Stories) != 1 {
		t.Fatalf("ReconcileProjectBacklog = (stories=%d, err=%v)", len(snap.Stories), err)
	}

	createdItem, created, err := svc.CreateInboxItem(ctx, tenantA, domain.AttentionItem{
		ID:       "inbox-runtime-1",
		Kind:     domain.AttentionKindEscalation,
		Severity: domain.SeverityHigh,
		Title:    "Runtime alert",
		Project:  "core",
	})
	if err != nil || !created || createdItem.ID != "inbox-runtime-1" {
		t.Fatalf("CreateInboxItem = (%+v, created=%v, err=%v)", createdItem, created, err)
	}

	inboxA, err := svc.ListInboxData(ctx, tenantA, store.AttentionFilter{Project: "core"}, "core")
	if err != nil || len(inboxA.Items) < 2 {
		t.Fatalf("ListInboxData(tenantA) = (%d, %v), want >=2/nil", len(inboxA.Items), err)
	}
	inboxB, err := svc.ListInboxData(ctx, tenantB, store.AttentionFilter{Project: "core"}, "core")
	if err != nil || len(inboxB.Items) != 0 {
		t.Fatalf("ListInboxData(tenantB) = (%d, %v), want 0/nil", len(inboxB.Items), err)
	}

	// Deliveries & Workstreams
	delivA, err := svc.ListDeliveriesWithSyncState(ctx, tenantA, store.DeliveryFilter{Project: "core"})
	if err != nil || len(delivA.Deliveries) != 1 {
		t.Fatalf("ListDeliveriesWithSyncState(tenantA) = (%d, %v), want 1/nil", len(delivA.Deliveries), err)
	}
	wsA, err := svc.ListWorkstreams(ctx, tenantA, store.WorkstreamFilter{Project: "core"})
	if err != nil || len(wsA) != 1 {
		t.Fatalf("ListWorkstreams(tenantA) = (%d, %v), want 1/nil", len(wsA), err)
	}

	// Tenant projects/repos + ProjectGraphData
	projsA, reposA, err := svc.ListTenantProjectsAndRepos(ctx, tenantA)
	if err != nil || len(projsA) != 1 || len(reposA) != 1 {
		t.Fatalf("ListTenantProjectsAndRepos(tenantA) = (%d, %d, %v)", len(projsA), len(reposA), err)
	}
	projsB, reposB, err := svc.ListTenantProjectsAndRepos(ctx, tenantB)
	if err != nil || len(projsB) != 0 || len(reposB) != 0 {
		t.Fatalf("ListTenantProjectsAndRepos(tenantB) = (%d, %d, %v)", len(projsB), len(reposB), err)
	}
	graphA, err := svc.LoadProjectGraphData(ctx, tenantA, "core", true)
	if err != nil || len(graphA.Stories) != 1 || len(graphA.Deliveries) != 1 || len(graphA.Workstreams) != 1 {
		t.Fatalf("LoadProjectGraphData(tenantA) = (%+v, %v)", graphA, err)
	}
	graphB, err := svc.LoadProjectGraphData(ctx, tenantB, "core", true)
	if err != nil || len(graphB.Stories) != 0 || len(graphB.Deliveries) != 0 || len(graphB.Workstreams) != 0 {
		t.Fatalf("LoadProjectGraphData(tenantB) = (%+v, %v)", graphB, err)
	}
}
