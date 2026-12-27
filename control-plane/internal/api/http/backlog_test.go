package apihttp

import (
	"context"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestBacklogProjection_ReadyBlockedInProgressAndDeliveries(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Config{
		Now: func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)

	// Create 4 stories:
	// s1 (delivered via CNPG delivery) -> unblocks s2
	// s2 (draft, depends on s1) -> READY
	// s3 (running) -> IN_PROGRESS
	// s4 (draft, depends on s3) -> BLOCKED by s3
	if err := st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		for _, s := range []domain.Story{
			{ID: "demo:c1/s1", PlanKey: "c1/s1", Project: "demo", ChangeName: "c1", StoryKey: "s1", Title: "Delivered story", Status: domain.StoryStatusApproved},
			{ID: "demo:c1/s2", PlanKey: "c1/s2", Project: "demo", ChangeName: "c1", StoryKey: "s2", Title: "Ready draft story", Status: domain.StoryStatusDraft},
			{ID: "demo:c1/s3", PlanKey: "c1/s3", Project: "demo", ChangeName: "c1", StoryKey: "s3", Title: "Running story", Status: domain.StoryStatusRunning},
			{ID: "demo:c1/s4", PlanKey: "c1/s4", Project: "demo", ChangeName: "c1", StoryKey: "s4", Title: "Blocked story", Status: domain.StoryStatusDraft},
		} {
			if _, err := repos.Work.CreateStory(ctx, s); err != nil {
				return err
			}
		}
		if err := repos.Work.ReplaceStoryDependencies(ctx, "demo:c1/s2", []domain.StoryDependency{
			{BlockerID: "demo:c1/s1", BlockedID: "demo:c1/s2", Kind: domain.DependencyBlocks},
		}); err != nil {
			return err
		}
		if err := repos.Work.ReplaceStoryDependencies(ctx, "demo:c1/s4", []domain.StoryDependency{
			{BlockerID: "demo:c1/s3", BlockedID: "demo:c1/s4", Kind: domain.DependencyBlocks},
		}); err != nil {
			return err
		}
		_, _, err := repos.Execution.RecordDelivery(ctx, domain.Delivery{
			Project:     "demo",
			PlanKey:     "c1/s1",
			ForgeKind:   domain.ForgeKindGitHub,
			Repository:  "ortusnova/demo",
			PRNumber:    11,
			Attribution: domain.AttributionBranch,
			Source:      domain.DeliverySourceWebhook,
		})
		return err
	}); err != nil {
		t.Fatalf("seed backlog stories and delivery: %v", err)
	}

	proj, err := ComputeBacklogProjection(authtest.ContextWithTenantID(ctx, testTenantID), st, "demo", nil)
	if err != nil {
		t.Fatalf("ComputeBacklogProjection: %v", err)
	}
	if proj.Offline {
		t.Error("expected Offline=false when CNPG delivery recorded")
	}
	if len(proj.Ready) != 1 || proj.Ready[0].PlanKey != "c1/s2" {
		t.Fatalf("Ready = %+v, want [c1/s2]", proj.Ready)
	}
	if len(proj.InProgress) != 1 || proj.InProgress[0].PlanKey != "c1/s3" {
		t.Fatalf("InProgress = %+v, want [c1/s3]", proj.InProgress)
	}
	if len(proj.Blocked) != 1 || proj.Blocked[0].PlanKey != "c1/s4" || len(proj.Blocked[0].BlockedBy) != 1 || proj.Blocked[0].BlockedBy[0] != "demo:c1/s3" {
		t.Fatalf("Blocked = %+v, want [c1/s4 blocked by demo:c1/s3]", proj.Blocked)
	}
	if len(proj.DeliveriesRecorded) != 1 || proj.DeliveriesRecorded[0] != "c1/s1" {
		t.Fatalf("DeliveriesRecorded = %v, want [c1/s1]", proj.DeliveriesRecorded)
	}

	// Reconcile into attention_items -> surfaces draft_approval_batch for c1/s2.
	items := ProjectBacklogToAttentionItems("demo", proj)
	if len(items) != 1 || items[0].Kind != domain.AttentionKindDraftApprovalBatch {
		t.Fatalf("ProjectBacklogToAttentionItems = %+v, want 1 draft_approval_batch", items)
	}
	var res store.ReconcileResult
	err = st.WithTx(ctx, testTenantID, func(repos store.Repos) error {
		var txErr error
		res, txErr = repos.Execution.ReconcileBacklogItems(ctx, "demo", items)
		return txErr
	})
	if err != nil || res.Upserted != 1 {
		t.Fatalf("ReconcileBacklogItems: res=%+v err=%v", res, err)
	}

	// Multi-project aggregation merges ready/blocked/in_progress cleanly.
	agg := AggregateBacklogs(map[string]BacklogProjection{
		"demo":  proj,
		"other": EmptyBacklog("other"),
	})
	if len(agg.Projects) != 2 || len(agg.Ready) != 1 || len(agg.Blocked) != 1 || len(agg.InProgress) != 1 {
		t.Fatalf("AggregateBacklogs unexpected: %+v", agg)
	}
}
