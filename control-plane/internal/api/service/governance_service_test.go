package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestGovernanceService_BacklogBoundaryProposalsEscalationDedupAndIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	govSvc := service.NewGovernanceService(st)

	// Seed stories, dependencies, boundary proposal attention item, and runtime escalation in tenantA.
	if err := st.WithTx(ctx, tenantA, func(repos store.Repos) error {
		s1, err := repos.Work.CreateStory(ctx, domain.Story{
			ID:      "story-stage1",
			PlanKey: "change/stage1",
			Project: "core",
			Title:   "Stage 1 spec proposal",
			Source:  domain.StorySourceNative,
			Status:  domain.StoryStatusDraft,
		})
		if err != nil {
			return err
		}
		s2, err := repos.Work.CreateStory(ctx, domain.Story{
			ID:      "story-stage2",
			PlanKey: "change/stage2",
			Project: "core",
			Title:   "Stage 2 impl",
			Source:  domain.StorySourceNative,
			Status:  domain.StoryStatusDraft,
		})
		if err != nil {
			return err
		}
		if err := repos.Work.ReplaceStoryDependencies(ctx, s2.ID.String(), []domain.StoryDependency{
			{BlockerID: s1.ID, BlockedID: s2.ID, Kind: domain.DependencyBlocks},
		}); err != nil {
			return err
		}
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-bp-1",
			Kind:         domain.AttentionKindArchBoundary,
			Category:     domain.AttentionCategoryRuntime,
			Severity:     domain.SeverityHigh,
			Title:        "Boundary proposal PR #7",
			DecisionMode: domain.DecisionModeSignedGit,
			Project:      "core",
			URL:          "https://forge.example.test/org/repo/pull/7",
			Metadata: map[string]any{
				"stage1_story_id":        s1.ID.String(),
				"pr_url":                 "https://forge.example.test/org/repo/pull/7",
				"pr_number":              7,
				"touched_proposal_paths": []any{".ael/system.k"},
				"proposal_pr_only":       true,
			},
		}); err != nil {
			return err
		}
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:       "att-esc-prev",
			Kind:     domain.AttentionKindEscalation,
			Category: domain.AttentionCategoryRuntime,
			Severity: domain.SeverityHigh,
			Title:    "Worker crashed",
			DedupKey: "dedup-worker-crash",
			Project:  "core",
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed governance fixtures: %v", err)
	}

	// 1. Backlog snapshot loads all ledger artifacts for tenantA and isolates tenantB.
	snapA, err := govSvc.LoadBacklogSnapshot(ctx, tenantA, "core")
	if err != nil {
		t.Fatalf("LoadBacklogSnapshot(tenantA): %v", err)
	}
	if len(snapA.Stories) != 2 || len(snapA.Dependencies) != 1 {
		t.Fatalf("unexpected tenantA snapshot: stories=%d deps=%d", len(snapA.Stories), len(snapA.Dependencies))
	}
	snapB, err := govSvc.LoadBacklogSnapshot(ctx, tenantB, "core")
	if err != nil {
		t.Fatalf("LoadBacklogSnapshot(tenantB): %v", err)
	}
	if len(snapB.Stories) != 0 || len(snapB.Dependencies) != 0 {
		t.Fatalf("expected empty tenantB snapshot, got stories=%d deps=%d", len(snapB.Stories), len(snapB.Dependencies))
	}

	// 2. Boundary proposals correlate waiting Stage 2 stories and isolate across tenants.
	reviewsA, err := govSvc.ListBoundaryProposalReviews(ctx, tenantA, "core", false)
	if err != nil {
		t.Fatalf("ListBoundaryProposalReviews(tenantA): %v", err)
	}
	if len(reviewsA) != 1 || len(reviewsA[0].WaitingStoryIDs) != 1 || reviewsA[0].WaitingStoryIDs[0] != "story-stage2" {
		t.Fatalf("unexpected tenantA boundary reviews: %+v", reviewsA)
	}
	reviewsB, err := govSvc.ListBoundaryProposalReviews(ctx, tenantB, "core", false)
	if err != nil || len(reviewsB) != 0 {
		t.Fatalf("ListBoundaryProposalReviews(tenantB) = (%+v, %v), want empty/nil", reviewsB, err)
	}

	// 3. Escalation deduplication matches tenantA's persisted item and isolates tenantB.
	esc := domain.Escalation{
		ID:       "att-esc-new",
		Kind:     domain.AttentionKindEscalation,
		Severity: domain.SeverityHigh,
		Title:    "Worker crashed",
		DedupKey: "dedup-worker-crash",
	}
	now := time.Now().UTC()
	if !govSvc.HasRecentEscalationDuplicate(ctx, tenantA, esc, "dedup-worker-crash", now, time.Hour) {
		t.Fatalf("expected HasRecentEscalationDuplicate=true for tenantA")
	}
	if govSvc.HasRecentEscalationDuplicate(ctx, tenantB, esc, "dedup-worker-crash", now, time.Hour) {
		t.Fatalf("expected HasRecentEscalationDuplicate=false for tenantB")
	}
}
