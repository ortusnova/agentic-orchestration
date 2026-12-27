package tenant

import (
	"context"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

func TestCatalogRepoCRUDAndCrossTenantIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	repoA := runner.repos("tenant-a").Catalog
	repoB := runner.repos("tenant-b").Catalog

	// 1. WorkstreamFlow CRUD & isolation.
	flowA, err := repoA.CreateFlow(ctx, domain.WorkstreamFlow{
		ID:               "flow-shared",
		Slug:             "feature-dev",
		Name:             "Feature Dev A",
		Description:      "Standard engineering flow",
		WorkClass:        "standard",
		DefaultBudgetUSD: 15.0,
		Enabled:          true,
		Steps: []domain.FlowStep{
			{ID: "plan", Name: "Plan", Kind: "agent", TimeoutSeconds: 120},
			{ID: "code", Name: "Code", Kind: "agent", WorkClass: "standard"},
		},
		Gates: []domain.FlowGate{
			{AfterStep: "plan", Kind: "hitl_approval", RequiredRole: domain.RoleApprover, RequireMFA: true},
		},
		Metadata: map[string]any{"team": "core"},
	})
	if err != nil {
		t.Fatalf("CreateFlow(A): %v", err)
	}
	if flowA.ID != "flow-shared" || len(flowA.Steps) != 2 || len(flowA.Gates) != 1 || !flowA.Enabled {
		t.Fatalf("unexpected flowA: %+v", flowA)
	}

	// Duplicate slug within same tenant must fail with conflict.
	if _, err := repoA.CreateFlow(ctx, domain.WorkstreamFlow{
		Slug:  "feature-dev",
		Name:  "Dup",
		Steps: []domain.FlowStep{{ID: "s1", Name: "S1", Kind: "agent"}},
	}); !domain.IsCode(err, domain.ErrCodeConflict) {
		t.Fatalf("dup flow slug err = %v, want ErrCodeConflict", err)
	}

	// Tenant B cannot see Tenant A's flow, and can create its own with the same ID & slug.
	if _, err := repoB.GetFlow(ctx, flowA.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant B saw tenant A flow: %v", err)
	}
	flowB, err := repoB.CreateFlow(ctx, domain.WorkstreamFlow{
		ID:      "flow-shared",
		Slug:    "feature-dev",
		Name:    "Feature Dev B",
		Enabled: false,
		Steps:   []domain.FlowStep{{ID: "only", Name: "Only", Kind: "agent"}},
	})
	if err != nil {
		t.Fatalf("CreateFlow(B): %v", err)
	}
	if flowB.Name != "Feature Dev B" || flowB.Enabled {
		t.Fatalf("unexpected flowB: %+v", flowB)
	}

	// Update flowA and verify flowB untouched.
	flowA.Name = "Feature Dev A v2"
	flowA.DefaultBudgetUSD = 25.0
	updatedA, err := repoA.UpdateFlow(ctx, flowA)
	if err != nil {
		t.Fatalf("UpdateFlow(A): %v", err)
	}
	if updatedA.Name != "Feature Dev A v2" || updatedA.DefaultBudgetUSD != 25.0 {
		t.Fatalf("unexpected updatedA: %+v", updatedA)
	}
	gotB, err := repoB.GetFlowBySlug(ctx, "feature-dev")
	if err != nil || gotB.Name != "Feature Dev B" {
		t.Fatalf("tenant B flow mutated by tenant A update: %+v, err=%v", gotB, err)
	}

	// ListFlows filters.
	enabledA, err := repoA.ListFlows(ctx, WorkstreamFlowFilter{EnabledOnly: true})
	if err != nil || len(enabledA) != 1 {
		t.Fatalf("ListFlows(A, enabled) = %d, err=%v", len(enabledA), err)
	}
	enabledB, err := repoB.ListFlows(ctx, WorkstreamFlowFilter{EnabledOnly: true})
	if err != nil || len(enabledB) != 0 {
		t.Fatalf("ListFlows(B, enabled) = %d, err=%v", len(enabledB), err)
	}

	// 2. ProjectRecord & RepositoryRecord CRUD, composite FK & isolation.
	projA, err := repoA.CreateProject(ctx, domain.ProjectRecord{
		ID:            "proj-shared",
		Slug:          "platform",
		Name:          "Platform A",
		DefaultBranch: "main",
		SpecStorePath: "specs/",
	})
	if err != nil {
		t.Fatalf("CreateProject(A): %v", err)
	}
	if _, err := repoB.GetProject(ctx, projA.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant B saw tenant A project: %v", err)
	}

	// Tenant B cannot bind a repository to Tenant A's project (tenant isolation + composite FK).
	if _, err := repoB.CreateRepository(ctx, domain.RepositoryRecord{
		ProjectID: projA.ID,
		ForgeKind: domain.ForgeKindGitHub,
		Slug:      "tenant-b/cross-bind",
	}); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("cross-tenant repository bind err = %v, want ErrCodeNotFound", err)
	}

	projB, err := repoB.CreateProject(ctx, domain.ProjectRecord{
		ID:   "proj-shared",
		Slug: "platform",
		Name: "Platform B",
	})
	if err != nil {
		t.Fatalf("CreateProject(B): %v", err)
	}

	recRepoA, err := repoA.CreateRepository(ctx, domain.RepositoryRecord{
		ID:            "repo-shared",
		ProjectID:     projA.ID,
		ForgeKind:     domain.ForgeKindGitHub,
		Slug:          "acme/platform",
		DefaultBranch: "main",
	})
	if err != nil {
		t.Fatalf("CreateRepository(A): %v", err)
	}
	if _, err := repoB.GetRepository(ctx, recRepoA.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant B saw tenant A repository: %v", err)
	}
	recRepoB, err := repoB.CreateRepository(ctx, domain.RepositoryRecord{
		ID:        "repo-shared",
		ProjectID: projB.ID,
		ForgeKind: domain.ForgeKindForgejo,
		Slug:      "beta/platform",
	})
	if err != nil {
		t.Fatalf("CreateRepository(B): %v", err)
	}
	if listA, err := repoA.ListRepositories(ctx, RepositoryFilter{ProjectID: projA.ID.String()}); err != nil || len(listA) != 1 || listA[0].Slug != "acme/platform" {
		t.Fatalf("ListRepositories(A) = %+v, err=%v", listA, err)
	}
	if listB, err := repoB.ListRepositories(ctx, RepositoryFilter{ProjectID: projB.ID.String()}); err != nil || len(listB) != 1 || listB[0].ID != recRepoB.ID {
		t.Fatalf("ListRepositories(B) = %+v, err=%v", listB, err)
	}

	// Deleting tenant B's project must cascade tenant B's repository without affecting tenant A.
	if deleted, err := repoB.DeleteProject(ctx, projB.ID.String()); err != nil || !deleted {
		t.Fatalf("DeleteProject(B) = (%v, %v), want (true, nil)", deleted, err)
	}
	if _, err := repoB.GetRepository(ctx, recRepoB.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("expected cascade delete of repoB, got err=%v", err)
	}
	if gotA, err := repoA.GetRepository(ctx, recRepoA.ID.String()); err != nil || gotA.Slug != "acme/platform" {
		t.Fatalf("tenant A repository affected by tenant B delete: %+v, err=%v", gotA, err)
	}

	// 3. WorkClassRecord CRUD & isolation.
	wcA, err := repoA.CreateWorkClass(ctx, domain.WorkClassRecord{
		ID:          "wc-shared",
		Name:        "ops-strict",
		Description: "Tenant A strict ops",
		ConfigJSON:  `{"max_budget_usd":50}`,
		Enabled:     true,
	})
	if err != nil {
		t.Fatalf("CreateWorkClass(A): %v", err)
	}
	if _, err := repoB.GetWorkClass(ctx, wcA.ID); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant B saw tenant A workclass: %v", err)
	}
	wcB, err := repoB.CreateWorkClass(ctx, domain.WorkClassRecord{
		ID:      "wc-shared",
		Name:    "ops-strict",
		Enabled: false,
	})
	if err != nil {
		t.Fatalf("CreateWorkClass(B): %v", err)
	}
	if wcB.ConfigJSON != "{}" {
		t.Fatalf("empty ConfigJSON normalized to %q, want {}", wcB.ConfigJSON)
	}
	if listA, err := repoA.ListWorkClasses(ctx, WorkClassFilter{EnabledOnly: true}); err != nil || len(listA) != 1 {
		t.Fatalf("ListWorkClasses(A) = %+v, err=%v", listA, err)
	}
	if deleted, err := repoA.DeleteWorkClass(ctx, wcA.ID); err != nil || !deleted {
		t.Fatalf("DeleteWorkClass(A) = (%v, %v)", deleted, err)
	}
	if _, err := repoB.GetWorkClassByName(ctx, "ops-strict"); err != nil {
		t.Fatalf("tenant B workclass deleted by tenant A: %v", err)
	}

	// DeleteFlow isolation check.
	if deleted, err := repoA.DeleteFlow(ctx, flowA.ID.String()); err != nil || !deleted {
		t.Fatalf("DeleteFlow(A) = (%v, %v)", deleted, err)
	}
	if _, err := repoB.GetFlow(ctx, flowB.ID.String()); err != nil {
		t.Fatalf("tenant B flow deleted by tenant A: %v", err)
	}
}

func TestMeteringRepoUsageAggregationQuotasAndIsolation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	mA := runner.repos("tenant-a").Metering
	mB := runner.repos("tenant-b").Metering

	// Record usage in Tenant A and Tenant B with identical IDs and workstream IDs.
	if _, err := mA.RecordUsage(ctx, domain.UsageRecord{
		ID:           "usg-1",
		WorkstreamID: "ws-1",
		SessionID:    "sess-1",
		Provider:     "anthropic",
		Model:        "claude-sonnet-4",
		BillingMode:  "api",
		InputTokens:  1000,
		OutputTokens: 200,
		CachedTokens: 50,
		CostUSD:      0.015,
		RecordedAt:   now,
	}); err != nil {
		t.Fatalf("RecordUsage(A1): %v", err)
	}
	if _, err := mA.RecordUsage(ctx, domain.UsageRecord{
		ID:           "usg-2",
		WorkstreamID: "ws-1",
		SessionID:    "sess-1",
		Provider:     "anthropic",
		Model:        "claude-sonnet-4",
		BillingMode:  "api",
		InputTokens:  500,
		OutputTokens: 100,
		CachedTokens: 25,
		CostUSD:      0.005,
		RecordedAt:   now.Add(time.Minute),
	}); err != nil {
		t.Fatalf("RecordUsage(A2): %v", err)
	}
	if _, err := mB.RecordUsage(ctx, domain.UsageRecord{
		ID:           "usg-1",
		WorkstreamID: "ws-1",
		Provider:     "openai",
		Model:        "gpt-4.1",
		BillingMode:  "api",
		InputTokens:  9999,
		OutputTokens: 1,
		CostUSD:      9.99,
		RecordedAt:   now,
	}); err != nil {
		t.Fatalf("RecordUsage(B1): %v", err)
	}

	aggA, err := mA.AggregateUsage(ctx, UsageFilter{WorkstreamID: "ws-1"})
	if err != nil {
		t.Fatalf("AggregateUsage(A): %v", err)
	}
	if aggA.RecordCount != 2 || aggA.InputTokens != 1500 || aggA.OutputTokens != 300 || aggA.CachedTokens != 75 || aggA.TotalTokens != 1875 {
		t.Fatalf("unexpected aggA: %+v", aggA)
	}
	if aggA.TotalCostUSD < 0.0199 || aggA.TotalCostUSD > 0.0201 {
		t.Fatalf("aggA.TotalCostUSD = %f, want 0.02", aggA.TotalCostUSD)
	}

	listB, err := mB.ListUsage(ctx, UsageFilter{})
	if err != nil || len(listB) != 1 || listB[0].Provider != "openai" {
		t.Fatalf("ListUsage(B) = %+v, err=%v", listB, err)
	}

	// UpsertQuotaWindow create + update + isolation.
	qA, err := mA.UpsertQuotaWindow(ctx, domain.QuotaWindow{
		ID:          "qw-shared",
		Scope:       "tenant",
		ScopeID:     "tenant-a",
		Period:      "monthly",
		LimitUSD:    100.0,
		SpentUSD:    10.0,
		LimitTokens: 1_000_000,
		SpentTokens: 50_000,
		WindowStart: now,
		WindowEnd:   now.Add(30 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("UpsertQuotaWindow(A): %v", err)
	}
	// Upsert same (scope, scope_id, period) updates in place.
	qA2, err := mA.UpsertQuotaWindow(ctx, domain.QuotaWindow{
		Scope:       "tenant",
		ScopeID:     "tenant-a",
		Period:      "monthly",
		LimitUSD:    200.0,
		SpentUSD:    25.0,
		LimitTokens: 2_000_000,
		SpentTokens: 60_000,
		WindowStart: now,
		WindowEnd:   now.Add(30 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatalf("UpsertQuotaWindow(A update): %v", err)
	}
	if qA2.ID != qA.ID || qA2.LimitUSD != 200.0 || qA2.SpentUSD != 25.0 {
		t.Fatalf("unexpected updated quota: %+v", qA2)
	}
	// Tenant B cannot see Tenant A's quota window.
	if _, err := mB.GetQuotaWindow(ctx, qA.ID); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("tenant B saw tenant A quota: %v", err)
	}
	if listBQuotas, err := mB.ListQuotaWindows(ctx, QuotaWindowFilter{}); err != nil || len(listBQuotas) != 0 {
		t.Fatalf("ListQuotaWindows(B) = %+v, err=%v", listBQuotas, err)
	}
}

func TestSessionModeAndWorkstreamIDPersistence(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	runner := openTestRunner(t, &now)
	sr := runner.repos("tenant-a").Sessions

	// Default mode -> interactive.
	sDefault, err := sr.CreateSession(ctx, domain.Session{
		ID:             "sess-default-mode",
		OwnerPrincipal: "user:alice",
		OwnerKey:       "iss|alice",
		Profile:        "standard",
		WorkspaceURI:   "scratch://1",
	})
	if err != nil {
		t.Fatalf("CreateSession(default): %v", err)
	}
	if sDefault.Mode != domain.SessionModeInteractive || sDefault.WorkstreamID != "" {
		t.Fatalf("default session mode=%q ws=%q, want interactive/empty", sDefault.Mode, sDefault.WorkstreamID)
	}

	// Autonomous session linked to a workstream.
	sAuto, err := sr.CreateSession(ctx, domain.Session{
		ID:             "sess-auto",
		Mode:           domain.SessionModeAutonomous,
		WorkstreamID:   "ws-42",
		OwnerPrincipal: "user:alice",
		OwnerKey:       "iss|alice",
		Profile:        "standard",
		WorkspaceURI:   "scratch://2",
	})
	if err != nil {
		t.Fatalf("CreateSession(autonomous): %v", err)
	}
	if sAuto.Mode != domain.SessionModeAutonomous || sAuto.WorkstreamID != "ws-42" {
		t.Fatalf("autonomous session mode=%q ws=%q", sAuto.Mode, sAuto.WorkstreamID)
	}

	// Update mode to hybrid.
	hybrid := domain.SessionModeHybrid
	updated, err := sr.UpdateSession(ctx, sAuto.ID.String(), InteractiveSessionUpdate{Mode: &hybrid})
	if err != nil {
		t.Fatalf("UpdateSession(hybrid): %v", err)
	}
	if updated.Mode != domain.SessionModeHybrid || updated.WorkstreamID != "ws-42" {
		t.Fatalf("updated session mode=%q ws=%q", updated.Mode, updated.WorkstreamID)
	}

	// Filter by mode & workstream_id.
	listed, err := sr.ListSessions(ctx, InteractiveSessionFilter{Mode: domain.SessionModeHybrid, WorkstreamID: "ws-42"})
	if err != nil || len(listed) != 1 || listed[0].ID != sAuto.ID {
		t.Fatalf("ListSessions(hybrid, ws-42) = %+v, err=%v", listed, err)
	}

	// Invalid mode fails closed.
	if _, err := sr.CreateSession(ctx, domain.Session{
		Mode:           "bogus",
		OwnerPrincipal: "user:alice",
		OwnerKey:       "iss|alice",
		Profile:        "standard",
		WorkspaceURI:   "scratch://3",
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("invalid session mode err = %v, want ErrCodeValidation", err)
	}
}
