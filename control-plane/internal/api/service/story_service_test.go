package service_test

import (
	"context"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func seedServiceTenants(t *testing.T, st *store.Store, tenantIDs ...domain.TenantID) {
	t.Helper()
	ctx := context.Background()
	tenantSvc := service.NewTenantService(st, nil)
	if _, err := tenantSvc.InstallPlatformAdminTenant(ctx, service.InstallPlatformAdminRequest{
		TenantID: "platform",
	}); err != nil {
		t.Fatalf("InstallPlatformAdminTenant: %v", err)
	}
	admin := authtest.NewApprover("platform", "admin")
	for _, tid := range tenantIDs {
		if tid == "platform" {
			continue
		}
		if _, err := tenantSvc.UpsertTenant(ctx, admin, service.UpsertTenantRequest{
			ID:   tid,
			Slug: string(tid),
			Name: string(tid),
		}); err != nil {
			t.Fatalf("UpsertTenant(%s): %v", tid, err)
		}
	}
}

func TestStoryService_LifecycleApprovalAuditAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)
	svc := service.NewStoryService(st)

	plannerA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantA,
		Issuer:     "https://idp.example.test",
		Subject:    "planner-a",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
	})
	approverNoMFA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantA,
		Issuer:     "https://idp.example.test",
		Subject:    "approver-a",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RoleApprover},
	})
	approverMFA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantA,
		Issuer:     "https://idp.example.test",
		Subject:    "approver-a",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RoleApprover},
		AMR:        []string{"pwd", "mfa"},
	})

	blocker, err := svc.CreateStory(ctx, tenantA, plannerA, service.CreateStoryInput{
		Project: "core",
		Title:   "Blocker story",
	})
	if err != nil {
		t.Fatalf("CreateStory(blocker): %v", err)
	}

	created, err := svc.CreateStory(ctx, tenantA, plannerA, service.CreateStoryInput{
		Project:      "core",
		Title:        "Dependent story",
		Body:         "implements feature",
		Dependencies: []string{blocker.Story.ID.String(), "  "},
	})
	if err != nil {
		t.Fatalf("CreateStory(dependent): %v", err)
	}
	if len(created.Dependencies) != 1 || created.Dependencies[0].BlockerID != blocker.Story.ID {
		t.Fatalf("unexpected dependencies: %+v", created.Dependencies)
	}

	// ListStories returns tenantA's stories and isolates tenantB.
	listA, err := svc.ListStories(ctx, tenantA, store.StoryFilter{Project: "core"})
	if err != nil || len(listA) != 2 {
		t.Fatalf("ListStories(tenantA) = (%d, %v), want 2/nil", len(listA), err)
	}
	listB, err := svc.ListStories(ctx, tenantB, store.StoryFilter{})
	if err != nil || len(listB) != 0 {
		t.Fatalf("ListStories(tenantB) = (%d, %v), want 0/nil", len(listB), err)
	}

	// Approver without MFA fails closed when RequireMFA is true.
	if _, err := svc.RecordStoryDecision(ctx, tenantA, approverNoMFA, service.StoryDecisionInput{
		StoryID:    created.Story.ID.String(),
		Decision:   domain.DecisionApprove,
		RequireMFA: true,
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("RecordStoryDecision(no MFA) err = %v, want ErrCodeForbidden", err)
	}

	// Approver with MFA records approval + immutable audit.
	dec, err := svc.RecordStoryDecision(ctx, tenantA, approverMFA, service.StoryDecisionInput{
		StoryID:    created.Story.ID.String(),
		Decision:   domain.DecisionApprove,
		Reason:     "looks good",
		RequireMFA: true,
	})
	if err != nil {
		t.Fatalf("RecordStoryDecision(MFA): %v", err)
	}
	if dec.Story.Status != domain.StoryStatusApproved || dec.Audit.ID == 0 {
		t.Fatalf("unexpected decision result: %+v", dec)
	}

	detail, err := svc.GetStory(ctx, tenantA, created.Story.ID.String())
	if err != nil {
		t.Fatalf("GetStory: %v", err)
	}
	if len(detail.Dependencies) != 1 || len(detail.Audit) != 1 || detail.Audit[0].ID != dec.Audit.ID {
		t.Fatalf("unexpected story detail: %+v", detail)
	}

	// TenantB cannot read tenantA's story.
	if _, err := svc.GetStory(ctx, tenantB, created.Story.ID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetStory(tenantB) err = %v, want ErrCodeNotFound", err)
	}
}
