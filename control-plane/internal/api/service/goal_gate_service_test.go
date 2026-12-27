package service_test

import (
	"context"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestGoalGateService_GoalsGateDecisionsAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	svc := service.NewGoalGateService(st)
	plannerA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantA,
		Issuer:     "https://idp.example.test",
		Subject:    "planner-a",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
	})
	approverMFA := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantA,
		Issuer:     "https://idp.example.test",
		Subject:    "approver-a",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RoleApprover},
		AMR:        []string{"pwd", "mfa"},
	})

	goal, err := svc.CreateGoal(ctx, tenantA, plannerA, service.CreateGoalInput{
		Title:       "Ship Phase 3",
		Description: "Extract core services",
		Project:     "core",
		Tags:        []string{"arch"},
	})
	if err != nil {
		t.Fatalf("CreateGoal: %v", err)
	}
	if goal.Priority != 50 {
		t.Fatalf("default priority = %d, want 50", goal.Priority)
	}

	paused, err := svc.UpdateGoalStatus(ctx, tenantA, goal.ID, domain.GoalStatusPaused, "waiting on review")
	if err != nil || paused.Status != domain.GoalStatusPaused {
		t.Fatalf("UpdateGoalStatus(paused) = (%+v, %v)", paused, err)
	}
	repri, err := svc.ReprioritizeGoal(ctx, tenantA, goal.ID, 90, "urgent")
	if err != nil || repri.Priority != 90 {
		t.Fatalf("ReprioritizeGoal = (%+v, %v)", repri, err)
	}

	listA, err := svc.ListGoals(ctx, tenantA, store.GoalFilter{Project: "core"})
	if err != nil || len(listA) != 1 {
		t.Fatalf("ListGoals(tenantA) = (%d, %v), want 1/nil", len(listA), err)
	}
	listB, err := svc.ListGoals(ctx, tenantB, store.GoalFilter{})
	if err != nil || len(listB) != 0 {
		t.Fatalf("ListGoals(tenantB) = (%d, %v), want 0/nil", len(listB), err)
	}
	if _, err := svc.GetGoal(ctx, tenantB, goal.ID); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetGoal(tenantB) err = %v, want ErrCodeNotFound", err)
	}

	// Seed a workstream + HITL approval + gate attention item in tenantA.
	var (
		wsID       domain.WorkstreamID
		directHITL domain.HITLApproval
	)
	if err := st.WithTx(ctx, tenantA, func(repos store.Repos) error {
		ws, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:      "ws-gate-1",
			Project: "core",
			Status:  domain.WorkstreamStatusRunning,
		})
		if err != nil {
			return err
		}
		wsID = ws.ID
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-gate-1",
			Kind:         domain.AttentionKindHITLGate,
			Title:        "Approve gate",
			DecisionMode: domain.DecisionModeRuntimeHITL,
			GateID:       "gate-1",
			WorkstreamID: wsID,
			Project:      "core",
		}); err != nil {
			return err
		}
		directHITL, err = repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 "hitl-direct-1",
			RequestedWorkClass: "ops-repair",
			Title:              "Direct HITL",
		})
		return err
	}); err != nil {
		t.Fatalf("seed gate fixtures: %v", err)
	}

	// Resolve standard gate.
	gateRes, err := svc.DecideGate(ctx, tenantA, approverMFA, service.GateDecisionInput{
		GateID:     "gate-1",
		Decision:   domain.DecisionApprove,
		Reason:     "ship it",
		RequireMFA: true,
	})
	if err != nil {
		t.Fatalf("DecideGate(gate-1): %v", err)
	}
	if gateRes.DirectHITL || gateRes.Resolution.GateAuditID == 0 || gateRes.Resolution.ApprovalAuditID == 0 {
		t.Fatalf("unexpected gate resolution: %+v", gateRes)
	}

	// Resolve direct HITL fallback.
	hitlRes, err := svc.DecideGate(ctx, tenantA, approverMFA, service.GateDecisionInput{
		GateID:     directHITL.ID,
		Decision:   domain.DecisionApprove,
		Reason:     "approved direct",
		RequireMFA: true,
	})
	if err != nil {
		t.Fatalf("DecideGate(direct HITL): %v", err)
	}
	if !hitlRes.DirectHITL || hitlRes.HITLRecord.ID == 0 {
		t.Fatalf("unexpected direct HITL result: %+v", hitlRes)
	}

	// GetWorkstream isolates across tenants.
	ws, err := svc.GetWorkstream(ctx, tenantA, wsID.String())
	if err != nil || ws.ID != wsID {
		t.Fatalf("GetWorkstream(tenantA) = (%+v, %v)", ws, err)
	}
	if _, err := svc.GetWorkstream(ctx, tenantB, wsID.String()); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetWorkstream(tenantB) err = %v, want ErrCodeNotFound", err)
	}
}

func TestGoalGateService_PrincipalTenantBindingFailsClosed(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)
	svc := service.NewGoalGateService(st)

	plannerB := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantB,
		Issuer:     "https://idp.example.test",
		Subject:    "planner-b",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RolePlanner},
	})
	approverB := authtest.NewPrincipal(domain.VerifiedPrincipalClaims{
		TenantID:   tenantB,
		Issuer:     "https://idp.example.test",
		Subject:    "approver-b",
		AuthMethod: domain.AuthMethodOIDC,
		Roles:      []domain.Role{domain.RoleOperator, domain.RoleApprover},
		AMR:        []string{"pwd", "mfa"},
	})

	// Seed a pending gate attention item in tenantA.
	if err := st.WithTx(ctx, tenantA, func(repos store.Repos) error {
		_, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-gate-bind-1",
			Kind:         domain.AttentionKindHITLGate,
			Title:        "Approve tenantA gate",
			DecisionMode: domain.DecisionModeRuntimeHITL,
			GateID:       "gate-bind-1",
			Project:      "core",
		})
		return err
	}); err != nil {
		t.Fatalf("seed gate fixture: %v", err)
	}

	// Cross-tenant verified planner (tenantB -> tenantA) cannot create a goal in tenantA.
	if _, err := svc.CreateGoal(ctx, tenantA, plannerB, service.CreateGoalInput{
		Title:   "Cross-tenant goal",
		Project: "core",
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("cross-tenant CreateGoal err = %v, want ErrCodeForbidden", err)
	}

	// Unauthenticated / zero-value principal cannot create a goal in tenantA.
	if _, err := svc.CreateGoal(ctx, tenantA, domain.Principal{}, service.CreateGoalInput{
		Title:   "Unauthenticated goal",
		Project: "core",
	}); !domain.IsCode(err, domain.ErrCodeUnauthorized) {
		t.Fatalf("unauthenticated CreateGoal err = %v, want ErrCodeUnauthorized", err)
	}

	// Cross-tenant verified approver (tenantB -> tenantA) cannot resolve tenantA's gate.
	if _, err := svc.DecideGate(ctx, tenantA, approverB, service.GateDecisionInput{
		GateID:     "gate-bind-1",
		Decision:   domain.DecisionApprove,
		Reason:     "cross-tenant attempt",
		RequireMFA: true,
	}); !domain.IsCode(err, domain.ErrCodeForbidden) {
		t.Fatalf("cross-tenant DecideGate err = %v, want ErrCodeForbidden", err)
	}

	// Unauthenticated / zero-value principal cannot resolve tenantA's gate.
	if _, err := svc.DecideGate(ctx, tenantA, domain.Principal{}, service.GateDecisionInput{
		GateID:   "gate-bind-1",
		Decision: domain.DecisionApprove,
		Reason:   "unauthenticated attempt",
	}); !domain.IsCode(err, domain.ErrCodeUnauthorized) {
		t.Fatalf("unauthenticated DecideGate err = %v, want ErrCodeUnauthorized", err)
	}

	// Verify zero goals, zero approval audits, and gate remains unresolved.
	goalsA, err := svc.ListGoals(ctx, tenantA, store.GoalFilter{})
	if err != nil || len(goalsA) != 0 {
		t.Fatalf("ListGoals(tenantA) = (%d, %v), want 0/nil", len(goalsA), err)
	}
	if err := st.Read(ctx, tenantA, func(repos store.Repos) error {
		audits, err := repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{})
		if err != nil {
			return err
		}
		if len(audits) != 0 {
			t.Fatalf("expected 0 approval_audit rows, got %d", len(audits))
		}
		item, err := repos.Execution.GetAttentionItem(ctx, "att-gate-bind-1")
		if err != nil {
			return err
		}
		if item.Status != domain.AttentionStatusPending {
			t.Fatalf("expected gate attention item to remain pending, got %q", item.Status)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify tenantA state: %v", err)
	}
}
