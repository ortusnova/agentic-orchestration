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

func TestGoalGateService_AdvanceWorkstreamOnGateResolved_FlowHITLAndIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)
	svc := service.NewGoalGateService(st)

	// Invalid / empty tenant ID must fail closed even on non-approved decisions.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, "", store.GateResolution{
		Decision: domain.DecisionReject,
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("empty tenant AdvanceWorkstreamOnGateResolved err = %v, want ErrCodeValidation", err)
	}

	// Seed a 3-stage WorkstreamFlow, an active workstream at "plan", and a
	// deferred HITL approval in tenantA.
	var flowA domain.WorkstreamFlow
	if err := st.WithTx(ctx, tenantA, func(repos store.Repos) error {
		var err error
		flowA, err = repos.Catalog.CreateFlow(ctx, domain.WorkstreamFlow{
			Slug:      "feature-delivery",
			Name:      "Feature Delivery",
			WorkClass: "autonomous-feature",
			Enabled:   true,
			Steps: []domain.FlowStep{
				{ID: "plan", Name: "Plan", Kind: "agent", WorkClass: "autonomous-feature"},
				{ID: "verify", Name: "Verify", Kind: "agent", WorkClass: "ci-rehearsal"},
				{ID: "ship", Name: "Ship", Kind: "agent"},
			},
		})
		if err != nil {
			return err
		}
		if _, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:           "ws-flow-multi",
			FlowID:       flowA.ID,
			CurrentStage: "plan",
			Status:       domain.WorkstreamStatusRunning,
			Project:      "core",
		}); err != nil {
			return err
		}
		if _, err := repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 "hitl-spawn-1",
			RequestedWorkClass: "ops-repair",
			CallerWorkClass:    "autonomous-feature",
			Title:              "Resume ops child",
			Repository:         "acme/app-a",
			ParentWorkstreamID: "ws-parent-a",
			TargetPaths:        []string{"deploy/prod.yaml"},
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed tenantA fixtures: %v", err)
	}

	// Rejected gate decision is a no-op: stage, status, and attempts stay unchanged.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantA, store.GateResolution{
		GateID:      "gate-rej-1",
		Decision:    domain.DecisionReject,
		HITLSettled: true,
		Item:        domain.AttentionItem{WorkstreamID: "ws-flow-multi"},
		Approval:    domain.ApprovalRecord{Principal: "approver-a"},
	}); err != nil {
		t.Fatalf("AdvanceWorkstreamOnGateResolved(reject): %v", err)
	}
	wsAfterReject, err := svc.GetWorkstream(ctx, tenantA, "ws-flow-multi")
	if err != nil {
		t.Fatalf("GetWorkstream after reject: %v", err)
	}
	if wsAfterReject.CurrentStage != "plan" || wsAfterReject.Status != domain.WorkstreamStatusRunning {
		t.Fatalf("rejected decision mutated workstream: %+v", wsAfterReject)
	}

	// Cross-tenant call under tenantB cannot advance tenantA's workstream.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantB, store.GateResolution{
		GateID:   "gate-cross-tenant",
		Decision: domain.DecisionApprove,
		Item:     domain.AttentionItem{WorkstreamID: "ws-flow-multi"},
		Approval: domain.ApprovalRecord{Principal: "approver-b"},
	}); err != nil {
		t.Fatalf("cross-tenant flow advance err = %v, want nil (not found in tenantB)", err)
	}
	wsStillPlan, err := svc.GetWorkstream(ctx, tenantA, "ws-flow-multi")
	if err != nil {
		t.Fatalf("GetWorkstream(tenantA) after tenantB call: %v", err)
	}
	if wsStillPlan.CurrentStage != "plan" {
		t.Fatalf("cross-tenant call mutated tenantA stage to %q, want plan", wsStillPlan.CurrentStage)
	}

	// Cross-tenant HITL settle under tenantB fails closed (cannot read tenantA HITL).
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantB, store.GateResolution{
		GateID:      "hitl-spawn-1",
		Decision:    domain.DecisionApprove,
		HITLSettled: true,
		Approval:    domain.ApprovalRecord{Principal: "approver-b"},
	}); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("cross-tenant HITL resume err = %v, want ErrCodeNotFound", err)
	}

	// Step 1 -> Step 2 ("plan" -> "verify") + atomic HITL child workstream resume.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantA, store.GateResolution{
		GateID:          "hitl-spawn-1",
		Decision:        domain.DecisionApprove,
		HITLSettled:     true,
		ApprovalAuditID: 11,
		GateAuditID:     12,
		Item:            domain.AttentionItem{WorkstreamID: "ws-flow-multi"},
		Approval:        domain.ApprovalRecord{Principal: "approver-a"},
	}); err != nil {
		t.Fatalf("AdvanceWorkstreamOnGateResolved(plan->verify + HITL): %v", err)
	}

	if err := st.Read(ctx, tenantA, func(repos store.Repos) error {
		resumed, err := repos.Execution.GetWorkstream(ctx, "ws-resumed-hitl-spawn-1")
		if err != nil {
			return err
		}
		if resumed.Status != domain.WorkstreamStatusQueued || resumed.ParentWorkstreamID != "ws-parent-a" || resumed.CurrentStage != "execute" {
			t.Fatalf("unexpected resumed HITL workstream: %+v", resumed)
		}
		resumedAttempts, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: resumed.ID.String()})
		if err != nil || len(resumedAttempts) != 1 || resumedAttempts[0].WorkClass != "ops-repair" {
			t.Fatalf("unexpected resumed HITL attempts = (%+v, %v)", resumedAttempts, err)
		}

		ws, err := repos.Execution.GetWorkstream(ctx, "ws-flow-multi")
		if err != nil {
			return err
		}
		if ws.CurrentStage != "verify" || ws.Status != domain.WorkstreamStatusRunning {
			t.Fatalf("stage 1->2 mismatch: stage=%q status=%q", ws.CurrentStage, ws.Status)
		}
		if ws.Metadata["last_gate_approved_id"] != "hitl-spawn-1" || ws.Metadata["last_gate_approved_by"] != "approver-a" {
			t.Fatalf("unexpected workstream metadata: %+v", ws.Metadata)
		}
		attempts, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: "ws-flow-multi"})
		if err != nil || len(attempts) != 1 {
			t.Fatalf("attempts after stage 1->2 = (%d, %v), want 1", len(attempts), err)
		}
		if attempts[0].WorkClass != "ci-rehearsal" || attempts[0].AttemptNumber != 1 {
			t.Fatalf("stage 2 attempt mismatch: %+v", attempts[0])
		}
		return nil
	}); err != nil {
		t.Fatalf("verify stage 1->2: %v", err)
	}

	// Step 2 -> Step 3 ("verify" -> "ship"), inherits flow default WorkClass.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantA, store.GateResolution{
		GateID:   "gate-verify-ok",
		Decision: domain.DecisionApprove,
		Item:     domain.AttentionItem{WorkstreamID: "ws-flow-multi"},
		Approval: domain.ApprovalRecord{Principal: "approver-a"},
	}); err != nil {
		t.Fatalf("AdvanceWorkstreamOnGateResolved(verify->ship): %v", err)
	}
	if err := st.Read(ctx, tenantA, func(repos store.Repos) error {
		ws, err := repos.Execution.GetWorkstream(ctx, "ws-flow-multi")
		if err != nil {
			return err
		}
		if ws.CurrentStage != "ship" || ws.Status != domain.WorkstreamStatusRunning {
			t.Fatalf("stage 2->3 mismatch: stage=%q status=%q", ws.CurrentStage, ws.Status)
		}
		attempts, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: "ws-flow-multi"})
		if err != nil || len(attempts) != 2 {
			t.Fatalf("attempts after stage 2->3 = (%d, %v), want 2", len(attempts), err)
		}
		var foundSecond bool
		for _, att := range attempts {
			if att.AttemptNumber == 2 {
				foundSecond = true
				if att.WorkClass != "autonomous-feature" || att.Metadata["current_stage"] != "ship" {
					t.Fatalf("stage 3 attempt mismatch: %+v", att)
				}
			}
		}
		if !foundSecond {
			t.Fatalf("expected attempt_number=2 in %+v", attempts)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify stage 2->3: %v", err)
	}

	// Final stage ("ship") -> completed, sets CompletedAt, queues no extra attempt.
	if err := svc.AdvanceWorkstreamOnGateResolved(ctx, tenantA, store.GateResolution{
		GateID:   "gate-ship-ok",
		Decision: domain.DecisionApprove,
		Item:     domain.AttentionItem{WorkstreamID: "ws-flow-multi"},
		Approval: domain.ApprovalRecord{Principal: "approver-a"},
	}); err != nil {
		t.Fatalf("AdvanceWorkstreamOnGateResolved(ship->completed): %v", err)
	}
	if err := st.Read(ctx, tenantA, func(repos store.Repos) error {
		ws, err := repos.Execution.GetWorkstream(ctx, "ws-flow-multi")
		if err != nil {
			return err
		}
		if ws.CurrentStage != "ship" || ws.Status != domain.WorkstreamStatusCompleted || ws.CompletedAt == nil {
			t.Fatalf("final stage completion mismatch: %+v", ws)
		}
		attempts, err := repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: "ws-flow-multi"})
		if err != nil || len(attempts) != 2 {
			t.Fatalf("attempts after completion = (%d, %v), want 2 (no extra attempt)", len(attempts), err)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify completion: %v", err)
	}
}
