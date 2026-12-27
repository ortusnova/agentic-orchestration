package authtest_test

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestAuthTestHelpersProduceSealedPrincipalsAndContexts(t *testing.T) {
	op := authtest.NewOperator("tenant-a", "alice")
	if !op.IsVerified() || !op.IsAuthenticated() || !op.CanOperate() || op.CanApprove() {
		t.Fatalf("unexpected operator principal: %+v", op)
	}

	planner := authtest.NewPlanner("tenant-a", "bob")
	if !planner.IsVerified() || !planner.CanPlan() || planner.CanApprove() {
		t.Fatalf("unexpected planner principal: %+v", planner)
	}

	appr := authtest.NewApprover("tenant-a", "carol")
	if !appr.IsVerified() || !appr.CanApprove() || appr.HasMFA() {
		t.Fatalf("unexpected approver principal: %+v", appr)
	}

	mfa := authtest.NewApproverWithMFA("tenant-a", "dave")
	if !mfa.IsVerified() || !mfa.CanApprove() || !mfa.HasMFA() {
		t.Fatalf("unexpected MFA approver principal: %+v", mfa)
	}

	ctx := authtest.ContextWithPrincipal(t.Context(), mfa)
	got, ok := domain.PrincipalFromContext(ctx)
	if !ok || got.Username != "dave" || !got.IsVerified() {
		t.Fatalf("PrincipalFromContext = (%+v, %v), want verified dave", got, ok)
	}

	tCtx := authtest.ContextWithTenantID(t.Context(), "tenant-a")
	tid, ok := domain.TenantIDFromContext(tCtx)
	if !ok || tid != "tenant-a" {
		t.Fatalf("TenantIDFromContext = (%q, %v), want tenant-a", tid, ok)
	}
}

func TestContextWithPrincipalPanicsOnUnsealedLiteral(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic when passing unsealed domain.Principal literal to authtest.ContextWithPrincipal")
		}
	}()
	forged := domain.Principal{
		TenantID:   "tenant-a",
		Username:   "admin",
		Roles:      []domain.Role{domain.RoleApprover},
		AuthMethod: domain.AuthMethodBearerToken,
	}
	_ = authtest.ContextWithPrincipal(t.Context(), forged)
}
