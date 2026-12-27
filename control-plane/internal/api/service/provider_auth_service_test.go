package service_test

import (
	"context"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
)

func TestProviderAuthService_CRUDScopingAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	svc := service.NewProviderAuthService(st)

	// Invalid provider slug fails closed.
	if _, err := svc.RecordConnection(ctx, tenantA, service.RecordProviderConnectionInput{
		Principal: "oidc:alice",
		Provider:  "../evil",
	}); !domain.IsCode(err, domain.ErrCodeValidation) {
		t.Fatalf("RecordConnection(invalid slug) err = %v, want ErrCodeValidation", err)
	}

	// Record connection for alice in tenantA.
	rec, err := svc.RecordConnection(ctx, tenantA, service.RecordProviderConnectionInput{
		Principal:       "oidc:alice",
		Provider:        "Anthropic",
		Account:         "alice@example.test",
		OptInAutonomous: true,
		Scopes:          []string{"messages:write"},
		GatewaySynced:   true,
	})
	if err != nil {
		t.Fatalf("RecordConnection: %v", err)
	}
	if rec.Provider != "anthropic" || rec.Status != domain.ProviderConnectionConnected || !rec.OptInAutonomous {
		t.Fatalf("unexpected recorded connection: %+v", rec)
	}

	// Alice sees her connection in tenantA; bob in tenantA and alice in tenantB do not.
	listAliceA, err := svc.ListConnections(ctx, tenantA, "oidc:alice", false)
	if err != nil || len(listAliceA) != 1 {
		t.Fatalf("ListConnections(tenantA/alice) = (%d, %v), want 1/nil", len(listAliceA), err)
	}
	listBobA, err := svc.ListConnections(ctx, tenantA, "oidc:bob", false)
	if err != nil || len(listBobA) != 0 {
		t.Fatalf("ListConnections(tenantA/bob) = (%d, %v), want 0/nil", len(listBobA), err)
	}
	listAliceB, err := svc.ListConnections(ctx, tenantB, "oidc:alice", false)
	if err != nil || len(listAliceB) != 0 {
		t.Fatalf("ListConnections(tenantB/alice) = (%d, %v), want 0/nil", len(listAliceB), err)
	}

	// Revoke non-existent connection returns found=false, nil error.
	_, found, err := svc.RevokeConnection(ctx, tenantB, "oidc:alice", "anthropic")
	if err != nil || found {
		t.Fatalf("RevokeConnection(tenantB) = (found=%v, err=%v), want false/nil", found, err)
	}

	// Revoke alice's connection in tenantA.
	revoked, found, err := svc.RevokeConnection(ctx, tenantA, "oidc:alice", "anthropic")
	if err != nil || !found || revoked.Status != domain.ProviderConnectionRevoked {
		t.Fatalf("RevokeConnection(tenantA) = (%+v, found=%v, err=%v)", revoked, found, err)
	}

	// Active list is now empty; includeRevoked returns the revoked row.
	activeAfter, err := svc.ListConnections(ctx, tenantA, "oidc:alice", false)
	if err != nil || len(activeAfter) != 0 {
		t.Fatalf("ListConnections(active after revoke) = (%d, %v), want 0/nil", len(activeAfter), err)
	}
	allAfter, err := svc.ListConnections(ctx, tenantA, "oidc:alice", true)
	if err != nil || len(allAfter) != 1 {
		t.Fatalf("ListConnections(includeRevoked after revoke) = (%d, %v), want 1/nil", len(allAfter), err)
	}
}
