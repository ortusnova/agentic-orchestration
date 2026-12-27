package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/service"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestRemoteTaskService_PersistenceActiveCountingAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	st := openServiceStore(t)
	tenantA := domain.TenantID("tenant-a")
	tenantB := domain.TenantID("tenant-b")
	seedServiceTenants(t, st, tenantA, tenantB)

	svc := service.NewRemoteTaskService(st)
	now := time.Now().UTC()

	// Dispatch active remote task in tenantA.
	ws, err := svc.RecordDispatchedTask(ctx, tenantA, domain.Workstream{
		ID:         "rt-1",
		Project:    "core",
		Kind:       "engineering",
		Status:     domain.WorkstreamStatusRunning,
		Repository: "acme/core",
		Metadata: map[string]any{
			"remote_task":  true,
			"workclass_id": "autonomous-feature",
		},
	}, domain.ExecutionAttempt{
		WorkstreamID:   "rt-1",
		AttemptNumber:  1,
		Status:         domain.ExecutionAttemptRunning,
		WorkflowRunID:  "run-1",
		SandboxRuntime: "smolvm",
		WorkClass:      "autonomous-feature",
		StartedAt:      now,
	})
	if err != nil {
		t.Fatalf("RecordDispatchedTask: %v", err)
	}
	if ws.ID != "rt-1" {
		t.Fatalf("workstream ID = %q, want rt-1", ws.ID)
	}

	// Verify execution attempt was persisted atomically.
	var attempts []domain.ExecutionAttempt
	if err := st.Read(ctx, tenantA, func(repos store.Repos) error {
		var listErr error
		attempts, listErr = repos.Execution.ListExecutionAttempts(ctx, store.ExecutionAttemptFilter{WorkstreamID: "rt-1"})
		return listErr
	}); err != nil || len(attempts) != 1 {
		t.Fatalf("ListExecutionAttempts = (%d, %v), want 1/nil", len(attempts), err)
	}

	// CountActiveWorkClassTasks counts tenantA's running remote task and isolates tenantB.
	cntA, err := svc.CountActiveWorkClassTasks(ctx, tenantA, "autonomous-feature")
	if err != nil || cntA != 1 {
		t.Fatalf("CountActiveWorkClassTasks(tenantA) = (%d, %v), want 1/nil", cntA, err)
	}
	cntB, err := svc.CountActiveWorkClassTasks(ctx, tenantB, "autonomous-feature")
	if err != nil || cntB != 0 {
		t.Fatalf("CountActiveWorkClassTasks(tenantB) = (%d, %v), want 0/nil", cntB, err)
	}

	// GetTaskWorkstream & ListTaskWorkstreams isolate tenantB.
	got, err := svc.GetTaskWorkstream(ctx, tenantA, "rt-1")
	if err != nil || got.ID != "rt-1" {
		t.Fatalf("GetTaskWorkstream(tenantA) = (%+v, %v)", got, err)
	}
	if _, err := svc.GetTaskWorkstream(ctx, tenantB, "rt-1"); !domain.IsCode(err, domain.ErrCodeNotFound) {
		t.Fatalf("GetTaskWorkstream(tenantB) err = %v, want ErrCodeNotFound", err)
	}
	listA, err := svc.ListTaskWorkstreams(ctx, tenantA, store.WorkstreamFilter{Project: "core"})
	if err != nil || len(listA) != 1 {
		t.Fatalf("ListTaskWorkstreams(tenantA) = (%d, %v), want 1/nil", len(listA), err)
	}

	// Mark task cancelled -> active count drops to 0.
	updated, err := svc.UpdateTaskWorkstream(ctx, tenantA, domain.Workstream{
		ID:       "rt-1",
		Kind:     "engineering",
		Status:   domain.WorkstreamStatusCancelled,
		Metadata: got.Metadata,
	})
	if err != nil || updated.Status != domain.WorkstreamStatusCancelled {
		t.Fatalf("UpdateTaskWorkstream(cancelled) = (%+v, %v)", updated, err)
	}
	cntAfter, err := svc.CountActiveWorkClassTasks(ctx, tenantA, "autonomous-feature")
	if err != nil || cntAfter != 0 {
		t.Fatalf("CountActiveWorkClassTasks(after cancel) = (%d, %v), want 0/nil", cntAfter, err)
	}
}
