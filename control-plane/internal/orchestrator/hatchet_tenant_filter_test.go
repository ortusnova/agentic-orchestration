package orchestrator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHatchetClientListRunsFilteredTenantPostFilterWorkflowIDAndHatchetTenant(t *testing.T) {
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		// Intentionally return a mixed response containing acme, beta, and untagged runs
		// to prove defense-in-depth post-filtering drops everything not matching acme.
		_, _ = w.Write([]byte(`{
			"rows": [
				{"id": "run-acme-meta", "workflowId": "wf-123", "status": "COMPLETED", "additionalMetadata": {"tenant_id": "acme"}},
				{"id": "run-acme-input", "workflowId": "wf-123", "status": "RUNNING", "input": {"tenant_id": "acme"}},
				{"id": "run-beta", "workflowId": "wf-123", "status": "COMPLETED", "additionalMetadata": {"tenant_id": "beta"}},
				{"id": "run-untagged", "workflowId": "wf-123", "status": "COMPLETED"}
			]
		}`))
	}))
	defer srv.Close()

	cl, err := NewHatchetClient(HatchetConfig{
		BaseURL: srv.URL,
		Tenant:  "shared-hatchet",
		Token:   "tok-test",
	})
	if err != nil {
		t.Fatalf("NewHatchetClient: %v", err)
	}

	// 1. Shared Hatchet tenant: sends workflow_ids + additional_metadata AND post-filters strictly to acme.
	runs, err := cl.ListRunsFiltered(context.Background(), RunListOptions{
		TenantID:   "acme",
		WorkflowID: "wf-123",
		Status:     "completed",
		Limit:      25,
	})
	if err != nil {
		t.Fatalf("ListRunsFiltered(shared): %v", err)
	}
	if gotPath != "/api/v1/stable/tenants/shared-hatchet/workflow-runs" {
		t.Fatalf("path = %q, want shared-hatchet path", gotPath)
	}
	if !strings.Contains(gotQuery, "workflow_ids=wf-123") || !strings.Contains(gotQuery, "additional_metadata=tenant_id%3Aacme") {
		t.Fatalf("query = %q, want workflow_ids=wf-123 and additional_metadata=tenant_id:acme", gotQuery)
	}
	if len(runs) != 2 || runs[0].ID != "run-acme-meta" || runs[1].ID != "run-acme-input" {
		t.Fatalf("post-filtered runs = %+v, want only [run-acme-meta, run-acme-input]", runs)
	}

	// 2. Dedicated Hatchet tenant override routes to dedicated tenant path segment.
	runsDed, err := cl.ListRunsFiltered(context.Background(), RunListOptions{
		HatchetTenant:        "dedicated-acme-org",
		TenantID:             "acme",
		SkipTenantPostFilter: true,
		WorkflowID:           "wf-999",
		Limit:                10,
	})
	if err != nil {
		t.Fatalf("ListRunsFiltered(dedicated): %v", err)
	}
	if gotPath != "/api/v1/stable/tenants/dedicated-acme-org/workflow-runs" {
		t.Fatalf("dedicated path = %q, want dedicated-acme-org", gotPath)
	}
	if !strings.Contains(gotQuery, "workflow_ids=wf-999") {
		t.Fatalf("dedicated query = %q, want workflow_ids=wf-999", gotQuery)
	}
	if len(runsDed) != 4 {
		t.Fatalf("dedicated SkipTenantPostFilter returned %d runs, want 4", len(runsDed))
	}
}
