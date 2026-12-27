package apihttp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
)

func TestHTTPHatchetLeaseClientStartLeaseStampsTenantID(t *testing.T) {
	var gotBody map[string]any
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"run":{"metadata":{"id":"lease-run-1"},"status":"QUEUED"}}`))
	}))
	defer hatchetSrv.Close()

	cl, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL: hatchetSrv.URL,
		Tenant:  "hatchet-shared",
		Token:   "hatchet-tok",
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetLeaseClient: %v", err)
	}
	defer func() { _ = cl.Close() }()

	ctx := authtest.ContextWithTenantID(context.Background(), "tenant-a")
	handle, err := cl.StartLease(ctx, LeaseSpec{
		SessionID: "sess-1",
		Principal: "alice",
		Profile:   "default",
	})
	if err != nil {
		t.Fatalf("StartLease: %v", err)
	}
	if handle.HatchetRunID != "lease-run-1" {
		t.Fatalf("HatchetRunID = %q, want lease-run-1", handle.HatchetRunID)
	}
	inp, _ := gotBody["input"].(map[string]any)
	meta, _ := gotBody["additionalMetadata"].(map[string]any)
	if inp["tenant_id"] != "tenant-a" {
		t.Fatalf("StartLease input.tenant_id = %v, want tenant-a (body=%v)", inp["tenant_id"], gotBody)
	}
	if meta["tenant_id"] != "tenant-a" {
		t.Fatalf("StartLease additionalMetadata.tenant_id = %v, want tenant-a (body=%v)", meta["tenant_id"], gotBody)
	}
}

func TestNewHatchetRunsListerPostFiltersTenantAndUsesWorkflowIDsAndHatchetTenant(t *testing.T) {
	var gotPath, gotQuery string
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"rows": [
				{"id": "run-a", "workflowId": "wf-42", "status": "COMPLETED", "additionalMetadata": {"tenant_id": "tenant-a"}},
				{"id": "run-b", "workflowId": "wf-42", "status": "COMPLETED", "additionalMetadata": {"tenant_id": "tenant-b"}}
			]
		}`))
	}))
	defer hatchetSrv.Close()

	lister, err := NewHatchetRunsLister(HatchetClientConfig{
		BaseURL: hatchetSrv.URL,
		Tenant:  "shared-hatchet",
		Token:   "hatchet-tok",
	})
	if err != nil {
		t.Fatalf("NewHatchetRunsLister: %v", err)
	}

	// Shared Hatchet tenant: passes workflow_ids and post-filters out run-b.
	resAny, err := lister(context.Background(), "shared-hatchet", "tenant-a", "COMPLETED", "wf-42", 20)
	if err != nil {
		t.Fatalf("lister(shared): %v", err)
	}
	res := resAny.(map[string]any)
	runs := res["runs"].([]map[string]any)
	if len(runs) != 1 || runs[0]["id"] != "run-a" {
		t.Fatalf("shared lister runs = %+v, want only run-a", runs)
	}
	if !strings.Contains(gotQuery, "workflow_ids=wf-42") {
		t.Fatalf("query = %q, want workflow_ids=wf-42", gotQuery)
	}

	// Mapped per-tenant Hatchet org routes to mapped tenant path.
	resDedAny, err := lister(context.Background(), "tenant-a-hatchet", "tenant-a", "", "wf-99", 10)
	if err != nil {
		t.Fatalf("lister(mapped): %v", err)
	}
	resDed := resDedAny.(map[string]any)
	if gotPath != "/api/v1/stable/tenants/tenant-a-hatchet/workflow-runs" || resDed["tenant"] != "tenant-a-hatchet" {
		t.Fatalf("mapped hatchet tenant path=%q resp.tenant=%v", gotPath, resDed["tenant"])
	}
}
