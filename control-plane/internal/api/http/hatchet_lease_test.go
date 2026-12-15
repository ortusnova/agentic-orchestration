package apihttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

func TestBuildLeasePlacementCapabilityOnly(t *testing.T) {
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}

	nestedVal := &filespolicy.ValidateBindingsResult{
		Profile:   "nested",
		WorkClass: workclass.PresetAutonomousFeature,
		Backend:   LeaseBackendSmolvm,
		Nested:    true,
	}
	p := BuildLeasePlacement(
		"staging",
		cat,
		nestedVal,
		[]string{"agent-smolmachine", "go-1.26"},
		[]string{"ci-master=sha256abc", "repo-base"},
		"",
	)
	labels := p.DesiredWorkerLabels()

	assertStrLabel := func(key, wantVal, wantComp string, wantReq bool) {
		t.Helper()
		lbl, ok := labels[key]
		if !ok {
			t.Fatalf("expected label %q in %+v", key, labels)
		}
		if lbl.StrValue == nil || *lbl.StrValue != wantVal {
			t.Fatalf("label %q strValue = %v, want %q", key, lbl.StrValue, wantVal)
		}
		if lbl.Comparator != wantComp {
			t.Fatalf("label %q comparator = %q, want %q", key, lbl.Comparator, wantComp)
		}
		if lbl.Required != wantReq {
			t.Fatalf("label %q required = %v, want %v", key, lbl.Required, wantReq)
		}
	}

	assertStrLabel("deploy_env", "staging", hatchetComparatorEqual, true)
	assertStrLabel("pressure_gate_open", "true", hatchetComparatorEqual, true)
	assertStrLabel("nested", "true", hatchetComparatorEqual, true)
	assertStrLabel("backend", "smolvm", hatchetComparatorEqual, true)
	assertStrLabel("workclass", workclass.PresetAutonomousFeature, hatchetComparatorEqual, true)
	assertStrLabel("pack_agent_smolmachine", "true", hatchetComparatorEqual, true)
	assertStrLabel("pack_go_1_26", "true", hatchetComparatorEqual, true)
	assertStrLabel("baseline_ci_master", "sha256abc", hatchetComparatorEqual, true)
	assertStrLabel("baseline_repo_base", "", hatchetComparatorNotEqual, true)
	if _, hasWorker := labels["worker_id"]; hasWorker {
		t.Fatalf("expected no hardcoded worker_id label when preferredWorkerID is empty, got %+v", labels["worker_id"])
	}

	// Non-nested placement routes to gVisor with soft affinity only when explicitly supplied.
	lightVal := &filespolicy.ValidateBindingsResult{
		Profile: "standard",
		Backend: LeaseBackendGVisor,
		Nested:  false,
	}
	pLight := BuildLeasePlacement("prod", cat, lightVal, nil, nil, "worker-pool-node-2")
	lightLabels := pLight.DesiredWorkerLabels()
	if _, hasNested := lightLabels["nested"]; hasNested {
		t.Fatalf("non-nested placement must not require nested label")
	}
	assertStrLabelLight := lightLabels["backend"]
	if assertStrLabelLight.StrValue == nil || *assertStrLabelLight.StrValue != LeaseBackendGVisor {
		t.Fatalf("expected backend=gvisor, got %+v", assertStrLabelLight)
	}
	wid, ok := lightLabels["worker_id"]
	if !ok || wid.Required || wid.Weight == nil || *wid.Weight != 100 || wid.StrValue == nil || *wid.StrValue != "worker-pool-node-2" {
		t.Fatalf("expected soft worker_id affinity weight=100, got %+v", wid)
	}
}

func TestHTTPHatchetLeaseClientRealV1Endpoints(t *testing.T) {
	type call struct {
		method string
		path   string
		auth   string
		body   map[string]any
	}
	var calls []call

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls = append(calls, call{
			method: r.Method,
			path:   r.URL.Path,
			auth:   r.Header.Get("Authorization"),
			body:   body,
		})
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-1/workflow-runs/trigger":
			writeJSON(w, http.StatusOK, map[string]any{
				"run": map[string]any{
					"metadata": map[string]any{"id": "hrun-abc-123"},
					"workerId": "worker-node-7",
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/hrun-abc-123":
			writeJSON(w, http.StatusOK, map[string]any{
				"run": map[string]any{
					"metadata": map[string]any{"id": "hrun-abc-123"},
					"status":   "RUNNING",
					"workerId": "worker-node-7",
					"output": map[string]any{
						"checkpoint_ref": "ckpt-live-1",
						"bytes_synced":   4096,
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-1/tasks/cancel":
			ids, _ := body["externalIds"].([]any)
			if len(ids) != 1 || ids[0] != "hrun-abc-123" {
				writeJSON(w, http.StatusBadRequest, map[string]any{"message": "missing externalIds"})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"ids":            []string{"hrun-abc-123"},
				"checkpoint_ref": "ckpt-final-2",
				"bytes_synced":   8192,
			})
		default:
			writeJSON(w, http.StatusNotFound, map[string]any{"message": "unexpected path " + r.URL.Path})
		}
	}))
	defer srv.Close()

	client, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL:    srv.URL,
		Tenant:     "tenant-1",
		Token:      "hatchet-secret-token",
		DeployEnv:  "dev",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetLeaseClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	ctx := context.Background()
	handle, err := client.StartLease(ctx, LeaseSpec{
		SessionID:    "isess-1",
		Principal:    "user:alice",
		Profile:      "nested",
		WorkClass:    "autonomous-feature",
		Nested:       true,
		WorkspaceURI: "scratch://alice",
		Placement: LeasePlacement{
			Nested: true,
			Packs:  []string{"go-1.26"},
		},
	})
	if err != nil {
		t.Fatalf("StartLease: %v", err)
	}
	if handle.HatchetRunID != "hrun-abc-123" || handle.Backend != LeaseBackendSmolvm || handle.WorkerID != "worker-node-7" {
		t.Fatalf("unexpected handle: %+v", handle)
	}

	// Non-hibernating checkpoint queries real GET /workflow-runs/{run}.
	ckpt, err := client.CheckpointLease(ctx, "isess-1", handle.HatchetRunID, false)
	if err != nil {
		t.Fatalf("CheckpointLease(false): %v", err)
	}
	if ckpt.Hibernated || ckpt.CheckpointRef != "ckpt-live-1" || ckpt.BytesSynced != 4096 {
		t.Fatalf("unexpected non-hibernate checkpoint: %+v", ckpt)
	}

	// Hibernating checkpoint cancels real POST /tasks/{run}/cancel.
	hib, err := client.CheckpointLease(ctx, "isess-1", handle.HatchetRunID, true)
	if err != nil {
		t.Fatalf("CheckpointLease(true): %v", err)
	}
	if !hib.Hibernated || hib.CheckpointRef != "ckpt-final-2" || hib.BytesSynced != 8192 {
		t.Fatalf("unexpected hibernate checkpoint: %+v", hib)
	}

	// Resume triggers a new run carrying resume_checkpoint_ref.
	resumed, err := client.ResumeLease(ctx, LeaseSpec{
		SessionID:    "isess-1",
		Principal:    "user:alice",
		Profile:      "nested",
		Nested:       true,
		WorkspaceURI: "scratch://alice",
	}, hib.CheckpointRef)
	if err != nil {
		t.Fatalf("ResumeLease: %v", err)
	}
	if resumed.HatchetRunID != "hrun-abc-123" {
		t.Fatalf("unexpected resumed handle: %+v", resumed)
	}

	// Stop cancels task via POST /tasks/{run}/cancel.
	stopRes, err := client.StopLease(ctx, "isess-1", handle.HatchetRunID, "user requested")
	if err != nil {
		t.Fatalf("StopLease: %v", err)
	}
	if stopRes.CheckpointRef != "ckpt-final-2" {
		t.Fatalf("unexpected stop checkpoint: %+v", stopRes)
	}

	if len(calls) != 5 {
		t.Fatalf("expected 5 Hatchet API calls, got %d", len(calls))
	}
	for i, c := range calls {
		if c.auth != "Bearer hatchet-secret-token" {
			t.Fatalf("call %d missing bearer auth: %q", i, c.auth)
		}
	}
	// Verify trigger payload sent backend-scoped workflowName + desiredWorkerLabels.
	if calls[0].body["workflowName"] != HatchetWorkflowSandboxLease+"-"+LeaseBackendSmolvm {
		t.Fatalf("workflowName = %v, want %q", calls[0].body["workflowName"], HatchetWorkflowSandboxLease+"-"+LeaseBackendSmolvm)
	}
	dwl, ok := calls[0].body["desiredWorkerLabels"].(map[string]any)
	if !ok || dwl["nested"] == nil || dwl["pack_go_1_26"] == nil {
		t.Fatalf("expected nested + pack_go_1_26 desiredWorkerLabels, got %#v", calls[0].body["desiredWorkerLabels"])
	}
	// Verify resume passed resume_checkpoint_ref in input.
	resumeInput, _ := calls[3].body["input"].(map[string]any)
	if resumeInput["resume_checkpoint_ref"] != "ckpt-final-2" {
		t.Fatalf("expected resume_checkpoint_ref in resume input, got %#v", resumeInput)
	}
}

func TestHTTPHatchetLeaseClientValidationAndSecretScrubbing(t *testing.T) {
	if _, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL: "http://user:pass@hatchet.local",
		Tenant:  "t1",
		Token:   "tok",
	}); err == nil {
		t.Fatal("expected error for URL with embedded credentials")
	}
	if _, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL: "http://hatchet.local",
		Tenant:  "../escape",
		Token:   "tok",
	}); err == nil {
		t.Fatal("expected error for traversal tenant")
	}
	if _, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL: "http://hatchet.local",
		Tenant:  "t1",
	}); err == nil {
		t.Fatal("expected error for missing token")
	}

	secret := "super-secret-hatchet-token-999"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("internal failure echoing " + secret))
	}))
	defer srv.Close()

	client, err := NewHTTPHatchetLeaseClient(HTTPHatchetLeaseConfig{
		BaseURL:    srv.URL,
		Tenant:     "t1",
		Token:      secret,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetLeaseClient: %v", err)
	}
	_, err = client.StartLease(context.Background(), LeaseSpec{SessionID: "s1"})
	if err == nil {
		t.Fatal("expected error on HTTP 500")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked secret token: %v", err)
	}

	// Reject traversal run ID before making any HTTP call.
	_, err = client.StopLease(context.Background(), "s1", "../bad", "reason")
	var se *InteractiveSessionError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 InteractiveSessionError for traversal run ID, got %v", err)
	}
}
