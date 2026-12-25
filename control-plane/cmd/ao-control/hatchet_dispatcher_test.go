package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
)

func TestHTTPhatchetTaskDispatcherBackendRoutingAndV1RESTPaths(t *testing.T) {
	var (
		triggeredWorkflows []string
		triggeredInputs    []map[string]any
		sawStatusPath      string
		sawCancelPath      string
		sawCancelBody      map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-1/workflow-runs/trigger":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			wf, _ := body["workflowName"].(string)
			triggeredWorkflows = append(triggeredWorkflows, wf)
			inMap, _ := body["input"].(map[string]any)
			triggeredInputs = append(triggeredInputs, inMap)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"run": map[string]any{
					"metadata": map[string]any{"id": "run-123"},
					"status":   "QUEUED",
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/run-123":
			sawStatusPath = r.URL.Path
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"run": map[string]any{
					"status":   "COMPLETED",
					"workerId": "agent-sandbox-worker",
					"output":   map[string]any{"ok": true},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-1/tasks/cancel":
			sawCancelPath = r.URL.Path
			_ = json.NewDecoder(r.Body).Decode(&sawCancelBody)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"ids": []string{"run-123"}})
		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusForbidden)
		}
	}))
	defer srv.Close()

	d, err := apihttp.NewHatchetTaskDispatcher(apihttp.HatchetClientConfig{
		BaseURL:    srv.URL,
		Tenant:     "tenant-1",
		Token:      "secret-tok",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHatchetTaskDispatcher: %v", err)
	}
	ctx := context.Background()

	// Non-nested research-spike routes to engineering-gvisor with populated input.
	rec1, err := d.DispatchTask(ctx, apihttp.TaskDispatchRequest{
		TaskID:       "rtask-1",
		WorkstreamID: "rtask-1",
		WorkClassID:  "research-spike",
		WorkflowName: "research",
		Title:        "Smoke check",
		Prompt:       "Check OS version",
		Repository:   "example/repo",
		DeployEnv:    "prod",
		Nested:       false,
	})
	if err != nil {
		t.Fatalf("DispatchTask(gvisor): %v", err)
	}
	if rec1.WorkflowRunID != "run-123" {
		t.Fatalf("WorkflowRunID = %q, want run-123", rec1.WorkflowRunID)
	}

	// Nested task routes to engineering-smolvm.
	if _, err := d.DispatchTask(ctx, apihttp.TaskDispatchRequest{
		TaskID:       "rtask-2",
		WorkstreamID: "rtask-2",
		WorkClassID:  "autonomous-feature",
		WorkflowName: "engineering",
		Repository:   "example/repo",
		DeployEnv:    "prod",
		Nested:       true,
	}); err != nil {
		t.Fatalf("DispatchTask(smolvm): %v", err)
	}

	if len(triggeredWorkflows) != 2 || triggeredWorkflows[0] != "engineering-gvisor" || triggeredWorkflows[1] != "engineering-smolvm" {
		t.Fatalf("triggeredWorkflows = %v, want [engineering-gvisor engineering-smolvm]", triggeredWorkflows)
	}
	nestedSpec, _ := triggeredInputs[0]["input"].(map[string]any)
	if nestedSpec == nil || nestedSpec["repository"] != "example/repo" || nestedSpec["story_id"] != "rtask-1" ||
		nestedSpec["work_class_id"] != "research-spike" || nestedSpec["acceptance_criteria"] != "Check OS version" {
		t.Fatalf("expected populated nested StorySpec input, got %#v", triggeredInputs[0])
	}

	// Status uses GET /api/v1/stable/workflow-runs/{id}.
	live, err := d.GetTaskStatus(ctx, "rtask-1", "run-123", apihttp.TraceContext{})
	if err != nil {
		t.Fatalf("GetTaskStatus: %v", err)
	}
	if sawStatusPath != "/api/v1/stable/workflow-runs/run-123" || live.HatchetStatus != "COMPLETED" || live.Status != "completed" {
		t.Fatalf("GetTaskStatus path=%q live=%+v", sawStatusPath, live)
	}

	// Cancel uses POST /api/v1/stable/tenants/{t}/tasks/cancel with externalIds.
	if err := d.CancelTask(ctx, "rtask-1", "run-123", "done", apihttp.TraceContext{}); err != nil {
		t.Fatalf("CancelTask: %v", err)
	}
	if sawCancelPath != "/api/v1/stable/tenants/tenant-1/tasks/cancel" {
		t.Fatalf("CancelTask path = %q", sawCancelPath)
	}
	extIDs, _ := sawCancelBody["externalIds"].([]any)
	if len(extIDs) != 1 || extIDs[0] != "run-123" {
		t.Fatalf("CancelTask body = %#v, want externalIds=[run-123]", sawCancelBody)
	}
}
