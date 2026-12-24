package orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/ports"
)

func makeTestJWT(claims map[string]any) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	rawClaims, _ := json.Marshal(claims)
	pay := base64.RawURLEncoding.EncodeToString(rawClaims)
	return hdr + "." + pay + ".sig"
}

func TestHatchetClient_AllOrchestratorMethods(t *testing.T) {
	const token = "hatchet-unit-test-token"
	var (
		gotTriggerBody map[string]any
		gotCancelBody  map[string]any
		gotRunsQuery   string
		authHeaders    []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-abc/workflow-runs/trigger":
			if err := json.NewDecoder(r.Body).Decode(&gotTriggerBody); err != nil {
				t.Errorf("decode trigger body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"run": map[string]any{
					"metadata": map[string]any{"id": "run-101"},
					"status":   "QUEUED",
					"output":   map[string]any{"backend": "smolvm"},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/workflow-runs/run-101":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"run": map[string]any{
					"metadata":     map[string]any{"id": "run-101"},
					"status":       "RUNNING",
					"workerId":     "worker-7",
					"workerName":   "worker-node-7",
					"startedAt":    "2026-06-15T12:00:00Z",
					"finishedAt":   "2026-06-15T12:05:00Z",
					"errorMessage": "",
					"output": map[string]any{
						"checkpoint_ref": "ckpt-77",
						"bytes_synced":   4096,
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/tenant-abc/tasks/cancel":
			if err := json.NewDecoder(r.Body).Decode(&gotCancelBody); err != nil {
				t.Errorf("decode cancel body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ids": []string{"run-101"},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tenants/tenant-abc/worker":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rows": []map[string]any{
					{
						"id":              "w-1",
						"name":            "node-alpha",
						"status":          "ACTIVE",
						"maxRuns":         8,
						"availableRuns":   5,
						"lastHeartbeatAt": "2026-06-15T12:01:00Z",
						"labels": []map[string]any{
							{"key": "deploy_env", "value": "staging"},
							{"key": "pack_go", "value": "true"},
						},
					},
					{
						"id":     "w-stale",
						"name":   "node-inactive",
						"status": "INACTIVE",
					},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/stable/tenants/tenant-abc/workflow-runs":
			gotRunsQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rows": []map[string]any{
					{
						"metadata":     map[string]any{"id": "run-101"},
						"workflowId":   "wf-1",
						"workflowName": "engineering-smolvm",
						"status":       "completed",
						"workerId":     "w-1",
						"workerName":   "node-alpha",
						"startedAt":    "2026-06-15T12:00:00Z",
						"finishedAt":   "2026-06-15T12:02:00Z",
						"additionalMetadata": map[string]any{
							"plan_key": "PLAN-42",
						},
					},
				},
			})

		default:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "unexpected " + r.Method + " " + r.URL.Path})
		}
	}))
	defer srv.Close()

	client, err := NewHatchetClient(HatchetConfig{
		BaseURL:    srv.URL,
		Tenant:     "tenant-abc",
		Token:      token,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHatchetClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	// Verify HatchetClient satisfies ports.Orchestrator.
	var orch ports.Orchestrator = client
	ctx := context.Background()

	// 1. TriggerWorkflow + desiredWorkerLabels serialization
	strVal := "true"
	intVal := int32(4)
	weight := int32(100)
	workerPref := "worker-7"
	receipt, err := orch.TriggerWorkflow(ctx, ports.WorkflowTriggerRequest{
		WorkflowName: "engineering-smolvm",
		Input:        map[string]any{"story_id": "ENG-1"},
		AdditionalMetadata: map[string]string{
			"deploy_env": "staging",
		},
		DesiredWorkerLabels: map[string]ports.WorkerLabelPredicate{
			"nested": {
				StrValue:   &strVal,
				Required:   true,
				Comparator: "EQUAL",
			},
			"cpu": {
				IntValue:   &intVal,
				Required:   true,
				Comparator: "GREATER_THAN_OR_EQUAL",
			},
			"worker_id": {
				StrValue:   &workerPref,
				Required:   false,
				Comparator: "EQUAL",
				Weight:     &weight,
			},
		},
		Priority: 2,
	})
	if err != nil {
		t.Fatalf("TriggerWorkflow: %v", err)
	}
	if receipt.RunID != "run-101" || receipt.Status != "QUEUED" || receipt.Backend != "smolvm" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if gotTriggerBody["workflowName"] != "engineering-smolvm" {
		t.Fatalf("workflowName = %v, want engineering-smolvm", gotTriggerBody["workflowName"])
	}
	if gotTriggerBody["priority"] != float64(2) {
		t.Fatalf("priority = %v, want 2", gotTriggerBody["priority"])
	}
	dwl, ok := gotTriggerBody["desiredWorkerLabels"].(map[string]any)
	if !ok {
		t.Fatalf("missing desiredWorkerLabels in %+v", gotTriggerBody)
	}
	nestedLbl, _ := dwl["nested"].(map[string]any)
	if nestedLbl["strValue"] != "true" || nestedLbl["required"] != true || nestedLbl["comparator"] != "EQUAL" {
		t.Fatalf("unexpected nested label serialization: %+v", nestedLbl)
	}
	cpuLbl, _ := dwl["cpu"].(map[string]any)
	if cpuLbl["intValue"] != float64(4) || cpuLbl["comparator"] != "GREATER_THAN_OR_EQUAL" {
		t.Fatalf("unexpected cpu label serialization: %+v", cpuLbl)
	}
	widLbl, _ := dwl["worker_id"].(map[string]any)
	if widLbl["strValue"] != "worker-7" || widLbl["required"] != false || widLbl["weight"] != float64(100) {
		t.Fatalf("unexpected worker_id label serialization: %+v", widLbl)
	}

	// 2. GetRunStatus
	st, err := orch.GetRunStatus(ctx, "run-101")
	if err != nil {
		t.Fatalf("GetRunStatus: %v", err)
	}
	if st.RunID != "run-101" || st.Status != "RUNNING" || st.WorkerID != "worker-7" || st.WorkerName != "worker-node-7" {
		t.Fatalf("unexpected run status: %+v", st)
	}
	if st.StartedAt == nil || st.FinishedAt == nil {
		t.Fatalf("expected parsed StartedAt/FinishedAt, got %+v", st)
	}
	if st.Output["checkpoint_ref"] != "ckpt-77" {
		t.Fatalf("unexpected run output: %+v", st.Output)
	}

	// 3. CancelRun
	if err := orch.CancelRun(ctx, "run-101"); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	extIDs, _ := gotCancelBody["externalIds"].([]any)
	if len(extIDs) != 1 || extIDs[0] != "run-101" {
		t.Fatalf("unexpected cancel externalIds: %+v", gotCancelBody)
	}

	// 4. ListWorkers (filters INACTIVE)
	workers, err := orch.ListWorkers(ctx)
	if err != nil {
		t.Fatalf("ListWorkers: %v", err)
	}
	if len(workers) != 1 {
		t.Fatalf("ListWorkers len = %d, want 1 (INACTIVE filtered): %+v", len(workers), workers)
	}
	if workers[0].ID != "w-1" || workers[0].Name != "node-alpha" || workers[0].Slots != 8 || workers[0].Active != 3 || workers[0].LastSeen == nil {
		t.Fatalf("unexpected worker info: %+v", workers[0])
	}
	if len(workers[0].Labels) != 2 || workers[0].Labels[0] != "deploy_env=staging" || workers[0].Labels[1] != "pack_go=true" {
		t.Fatalf("unexpected worker labels: %+v", workers[0].Labels)
	}

	// 5. ListRuns
	runs, err := orch.ListRuns(ctx, 10)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if !strings.Contains(gotRunsQuery, "limit=10") || !strings.Contains(gotRunsQuery, "only_tasks=false") {
		t.Fatalf("unexpected ListRuns query: %q", gotRunsQuery)
	}
	if len(runs) != 1 {
		t.Fatalf("ListRuns len = %d, want 1", len(runs))
	}
	if runs[0].ID != "run-101" || runs[0].WorkflowName != "engineering-smolvm" || runs[0].Status != "COMPLETED" || runs[0].PlanKey != "PLAN-42" || runs[0].StartedAt == nil || runs[0].FinishedAt == nil {
		t.Fatalf("unexpected run summary: %+v", runs[0])
	}

	// Every request must carry Bearer auth.
	if len(authHeaders) != 5 {
		t.Fatalf("expected 5 HTTP requests, got %d", len(authHeaders))
	}
	for i, hdr := range authHeaders {
		if hdr != "Bearer "+token {
			t.Fatalf("request %d Authorization = %q, want Bearer token", i, hdr)
		}
	}
}

func TestHatchetClient_JWTTenantAutoDiscovery(t *testing.T) {
	const tenantUUID = "707d0855-80ab-4e1f-a156-f1c4546cbf52"
	jwtTok := makeTestJWT(map[string]any{"sub": tenantUUID})

	var sawPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"rows":[]}`))
	}))
	defer srv.Close()

	// Load token from TokenFile with empty Tenant to verify file + JWT discovery.
	tokPath := filepath.Join(t.TempDir(), "hatchet.token")
	if err := os.WriteFile(tokPath, []byte(jwtTok+"\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	client, err := NewHatchetClient(HatchetConfig{
		BaseURL:    srv.URL,
		TokenFile:  tokPath,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHatchetClient: %v", err)
	}
	if client.Tenant() != tenantUUID {
		t.Fatalf("Tenant() = %q, want %q", client.Tenant(), tenantUUID)
	}
	if _, err := client.ListWorkers(context.Background()); err != nil {
		t.Fatalf("ListWorkers: %v", err)
	}
	if sawPath != "/api/v1/tenants/"+tenantUUID+"/worker" {
		t.Fatalf("path = %q, want /api/v1/tenants/%s/worker", sawPath, tenantUUID)
	}

	// Reject malicious path-traversal JWT sub claim fail-closed.
	badJWT := makeTestJWT(map[string]any{"sub": "../escape"})
	if _, err := NewHatchetClient(HatchetConfig{
		BaseURL: srv.URL,
		Token:   badJWT,
	}); err == nil {
		t.Fatal("expected error for path-traversal JWT sub claim")
	}

	// Reject non-JWT token when Tenant is omitted.
	if _, err := NewHatchetClient(HatchetConfig{
		BaseURL: srv.URL,
		Token:   "opaque-not-a-jwt",
	}); err == nil {
		t.Fatal("expected error when Tenant is omitted and token is not a JWT")
	}
}

func TestHatchetClient_Non2xxErrorsAndSecretScrubbing(t *testing.T) {
	const secret = "super-secret-hatchet-bearer-999"

	t.Run("structured JSON error scrubs bearer token", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"message": "rejected credential " + secret,
			})
		}))
		defer srv.Close()

		client, err := NewHatchetClient(HatchetConfig{
			BaseURL:    srv.URL,
			Tenant:     "tenant-1",
			Token:      secret,
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewHatchetClient: %v", err)
		}
		_, err = client.TriggerWorkflow(context.Background(), ports.WorkflowTriggerRequest{
			WorkflowName: "engineering",
		})
		if err == nil {
			t.Fatal("expected error on 403")
		}
		httpErr, ok := errors.AsType[*HTTPError](err)
		if !ok {
			t.Fatalf("expected *HTTPError, got %T: %v", err, err)
		}
		if httpErr.StatusCode != http.StatusForbidden {
			t.Fatalf("StatusCode = %d, want 403", httpErr.StatusCode)
		}
		if strings.Contains(httpErr.Error(), secret) || strings.Contains(httpErr.Message, secret) || strings.Contains(httpErr.Body, secret) {
			t.Fatalf("HTTPError leaked secret token: %+v", httpErr)
		}
		if !strings.Contains(httpErr.Message, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] in HTTPError.Message, got %q", httpErr.Message)
		}
	})

	t.Run("plain text 500 error truncated and scrubbed", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("upstream panic echoing " + secret + " " + strings.Repeat("x", 400)))
		}))
		defer srv.Close()

		client, err := NewHatchetClient(HatchetConfig{
			BaseURL:    srv.URL,
			Tenant:     "tenant-1",
			Token:      secret,
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewHatchetClient: %v", err)
		}
		err = client.CancelRun(context.Background(), "run-42")
		httpErr, ok := errors.AsType[*HTTPError](err)
		if !ok || httpErr.StatusCode != http.StatusInternalServerError {
			t.Fatalf("expected 500 *HTTPError, got %v", err)
		}
		if strings.Contains(httpErr.Error(), secret) {
			t.Fatalf("HTTPError leaked secret: %v", httpErr)
		}
		if len(httpErr.Body) > 256 {
			t.Fatalf("expected truncated body <= 256 bytes, got %d", len(httpErr.Body))
		}
	})

	t.Run("unsafe run ID rejected fail-closed before HTTP call", func(t *testing.T) {
		called := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			called = true
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		client, err := NewHatchetClient(HatchetConfig{
			BaseURL:    srv.URL,
			Tenant:     "tenant-1",
			Token:      secret,
			HTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewHatchetClient: %v", err)
		}
		if _, err := client.GetRunStatus(context.Background(), "../escape"); !errors.Is(err, ErrInvalidRunID) {
			t.Fatalf("expected ErrInvalidRunID from GetRunStatus, got %v", err)
		}
		if err := client.CancelRun(context.Background(), "../escape"); !errors.Is(err, ErrInvalidRunID) {
			t.Fatalf("expected ErrInvalidRunID from CancelRun, got %v", err)
		}
		if called {
			t.Fatal("server should not be called on invalid run ID")
		}
	})
}
