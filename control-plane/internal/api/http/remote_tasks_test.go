package apihttp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type stubDispatcher struct {
	mu           sync.Mutex
	dispatched   []TaskDispatchRequest
	liveStatus   map[string]TaskLiveStatus
	cancelledIDs []string
	dispatchErr  error
	cancelErr    error
}

func (d *stubDispatcher) DispatchTask(_ context.Context, req TaskDispatchRequest) (TaskDispatchReceipt, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dispatchErr != nil {
		return TaskDispatchReceipt{}, d.dispatchErr
	}
	d.dispatched = append(d.dispatched, req)
	return TaskDispatchReceipt{
		WorkflowRunID:   "run-" + req.TaskID,
		HatchetStatus:   "RUNNING",
		Status:          domain.WorkstreamStatusRunning,
		DispatchBackend: "hatchet",
	}, nil
}

func (d *stubDispatcher) GetTaskStatus(_ context.Context, workstreamID, _ string, _ TraceContext) (TaskLiveStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if st, ok := d.liveStatus[workstreamID]; ok {
		return st, nil
	}
	return TaskLiveStatus{
		Status:        domain.WorkstreamStatusRunning,
		HatchetStatus: "RUNNING",
	}, nil
}

func (d *stubDispatcher) CancelTask(_ context.Context, workstreamID, _, _ string, _ TraceContext) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelErr != nil {
		return d.cancelErr
	}
	d.cancelledIDs = append(d.cancelledIDs, workstreamID)
	return nil
}

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	seedTenants(t, st, testTenantID)
	return st
}

func newTestAuthenticator(t *testing.T) *Authenticator {
	t.Helper()
	auth, err := NewAuthenticator(AuthConfig{
		SessionSecret: "test-session-secret-0123456789abcdef",
		BearerTokens: []BearerTokenConfig{
			{Token: "op-token", Username: "alice", Name: "Alice", TenantID: testTenantID, Roles: []domain.Role{domain.RoleOperator}},
			{Token: "plan-token", Username: "bob", Name: "Bob", TenantID: testTenantID, Roles: []domain.Role{domain.RolePlanner}},
			{Token: "appr-token", Username: "carol", Name: "Carol", TenantID: testTenantID, Roles: []domain.Role{domain.RoleApprover}},
		},
		Local: LocalAuthConfig{
			Enabled:      true,
			Username:     "local-op",
			TenantID:     testTenantID,
			PasswordHash: "scrypt$16384$8$1$MDEyMzQ1Njc4OWFiY2RlZg$vK7sw-Yba2IMaNhqkKluGSlIdH_qm-2wiiVNsrUbq-8",
			Roles:        []domain.Role{domain.RoleOperator, domain.RolePlanner, domain.RoleApprover},
		},
	})
	if err != nil {
		t.Fatalf("NewAuthenticator failed: %v", err)
	}
	return auth
}

func newDefaultWorkClassCatalog(t *testing.T) *workclass.Catalog {
	t.Helper()
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("workclass.LoadPresets failed: %v", err)
	}
	return cat
}

func TestRemoteTasksCRUDLifecycleAndWorkclassFailClosed(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	cat := newDefaultWorkClassCatalog(t)
	disp := &stubDispatcher{liveStatus: map[string]TaskLiveStatus{}}

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:      st,
		Catalog:    cat,
		Dispatcher: disp,
		DeployEnv:  "staging",
		Redactor:   NewSecretRedactor("super-secret-value-xyz"),
	})

	mux := http.NewServeMux()
	RegisterRemoteTaskRoutes(mux, auth, svc)

	// 1. Unauthenticated request is rejected 401.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/remote-tasks", http.NoBody))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth GET status = %d, want 401", rec.Code)
	}

	// 2. Fail-closed on protected path traversal and mandatory protected paths.
	badBody, _ := json.Marshal(map[string]any{
		"workclass":    "autonomous-feature",
		"title":        "try touching workflows",
		"target_paths": []string{".github/workflows/ci.yml"},
	})
	reqBad := httptest.NewRequest(http.MethodPost, "/api/v1/remote-tasks", bytes.NewReader(badBody))
	reqBad.Header.Set("Authorization", "Bearer op-token")
	recBad := httptest.NewRecorder()
	mux.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusForbidden {
		t.Fatalf("protected path status = %d, want 403; body=%s", recBad.Code, recBad.Body.String())
	}

	// 3. Fail-closed on governed workclasses (arch-boundary, arch-proposal, upstream-contribution) without required approval.
	for _, governedWC := range []string{"arch-boundary", "arch-proposal", "upstream-contribution"} {
		archBody, _ := json.Marshal(map[string]any{
			"workclass":       governedWC,
			"title":           "unsigned governed change",
			"signed_approval": true, // client boolean MUST NOT be trusted
		})
		reqArch := httptest.NewRequest(http.MethodPost, "/api/v1/remote-tasks", bytes.NewReader(archBody))
		reqArch.Header.Set("Authorization", "Bearer plan-token")
		recArch := httptest.NewRecorder()
		mux.ServeHTTP(recArch, reqArch)
		if recArch.Code != http.StatusForbidden {
			t.Fatalf("%s status = %d, want 403; body=%s", governedWC, recArch.Code, recArch.Body.String())
		}
	}

	// 4. Valid nested task dispatches with smolvm capability routing and traceparent propagation.
	const incomingTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	okBody, _ := json.Marshal(map[string]any{
		"workclass":    "research-spike",
		"title":        "Investigate VM boot latency",
		"prompt":       "Inspect boot using Bearer super-secret-value-xyz",
		"project":      "agentic-orchestration",
		"nested":       true,
		"target_paths": []string{"docs/notes.md"},
	})
	reqCreate := httptest.NewRequest(http.MethodPost, "/api/v1/remote-tasks", bytes.NewReader(okBody))
	reqCreate.Header.Set("Authorization", "Bearer op-token")
	reqCreate.Header.Set("traceparent", incomingTP)
	recCreate := httptest.NewRecorder()
	mux.ServeHTTP(recCreate, reqCreate)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/remote-tasks status = %d, want 201; body=%s", recCreate.Code, recCreate.Body.String())
	}
	if recCreate.Header().Get("X-Workstream-Id") == "" || recCreate.Header().Get("traceparent") == "" {
		t.Fatalf("missing correlation headers on 201 response: %v", recCreate.Header())
	}

	var created map[string]any
	if err := json.Unmarshal(recCreate.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	taskID := created["task_id"].(string)
	if created["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace_id = %v, want incoming trace_id", created["trace_id"])
	}
	routing := created["routing"].(map[string]any)
	if routing["runtime_class"] != "smolvm" || routing["backend"] != "smolvm" {
		t.Fatalf("expected nested task to route to smolvm, got %#v", routing)
	}

	// 5. List tasks filtered by project & status.
	reqList := httptest.NewRequest(http.MethodGet, "/api/v1/remote-tasks?project=agentic-orchestration&status=running&nested=true", http.NoBody)
	reqList.Header.Set("Authorization", "Bearer op-token")
	recList := httptest.NewRecorder()
	mux.ServeHTTP(recList, reqList)
	if recList.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/remote-tasks status = %d, want 200", recList.Code)
	}
	var listResp map[string]any
	_ = json.Unmarshal(recList.Body.Bytes(), &listResp)
	if int(listResp["total"].(float64)) != 1 {
		t.Fatalf("expected 1 listed task, got %#v", listResp)
	}

	// 6. Get single task refreshes live status and redacts secrets in output.
	disp.mu.Lock()
	disp.liveStatus[taskID] = TaskLiveStatus{
		Status:        domain.WorkstreamStatusRunning,
		HatchetStatus: "RUNNING",
		Output:        map[string]any{"summary": "token ghp_1234567890abcdefghij1234567890"},
	}
	disp.mu.Unlock()

	reqGet := httptest.NewRequest(http.MethodGet, "/api/v1/remote-tasks/"+taskID, http.NoBody)
	reqGet.Header.Set("Authorization", "Bearer op-token")
	recGet := httptest.NewRecorder()
	mux.ServeHTTP(recGet, reqGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/remote-tasks/{id} status = %d, want 200", recGet.Code)
	}
	if strings.Contains(recGet.Body.String(), "ghp_1234567890abcdefghij1234567890") {
		t.Fatalf("GET task output leaked GitHub token: %s", recGet.Body.String())
	}

	// 7. Cancel running task.
	reqCancel := httptest.NewRequest(http.MethodPost, "/api/v1/remote-tasks/"+taskID+"/cancel", strings.NewReader(`{"reason":"no longer needed"}`))
	reqCancel.Header.Set("Authorization", "Bearer op-token")
	recCancel := httptest.NewRecorder()
	mux.ServeHTTP(recCancel, reqCancel)
	if recCancel.Code != http.StatusOK {
		t.Fatalf("POST cancel status = %d, want 200; body=%s", recCancel.Code, recCancel.Body.String())
	}
	var cancelled map[string]any
	_ = json.Unmarshal(recCancel.Body.Bytes(), &cancelled)
	if cancelled["status"] != "cancelled" || cancelled["hatchet_cancelled"] != true {
		t.Fatalf("unexpected cancel response: %#v", cancelled)
	}
}

func TestRemoteTasksFailClosedWhenCatalogMissing(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	disp := &stubDispatcher{}

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:        st,
		Dispatcher:   disp,
		CatalogError: "invalid overlay",
	})
	mux := http.NewServeMux()
	RegisterRemoteTaskRoutes(mux, auth, svc)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/remote-tasks", strings.NewReader(`{"workclass":"research-spike","title":"test"}`))
	req.Header.Set("Authorization", "Bearer op-token")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing catalog status = %d, want 403", rec.Code)
	}
}

func TestRemoteTasksSSEStreamReplayLiveAndHeartbeat(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	cat := newDefaultWorkClassCatalog(t)
	disp := &stubDispatcher{}

	svc := NewRemoteTaskService(RemoteTaskConfig{
		Store:        st,
		Catalog:      cat,
		Dispatcher:   disp,
		SSEHeartbeat: 40 * time.Millisecond,
	})
	mux := http.NewServeMux()
	RegisterRemoteTaskRoutes(mux, auth, svc)

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Dispatch task first.
	createReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/remote-tasks", strings.NewReader(`{"workclass":"research-spike","title":"Stream test"}`))
	createReq.Header.Set("Authorization", "Bearer op-token")
	respCreate, err := http.DefaultClient.Do(createReq)
	if err != nil {
		t.Fatalf("dispatch request failed: %v", err)
	}
	var created map[string]any
	_ = json.NewDecoder(respCreate.Body).Decode(&created)
	_ = respCreate.Body.Close()
	taskID := created["task_id"].(string)

	// Open SSE stream with cancellation context.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sseReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/remote-tasks/"+taskID+"/events?stream=true", http.NoBody)
	sseReq.Header.Set("Authorization", "Bearer op-token")
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer func() { _ = sseResp.Body.Close() }()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", sseResp.StatusCode)
	}

	// Publish a live event with a secret and then a terminal completed event.
	go func() {
		time.Sleep(70 * time.Millisecond)
		svc.PublishEventForTenant(testTenantID, taskID, TaskEvent{
			Seq:   2,
			Event: "progress",
			Data:  map[string]any{"msg": "leaked AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz1234"},
		})
		time.Sleep(20 * time.Millisecond)
		svc.PublishEventForTenant(testTenantID, taskID, TaskEvent{
			Seq:   3,
			Event: "completed",
			Data:  map[string]any{"status": "completed"},
		})
	}()

	var lines []string
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "event: dispatched") {
		t.Fatalf("SSE stream missing replayed dispatched event:\n%s", joined)
	}
	if !strings.Contains(joined, ": heartbeat") {
		t.Fatalf("SSE stream missing heartbeat:\n%s", joined)
	}
	if !strings.Contains(joined, "event: progress") || strings.Contains(joined, "AIzaSyAbCdEfGhIjKlMnOpQrStUvWxYz1234") {
		t.Fatalf("SSE stream missing scrubbed progress event:\n%s", joined)
	}
	if !strings.Contains(joined, "event: completed") {
		t.Fatalf("SSE stream missing terminal completed event:\n%s", joined)
	}
}
