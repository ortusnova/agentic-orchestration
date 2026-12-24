package apihttp

import (
	"bufio"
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
)

type stubWorkstreamRelay struct {
	mu       sync.Mutex
	commands []map[string]any
	events   []TaskEvent
}

func (r *stubWorkstreamRelay) StreamEvents(_ context.Context, _ domain.Workstream, _ string, emit func(TaskEvent) error) error {
	r.mu.Lock()
	evs := append([]TaskEvent(nil), r.events...)
	r.mu.Unlock()
	for _, ev := range evs {
		if err := emit(ev); err != nil {
			return err
		}
	}
	return nil
}

func (r *stubWorkstreamRelay) SendCommand(_ context.Context, ws domain.Workstream, cmd map[string]any, caller domain.Principal) (int, map[string]any, error) {
	r.mu.Lock()
	r.commands = append(r.commands, cmd)
	r.mu.Unlock()
	return http.StatusOK, map[string]any{
		"ok":            true,
		"workstream_id": ws.ID,
		"op":            cmd["op"],
		"actor":         caller.Key(),
	}, nil
}

func TestAOGoalsLifecycleRBACAndDropInbox(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)

	mux := http.NewServeMux()
	RegisterAORoutes(mux, auth, AORouteDeps{Store: st})

	// /api/ao/inbox MUST NOT exist (dropped duplicate of /api/v1/inbox).
	reqInbox := httptest.NewRequest(http.MethodGet, "/api/ao/inbox", http.NoBody)
	reqInbox.Header.Set("Authorization", "Bearer appr-token")
	recInbox := httptest.NewRecorder()
	mux.ServeHTTP(recInbox, reqInbox)
	if recInbox.Code != http.StatusNotFound {
		t.Fatalf("GET /api/ao/inbox status = %d, want 404 (dropped duplicate)", recInbox.Code)
	}

	// Operator cannot create goals (requires planner/approver).
	reqOpCreate := httptest.NewRequest(http.MethodPost, "/api/ao/goals", strings.NewReader(`{"title":"Ship C2b"}`))
	reqOpCreate.Header.Set("Authorization", "Bearer op-token")
	recOpCreate := httptest.NewRecorder()
	mux.ServeHTTP(recOpCreate, reqOpCreate)
	if recOpCreate.Code != http.StatusForbidden {
		t.Fatalf("operator POST /api/ao/goals status = %d, want 403", recOpCreate.Code)
	}

	// Planner creates a goal.
	reqCreate := httptest.NewRequest(http.MethodPost, "/api/ao/goals", strings.NewReader(`{"title":"Ship C2b","description":"Remote MCP + AO + Egress","priority":20,"project":"ao","tags":["step-c"]}`))
	reqCreate.Header.Set("Authorization", "Bearer plan-token")
	recCreate := httptest.NewRecorder()
	mux.ServeHTTP(recCreate, reqCreate)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("planner POST /api/ao/goals status = %d, want 201; body=%s", recCreate.Code, recCreate.Body.String())
	}
	var createResp struct {
		Goal goalDTO `json:"goal"`
	}
	if err := json.Unmarshal(recCreate.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("decode goal create: %v", err)
	}
	goalID := createResp.Goal.ID
	if goalID == "" || createResp.Goal.Priority != 20 || createResp.Goal.Status != domain.GoalStatusActive {
		t.Fatalf("unexpected created goal: %+v", createResp.Goal)
	}

	// Get goal by ID.
	reqGet := httptest.NewRequest(http.MethodGet, "/api/ao/goals/"+goalID, http.NoBody)
	reqGet.Header.Set("Authorization", "Bearer op-token")
	recGet := httptest.NewRecorder()
	mux.ServeHTTP(recGet, reqGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET /api/ao/goals/{id} status = %d, want 200", recGet.Code)
	}

	// Pause, resume, reprioritize as operator.
	reqPause := httptest.NewRequest(http.MethodPost, "/api/ao/goals/"+goalID+"/pause", strings.NewReader(`{"reason":"hold"}`))
	reqPause.Header.Set("Authorization", "Bearer op-token")
	recPause := httptest.NewRecorder()
	mux.ServeHTTP(recPause, reqPause)
	if recPause.Code != http.StatusOK || !strings.Contains(recPause.Body.String(), `"paused"`) {
		t.Fatalf("pause failed: code=%d body=%s", recPause.Code, recPause.Body.String())
	}

	reqResume := httptest.NewRequest(http.MethodPost, "/api/ao/goals/"+goalID+"/resume", strings.NewReader(`{"reason":"go"}`))
	reqResume.Header.Set("Authorization", "Bearer op-token")
	recResume := httptest.NewRecorder()
	mux.ServeHTTP(recResume, reqResume)
	if recResume.Code != http.StatusOK || !strings.Contains(recResume.Body.String(), `"active"`) {
		t.Fatalf("resume failed: code=%d body=%s", recResume.Code, recResume.Body.String())
	}

	reqReprio := httptest.NewRequest(http.MethodPost, "/api/ao/goals/"+goalID+"/reprioritize", strings.NewReader(`{"priority":5,"reason":"urgent"}`))
	reqReprio.Header.Set("Authorization", "Bearer op-token")
	recReprio := httptest.NewRecorder()
	mux.ServeHTTP(recReprio, reqReprio)
	if recReprio.Code != http.StatusOK || !strings.Contains(recReprio.Body.String(), `"priority":5`) {
		t.Fatalf("reprioritize failed: code=%d body=%s", recReprio.Code, recReprio.Body.String())
	}

	// List goals.
	reqList := httptest.NewRequest(http.MethodGet, "/api/ao/goals?project=ao&status=active", http.NoBody)
	reqList.Header.Set("Authorization", "Bearer op-token")
	recList := httptest.NewRecorder()
	mux.ServeHTTP(recList, reqList)
	if recList.Code != http.StatusOK {
		t.Fatalf("list goals status = %d, want 200", recList.Code)
	}
	var listResp struct {
		Goals []goalDTO `json:"goals"`
		Total int       `json:"total"`
	}
	_ = json.Unmarshal(recList.Body.Bytes(), &listResp)
	if listResp.Total != 1 || listResp.Goals[0].Priority != 5 {
		t.Fatalf("unexpected goals list: %+v", listResp)
	}
}

func TestAOGateDecisionRBACDualAuditAndHITLSettle(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	ctx := context.Background()

	// Seed a pending attention item + paired pending HITL approval with same gate ID.
	const gateID = "gate-hitl-42"
	if err := st.WithTx(ctx, domain.DefaultTenantID, func(repos store.Repos) error {
		if _, _, err := repos.Execution.CreateAttentionItem(ctx, domain.AttentionItem{
			ID:           "att-42",
			Kind:         domain.AttentionKindHITLGate,
			Title:        "Approve staging deploy",
			DecisionMode: domain.DecisionModeRuntimeHITL,
			GateID:       gateID,
			Project:      "ao",
		}); err != nil {
			return err
		}
		_, err := repos.Approvals.CreateHITLApproval(ctx, domain.HITLApproval{
			ID:                 gateID,
			RequestedWorkClass: "ops-repair",
			Title:              "Approve staging deploy",
		})
		return err
	}); err != nil {
		t.Fatalf("seed attention item & HITL approval: %v", err)
	}

	var callbackRes *store.GateResolution
	mux := http.NewServeMux()
	RegisterAORoutes(mux, auth, AORouteDeps{
		Store: st,
		OnGateResolved: func(_ context.Context, res store.GateResolution) {
			cp := res
			callbackRes = &cp
		},
	})

	// Planner MUST be denied 403 on gate decisions (requires approver role).
	reqPlan := httptest.NewRequest(http.MethodPost, "/api/ao/gates/"+gateID+"/decision", strings.NewReader(`{"decision":"approve","reason":"lgtm"}`))
	reqPlan.Header.Set("Authorization", "Bearer plan-token")
	recPlan := httptest.NewRecorder()
	mux.ServeHTTP(recPlan, reqPlan)
	if recPlan.Code != http.StatusForbidden {
		t.Fatalf("planner gate decision status = %d, want 403", recPlan.Code)
	}

	// Approver resolves gate -> writes ao_gate_audit + approval_audit and settles hitl_approvals.
	reqAppr := httptest.NewRequest(http.MethodPost, "/api/ao/gates/"+gateID+"/decision", strings.NewReader(`{"decision":"approve","reason":"verified in vm","comment":"ship it"}`))
	reqAppr.Header.Set("Authorization", "Bearer appr-token")
	recAppr := httptest.NewRecorder()
	mux.ServeHTTP(recAppr, reqAppr)
	if recAppr.Code != http.StatusOK {
		t.Fatalf("approver gate decision status = %d, want 200; body=%s", recAppr.Code, recAppr.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(recAppr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode gate response: %v", err)
	}
	if resp["status"] != "resolved" || resp["hitl_settled"] != true || int64(resp["audit_id"].(float64)) <= 0 || int64(resp["approval_audit_id"].(float64)) <= 0 {
		t.Fatalf("unexpected gate decision response: %#v", resp)
	}
	if callbackRes == nil || callbackRes.GateID != gateID {
		t.Fatalf("expected OnGateResolved callback to fire")
	}

	// Verify durable ao_gate_audit, approval_audit, and settled hitl_approval in store.
	var (
		gateAudits []domain.GateAudit
		hitl       domain.HITLApproval
		approvals  []domain.ApprovalRecord
	)
	if err := st.Read(ctx, domain.DefaultTenantID, func(repos store.Repos) error {
		var readErr error
		if gateAudits, readErr = repos.Approvals.ListGateAudits(ctx, gateID); readErr != nil {
			return readErr
		}
		if hitl, readErr = repos.Approvals.GetHITLApproval(ctx, gateID); readErr != nil {
			return readErr
		}
		approvals, readErr = repos.Approvals.ListApprovalAudit(ctx, store.ApprovalAuditFilter{GateID: gateID})
		return readErr
	}); err != nil {
		t.Fatalf("read audit rows: %v", err)
	}
	if len(gateAudits) != 1 || gateAudits[0].Decision != domain.DecisionApprove {
		t.Fatalf("unexpected ao_gate_audit rows: %+v", gateAudits)
	}
	if hitl.Status != domain.HITLApprovalApproved {
		t.Fatalf("expected hitl approval settled to approved, got %+v", hitl)
	}
	if len(approvals) < 1 {
		t.Fatalf("expected canonical approval_audit rows for gate %s, got %+v", gateID, approvals)
	}
}

func TestAOWorkstreamEventsSSEAndCommands(t *testing.T) {
	st := newTestStore(t)
	auth := newTestAuthenticator(t)
	ctx := context.Background()

	if err := st.WithTx(ctx, domain.DefaultTenantID, func(repos store.Repos) error {
		_, err := repos.Execution.UpsertWorkstream(ctx, domain.Workstream{
			ID:     "ws-live-1",
			Kind:   "engineering",
			Status: domain.WorkstreamStatusRunning,
		})
		return err
	}); err != nil {
		t.Fatalf("UpsertWorkstream: %v", err)
	}

	relay := &stubWorkstreamRelay{
		events: []TaskEvent{
			{Seq: 1, Event: "turn", Data: map[string]any{"msg": "hello with Bearer secret_token_12345"}},
		},
	}
	mux := http.NewServeMux()
	RegisterAORoutes(mux, auth, AORouteDeps{
		Store:        st,
		Relay:        relay,
		SSEHeartbeat: 50 * time.Millisecond,
	})

	// SSE stream relays events and scrubs secrets.
	srv := httptest.NewServer(mux)
	defer srv.Close()

	reqSSE, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/ao/workstreams/ws-live-1/events", http.NoBody)
	reqSSE.Header.Set("Authorization", "Bearer op-token")
	respSSE, err := http.DefaultClient.Do(reqSSE)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer func() { _ = respSSE.Body.Close() }()
	if respSSE.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", respSSE.StatusCode)
	}
	var lines []string
	sc := bufio.NewScanner(respSSE.Body)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	body := strings.Join(lines, "\n")
	if !strings.Contains(body, "event: turn") || strings.Contains(body, "secret_token_12345") {
		t.Fatalf("unexpected SSE body:\n%s", body)
	}

	// Valid steering command succeeds; invalid op rejected 400.
	reqBad := httptest.NewRequest(http.MethodPost, "/api/ao/workstreams/ws-live-1/commands", strings.NewReader(`{"op":"rm_rf"}`))
	reqBad.Header.Set("Authorization", "Bearer op-token")
	recBad := httptest.NewRecorder()
	mux.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("invalid op status = %d, want 400", recBad.Code)
	}

	reqSteer := httptest.NewRequest(http.MethodPost, "/api/ao/workstreams/ws-live-1/commands", strings.NewReader(`{"op":"steer","text":"check tests"}`))
	reqSteer.Header.Set("Authorization", "Bearer op-token")
	recSteer := httptest.NewRecorder()
	mux.ServeHTTP(recSteer, reqSteer)
	if recSteer.Code != http.StatusOK || !strings.Contains(recSteer.Body.String(), `"op":"steer"`) {
		t.Fatalf("steer command failed: code=%d body=%s", recSteer.Code, recSteer.Body.String())
	}
}
