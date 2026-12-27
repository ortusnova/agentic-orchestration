package workstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type recordingSubmitter struct {
	mu          sync.Mutex
	submissions []ChildWorkstreamSubmission
	delay       time.Duration
	failErr     error
	secrets     []string
}

func (s *recordingSubmitter) SecretValues() []string { return s.secrets }

func (s *recordingSubmitter) SubmitWorkstream(_ context.Context, sub ChildWorkstreamSubmission) (SpawnReceipt, error) {
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	s.mu.Lock()
	err := s.failErr
	if err == nil {
		s.submissions = append(s.submissions, sub)
	}
	s.mu.Unlock()
	if err != nil {
		return SpawnReceipt{}, err
	}
	return SpawnReceipt{
		WorkstreamID:  sub.WorkstreamID,
		WorkflowRunID: "wf-run-" + sub.WorkstreamID,
		WorkflowName:  sub.WorkflowName,
		Accepted:      true,
	}, nil
}

func (s *recordingSubmitter) list() []ChildWorkstreamSubmission {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ChildWorkstreamSubmission, len(s.submissions))
	copy(out, s.submissions)
	return out
}

type staticBudgetProvider struct {
	mu   sync.Mutex
	snap BudgetSnapshot
	err  error
}

func (b *staticBudgetProvider) WorkstreamBudget(_ context.Context, workstreamID, _ string) (BudgetSnapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return BudgetSnapshot{}, b.err
	}
	out := b.snap
	if out.WorkstreamID == "" {
		out.WorkstreamID = workstreamID
	}
	return out, nil
}

func (b *staticBudgetProvider) set(snap BudgetSnapshot, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.snap = snap
	b.err = err
}

func mustLoadPresets(t *testing.T) *workclass.PolicyEvaluator {
	t.Helper()
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	return workclass.NewPolicyEvaluator(cat)
}

func newTestMCPServer(t *testing.T, grants map[string]TokenGrant, spawnerCfg SpawnerConfig) (*MCPServer, *recordingSubmitter, *InMemoryRuntimeState, *staticBudgetProvider, *InMemoryApprovalStore) {
	t.Helper()
	sub := &recordingSubmitter{secrets: []string{"hatchet-secret-never-leak"}}
	state := NewInMemoryRuntimeState()
	budget := &staticBudgetProvider{
		snap: BudgetSnapshot{SpentUSD: 1.0, LimitUSD: 20.0, RemainingUSD: 19.0},
	}
	approvals := NewInMemoryApprovalStore()

	if spawnerCfg.Policy == nil {
		spawnerCfg.Policy = mustLoadPresets(t)
	}
	if spawnerCfg.Submitter == nil {
		spawnerCfg.Submitter = sub
	}
	if spawnerCfg.RuntimeState == nil {
		spawnerCfg.RuntimeState = state
	}
	if spawnerCfg.Budget == nil {
		spawnerCfg.Budget = budget
	}
	if spawnerCfg.Approvals == nil {
		spawnerCfg.Approvals = approvals
	}
	if spawnerCfg.DeployEnv == "" {
		spawnerCfg.DeployEnv = "prod"
	}

	var mu sync.RWMutex
	auth := &IntrospectAuthenticator{
		Introspect: func(_ context.Context, token string) (*TokenGrant, error) {
			mu.RLock()
			defer mu.RUnlock()
			if token == "trigger-introspect-err" {
				return nil, errors.New("control plane down")
			}
			g, ok := grants[token]
			if !ok {
				return nil, nil
			}
			cp := g
			if cp.TenantID == "" && token != "tok-no-tenant" {
				cp.TenantID = "tenant-test"
			}
			return &cp, nil
		},
	}

	srv, err := NewMCPServer(MCPConfig{
		Authenticator: auth,
		SpawnerConfig: spawnerCfg,
	})
	if err != nil {
		t.Fatalf("NewMCPServer: %v", err)
	}
	return srv, sub, state, budget, approvals
}

func callSpawnMCP(t *testing.T, srv *MCPServer, worker, token string, args map[string]any) (*httptest.ResponseRecorder, rpcResponse) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      ToolSpawnWorkstream,
			"arguments": args,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, DefaultMCPRoutePath, bytes.NewReader(payload))
	if worker != "" {
		req.Header.Set(DefaultIdentityHeader, worker)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	var resp rpcResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal rpc response (status=%d body=%s): %v", rec.Code, rec.Body.String(), err)
	}
	return rec, resp
}

func decodeTypedError(t *testing.T, resp rpcResponse) TypedError {
	t.Helper()
	if resp.Error == nil {
		t.Fatalf("expected rpc error, got result: %+v", resp.Result)
	}
	raw, err := json.Marshal(resp.Error.Data)
	if err != nil {
		t.Fatalf("marshal error data: %v", err)
	}
	var te TypedError
	if err := json.Unmarshal(raw, &te); err != nil {
		t.Fatalf("unmarshal TypedError from %s: %v", string(raw), err)
	}
	return te
}

func decodeSpawnResult(t *testing.T, resp rpcResponse) SpawnWorkstreamResponse {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("unexpected rpc error: %+v", resp.Error)
	}
	raw, _ := json.Marshal(resp.Result)
	var envelope struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || len(envelope.Content) == 0 {
		t.Fatalf("unexpected MCP result envelope: %s", string(raw))
	}
	var out SpawnWorkstreamResponse
	if err := json.Unmarshal([]byte(envelope.Content[0].Text), &out); err != nil {
		t.Fatalf("unmarshal SpawnWorkstreamResponse from %s: %v", envelope.Content[0].Text, err)
	}
	return out
}

func TestSpawnWorkstream_HappyPathLineageStamping(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-planner": {
			Job:          "ONS-200",
			Attempt:      2,
			Flow:         "mcp",
			WorkstreamID: "ws-planner-root",
			WorkClass:    workclass.PresetPlannerSteward,
			SpawnDepth:   0,
		},
		"tok-triage": {
			Job:          "ONS-201",
			Attempt:      1,
			Flow:         "mcp",
			WorkstreamID: "ws-triage-root",
			WorkClass:    workclass.PresetOpsTriage,
			SpawnDepth:   0,
		},
	}
	srv, sub, _, _, _ := newTestMCPServer(t, grants, SpawnerConfig{})

	// Verify initialize & tools/list work cleanly.
	initReq := httptest.NewRequest(http.MethodPost, DefaultMCPRoutePath, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	initReq.Header.Set(DefaultIdentityHeader, "worker-a")
	initReq.Header.Set("Authorization", "Bearer tok-planner")
	initRec := httptest.NewRecorder()
	srv.ServeHTTP(initRec, initReq)
	if initRec.Code != http.StatusOK || !strings.Contains(initRec.Body.String(), ToolSpawnWorkstream) {
		t.Fatalf("tools/list = %d %s", initRec.Code, initRec.Body.String())
	}

	// 1. planner-steward spawns autonomous-feature, attempting to override stamped
	//    lineage metadata keys — control plane must overwrite with authoritative values.
	rec, resp := callSpawnMCP(t, srv, "worker-a", "tok-planner", map[string]any{
		"workclass":        workclass.PresetAutonomousFeature,
		"title":            "Implement feature X",
		"repo":             "ortusnova/agentic-orchestration",
		"goal_id":          "goal-1",
		"plan_fingerprint": "fp1234",
		"estimated_usd":    2.5,
		"correlation_id":   "corr-plan-99",
		"metadata": map[string]any{
			"custom_tag":           "keep-me",
			"workstream.id":        "forged-id",
			"parent_workstream_id": "forged-parent",
			"spawn_depth":          "0",
			"caller_workclass":     "forged-class",
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("planner spawn status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	out := decodeSpawnResult(t, resp)
	if out.ParentWorkstreamID != "ws-planner-root" {
		t.Errorf("ParentWorkstreamID = %q, want ws-planner-root", out.ParentWorkstreamID)
	}
	if out.SpawnDepth != 1 {
		t.Errorf("SpawnDepth = %d, want 1", out.SpawnDepth)
	}
	if out.WorkstreamID == "" || out.WorkstreamID == "forged-id" {
		t.Errorf("WorkstreamID = %q, want generated non-forged ID", out.WorkstreamID)
	}
	if out.Metadata["custom_tag"] != "keep-me" {
		t.Errorf("custom metadata lost: %+v", out.Metadata)
	}
	if out.Metadata["workstream.id"] != out.WorkstreamID ||
		out.Metadata["parent_workstream_id"] != "ws-planner-root" ||
		out.Metadata["spawn_depth"] != "1" ||
		out.Metadata["caller_workclass"] != workclass.PresetPlannerSteward ||
		out.Metadata["correlation_id"] != "corr-plan-99" ||
		out.Metadata["deploy_env"] != "prod" {
		t.Errorf("stamped metadata mismatch: %+v", out.Metadata)
	}

	// 2. ops-triage spawns ops-repair.
	rec2, resp2 := callSpawnMCP(t, srv, "worker-b", "tok-triage", map[string]any{
		"workclass": workclass.PresetOpsRepair,
		"title":     "Repair crashloop in worker",
		"repo":      "ortusnova/agentic-orchestration",
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("triage spawn status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	out2 := decodeSpawnResult(t, resp2)
	if out2.ParentWorkstreamID != "ws-triage-root" || out2.SpawnDepth != 1 || out2.WorkClassID != workclass.PresetOpsRepair {
		t.Errorf("triage spawn result unexpected: %+v", out2)
	}

	subs := sub.list()
	if len(subs) != 2 {
		t.Fatalf("submitted %d workstreams, want 2", len(subs))
	}
	if subs[0].Correlation.CallerWorker != "worker-a" || subs[0].Correlation.CallerJob != "ONS-200" || subs[0].Correlation.CallerAttempt != 2 {
		t.Errorf("submission[0] correlation = %+v", subs[0].Correlation)
	}
}

func TestSpawnWorkstream_AuthAndUnauthorizedCallersFailClosed(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-stdio": {
			Job: "ONS-1", Attempt: 1, Flow: "stdio",
			WorkstreamID: "ws-1", WorkClass: workclass.PresetPlannerSteward,
		},
		"tok-wrong-mcp": {
			Job: "ONS-2", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-2", WorkClass: workclass.PresetPlannerSteward,
			AllowedMCP: []string{"openobserve-ro"},
		},
		"tok-repair-caller": {
			Job: "ONS-3", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-3", WorkClass: workclass.PresetOpsRepair,
		},
		"tok-feature-caller": {
			Job: "ONS-4", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-4", WorkClass: workclass.PresetAutonomousFeature,
		},
		"tok-no-workclass": {
			Job: "ONS-5", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-5",
		},
	}
	srv, sub, _, _, _ := newTestMCPServer(t, grants, SpawnerConfig{})
	validArgs := map[string]any{"workclass": workclass.PresetOpsRepair, "title": "Repair bug"}

	cases := []struct {
		name       string
		worker     string
		token      string
		wantStatus int
		wantCode   ErrorCode
	}{
		{"missing worker identity", "", "tok-repair-caller", http.StatusUnauthorized, ErrCodeUnauthorized},
		{"unknown token", "w1", "bogus-tok", http.StatusUnauthorized, ErrCodeUnauthorized},
		{"introspection outage", "w1", "trigger-introspect-err", http.StatusServiceUnavailable, ErrCodeStateUnavailable},
		{"wrong flow stdio", "w1", "tok-stdio", http.StatusForbidden, ErrCodeForbiddenFlow},
		{"disallowed MCP scope", "w1", "tok-wrong-mcp", http.StatusForbidden, ErrCodeForbiddenMCPScope},
		{"ops-repair caller refused", "w1", "tok-repair-caller", http.StatusForbidden, ErrCodeUnauthorizedCaller},
		{"autonomous-feature caller refused", "w1", "tok-feature-caller", http.StatusForbidden, ErrCodeUnauthorizedCaller},
		{"missing caller workclass refused", "w1", "tok-no-workclass", http.StatusForbidden, ErrCodeUnauthorizedCaller},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, resp := callSpawnMCP(t, srv, tc.worker, tc.token, validArgs)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			te := decodeTypedError(t, resp)
			if te.Code != tc.wantCode {
				t.Errorf("error code = %q, want %q (msg=%s)", te.Code, tc.wantCode, te.Message)
			}
		})
	}
	if len(sub.list()) != 0 {
		t.Fatalf("unauthorized callers submitted %d workstreams, want 0", len(sub.list()))
	}
}

func TestSpawnWorkstream_TriggerDepthPRBudgetCaps(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-planner-d0": {
			Job: "ONS-10", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-plan-0", WorkClass: workclass.PresetPlannerSteward, SpawnDepth: 0,
		},
		"tok-planner-d2": {
			Job: "ONS-11", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-plan-2", WorkClass: workclass.PresetPlannerSteward, SpawnDepth: 2,
		},
		"tok-triage-d1": {
			Job: "ONS-12", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-triage-1", WorkClass: workclass.PresetOpsTriage, SpawnDepth: 1,
		},
	}

	// Load overlay that binds ops-repair scope.repos to one allowed repo so we
	// also test repo_out_of_scope.
	overlayFile := filepath.Join(t.TempDir(), "overlay.json")
	if err := os.WriteFile(overlayFile, []byte(`{
		"version": "v1",
		"workclasses": {
			"ops-repair": {
				"scope": { "repos": ["ortusnova/agentic-orchestration"] }
			}
		}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cat, err := workclass.LoadOverlay(overlayFile)
	if err != nil {
		t.Fatal(err)
	}

	srv, sub, state, budget, _ := newTestMCPServer(t, grants, SpawnerConfig{
		Policy: workclass.NewPolicyEvaluator(cat),
	})

	// 1. Disallowed target WorkClass for spawned trigger (release-steward, spec-steward, upstream-contribution, ops-triage)
	for _, disallowed := range []string{
		workclass.PresetReleaseSteward,
		workclass.PresetSpecSteward,
		workclass.PresetUpstreamContribution,
		workclass.PresetOpsTriage,
	} {
		rec, resp := callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
			"workclass": disallowed,
			"title":     "Should fail trigger check",
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("target %s status = %d, want 403", disallowed, rec.Code)
		}
		te := decodeTypedError(t, resp)
		if te.Code != ErrCodeTriggerNotAllowed || te.DenialReason != workclass.ReasonTriggerNotAllowed {
			t.Errorf("target %s error = %+v, want trigger_not_allowed", disallowed, te)
		}
	}

	// 2. Unknown target WorkClass -> 403 unknown_workclass
	rec, resp := callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": "nonexistent-class",
		"title":     "Nope",
	})
	if rec.Code != http.StatusForbidden || decodeTypedError(t, resp).Code != ErrCodeUnknownWorkClass {
		t.Fatalf("unknown workclass = %d %s, want 403 unknown_workclass", rec.Code, rec.Body.String())
	}

	// 3. Repo outside scope.repos -> 403 repo_out_of_scope
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": workclass.PresetOpsRepair,
		"title":     "Wrong repo",
		"repo":      "evil-org/other-repo",
	})
	if rec.Code != http.StatusForbidden || decodeTypedError(t, resp).Code != ErrCodeRepoOutOfScope {
		t.Fatalf("out of scope repo = %d %s, want 403 repo_out_of_scope", rec.Code, rec.Body.String())
	}

	// 4. max_spawn_depth exceeded:
	//    - ops-triage at depth 1 -> ops-repair (max_spawn_depth=1), childDepth=2 > 1
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-triage-d1", map[string]any{
		"workclass": workclass.PresetOpsRepair,
		"title":     "Too deep for ops-repair",
		"repo":      "ortusnova/agentic-orchestration",
	})
	if rec.Code != http.StatusForbidden || decodeTypedError(t, resp).Code != ErrCodeSpawnDepthExceeded {
		t.Fatalf("target max_spawn_depth = %d %s, want 403 spawn_depth_exceeded", rec.Code, rec.Body.String())
	}
	//    - planner-steward at depth 2 -> autonomous-feature (max_spawn_depth=2), childDepth=3 > 2
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d2", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Too deep for planner",
	})
	if rec.Code != http.StatusForbidden || decodeTypedError(t, resp).Code != ErrCodeSpawnDepthExceeded {
		t.Fatalf("caller max_spawn_depth = %d %s, want 403 spawn_depth_exceeded", rec.Code, rec.Body.String())
	}

	// 5. max_open_prs exceeded (ops-repair max_open_prs=3)
	state.SetOpenPRsForTenant("tenant-test", workclass.PresetOpsRepair, 3)
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": workclass.PresetOpsRepair,
		"title":     "PR cap hit",
		"repo":      "ortusnova/agentic-orchestration",
	})
	if rec.Code != http.StatusTooManyRequests || decodeTypedError(t, resp).Code != ErrCodeOpenPRsExceeded {
		t.Fatalf("max_open_prs = %d %s, want 429 open_prs_limit_exceeded", rec.Code, rec.Body.String())
	}
	state.SetOpenPRsForTenant("tenant-test", workclass.PresetOpsRepair, 0)

	// 6. Exhausted cp-egress budget (blocked, insufficient remaining USD, token exhaustion, provider error)
	budget.set(BudgetSnapshot{SpentUSD: 5.0, LimitUSD: 5.0, Blocked: true, StopReason: "quota_exceeded"}, nil)
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Blocked budget",
	})
	if rec.Code != http.StatusTooManyRequests || decodeTypedError(t, resp).Code != ErrCodeBudgetExceeded {
		t.Fatalf("blocked budget = %d %s, want 429 budget_usd_exceeded", rec.Code, rec.Body.String())
	}

	budget.set(BudgetSnapshot{SpentUSD: 9.0, LimitUSD: 10.0, RemainingUSD: 1.0}, nil)
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass":     workclass.PresetAutonomousFeature,
		"title":         "Exceeds remaining USD",
		"estimated_usd": 2.0,
	})
	if rec.Code != http.StatusTooManyRequests || decodeTypedError(t, resp).Code != ErrCodeBudgetExceeded {
		t.Fatalf("remaining USD exceeded = %d %s, want 429 budget_usd_exceeded", rec.Code, rec.Body.String())
	}

	budget.set(BudgetSnapshot{TotalTokens: 500_000, LimitTokens: 500_000}, nil)
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Token ceiling reached",
	})
	if rec.Code != http.StatusTooManyRequests || decodeTypedError(t, resp).Code != ErrCodeBudgetExceeded {
		t.Fatalf("token ceiling = %d %s, want 429 budget_usd_exceeded", rec.Code, rec.Body.String())
	}

	budget.set(BudgetSnapshot{}, errors.New("egress usage store unreachable"))
	rec, resp = callSpawnMCP(t, srv, "w1", "tok-planner-d0", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Budget store down",
	})
	if rec.Code != http.StatusServiceUnavailable || decodeTypedError(t, resp).Code != ErrCodeStateUnavailable {
		t.Fatalf("budget error = %d %s, want 503 state_unavailable", rec.Code, rec.Body.String())
	}

	if len(sub.list()) != 0 {
		t.Fatalf("refused requests submitted %d workstreams, want 0", len(sub.list()))
	}
}

func TestSpawnWorkstream_PrivilegeEscalationAndArchBoundaryDeferredToPendingApproval(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-planner": {
			Job: "ONS-300", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-planner-sec", WorkClass: workclass.PresetPlannerSteward, SpawnDepth: 1,
		},
	}
	srv, sub, _, _, approvals := newTestMCPServer(t, grants, SpawnerConfig{})

	// 1. Attempt to spawn arch-boundary directly (even claiming signed_approval: true) ->
	//    converted into pending human approval item rather than executed!
	rec, resp := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":       workclass.PresetArchBoundary,
		"title":           "Modify nono egress policy",
		"repo":            "ortusnova/agentic-orchestration",
		"signed_approval": true, // untrusted sandbox claim MUST be ignored!
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("arch-boundary spawn status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	te := decodeTypedError(t, resp)
	if te.Code != ErrCodeArchBoundaryApproval || te.PendingApprovalID == "" || te.PendingApproval == nil {
		t.Fatalf("arch-boundary error = %+v, want arch_boundary_approval_required with PendingApproval", te)
	}
	if te.PendingApproval.Status != ApprovalStatusPending || te.PendingApproval.RequestedWorkClass != workclass.PresetArchBoundary {
		t.Errorf("pending approval item = %+v", te.PendingApproval)
	}
	saved, ok := approvals.Get(context.Background(), te.PendingApprovalID)
	if !ok || saved.ParentWorkstreamID != "ws-planner-sec" || saved.ChildSpawnDepth != 2 {
		t.Errorf("stored approval item = %+v (ok=%t)", saved, ok)
	}

	// 2. Attempt to smuggle protected_paths through ops-repair ->
	//    converted into pending human approval item rather than executed!
	rec2, resp2 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":    workclass.PresetOpsRepair,
		"title":        "Tweak workclass policy config",
		"target_paths": []string{"deploy/workclasses.json"},
	})
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("protected path status = %d, want 403; body=%s", rec2.Code, rec2.Body.String())
	}
	te2 := decodeTypedError(t, resp2)
	if te2.Code != ErrCodeArchBoundaryApproval || te2.PendingApprovalID == "" || len(te2.Violations) == 0 {
		t.Fatalf("protected path error = %+v, want arch_boundary_approval_required with violations", te2)
	}
	if len(approvals.List(context.Background())) != 2 {
		t.Fatalf("pending approvals count = %d, want 2", len(approvals.List(context.Background())))
	}

	// 3. Path traversal in target_paths -> refused fail-closed without creating bogus approval item.
	rec3, resp3 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":    workclass.PresetOpsRepair,
		"title":        "Traversal",
		"target_paths": []string{"../../etc/passwd"},
	})
	if rec3.Code != http.StatusForbidden || decodeTypedError(t, resp3).Code != ErrCodePathViolation {
		t.Fatalf("traversal = %d %s, want 403 protected_path_violation", rec3.Code, rec3.Body.String())
	}
	if len(approvals.List(context.Background())) != 2 {
		t.Fatalf("traversal should not create approval item; count = %d", len(approvals.List(context.Background())))
	}

	// 4. Trigger spoofing (claiming trigger="human_signed") -> 403 privilege_escalation
	rec4, resp4 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass": workclass.PresetArchBoundary,
		"title":     "Spoof trigger",
		"trigger":   "human_signed",
	})
	if rec4.Code != http.StatusForbidden || decodeTypedError(t, resp4).Code != ErrCodePrivilegeEscalation {
		t.Fatalf("trigger spoof = %d %s, want 403 privilege_escalation", rec4.Code, rec4.Body.String())
	}

	// 5. Parent workstream spoofing -> 403 privilege_escalation
	rec5, resp5 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":            workclass.PresetAutonomousFeature,
		"title":                "Spoof parent",
		"parent_workstream_id": "ws-someone-else",
	})
	if rec5.Code != http.StatusForbidden || decodeTypedError(t, resp5).Code != ErrCodePrivilegeEscalation {
		t.Fatalf("parent spoof = %d %s, want 403 privilege_escalation", rec5.Code, rec5.Body.String())
	}

	// 6. Spawn depth downgrade spoofing (parent depth=1, trying to request depth=1) -> 403 privilege_escalation
	rec6, resp6 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":   workclass.PresetAutonomousFeature,
		"title":       "Downgrade depth",
		"spawn_depth": 1,
	})
	if rec6.Code != http.StatusForbidden || decodeTypedError(t, resp6).Code != ErrCodePrivilegeEscalation {
		t.Fatalf("depth downgrade = %d %s, want 403 privilege_escalation", rec6.Code, rec6.Body.String())
	}

	// 7. Workflow-name privilege escalation (claiming research-spike while targeting
	//    engineering, arch-boundary, or traversal workflow_name) -> 403 privilege_escalation
	for _, badWF := range []string{"arch-boundary", "engineering", "../admin"} {
		rec7, resp7 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
			"workclass":     workclass.PresetResearchSpike,
			"title":         "Escalated workflow override",
			"workflow_name": badWF,
		})
		if rec7.Code != http.StatusForbidden || decodeTypedError(t, resp7).Code != ErrCodePrivilegeEscalation {
			t.Fatalf("workflow_name=%q = %d %s, want 403 privilege_escalation", badWF, rec7.Code, rec7.Body.String())
		}
	}

	// ZERO executions reached Hatchet across all escalation attempts.
	if len(sub.list()) != 0 {
		t.Fatalf("escalation attempts submitted %d workstreams, want 0", len(sub.list()))
	}
}

func TestSpawnWorkstream_ServerVerifiedArchBoundaryApprovalAndWorkflowBinding(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-planner": {
			Job: "ONS-350", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-planner-signed", WorkClass: workclass.PresetPlannerSteward, SpawnDepth: 0,
		},
	}
	var approved atomic.Bool
	srv, sub, _, _, approvals := newTestMCPServer(t, grants, SpawnerConfig{
		VerifySignedApproval: func(_ context.Context, _ CallerIdentity, req SpawnWorkstreamRequest) (bool, error) {
			return approved.Load() && req.PlanFingerprint == "signed-commit-abc", nil
		},
	})

	// Unverified arch-boundary still defers to pending human approval.
	rec, resp := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":        workclass.PresetArchBoundary,
		"title":            "Unverified boundary change",
		"plan_fingerprint": "unsigned",
	})
	if rec.Code != http.StatusForbidden || decodeTypedError(t, resp).Code != ErrCodeArchBoundaryApproval {
		t.Fatalf("unverified arch-boundary = %d %s, want 403 arch_boundary_approval_required", rec.Code, rec.Body.String())
	}
	if len(approvals.List(context.Background())) != 1 || len(sub.list()) != 0 {
		t.Fatalf("expected 1 pending approval and 0 submissions, got %d / %d", len(approvals.List(context.Background())), len(sub.list()))
	}

	// Server-verified signed approval allows arch-boundary with human_signed trigger and target workflow_name.
	approved.Store(true)
	rec2, resp2 := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass":        workclass.PresetArchBoundary,
		"title":            "Verified boundary change",
		"plan_fingerprint": "signed-commit-abc",
		"workflow_name":    workclass.PresetArchBoundary,
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("verified arch-boundary status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	out := decodeSpawnResult(t, resp2)
	if out.WorkClassID != workclass.PresetArchBoundary || out.WorkflowName != workclass.PresetArchBoundary || out.Metadata["workstream.trigger"] != string(workclass.TriggerHumanSigned) {
		t.Fatalf("unexpected verified arch-boundary output: %+v", out)
	}
	subs := sub.list()
	if len(subs) != 1 || subs[0].Trigger != workclass.TriggerHumanSigned {
		t.Fatalf("expected 1 submission with human_signed trigger, got %+v", subs)
	}
}

func TestSpawnWorkstream_ConcurrencyCapRaceSafe(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-triage": {
			Job: "ONS-400", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-triage-race", WorkClass: workclass.PresetOpsTriage, SpawnDepth: 0,
		},
	}
	sub := &recordingSubmitter{delay: 15 * time.Millisecond}
	srv, _, _, _, _ := newTestMCPServer(t, grants, SpawnerConfig{
		Submitter: sub,
	})

	// ops-repair preset has budget.concurrency == 2.
	// Launch 20 concurrent spawns under -race: exactly 2 must succeed and 18 must be rejected.
	const callers = 20
	var succeeded, concurrencyRejected atomic.Int32
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := range callers {
		go func(idx int) {
			defer wg.Done()
			rec, resp := callSpawnMCP(t, srv, "worker-race", "tok-triage", map[string]any{
				"workclass": workclass.PresetOpsRepair,
				"title":     "Concurrent repair",
				"slice_key": "s-" + string(rune('a'+(idx%26))),
			})
			switch rec.Code {
			case http.StatusOK:
				succeeded.Add(1)
			case http.StatusTooManyRequests:
				te := decodeTypedError(t, resp)
				if te.Code == ErrCodeConcurrencyExceeded {
					concurrencyRejected.Add(1)
				} else {
					t.Errorf("unexpected 429 code: %+v", te)
				}
			default:
				t.Errorf("unexpected status %d: %s", rec.Code, rec.Body.String())
			}
		}(i)
	}
	wg.Wait()

	if succeeded.Load() != 2 {
		t.Fatalf("succeeded = %d, want exactly 2 (ops-repair concurrency=2)", succeeded.Load())
	}
	if concurrencyRejected.Load() != callers-2 {
		t.Fatalf("concurrencyRejected = %d, want %d", concurrencyRejected.Load(), callers-2)
	}
	if len(sub.list()) != 2 {
		t.Fatalf("submitted = %d, want 2", len(sub.list()))
	}
}

func TestSpawnWorkstream_RedactsHatchetSecretOnSubmitError(t *testing.T) {
	grants := map[string]TokenGrant{
		"tok-planner": {
			Job: "ONS-500", Attempt: 1, Flow: "mcp",
			WorkstreamID: "ws-plan-err", WorkClass: workclass.PresetPlannerSteward, SpawnDepth: 0,
		},
	}
	sub := &recordingSubmitter{
		secrets: []string{"hatchet-raw-credential-555"},
		failErr: errors.New("upstream hatchet rejected Bearer hatchet-raw-credential-555"),
	}
	srv, _, _, _, _ := newTestMCPServer(t, grants, SpawnerConfig{
		Submitter: sub,
	})

	rec, _ := callSpawnMCP(t, srv, "w1", "tok-planner", map[string]any{
		"workclass": workclass.PresetAutonomousFeature,
		"title":     "Submit failure redaction",
	})
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "hatchet-raw-credential-555") {
		t.Fatalf("response leaked Hatchet credential: %s", rec.Body.String())
	}
}
