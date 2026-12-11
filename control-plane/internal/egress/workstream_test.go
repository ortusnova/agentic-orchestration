package egress

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

type fakeHatchetBackend struct {
	mu          sync.Mutex
	events      []workstream.HatchetEvent
	submissions []workstream.ChildWorkstreamSubmission
}

func (f *fakeHatchetBackend) EmitEvent(_ context.Context, ev workstream.HatchetEvent) (workstream.EmitResult, error) {
	f.mu.Lock()
	f.events = append(f.events, ev)
	f.mu.Unlock()
	return workstream.EmitResult{HatchetEventID: "h-evt-" + ev.EventID, Accepted: true}, nil
}

func (f *fakeHatchetBackend) SubmitWorkstream(_ context.Context, sub workstream.ChildWorkstreamSubmission) (workstream.SpawnReceipt, error) {
	f.mu.Lock()
	f.submissions = append(f.submissions, sub)
	f.mu.Unlock()
	return workstream.SpawnReceipt{
		WorkstreamID:  sub.WorkstreamID,
		WorkflowRunID: "h-run-" + sub.WorkstreamID,
		WorkflowName:  sub.WorkflowName,
		Accepted:      true,
	}, nil
}

func (f *fakeSortie) mintGrant(g Grant) string {
	tok := "tok-" + g.Flow + "-" + rand.Text()
	f.mu.Lock()
	f.grants[tok] = g
	f.mu.Unlock()
	return tok
}

func TestGate_EventIntakeAndWorkstreamMCPDisabledByDefault(t *testing.T) {
	sortie := newFakeSortie(t)
	controlFile, nonoPassFile := newTestGateSecrets(t)

	gate, err := New(Config{
		Sortie:           sortie.URL,
		ControlTokenFile: controlFile,
		Nono:             "127.0.0.1:1",
		NonoPassFile:     nonoPassFile,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer gate.Close()

	// Disabled intake -> 405 (existing egress behavior unchanged).
	req := httptest.NewRequest(http.MethodPost, workstream.EventIntakePath, strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("disabled intake status = %d, want 405", rec.Code)
	}

	// Disabled workstream MCP -> 405.
	req = httptest.NewRequest(http.MethodPost, workstream.DefaultMCPRoutePath, strings.NewReader(`{}`))
	rec = httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("disabled workstream mcp status = %d, want 405", rec.Code)
	}
}

func TestGate_EventIntakeAndSpawnWorkstreamEndToEnd(t *testing.T) {
	sortie := newFakeSortie(t)
	controlFile, nonoPassFile := newTestGateSecrets(t)
	presets, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	backend := &fakeHatchetBackend{}

	// Configure Gate with real quotaStore (via a direct quotaStore wired into
	// LLMMetering? Wait: LLMMetering needs CA cert/key, so create a quick test CA
	// or test quotaStore budget enforcement directly via gateBudgetProvider!).
	// Let's write the test CA PEM files so full LLMMetering + quotaStore runs end-to-end!
	ca := newTestCA(t)
	caCertFile, caKeyFile := writeTestCAPEM(t, ca)

	gate, err := New(Config{
		Sortie:           sortie.URL,
		ControlTokenFile: controlFile,
		Nono:             "127.0.0.1:1",
		NonoPassFile:     nonoPassFile,
		WorkClasses:      presets,
		LLMMetering: &LLMMetering{
			Hosts:  []string{"api.openai.com"},
			CACert: caCertFile,
			CAKey:  caKeyFile,
			Limits: QuotaLimits{
				WorkstreamMaxUSD: 4.0,
			},
		},
		EventIntake: &workstream.IntakeConfig{
			UseControlToken: true,
			Emitter:         backend,
			DeployEnv:       "prod",
		},
		WorkstreamMCP: &workstream.MCPConfig{
			SpawnerConfig: workstream.SpawnerConfig{
				Submitter: backend,
				DeployEnv: "prod",
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer gate.Close()

	// 1. Event intake rejects unauthenticated caller with 401.
	badIntake := httptest.NewRequest(http.MethodPost, workstream.EventIntakePath, strings.NewReader(`{"event_type":"pr.merged","source":"forgejo","repo":"org/r","pr_number":1}`))
	badRec := httptest.NewRecorder()
	gate.ServeHTTP(badRec, badIntake)
	if badRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated intake status = %d, want 401", badRec.Code)
	}

	// 2. Event intake accepts authenticated control-token caller.
	okIntake := httptest.NewRequest(http.MethodPost, workstream.EventIntakePath, strings.NewReader(`{"event_type":"pr.merged","source":"forgejo","repo":"org/r","pr_number":1}`))
	okIntake.Header.Set("Authorization", "Bearer "+controlToken)
	okRec := httptest.NewRecorder()
	gate.ServeHTTP(okRec, okIntake)
	if okRec.Code != http.StatusAccepted {
		t.Fatalf("authenticated intake status = %d, want 202; body=%s", okRec.Code, okRec.Body.String())
	}

	// 3. Mint steward grant for ops-triage and spawn ops-repair twice (concurrency=2).
	triageTok := sortie.mintGrant(Grant{
		Job:          "ONS-700",
		Attempt:      1,
		Flow:         "mcp",
		WorkstreamID: "ws-triage-gate",
		WorkClass:    workclass.PresetOpsTriage,
		SpawnDepth:   0,
	})

	callSpawn := func(title string, estimatedUSD float64) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name": workstream.ToolSpawnWorkstream,
				"arguments": map[string]any{
					"workclass":     workclass.PresetOpsRepair,
					"title":         title,
					"estimated_usd": estimatedUSD,
				},
			},
		})
		req := httptest.NewRequest(http.MethodPost, workstream.DefaultMCPRoutePath, bytes.NewReader(body))
		req.Header.Set(DefaultIdentityHeader, "worker-1")
		req.Header.Set("Authorization", "Bearer "+triageTok)
		rec := httptest.NewRecorder()
		gate.ServeHTTP(rec, req)
		return rec
	}

	r1 := callSpawn("Repair 1", 1.0)
	if r1.Code != http.StatusOK {
		t.Fatalf("spawn 1 status = %d, want 200; body=%s", r1.Code, r1.Body.String())
	}
	r2 := callSpawn("Repair 2", 1.0)
	if r2.Code != http.StatusOK {
		t.Fatalf("spawn 2 status = %d, want 200; body=%s", r2.Code, r2.Body.String())
	}
	// Third concurrent ops-repair must be rejected (concurrency=2).
	r3 := callSpawn("Repair 3", 1.0)
	if r3.Code != http.StatusTooManyRequests || !strings.Contains(r3.Body.String(), string(workstream.ErrCodeConcurrencyExceeded)) {
		t.Fatalf("spawn 3 = %d %s, want 429 concurrency_limit_exceeded", r3.Code, r3.Body.String())
	}

	// 4. Hatchet posts workstream.completed for the first child to /v1/events/intake ->
	//    Gate automatically releases the active slot so spawn 4 succeeds!
	backend.mu.Lock()
	firstChildWS := backend.submissions[0].WorkstreamID
	backend.mu.Unlock()

	compBody, _ := json.Marshal(map[string]any{
		"workflow_run_id": "h-run-" + firstChildWS,
		"workstream_id":   firstChildWS,
		"workclass_id":    workclass.PresetOpsRepair,
		"status":          "COMPLETED",
	})
	compReq := httptest.NewRequest(http.MethodPost, workstream.EventIntakePath, bytes.NewReader(compBody))
	compReq.Header.Set("Authorization", "Bearer "+controlToken)
	compRec := httptest.NewRecorder()
	gate.ServeHTTP(compRec, compReq)
	if compRec.Code != http.StatusAccepted {
		t.Fatalf("completion callback status = %d, want 202; body=%s", compRec.Code, compRec.Body.String())
	}

	// 5. Exhaust live cp-egress quotaStore spend for ws-triage-gate ($4.00 limit reached) ->
	//    spawn_workstream must fail closed with budget_usd_exceeded!
	fourUSD := 4.0
	gate.meter.store.recordResponse(responseRecord{
		Grant:       Grant{Job: "ONS-700", WorkstreamID: "ws-triage-gate"},
		Usage:       UsageTokens{InputTokens: 1000},
		CostUSD:     &fourUSD,
		BillingMode: BillingAPI,
		StatusCode:  200,
	})
	r4 := callSpawn("Repair 4 over budget", 0.5)
	if r4.Code != http.StatusTooManyRequests || !strings.Contains(r4.Body.String(), string(workstream.ErrCodeBudgetExceeded)) {
		t.Fatalf("spawn 4 over budget = %d %s, want 429 budget_usd_exceeded", r4.Code, r4.Body.String())
	}

	// 6. Grant operator budget override via quotaStore -> spawn 5 now succeeds!
	if _, _, err := gate.meter.store.applyOverride(BudgetOverrideRequest{
		WorkstreamID: "ws-triage-gate",
		AddUSD:       5.0,
		Operator:     "ops",
		Reason:       "approved extra budget",
	}); err != nil {
		t.Fatalf("applyOverride: %v", err)
	}
	r5 := callSpawn("Repair 5 after override", 1.0)
	if r5.Code != http.StatusOK {
		t.Fatalf("spawn 5 after override = %d, want 200; body=%s", r5.Code, r5.Body.String())
	}

	// 7. A new job under an already-exhausted workstream (that has not made any
	//    LLM calls under its own job ID yet) must still see the workstream's
	//    exhausted cp-egress budget and fail closed.
	gate.meter.store.recordResponse(responseRecord{
		Grant:       Grant{Job: "ONS-800-prev", WorkstreamID: "ws-shared-exhausted"},
		Usage:       UsageTokens{InputTokens: 1000},
		CostUSD:     &fourUSD,
		BillingMode: BillingAPI,
		StatusCode:  200,
	})
	newJobTok := sortie.mintGrant(Grant{
		Job:          "ONS-801-fresh",
		Attempt:      1,
		Flow:         "mcp",
		WorkstreamID: "ws-shared-exhausted",
		WorkClass:    workclass.PresetOpsTriage,
		SpawnDepth:   0,
	})
	freshBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": workstream.ToolSpawnWorkstream,
			"arguments": map[string]any{
				"workclass":     workclass.PresetResearchSpike,
				"title":         "Should fail shared workstream budget",
				"estimated_usd": 0.5,
			},
		},
	})
	freshReq := httptest.NewRequest(http.MethodPost, workstream.DefaultMCPRoutePath, bytes.NewReader(freshBody))
	freshReq.Header.Set(DefaultIdentityHeader, "worker-1")
	freshReq.Header.Set("Authorization", "Bearer "+newJobTok)
	freshRec := httptest.NewRecorder()
	gate.ServeHTTP(freshRec, freshReq)
	if freshRec.Code != http.StatusTooManyRequests || !strings.Contains(freshRec.Body.String(), string(workstream.ErrCodeBudgetExceeded)) {
		t.Fatalf("fresh job on exhausted workstream = %d %s, want 429 budget_usd_exceeded", freshRec.Code, freshRec.Body.String())
	}
}
