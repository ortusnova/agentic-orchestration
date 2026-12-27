package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/tokens"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
)

type memoryLedger struct {
	mu         sync.Mutex
	stories    []StoryRecord
	dispatched []dispatchedEntry
	failures   []failureEntry
	listCalls  int
	listHook   func(ctx context.Context)
	markErr    error
}

type dispatchedEntry struct {
	storyID string
	runID   string
	attempt int
}

type failureEntry struct {
	storyID string
	reason  string
}

func (l *memoryLedger) ListDispatchable(ctx context.Context) ([]StoryRecord, error) {
	l.mu.Lock()
	l.listCalls++
	hook := l.listHook
	out := make([]StoryRecord, len(l.stories))
	copy(out, l.stories)
	l.mu.Unlock()
	if hook != nil {
		hook(ctx)
	}
	return out, nil
}

func (l *memoryLedger) GetStory(_ context.Context, storyID string) (StoryRecord, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.stories {
		if s.StoryID == storyID {
			return s, true, nil
		}
	}
	return StoryRecord{}, false, nil
}

func (l *memoryLedger) MarkDispatched(_ context.Context, storyID, runID string, attempt int) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.markErr != nil {
		return l.markErr
	}
	l.dispatched = append(l.dispatched, dispatchedEntry{storyID: storyID, runID: runID, attempt: attempt})
	return nil
}

func (l *memoryLedger) RecordDispatchFailure(_ context.Context, storyID, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures = append(l.failures, failureEntry{storyID: storyID, reason: reason})
	return nil
}

type spyTokenMinter struct {
	svc        *tokens.Service
	mu         sync.Mutex
	mintCalls  []tokens.MintRequest
	mintedToks []string
	revokeReqs []tokens.RevokeRequest
}

func newSpyTokenMinter(t *testing.T) *spyTokenMinter {
	t.Helper()
	svc, err := tokens.NewService(tokens.Config{
		ControlTokens: []secret.Secret{secret.New("test-control-secret")},
	})
	if err != nil {
		t.Fatalf("tokens.NewService: %v", err)
	}
	return &spyTokenMinter{svc: svc}
}

func (m *spyTokenMinter) Mint(ctx context.Context, req tokens.MintRequest) (tokens.MintResponse, error) {
	resp, err := m.svc.Mint(ctx, req)
	m.mu.Lock()
	m.mintCalls = append(m.mintCalls, req)
	if err == nil {
		m.mintedToks = append(m.mintedToks, resp.Token)
	}
	m.mu.Unlock()
	return resp, err
}

func (m *spyTokenMinter) Revoke(ctx context.Context, req tokens.RevokeRequest) (tokens.RevokeResponse, error) {
	resp, err := m.svc.Revoke(ctx, req)
	m.mu.Lock()
	m.revokeReqs = append(m.revokeReqs, req)
	m.mu.Unlock()
	return resp, err
}

func (m *spyTokenMinter) mintCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.mintCalls)
}

type spyHatchetTrigger struct {
	mu      sync.Mutex
	reqs    []TriggerRequest
	err     error
	runSeq  int
	receipt *TriggerReceipt
}

func (h *spyHatchetTrigger) TriggerEngineering(_ context.Context, req TriggerRequest) (TriggerReceipt, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reqs = append(h.reqs, req)
	if h.err != nil {
		return TriggerReceipt{}, h.err
	}
	if h.receipt != nil {
		return *h.receipt, nil
	}
	h.runSeq++
	return TriggerReceipt{
		WorkflowRunID: "wf-run-" + req.StoryID,
		WorkflowName:  req.WorkflowName,
		Accepted:      true,
	}, nil
}

func (h *spyHatchetTrigger) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.reqs)
}

type staticMetrics struct {
	mu      sync.Mutex
	metrics map[string]WorkClassMetrics
	err     error
}

func (s *staticMetrics) WorkClassMetrics(_ context.Context, workClassID, _ string) (WorkClassMetrics, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return WorkClassMetrics{}, s.err
	}
	return s.metrics[workClassID], nil
}

func validApproval() *ApprovalAttestation {
	return &ApprovalAttestation{
		ApprovedBy: "alice@example.com",
		Roles:      []string{"operator", "approver"},
		AuthMethod: "oidc-webauthn",
		AuditID:    "audit-2026-0001",
		Status:     "approved",
	}
}

func validStory(id string) StoryRecord {
	return StoryRecord{
		TenantID:           "tenant-test",
		StoryID:            id,
		WorkstreamID:       "ws-" + id,
		Title:              "Implement story " + id,
		Repository:         "acme/service",
		BaseBranch:         "main",
		Branch:             "story/" + id,
		AcceptanceCriteria: "All tests and linters pass.",
		ReviewMode:         "criteria",
		RequireCI:          true,
		AutoMerge:          true,
		MergeStrategy:      "squash",
		WorkClassID:        workclass.PresetAutonomousFeature,
		Trigger:            workclass.TriggerHumanSigned,
		Status:             "approved",
		Attempt:            1,
		AllowedMCP:         []string{"openobserve-ro", "factory-state"},
		Approval:           validApproval(),
	}
}

func mustPresets(t *testing.T) *workclass.Catalog {
	t.Helper()
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("workclass.LoadPresets: %v", err)
	}
	return cat
}

func mustCatalogWithOverlay(t *testing.T, overlayJSON string) *workclass.Catalog {
	t.Helper()
	cat, err := workclass.ParseOverlay([]byte(overlayJSON))
	if err != nil {
		t.Fatalf("workclass.ParseOverlay: %v", err)
	}
	return cat
}

func TestDispatchStory_ApprovedStoryMintsTokenAndTriggersHatchet(t *testing.T) {
	var (
		capturedPath    string
		capturedAuth    string
		capturedPayload map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPath = r.URL.Path
		capturedAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&capturedPayload); err != nil {
			t.Errorf("decode hatchet request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"run":{"metadata":{"id":"hatchet-run-42"}}}`))
	}))
	defer srv.Close()

	hatchetClient, err := NewHTTPHatchetTrigger(HTTPHatchetConfig{
		BaseURL:    srv.URL,
		Tenant:     "tenant-main",
		Token:      "hatchet-secret-token",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetTrigger: %v", err)
	}

	story := validStory("ENG-101")
	story.Repositories = []RunRepository{
		{Repo: "acme/shared-lib", Access: "read", Mount: ".repos/shared-lib"},
	}
	story.Requirements = &StepRequirements{
		DeployEnv:         "staging",
		Nested:            true,
		RequiredPacks:     []string{"agent.smolmachine"},
		RequiredBaselines: []string{"ci-master=compat-hash-1"},
		MinCPU:            4,
		MinMemGiB:         8,
	}

	ledger := &memoryLedger{stories: []StoryRecord{story}}
	minter := newSpyTokenMinter(t)

	disp, err := New(Config{
		DeployEnv: "staging",
		Catalog:   mustPresets(t),
		Ledger:    ledger,
		Tokens:    minter,
		Hatchet:   hatchetClient,
	})
	if err != nil {
		t.Fatalf("New dispatcher: %v", err)
	}

	res, err := disp.Tick(context.Background())
	if err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if res.Evaluated != 1 || res.Dispatched != 1 || res.Refused != 0 {
		t.Fatalf("unexpected tick result: %+v", res)
	}
	if len(res.Outcomes) != 1 || res.Outcomes[0].WorkflowRunID != "hatchet-run-42" {
		t.Fatalf("unexpected outcome: %+v", res.Outcomes)
	}

	// Verify Hatchet REST endpoint & bearer auth.
	wantPath := "/api/v1/stable/tenants/tenant-main/workflow-runs/trigger"
	if capturedPath != wantPath {
		t.Fatalf("hatchet path = %q, want %q", capturedPath, wantPath)
	}
	if capturedAuth != "Bearer hatchet-secret-token" {
		t.Fatalf("hatchet auth = %q, want Bearer token", capturedAuth)
	}
	if capturedPayload["workflowName"] != "engineering-smolvm" {
		t.Fatalf("workflowName = %v, want engineering-smolvm", capturedPayload["workflowName"])
	}

	// Verify DesiredWorkerLabels include deploy_env, pressure_gate_open, nested, pack, baseline, and resource bounds.
	desiredRaw, err := json.Marshal(capturedPayload["desiredWorkerLabels"])
	if err != nil {
		t.Fatalf("marshal desiredWorkerLabels: %v", err)
	}
	var desired map[string]DesiredWorkerLabel
	if err := json.Unmarshal(desiredRaw, &desired); err != nil {
		t.Fatalf("unmarshal desiredWorkerLabels: %v", err)
	}
	for key, wantVal := range map[string]string{
		"deploy_env":             "staging",
		"pressure_gate_open":     "true",
		"nested":                 "true",
		"pack_agent_smolmachine": "true",
		"baseline_ci_master":     "compat-hash-1",
	} {
		lbl, ok := desired[key]
		if !ok || !lbl.Required || lbl.StrValue == nil || *lbl.StrValue != wantVal || lbl.Comparator != ComparatorEqual {
			t.Fatalf("desiredWorkerLabels[%q] = %+v, want required EQUAL %q", key, lbl, wantVal)
		}
	}
	if cpuLbl := desired["cpu"]; cpuLbl.IntValue == nil || *cpuLbl.IntValue != 4 || cpuLbl.Comparator != ComparatorGreaterThanOrEqual {
		t.Fatalf("desiredWorkerLabels[cpu] = %+v, want >= 4", cpuLbl)
	}

	// Verify exact StorySpec + ApprovalAttestation + resolved WorkClass wire payload.
	wfInput, ok := capturedPayload["input"].(map[string]any)
	if !ok {
		t.Fatalf("missing workflow input map: %+v", capturedPayload)
	}
	rawSpec, err := json.Marshal(wfInput["input"])
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}
	var decodedSpec StorySpec
	if err := json.Unmarshal(rawSpec, &decodedSpec); err != nil {
		t.Fatalf("unmarshal StorySpec: %v", err)
	}
	if decodedSpec.StoryID != "ENG-101" || decodedSpec.Repository != "acme/service" || decodedSpec.Branch != "story/ENG-101" {
		t.Fatalf("unexpected decoded StorySpec: %+v", decodedSpec)
	}
	if decodedSpec.WorkClass == nil || decodedSpec.WorkClass.ID != workclass.PresetAutonomousFeature {
		t.Fatalf("expected resolved work_class in StorySpec, got %+v", decodedSpec.WorkClass)
	}
	if decodedSpec.Approval == nil || decodedSpec.Approval.ApprovedBy != "alice@example.com" ||
		decodedSpec.Approval.AuditID != "audit-2026-0001" || decodedSpec.Approval.AuthMethod != "oidc-webauthn" ||
		decodedSpec.Approval.Status != "approved" || !slices.Contains(decodedSpec.Approval.Roles, "approver") {
		t.Fatalf("unexpected ApprovalAttestation in wire payload: %+v", decodedSpec.Approval)
	}
	if !decodedSpec.HumanApproved {
		t.Fatalf("expected human_approved=true for RBAC-approved story")
	}

	// Verify minted attempt token is active and carries scoped claims + forge grants.
	tokStr, _ := wfInput["attempt_token"].(string)
	if tokStr == "" {
		t.Fatalf("expected attempt_token in workflow input")
	}
	grant, err := minter.svc.Introspect(context.Background(), tokStr)
	if err != nil || grant == nil {
		t.Fatalf("Introspect minted token: grant=%+v err=%v", grant, err)
	}
	if grant.Job != "ENG-101" || grant.Attempt != 1 || grant.Flow != "engineering" ||
		grant.WorkstreamID != "ws-ENG-101" || grant.WorkClass != workclass.PresetAutonomousFeature ||
		grant.Principal != "alice@example.com" {
		t.Fatalf("unexpected token grant claims: %+v", grant)
	}
	if grant.SessionMaxUSD != 15.0 {
		t.Fatalf("SessionMaxUSD = %v, want 15.0 from autonomous-feature preset", grant.SessionMaxUSD)
	}
	if grant.Forge == nil || len(grant.Forge.Repositories) != 2 {
		t.Fatalf("expected 2 scoped forge repository grants, got %+v", grant.Forge)
	}
	if grant.Forge.Repositories[0].Repository != "acme/service" || grant.Forge.Repositories[0].Access != tokens.ForgeAccessWrite {
		t.Fatalf("unexpected primary forge grant: %+v", grant.Forge.Repositories[0])
	}
	if grant.Forge.Repositories[1].Repository != "acme/shared-lib" || grant.Forge.Repositories[1].Access != tokens.ForgeAccessRead {
		t.Fatalf("unexpected sibling forge grant: %+v", grant.Forge.Repositories[1])
	}

	// Verify ledger MarkDispatched recorded exact run ID & attempt.
	if len(ledger.dispatched) != 1 || ledger.dispatched[0] != (dispatchedEntry{storyID: "ENG-101", runID: "hatchet-run-42", attempt: 1}) {
		t.Fatalf("unexpected ledger dispatched entries: %+v", ledger.dispatched)
	}
}

func TestDispatchStory_ApprovalFailuresFailClosed(t *testing.T) {
	tests := []struct {
		name     string
		approval *ApprovalAttestation
	}{
		{
			name:     "missing approval attestation",
			approval: nil,
		},
		{
			name: "missing approver role",
			approval: &ApprovalAttestation{
				ApprovedBy: "bob@example.com",
				Roles:      []string{"operator", "planner"},
				AuthMethod: "oidc",
				AuditID:    "audit-1",
				Status:     "approved",
			},
		},
		{
			name: "revoked rejected status",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "audit-2",
				Status:     "rejected",
			},
		},
		{
			name: "revoked withdrawn status",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "audit-3",
				Status:     "withdrawn",
			},
		},
		{
			name: "revoked canceled status",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "audit-4",
				Status:     "canceled",
			},
		},
		{
			name: "draft non-approved status",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "audit-5",
				Status:     "draft",
			},
		},
		{
			name: "missing audit_id",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "",
				Status:     "approved",
			},
		},
		{
			name: "missing approved_by",
			approval: &ApprovalAttestation{
				ApprovedBy: "",
				Roles:      []string{"approver"},
				AuthMethod: "oidc",
				AuditID:    "audit-6",
				Status:     "approved",
			},
		},
		{
			name: "missing auth_method",
			approval: &ApprovalAttestation{
				ApprovedBy: "alice@example.com",
				Roles:      []string{"approver"},
				AuthMethod: "",
				AuditID:    "audit-7",
				Status:     "approved",
			},
		},
	}

	cat := mustPresets(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			story := validStory("ENG-200")
			story.Approval = tc.approval
			ledger := &memoryLedger{stories: []StoryRecord{story}}
			minter := newSpyTokenMinter(t)
			hatchet := &spyHatchetTrigger{}

			disp, err := New(Config{
				DeployEnv: "dev",
				Catalog:   cat,
				Ledger:    ledger,
				Tokens:    minter,
				Hatchet:   hatchet,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			outcome, err := disp.DispatchStory(context.Background(), story)
			if !errors.Is(err, ErrNotAuthorized) {
				t.Fatalf("expected ErrNotAuthorized, got err=%v outcome=%+v", err, outcome)
			}
			if outcome.Dispatched {
				t.Fatalf("refused story must not report Dispatched=true")
			}
			if minter.mintCount() != 0 {
				t.Fatalf("expected 0 tokens minted on refusal, got %d", minter.mintCount())
			}
			if hatchet.count() != 0 {
				t.Fatalf("expected 0 hatchet triggers on refusal, got %d", hatchet.count())
			}
			if len(ledger.dispatched) != 0 {
				t.Fatalf("expected 0 MarkDispatched calls, got %d", len(ledger.dispatched))
			}
			if len(ledger.failures) != 1 {
				t.Fatalf("expected RecordDispatchFailure to be called once, got %d", len(ledger.failures))
			}
		})
	}
}

func TestDispatchStory_WorkClassPreExecuteAutoPermittedWithoutApproval(t *testing.T) {
	cat := mustCatalogWithOverlay(t, `{
		"version": "v1",
		"workclasses": {
			"auto-engineering": {
				"id": "auto-engineering",
				"description": "Pre-execute auto test engineering class",
				"deliverable_adapter": "engineering",
				"triggers": ["manual"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "pr_review"},
				"verification_bar": {"require_tests": true},
				"scope": {"repos": ["acme/service"]},
				"budget": {"max_usd": 5.0, "max_wall_clock": "30m", "max_retries": 2, "max_open_prs": 3, "max_spawn_depth": 1, "concurrency": 2},
				"escalation": {"on_failure": "human_review", "on_budget_exceed": "halt", "on_policy_denial": "halt"}
			}
		}
	}`)

	story := validStory("ENG-301")
	story.WorkClassID = "auto-engineering"
	story.Trigger = workclass.TriggerManual
	story.Approval = nil
	story.Principal = "ci-bot@example.com"

	ledger := &memoryLedger{stories: []StoryRecord{story}}
	minter := newSpyTokenMinter(t)
	hatchet := &spyHatchetTrigger{}

	disp, err := New(Config{
		DeployEnv: "dev",
		Catalog:   cat,
		Ledger:    ledger,
		Tokens:    minter,
		Hatchet:   hatchet,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	outcome, err := disp.DispatchStory(context.Background(), story)
	if err != nil || !outcome.Dispatched {
		t.Fatalf("expected pre_execute=auto story to dispatch, got outcome=%+v err=%v", outcome, err)
	}
	if hatchet.count() != 1 || minter.mintCount() != 1 {
		t.Fatalf("expected 1 mint and 1 trigger, got mint=%d trigger=%d", minter.mintCount(), hatchet.count())
	}
	// AutoMerge must be forced false because ship gate is pr_review.
	if hatchet.reqs[0].Spec.AutoMerge {
		t.Fatalf("expected AutoMerge=false when ship gate is pr_review")
	}

	// Revoked approval still fails closed even on pre_execute=auto WorkClass.
	revoked := story
	revoked.StoryID = "ENG-302"
	revoked.Approval = &ApprovalAttestation{
		ApprovedBy: "alice@example.com",
		Roles:      []string{"approver"},
		AuthMethod: "oidc",
		AuditID:    "audit-rev",
		Status:     "withdrawn",
	}
	if _, err := disp.DispatchStory(context.Background(), revoked); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized for revoked story on auto workclass, got %v", err)
	}
}

func TestDispatchStory_ScopeUnknownWorkClassAndConcurrencyFailClosed(t *testing.T) {
	cat := mustCatalogWithOverlay(t, `{
		"version": "v1",
		"workclasses": {
			"autonomous-feature": {
				"scope": {
					"repos": ["acme/allowed-repo"]
				},
				"budget": {
					"max_usd": 10.0,
					"max_wall_clock": "1h",
					"max_retries": 2,
					"max_open_prs": 3,
					"max_spawn_depth": 1,
					"concurrency": 2
				}
			}
		}
	}`)

	t.Run("repo outside scope.repos", func(t *testing.T) {
		story := validStory("ENG-401")
		story.Repository = "acme/forbidden-repo"
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    &memoryLedger{},
			Tokens:    minter,
			Hatchet:   hatchet,
		})

		outcome, err := disp.DispatchStory(context.Background(), story)
		if !errors.Is(err, ErrPolicyDenied) || outcome.DenialReason != workclass.ReasonRepoOutOfScope {
			t.Fatalf("expected ReasonRepoOutOfScope, got outcome=%+v err=%v", outcome, err)
		}
		if minter.mintCount() != 0 || hatchet.count() != 0 {
			t.Fatalf("expected zero mints/triggers, got mint=%d trigger=%d", minter.mintCount(), hatchet.count())
		}
	})

	t.Run("unknown workclass", func(t *testing.T) {
		story := validStory("ENG-402")
		story.Repository = "acme/allowed-repo"
		story.WorkClassID = "does-not-exist"
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    &memoryLedger{},
			Tokens:    minter,
			Hatchet:   hatchet,
		})

		outcome, err := disp.DispatchStory(context.Background(), story)
		if !errors.Is(err, ErrPolicyDenied) || outcome.DenialReason != workclass.ReasonUnknownWorkClass {
			t.Fatalf("expected ReasonUnknownWorkClass, got outcome=%+v err=%v", outcome, err)
		}
		if minter.mintCount() != 0 || hatchet.count() != 0 {
			t.Fatalf("expected zero mints/triggers")
		}
	})

	t.Run("non-engineering workclass", func(t *testing.T) {
		story := validStory("ENG-403")
		story.Repository = "acme/allowed-repo"
		story.WorkClassID = workclass.PresetOpsTriage
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    &memoryLedger{},
			Tokens:    minter,
			Hatchet:   hatchet,
		})

		outcome, err := disp.DispatchStory(context.Background(), story)
		if !errors.Is(err, ErrPolicyDenied) || outcome.DenialReason != workclass.ReasonInvalidWorkClass {
			t.Fatalf("expected ReasonInvalidWorkClass, got outcome=%+v err=%v", outcome, err)
		}
	})

	t.Run("concurrency cap enforced across single tick", func(t *testing.T) {
		s1 := validStory("ENG-410")
		s1.Repository = "acme/allowed-repo"
		s2 := validStory("ENG-411")
		s2.Repository = "acme/allowed-repo"
		s3 := validStory("ENG-412")
		s3.Repository = "acme/allowed-repo"

		ledger := &memoryLedger{stories: []StoryRecord{s1, s2, s3}}
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    ledger,
			Tokens:    minter,
			Hatchet:   hatchet,
		})

		res, err := disp.Tick(context.Background())
		if err != nil {
			t.Fatalf("Tick: %v", err)
		}
		if res.Evaluated != 3 || res.Dispatched != 2 || res.Refused != 1 {
			t.Fatalf("expected 2 dispatched and 1 refused by concurrency=2, got %+v", res)
		}
		if res.Outcomes[2].DenialReason != workclass.ReasonConcurrencyExceeded {
			t.Fatalf("expected ReasonConcurrencyExceeded on 3rd story, got %+v", res.Outcomes[2])
		}
		if minter.mintCount() != 2 || hatchet.count() != 2 {
			t.Fatalf("expected 2 mints and 2 triggers, got mint=%d trigger=%d", minter.mintCount(), hatchet.count())
		}

		// Releasing one slot allows the 3rd story to dispatch.
		disp.ReleaseStory("ENG-410")
		outcome, err := disp.DispatchStory(context.Background(), s3)
		if err != nil || !outcome.Dispatched {
			t.Fatalf("expected s3 to dispatch after ReleaseStory, got outcome=%+v err=%v", outcome, err)
		}
	})

	t.Run("max open PRs and USD budget ceilings enforced via metrics", func(t *testing.T) {
		story := validStory("ENG-420")
		story.Repository = "acme/allowed-repo"
		metrics := &staticMetrics{
			metrics: map[string]WorkClassMetrics{
				workclass.PresetAutonomousFeature: {ActiveRuns: 0, OpenPRs: 3},
			},
		}
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    &memoryLedger{},
			Tokens:    minter,
			Hatchet:   hatchet,
			Metrics:   metrics,
		})

		outcome, err := disp.DispatchStory(context.Background(), story)
		if !errors.Is(err, ErrConcurrencyLimited) || outcome.DenialReason != workclass.ReasonOpenPRsExceeded {
			t.Fatalf("expected ReasonOpenPRsExceeded, got outcome=%+v err=%v", outcome, err)
		}

		// Exceeding USD budget also fails closed.
		metrics.metrics[workclass.PresetAutonomousFeature] = WorkClassMetrics{ActiveRuns: 0, OpenPRs: 0, SpentUSD: 9.5}
		story.EstimatedUSD = 1.0
		outcome, err = disp.DispatchStory(context.Background(), story)
		if !errors.Is(err, ErrPolicyDenied) || outcome.DenialReason != workclass.ReasonBudgetExceeded {
			t.Fatalf("expected ReasonBudgetExceeded, got outcome=%+v err=%v", outcome, err)
		}

		// Metrics provider error fails closed.
		metrics.err = errors.New("db unreachable")
		if _, err := disp.DispatchStory(context.Background(), story); !errors.Is(err, ErrPolicyDenied) {
			t.Fatalf("expected ErrPolicyDenied when metrics unavailable, got %v", err)
		}
		if minter.mintCount() != 0 || hatchet.count() != 0 {
			t.Fatalf("expected zero mints/triggers on metrics/budget refusals")
		}
	})

	t.Run("unsatisfied dependencies fail closed", func(t *testing.T) {
		story := validStory("ENG-430")
		story.Repository = "acme/allowed-repo"
		notMet := false
		story.DependenciesMet = &notMet
		minter := newSpyTokenMinter(t)
		hatchet := &spyHatchetTrigger{}
		disp, _ := New(Config{
			DeployEnv: "prod",
			Catalog:   cat,
			Ledger:    &memoryLedger{},
			Tokens:    minter,
			Hatchet:   hatchet,
		})
		if _, err := disp.DispatchStory(context.Background(), story); !errors.Is(err, ErrDependenciesUnmet) {
			t.Fatalf("expected ErrDependenciesUnmet, got %v", err)
		}
	})
}

func TestDispatchStory_HatchetTriggerFailureRevokesMintedToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("hatchet engine overloaded: hatchet-secret-token"))
	}))
	defer srv.Close()

	hatchetClient, err := NewHTTPHatchetTrigger(HTTPHatchetConfig{
		BaseURL:    srv.URL,
		Tenant:     "tenant-main",
		Token:      "hatchet-secret-token",
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPHatchetTrigger: %v", err)
	}

	story := validStory("ENG-500")
	ledger := &memoryLedger{stories: []StoryRecord{story}}
	minter := newSpyTokenMinter(t)

	disp, err := New(Config{
		DeployEnv: "prod",
		Catalog:   mustPresets(t),
		Ledger:    ledger,
		Tokens:    minter,
		Hatchet:   hatchetClient,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	outcome, err := disp.DispatchStory(context.Background(), story)
	if !errors.Is(err, ErrTriggerFailed) {
		t.Fatalf("expected ErrTriggerFailed, got outcome=%+v err=%v", outcome, err)
	}
	if strings.Contains(err.Error(), "hatchet-secret-token") {
		t.Fatalf("hatchet error leaked raw bearer token: %v", err)
	}
	if minter.mintCount() != 1 {
		t.Fatalf("expected 1 token mint attempt, got %d", minter.mintCount())
	}
	mintedTok := minter.mintedToks[0]
	if len(minter.revokeReqs) != 1 || minter.revokeReqs[0].Token != mintedTok {
		t.Fatalf("expected minted token to be revoked immediately, got revokeReqs=%+v", minter.revokeReqs)
	}

	// Introspecting the minted token MUST return nil (no orphan token leaked).
	grant, ierr := minter.svc.Introspect(context.Background(), mintedTok)
	if ierr != nil || grant != nil {
		t.Fatalf("expected revoked token to introspect as nil, got grant=%+v err=%v", grant, ierr)
	}
	if disp.InFlightCount() != 0 {
		t.Fatalf("expected in-flight slot released after trigger failure, got %d", disp.InFlightCount())
	}
	if len(ledger.dispatched) != 0 {
		t.Fatalf("expected 0 MarkDispatched calls after trigger failure")
	}
	if len(ledger.failures) != 1 {
		t.Fatalf("expected RecordDispatchFailure called once, got %d", len(ledger.failures))
	}
}

func TestDispatcher_SingleFlightTickPerStoryDedupAndGracefulRun(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})

	story := validStory("ENG-600")
	var once sync.Once
	ledger := &memoryLedger{
		stories: []StoryRecord{story},
		listHook: func(_ context.Context) {
			once.Do(func() {
				close(entered)
				<-release
			})
		},
	}
	minter := newSpyTokenMinter(t)
	hatchet := &spyHatchetTrigger{}

	disp, err := New(Config{
		DeployEnv:    "prod",
		Catalog:      mustPresets(t),
		Ledger:       ledger,
		Tokens:       minter,
		Hatchet:      hatchet,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Start first tick; while it is blocked in ListDispatchable, a second tick
	// MUST return immediately with Skipped=true (single-flight).
	var firstRes TickResult
	var firstErr error
	var wg sync.WaitGroup
	wg.Go(func() {
		firstRes, firstErr = disp.Tick(context.Background())
	})

	<-entered
	secondRes, secondErr := disp.Tick(context.Background())
	if secondErr != nil || !secondRes.Skipped {
		t.Fatalf("expected concurrent tick to be skipped, got res=%+v err=%v", secondRes, secondErr)
	}

	close(release)
	wg.Wait()
	if firstErr != nil || firstRes.Dispatched != 1 {
		t.Fatalf("expected first tick to dispatch 1 story, got res=%+v err=%v", firstRes, firstErr)
	}

	// Concurrent direct dispatches of the same story ID are deduplicated safely under -race.
	story2 := validStory("ENG-601")
	var dispatched atomic.Int32
	var dedupWG sync.WaitGroup
	for range 8 {
		dedupWG.Go(func() {
			out, derr := disp.DispatchStory(context.Background(), story2)
			if derr == nil && out.Dispatched {
				dispatched.Add(1)
			}
		})
	}
	dedupWG.Wait()
	if got := dispatched.Load(); got != 1 {
		t.Fatalf("expected exactly 1 dispatch for ENG-601 across 8 goroutines, got %d", got)
	}

	// Run cancels gracefully when context is canceled.
	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- disp.Run(runCtx)
	}()
	time.Sleep(25 * time.Millisecond)
	cancel()
	select {
	case rerr := <-runDone:
		if rerr != nil {
			t.Fatalf("Run returned unexpected error on cancel: %v", rerr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit promptly on context cancellation")
	}
}
