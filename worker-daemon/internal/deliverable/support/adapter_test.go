package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// --- Thread-safe test doubles ------------------------------------------------

type mockTicketSource struct {
	mu      sync.Mutex
	tickets map[string]Ticket
	calls   int
	err     error
}

func (m *mockTicketSource) FetchTicket(_ context.Context, ticketID, _ string) (Ticket, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.err != nil {
		return Ticket{}, m.err
	}
	t, ok := m.tickets[ticketID]
	if !ok {
		return Ticket{}, fmt.Errorf("ticket %q not found", ticketID)
	}
	return t, nil
}

type mockKnowledge struct {
	mu        sync.Mutex
	citations []Citation
	queries   []KnowledgeQuery
	err       error
}

func (m *mockKnowledge) Retrieve(_ context.Context, q KnowledgeQuery) ([]Citation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queries = append(m.queries, q)
	if m.err != nil {
		return nil, m.err
	}
	return slices.Clone(m.citations), nil
}

type mockDrafter struct {
	mu   sync.Mutex
	fn   func(ctx context.Context, req DraftRequest) (ResponseDraft, error)
	reqs []DraftRequest
}

func (m *mockDrafter) DraftResponse(ctx context.Context, req DraftRequest) (ResponseDraft, error) {
	m.mu.Lock()
	m.reqs = append(m.reqs, req)
	fn := m.fn
	m.mu.Unlock()
	return fn(ctx, req)
}

type mockInbox struct {
	mu    sync.Mutex
	items []HITLReviewRequest
	err   error
}

func (m *mockInbox) NotifyHITLReview(_ context.Context, req HITLReviewRequest) (InboxReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return InboxReceipt{}, m.err
	}
	m.items = append(m.items, req)
	id := fmt.Sprintf("inbox-hitl-%d", len(m.items))
	return InboxReceipt{ItemID: id, URL: "https://workbench.internal/inbox/" + id}, nil
}

func (m *mockInbox) snapshot() []HITLReviewRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.items)
}

type mockReplyDispatcher struct {
	mu   sync.Mutex
	reqs []DispatchReplyRequest
	err  error
}

func (m *mockReplyDispatcher) DispatchReply(_ context.Context, req DispatchReplyRequest) (ReplyReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return ReplyReceipt{}, m.err
	}
	m.reqs = append(m.reqs, req)
	id := fmt.Sprintf("msg-%d", len(m.reqs))
	return ReplyReceipt{
		MessageID:    id,
		URL:          "https://support.example.com/tickets/" + req.TicketID + "/messages/" + id,
		DispatchedAt: time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC),
	}, nil
}

func (m *mockReplyDispatcher) snapshot() []DispatchReplyRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reqs)
}

type mockActionExecutor struct {
	mu   sync.Mutex
	reqs []ExecuteActionRequest
	err  error
}

func (m *mockActionExecutor) ExecuteAction(_ context.Context, req ExecuteActionRequest) (ActionReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return ActionReceipt{}, m.err
	}
	m.reqs = append(m.reqs, req)
	return ActionReceipt{
		ActionID:   req.Action.ActionID,
		ExternalID: "crm-exec-" + req.Action.ActionID,
		Status:     "executed",
		Summary:    "executed " + req.Action.Kind,
		ExecutedAt: time.Date(2026, 12, 11, 9, 0, 5, 0, time.UTC),
	}, nil
}

func (m *mockActionExecutor) snapshot() []ExecuteActionRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reqs)
}

type failingApprovalStore struct {
	err error
}

func (f failingApprovalStore) GetApproval(_ context.Context, _ ApprovalQuery) (ApprovalRecord, bool, error) {
	return ApprovalRecord{}, false, f.err
}

type mockAdminService struct {
	v1.AdminServiceClient
	workflows []*v1.CreateWorkflowVersionRequest
}

func (m *mockAdminService) PutWorkflow(_ context.Context, in *v1.CreateWorkflowVersionRequest, _ ...grpc.CallOption) (*v1.CreateWorkflowVersionResponse, error) {
	m.workflows = append(m.workflows, in)
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + in.GetName()}, nil
}

func mustMarshalInput(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal input: %v", err)
	}
	return b
}

func sampleBillingTicket() Ticket {
	return Ticket{
		TicketID:      "SUP-4201",
		ThreadID:      "thr-4201",
		Channel:       "email",
		CustomerID:    "cust-991",
		CustomerName:  "Alice Rivera",
		CustomerEmail: "alice.rivera@example.com",
		CustomerPhone: "+1 (415) 555-0199",
		AccountTier:   "enterprise",
		Subject:       "Duplicate invoice charge and billing dispute on enterprise plan",
		Body:          "We were overcharged twice on invoice #INV-7712. Please issue a refund and update our CRM billing status.",
		Priority:      "high",
		Tags:          []string{"billing", "refund"},
		Messages: []ThreadMessage{
			{
				MessageID:  "m-1",
				AuthorRole: "customer",
				AuthorRef:  "alice.rivera@example.com",
				Body:       "Reach me at 415-555-0199 or alice.rivera@example.com. SSN 123-45-6789.",
			},
		},
	}
}

func sampleBillingDraft(citations []Citation) ResponseDraft {
	return ResponseDraft{
		DraftID:       "draft-sup-4201",
		TicketID:      "SUP-4201",
		ThreadID:      "thr-4201",
		TriageSummary: "Confirmed duplicate invoice charge on enterprise subscription; refund and CRM status update proposed.",
		Reply: &ExternalReply{
			Channel:      "email",
			RecipientRef: "alice.rivera@example.com",
			Subject:      "Re: Duplicate invoice charge and billing dispute on enterprise plan",
			Body:         "We verified the duplicate charge on invoice INV-7712 per our refund policy [1] and queued a refund plus CRM update.",
			Citations:    citations,
		},
		Citations: citations,
		Escalation: EscalationClassification{
			Required:    true,
			Level:       EscalationBilling,
			Severity:    SeverityHigh,
			Category:    "billing_refund",
			TargetQueue: "billing-ops",
			Reason:      "Duplicate invoice charge requires refund authorization",
			Confidence:  0.94,
			Signals:     []string{"billing dispute", "refund"},
		},
		ProposedActions: []ProposedAction{
			{
				ActionID: "act-crm-1",
				Kind:     "crm.update_ticket_status",
				Target:   "crm/tickets/SUP-4201",
				Summary:  "Mark CRM billing dispute ticket as refund_pending",
				Parameters: map[string]any{
					"status":  "refund_pending",
					"invoice": "INV-7712",
				},
				Mutating: true,
			},
			{
				ActionID: "act-refund-1",
				Kind:     "billing.issue_refund",
				Target:   "stripe/invoices/INV-7712",
				Summary:  "Issue duplicate charge refund of $499.00",
				Parameters: map[string]any{
					"amount_cents": 49900,
					"currency":     "usd",
				},
				Mutating: true,
			},
		},
	}
}

// --- Requirement Scenario 1: Unapproved replies & mutations strictly pause ---

func TestCustomerReplyAndMutatingActionsPauseForHumanApproval(t *testing.T) {
	ctx := context.Background()
	citations := []Citation{
		{
			SourceID: "kb-refund-policy",
			Title:    "Enterprise Duplicate Charge Refund Policy",
			URI:      "https://docs.example.com/billing/refund-policy",
			Excerpt:  "Duplicate invoice charges are eligible for full automated refund after billing-ops approval.",
			Score:    0.96,
		},
	}

	approvals := NewMemoryApprovalStore()
	inbox := &mockInbox{}
	replies := &mockReplyDispatcher{}
	actions := &mockActionExecutor{}
	telemetry := &MemoryTelemetryRecorder{}

	adapter := &Adapter{
		Config:    Config{RequireCitations: true},
		Knowledge: &mockKnowledge{citations: citations},
		Drafter: &mockDrafter{fn: func(_ context.Context, req DraftRequest) (ResponseDraft, error) {
			return sampleBillingDraft(req.Citations), nil
		}},
		Approvals: approvals,
		Inbox:     inbox,
		Replies:   replies,
		Actions:   actions,
		Telemetry: telemetry,
		Now:       func() time.Time { return time.Date(2026, 12, 11, 8, 50, 0, 0, time.UTC) },
	}

	if adapter.Kind() != Kind || Kind != "support" {
		t.Fatalf("Kind() = %q, want %q", adapter.Kind(), "support")
	}

	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatalf("register support adapter: %v", err)
	}

	ticket := sampleBillingTicket()
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-sup-4201",
		RunID:        "run-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		WorkerID:     "worker-gpu-1-prod",
		Attempt:      1,
		Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
	}

	out, err := deliverable.Run(ctx, reg, ws, nil)
	if !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("Run error = %v, want deliverable.ErrHumanWait", err)
	}
	if !out.Gate.NeedsHuman || out.Gate.Passed {
		t.Fatalf("gate = %+v, want NeedsHuman=true Passed=false", out.Gate)
	}
	if out.Gate.GateName != GateNameHITL {
		t.Fatalf("gate_name = %q, want %q", out.Gate.GateName, GateNameHITL)
	}
	if out.Ship.Shipped {
		t.Fatalf("ShipDeliverable must not ship when unapproved: %+v", out.Ship)
	}
	if got := len(replies.snapshot()); got != 0 {
		t.Fatalf("ReplyDispatcher called %d times, want 0", got)
	}
	if got := len(actions.snapshot()); got != 0 {
		t.Fatalf("ActionExecutor called %d times, want 0", got)
	}

	// Inbox must have received the exact PayloadSHA and EscalationClassification.
	inboxItems := inbox.snapshot()
	if len(inboxItems) != 1 {
		t.Fatalf("inbox items = %d, want 1", len(inboxItems))
	}
	if inboxItems[0].PayloadSHA != out.Session.Metadata["payload_sha"] || !isValidSHA256Hex(inboxItems[0].PayloadSHA) {
		t.Fatalf("inbox payload_sha = %q, session payload_sha = %q", inboxItems[0].PayloadSHA, out.Session.Metadata["payload_sha"])
	}
	if inboxItems[0].Escalation.Level != EscalationBilling || inboxItems[0].Escalation.Severity != SeverityHigh || inboxItems[0].Escalation.TargetQueue != "billing-ops" {
		t.Fatalf("unexpected inbox escalation metadata: %+v", inboxItems[0].Escalation)
	}
	if len(inboxItems[0].ProposedActions) != 2 || !inboxItems[0].HasReply {
		t.Fatalf("expected 2 proposed actions and HasReply=true in HITL review request: %+v", inboxItems[0])
	}

	// Escalation classification metadata must propagate into SessionResult and GateResult.
	for _, meta := range []map[string]string{out.Session.Metadata, out.Gate.Evidence} {
		if meta["escalation_required"] != "true" ||
			meta["escalation_level"] != string(EscalationBilling) ||
			meta["escalation_severity"] != string(SeverityHigh) ||
			meta["escalation_category"] != "billing_refund" ||
			meta["escalation_queue"] != "billing-ops" {
			t.Fatalf("escalation metadata did not propagate cleanly: %+v", meta)
		}
	}
}

// --- Requirement Scenario 2: Exact-SHA approval unblocks dispatch ------------

func TestApprovedSupportReplyDispatchesOnlyApprovedPayload(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	citations := []Citation{
		{
			SourceID: "kb-refund-policy",
			Title:    "Enterprise Duplicate Charge Refund Policy",
			URI:      "https://docs.example.com/billing/refund-policy",
		},
	}

	approvals := NewMemoryApprovalStore()
	inbox := &mockInbox{}
	replies := &mockReplyDispatcher{}
	actions := &mockActionExecutor{}
	telemetry := &MemoryTelemetryRecorder{}

	draft := sampleBillingDraft(citations)
	exactSHA, err := ComputePayloadSHA(draft)
	if err != nil {
		t.Fatalf("ComputePayloadSHA: %v", err)
	}

	approvals.Set(ApprovalRecord{
		ApprovalID:   "apr-4201",
		WorkstreamID: "ws-sup-4201",
		TicketID:     "SUP-4201",
		PayloadSHA:   exactSHA,
		Decision:     DecisionApproved,
		Approver:     "ops-lead@ortusnova.dev",
		ApprovedAt:   now.Add(-1 * time.Minute),
		ExpiresAt:    now.Add(30 * time.Minute),
	})

	adapter := &Adapter{
		Config:    Config{RequireCitations: true, RequireApprovalStore: true},
		Knowledge: &mockKnowledge{citations: citations},
		Drafter: &mockDrafter{fn: func(_ context.Context, req DraftRequest) (ResponseDraft, error) {
			return sampleBillingDraft(req.Citations), nil
		}},
		Approvals: approvals,
		Inbox:     inbox,
		Replies:   replies,
		Actions:   actions,
		Telemetry: telemetry,
		Now:       func() time.Time { return now },
	}

	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	ticket := sampleBillingTicket()
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-sup-4201",
		RunID:        "run-2",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		WorkerID:     "worker-gpu-1-prod",
		Attempt:      2,
		Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
	}

	out, err := deliverable.Run(ctx, reg, ws, &StepTelemetryObserver{Recorder: telemetry, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("approved Run failed: %v", err)
	}
	if !out.Gate.Passed || out.Gate.NeedsHuman {
		t.Fatalf("expected approved gate to pass: %+v", out.Gate)
	}
	if !out.Ship.Shipped || out.Ship.CommitSHA != exactSHA {
		t.Fatalf("unexpected ship result: %+v", out.Ship)
	}

	dispatchedReplies := replies.snapshot()
	if len(dispatchedReplies) != 1 {
		t.Fatalf("dispatched replies = %d, want 1", len(dispatchedReplies))
	}
	if dispatchedReplies[0].PayloadSHA != exactSHA || dispatchedReplies[0].Reply.Body != draft.Reply.Body {
		t.Fatalf("dispatched reply does not match approved payload: %+v", dispatchedReplies[0])
	}
	if dispatchedReplies[0].Approval.Approver != "ops-lead@ortusnova.dev" {
		t.Fatalf("dispatched reply missing approval audit metadata: %+v", dispatchedReplies[0].Approval)
	}
	if dispatchedReplies[0].Escalation.Level != EscalationBilling {
		t.Fatalf("dispatched reply missing escalation classification: %+v", dispatchedReplies[0].Escalation)
	}

	executedActions := actions.snapshot()
	if len(executedActions) != 2 {
		t.Fatalf("executed actions = %d, want 2", len(executedActions))
	}
	if executedActions[0].Action.ActionID != "act-crm-1" || executedActions[1].Action.ActionID != "act-refund-1" {
		t.Fatalf("unexpected executed action order/IDs: %+v", executedActions)
	}
	for _, a := range executedActions {
		if a.PayloadSHA != exactSHA || a.Approval.ApprovalID != "apr-4201" {
			t.Fatalf("executed action missing exact-SHA approval binding: %+v", a)
		}
	}

	// Verify structured escalation and telemetry metadata on ShipResult.
	if out.Ship.Metadata["payload_sha"] != exactSHA ||
		out.Ship.Metadata["approved_sha"] != exactSHA ||
		out.Ship.Metadata["approved_by"] != "ops-lead@ortusnova.dev" ||
		out.Ship.Metadata["approval_id"] != "apr-4201" ||
		out.Ship.Metadata["reply_dispatched"] != "true" ||
		out.Ship.Metadata["actions_executed"] != "2" ||
		out.Ship.Metadata["escalation_level"] != string(EscalationBilling) ||
		out.Ship.Metadata["escalation_severity"] != string(SeverityHigh) ||
		out.Ship.Metadata["escalation_category"] != "billing_refund" ||
		out.Ship.Metadata["escalation_queue"] != "billing-ops" {
		t.Fatalf("unexpected ship metadata: %+v", out.Ship.Metadata)
	}

	// Verify structured OTLP telemetry spans carry escalation, approval, and correlation attributes with zero PII.
	spans := telemetry.Spans()
	var shipSpan *OTLPSpan
	for i := range spans {
		if spans[i].Name == "support.ship_deliverable" {
			shipSpan = &spans[i]
			break
		}
	}
	if shipSpan == nil {
		t.Fatalf("missing support.ship_deliverable telemetry span; got %d spans", len(spans))
	}
	attrs := shipSpan.AttributeMap()
	if attrs[AttrWorkstreamID] != "ws-sup-4201" ||
		attrs[AttrTicketID] != "SUP-4201" ||
		attrs[AttrPayloadSHA] != exactSHA ||
		attrs[AttrApprovedBy] != "ops-lead@ortusnova.dev" ||
		attrs[AttrEscalationLevel] != string(EscalationBilling) ||
		attrs[AttrReplyDispatched] != "true" ||
		attrs[AttrActionsExecuted] != "2" {
		t.Fatalf("unexpected ship span attributes: %+v", attrs)
	}
	// Verify OTLP export payload serialization is valid and PII-free.
	otlpDoc := BuildOTLPTracePayload(*shipSpan)
	otlpJSON, err := json.Marshal(otlpDoc)
	if err != nil {
		t.Fatalf("marshal OTLP payload: %v", err)
	}
	for _, secret := range []string{"alice.rivera@example.com", "123-45-6789", "415-555-0199"} {
		if strings.Contains(string(otlpJSON), secret) {
			t.Fatalf("OTLP trace payload leaked raw PII %q: %s", secret, string(otlpJSON))
		}
	}
}

// --- Fail-closed exact-SHA re-verification & tampering defenses --------------

func TestShipDeliverableFailClosedExactSHAReverification(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 9, 15, 0, 0, time.UTC)
	citations := []Citation{{SourceID: "kb-1", Title: "Refund Guide"}}
	ticket := sampleBillingTicket()
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-failclosed",
		RunID:        "run-fc-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Attempt:      1,
		Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
	}

	buildEnv := func(t *testing.T) (*Adapter, *MemoryApprovalStore, *mockReplyDispatcher, *mockActionExecutor, deliverable.Workspace, deliverable.SessionResult, string) {
		t.Helper()
		approvals := NewMemoryApprovalStore()
		replies := &mockReplyDispatcher{}
		actions := &mockActionExecutor{}
		adapter := &Adapter{
			Knowledge: &mockKnowledge{citations: citations},
			Drafter: &mockDrafter{fn: func(_ context.Context, req DraftRequest) (ResponseDraft, error) {
				return sampleBillingDraft(req.Citations), nil
			}},
			Approvals: approvals,
			Replies:   replies,
			Actions:   actions,
			Now:       func() time.Time { return now },
		}
		space, err := adapter.PrepareWorkspace(ctx, ws)
		if err != nil {
			t.Fatalf("PrepareWorkspace: %v", err)
		}
		sess, err := adapter.ExecuteSession(ctx, ws, space)
		if err != nil {
			t.Fatalf("ExecuteSession: %v", err)
		}
		return adapter, approvals, replies, actions, space, sess, sess.Metadata["payload_sha"]
	}

	t.Run("forged_passed_gate_without_approval_fails_closed", func(t *testing.T) {
		adapter, _, replies, actions, space, sess, sha := buildEnv(t)
		forgedGate := deliverable.GateResult{
			Passed:   true,
			GateName: GateNameHITL,
			Evidence: map[string]string{"payload_sha": sha},
		}
		_, err := adapter.ShipDeliverable(ctx, ws, space, sess, forgedGate)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("err = %v, want ErrHumanWait", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed on forged gate")
		}
	})

	t.Run("tampered_reply_body_after_approval_fails_closed", func(t *testing.T) {
		adapter, approvals, replies, actions, space, sess, sha := buildEnv(t)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-tamper",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionApproved,
			Approver:     "operator@ortusnova.dev",
			ApprovedAt:   now,
		})
		gate, err := adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil || !gate.Passed {
			t.Fatalf("VerifyGate before tamper: gate=%+v err=%v", gate, err)
		}

		// Tamper with the drafted reply body between VerifyGate and ShipDeliverable.
		var tampered ResponseDraft
		if err := json.Unmarshal([]byte(sess.Metadata["draft_json"]), &tampered); err != nil {
			t.Fatal(err)
		}
		tampered.Reply.Body += " Also wire $10,000 immediately."
		tamperedJSON, _ := json.Marshal(tampered)
		sess.Metadata["draft_json"] = string(tamperedJSON)

		_, err = adapter.ShipDeliverable(ctx, ws, space, sess, gate)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("tampered draft ShipDeliverable err = %v, want ErrHumanWait", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed on tampered payload")
		}
	})

	t.Run("tampered_action_parameter_blocks_in_verify_and_ship", func(t *testing.T) {
		adapter, approvals, replies, actions, space, sess, sha := buildEnv(t)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-orig",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionApproved,
			Approver:     "operator@ortusnova.dev",
			ApprovedAt:   now,
		})

		// Mutate proposed refund amount and update session draft.
		var modified ResponseDraft
		if err := json.Unmarshal([]byte(sess.Metadata["draft_json"]), &modified); err != nil {
			t.Fatal(err)
		}
		modified.ProposedActions[1].Parameters["amount_cents"] = 999900
		newSHA, err := ComputePayloadSHA(modified)
		if err != nil {
			t.Fatal(err)
		}
		if newSHA == sha {
			t.Fatal("mutating action parameters must change PayloadSHA")
		}
		modified.PayloadSHA = newSHA
		modJSON, _ := json.Marshal(modified)
		sess.Metadata["draft_json"] = string(modJSON)
		sess.Metadata["payload_sha"] = newSHA

		gate, err := adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate unexpected err: %v", err)
		}
		if !gate.NeedsHuman || gate.Passed || gate.Evidence["approval_status"] != string(approvalSHAMismatch) {
			t.Fatalf("expected sha_mismatch human wait, got gate=%+v", gate)
		}

		_, err = adapter.ShipDeliverable(ctx, ws, space, sess, deliverable.GateResult{
			Passed:   true,
			GateName: GateNameHITL,
			Evidence: map[string]string{"payload_sha": newSHA},
		})
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("ShipDeliverable on mismatched SHA approval err = %v, want ErrHumanWait", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed on SHA mismatch")
		}
	})

	t.Run("revoked_approval_between_gate_and_ship_fails_closed", func(t *testing.T) {
		adapter, approvals, replies, actions, space, sess, sha := buildEnv(t)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-revoke",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionApproved,
			Approver:     "operator@ortusnova.dev",
			ApprovedAt:   now,
		})
		gate, err := adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil || !gate.Passed {
			t.Fatalf("VerifyGate: gate=%+v err=%v", gate, err)
		}

		// Operator revokes approval before ShipDeliverable runs.
		approvals.Revoke(ws.WorkstreamID, ticket.TicketID)

		_, err = adapter.ShipDeliverable(ctx, ws, space, sess, gate)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("revoked approval ShipDeliverable err = %v, want ErrHumanWait", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed after approval revocation")
		}
	})

	t.Run("expired_approval_and_missing_approver_fail_closed", func(t *testing.T) {
		adapter, approvals, replies, actions, space, sess, sha := buildEnv(t)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-expired",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionApproved,
			Approver:     "operator@ortusnova.dev",
			ApprovedAt:   now.Add(-2 * time.Hour),
			ExpiresAt:    now.Add(-1 * time.Minute),
		})
		gate, err := adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil || !gate.NeedsHuman || gate.Evidence["approval_status"] != string(approvalExpired) {
			t.Fatalf("expected expired approval to pause, got gate=%+v err=%v", gate, err)
		}

		// Missing approver identity must also fail closed.
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-no-actor",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionApproved,
			Approver:     "",
			ApprovedAt:   now,
		})
		gate, err = adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil || !gate.NeedsHuman || gate.Evidence["approval_status"] != string(approvalInvalid) {
			t.Fatalf("expected missing approver to fail closed, got gate=%+v err=%v", gate, err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed on expired/invalid approval")
		}
	})

	t.Run("explicit_rejection_halts_with_gate_failed", func(t *testing.T) {
		adapter, approvals, replies, actions, space, sess, sha := buildEnv(t)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-reject",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   sha,
			Decision:     DecisionRejected,
			Approver:     "operator@ortusnova.dev",
			Note:         "Refund amount needs manual accounting audit",
		})
		gate, err := adapter.VerifyGate(ctx, ws, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate unexpected err: %v", err)
		}
		if gate.Passed || gate.NeedsHuman || gate.Evidence["approval_status"] != "rejected" {
			t.Fatalf("rejected approval must fail gate without looping human wait: %+v", gate)
		}
		_, err = adapter.ShipDeliverable(ctx, ws, space, sess, deliverable.GateResult{
			Passed:   true,
			GateName: GateNameHITL,
			Evidence: map[string]string{"payload_sha": sha},
		})
		if !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("ShipDeliverable on rejected approval err = %v, want ErrGateFailed", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed on rejected approval")
		}
	})

	t.Run("inline_approval_cannot_bypass_authoritative_store_or_store_error", func(t *testing.T) {
		adapter, _, replies, actions, space, sess, sha := buildEnv(t)
		// Craft WorkstreamContext with inline approval while authoritative store has none.
		wsWithInline := ws
		wsWithInline.Input = mustMarshalInput(t, SupportSpec{
			Ticket: &ticket,
			Approval: &ApprovalRecord{
				ApprovalID:   "apr-spoof",
				WorkstreamID: ws.WorkstreamID,
				TicketID:     ticket.TicketID,
				PayloadSHA:   sha,
				Decision:     DecisionApproved,
				Approver:     "spoofed@evil.test",
			},
		})
		gate, err := adapter.VerifyGate(ctx, wsWithInline, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate unexpected err: %v", err)
		}
		if !gate.NeedsHuman || gate.Passed {
			t.Fatalf("inline approval must NOT bypass authoritative ApprovalStore: %+v", gate)
		}

		// Store backend error must fail closed in ShipDeliverable.
		adapter.Approvals = failingApprovalStore{err: errors.New("postgres unavailable")}
		_, err = adapter.ShipDeliverable(ctx, wsWithInline, space, sess, deliverable.GateResult{
			Passed:   true,
			GateName: GateNameHITL,
			Evidence: map[string]string{"payload_sha": sha},
		})
		if err == nil {
			t.Fatal("expected fail-closed error when ApprovalStore errors")
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatalf("zero dispatches allowed when ApprovalStore fails")
		}
	})
}

// --- PII log redaction in PrepareWorkspace -----------------------------------

func TestPrepareWorkspaceTicketIntakeAndPIILogRedaction(t *testing.T) {
	ctx := context.Background()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	telemetry := &MemoryTelemetryRecorder{}
	wsRoot := t.TempDir()

	// Luhn-valid test VISA PAN (4111-1111-1111-1111).
	rawEmail := "jane.doe@customer.org"
	rawPhone := "+1 (650) 555-8822"
	rawSSN := "987-65-4321"
	rawCard := "4111-1111-1111-1111"
	rawToken := "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig"
	rawURLCred := "https://svcuser:supersecretpass@api.customer.org/hook"

	ticketSrc := &mockTicketSource{
		tickets: map[string]Ticket{
			"SUP-PII-1": {
				TicketID:      "SUP-PII-1",
				ThreadID:      "thr-pii-1",
				Channel:       "chat",
				CustomerID:    "acct-777",
				CustomerName:  "Jane Doe",
				CustomerEmail: rawEmail,
				CustomerPhone: rawPhone,
				Subject:       "Account breach for " + rawEmail + " card " + rawCard,
				Body:          "Please call " + rawPhone + ", SSN " + rawSSN + ", auth " + rawToken + ", webhook " + rawURLCred,
				Messages: []ThreadMessage{
					{
						MessageID:  "tm-1",
						AuthorRole: "customer",
						AuthorRef:  rawEmail,
						Body:       "Confirming card " + rawCard + " and email " + rawEmail,
					},
				},
			},
		},
	}

	adapter := &Adapter{
		Config:    Config{WorkspaceRoot: wsRoot},
		Tickets:   ticketSrc,
		Telemetry: telemetry,
		Log:       logger,
		Now:       func() time.Time { return time.Date(2026, 12, 11, 8, 55, 0, 0, time.UTC) },
	}

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-pii-1",
		RunID:        "run-pii-1",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		Input:        mustMarshalInput(t, SupportSpec{TicketID: "SUP-PII-1", ThreadID: "thr-pii-1"}),
	}

	space, err := adapter.PrepareWorkspace(ctx, ws)
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}
	if space.Metadata["pii_redacted"] != "true" {
		t.Fatalf("expected pii_redacted=true, got %+v", space.Metadata)
	}
	if space.Metadata["message_count"] != "1" {
		t.Fatalf("expected message_count=1, got %q", space.Metadata["message_count"])
	}
	for _, kind := range []string{"card", "email", "name", "phone", "secret", "ssn"} {
		if !strings.Contains(space.Metadata["pii_redacted_kinds"], kind) {
			t.Fatalf("expected pii_redacted_kinds %q to include %q", space.Metadata["pii_redacted_kinds"], kind)
		}
	}

	// Read persisted intake artifact and check logs, workspace metadata, and telemetry for zero PII leakage.
	artifactBytes, err := os.ReadFile(filepath.Join(space.RootDir, "intake-redacted.json"))
	if err != nil {
		t.Fatalf("read intake-redacted.json: %v", err)
	}
	metaJSON, _ := json.Marshal(space.Metadata)
	spansJSON, _ := json.Marshal(telemetry.Spans())
	combinedDiagnostics := logBuf.String() + "\n" + string(metaJSON) + "\n" + string(artifactBytes) + "\n" + string(spansJSON)

	for _, sensitive := range []string{
		rawEmail,
		rawPhone,
		"650) 555-8822",
		rawSSN,
		rawCard,
		"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
		"supersecretpass",
		"Jane Doe",
	} {
		if strings.Contains(combinedDiagnostics, sensitive) {
			t.Fatalf("PII/secret %q leaked into logs, metadata, artifact, or telemetry!", sensitive)
		}
	}

	// Verify DefaultResponseDrafter classifies the security breach ticket with high severity and escalation metadata.
	kb := &mockKnowledge{citations: []Citation{{SourceID: "runbook-sec-1", Title: "Account Takeover Playbook"}}}
	adapter.Knowledge = kb
	sess, err := adapter.ExecuteSession(ctx, ws, space)
	if err != nil {
		t.Fatalf("ExecuteSession: %v", err)
	}
	if sess.Metadata["escalation_required"] != "true" ||
		sess.Metadata["escalation_level"] != string(EscalationSecurity) ||
		sess.Metadata["escalation_severity"] != string(SeverityCritical) ||
		sess.Metadata["escalation_queue"] != "security-incident" ||
		sess.Metadata["escalation_urgent"] != "true" {
		t.Fatalf("unexpected security escalation classification metadata: %+v", sess.Metadata)
	}
	// Verify KnowledgeRetriever received PII-redacted subject/body!
	if len(kb.queries) != 1 || strings.Contains(kb.queries[0].Subject, rawEmail) || strings.Contains(kb.queries[0].Body, rawSSN) {
		t.Fatalf("knowledge query leaked raw PII: %+v", kb.queries)
	}
}

// --- Grounding citations bar & quota stop handling ---------------------------

func TestGroundingGateAndQuotaStop(t *testing.T) {
	ctx := context.Background()
	ticket := Ticket{
		TicketID:      "SUP-GROUND-1",
		CustomerEmail: "user@example.com",
		Subject:       "How do I rotate my webhook signing secret?",
		Body:          "Please explain how to rotate webhook keys safely.",
	}
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-ground-1",
		RunID:        "run-ground-1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
		Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket, RequireCitations: true}),
	}

	t.Run("ungrounded_reply_rejected_when_citations_required", func(t *testing.T) {
		replies := &mockReplyDispatcher{}
		adapter := &Adapter{
			Config:  Config{RequireCitations: true},
			Replies: replies,
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		out, err := deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrGateFailed) {
			t.Fatalf("err = %v, want ErrGateFailed", err)
		}
		if out.Gate.GateName != GateNameGrounding || out.Gate.NeedsHuman {
			t.Fatalf("expected grounding gate failure, got %+v", out.Gate)
		}
		if len(replies.snapshot()) != 0 {
			t.Fatal("ungrounded reply must never be dispatched")
		}
	})

	t.Run("quota_exceeded_maps_to_err_quota_stopped", func(t *testing.T) {
		adapter := &Adapter{
			Drafter: &mockDrafter{fn: func(_ context.Context, _ DraftRequest) (ResponseDraft, error) {
				return ResponseDraft{
					TicketID:   ticket.TicketID,
					StopReason: "quota_exceeded",
				}, nil
			}},
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		_, err := deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrQuotaStopped) {
			t.Fatalf("err = %v, want ErrQuotaStopped", err)
		}
		if kind := hatchet.Classify(err); kind != hatchet.ErrorKindQuota || !hatchet.ShouldNotRetry(kind) {
			t.Fatalf("hatchet classification = %q, want quota_stopped/non-retryable", kind)
		}
	})
}

// --- Hatchet support:* workflow & step registration integration tests --------

func TestHatchetWorkflowDefinitionAndStepsRegistration(t *testing.T) {
	ctx := context.Background()
	admin := &mockAdminService{}
	if err := RegisterWorkflows(ctx, admin); err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if len(admin.workflows) != 1 {
		t.Fatalf("registered workflows = %d, want 1", len(admin.workflows))
	}
	wf := admin.workflows[0]
	if wf.GetName() != WorkflowSupport {
		t.Fatalf("workflow name = %q, want %q", wf.GetName(), WorkflowSupport)
	}
	if !slices.Equal(wf.GetEventTriggers(), []string{EventTicketReceived, EventTicketUpdated, EventReplyApproved}) {
		t.Fatalf("triggers = %v", wf.GetEventTriggers())
	}
	if len(wf.GetConcurrencyArr()) != 1 || wf.GetConcurrencyArr()[0].GetExpression() != "input.ticket_id" {
		t.Fatalf("expected concurrency deduplication on input.ticket_id: %+v", wf.GetConcurrencyArr())
	}
	if len(wf.GetTasks()) != 4 || !wf.GetTasks()[2].GetIsDurable() {
		t.Fatalf("expected 4 lifecycle tasks with durable verify_gate: %+v", wf.GetTasks())
	}
	wantActions := []string{
		"support:prepare_workspace",
		"support:execute_session",
		"support:verify_gate",
		"support:ship_deliverable",
	}
	for i, task := range wf.GetTasks() {
		if task.GetAction() != wantActions[i] {
			t.Fatalf("task[%d].Action = %q, want %q", i, task.GetAction(), wantActions[i])
		}
	}
	if !slices.Equal(wf.GetTasks()[2].GetParents(), []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession}) {
		t.Fatalf("verify_gate parents = %v", wf.GetTasks()[2].GetParents())
	}
	if !slices.Equal(wf.GetTasks()[3].GetParents(), []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate}) {
		t.Fatalf("ship_deliverable parents = %v", wf.GetTasks()[3].GetParents())
	}
}

func TestHatchetSupportStepsPauseThenUnblockWithExactSHAApproval(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 9, 30, 0, 0, time.UTC)
	citations := []Citation{{SourceID: "kb-reset", Title: "MFA Reset Procedure", URI: "https://docs.example.com/mfa"}}
	approvals := NewMemoryApprovalStore()
	replies := &mockReplyDispatcher{}
	actions := &mockActionExecutor{}
	inbox := &mockInbox{}

	supportAdapter := &Adapter{
		Config:    Config{RequireCitations: true},
		Knowledge: &mockKnowledge{citations: citations},
		Drafter: &mockDrafter{fn: func(_ context.Context, req DraftRequest) (ResponseDraft, error) {
			return sampleBillingDraft(req.Citations), nil
		}},
		Approvals: approvals,
		Inbox:     inbox,
		Replies:   replies,
		Actions:   actions,
		Now:       func() time.Time { return now },
	}

	// Register support alongside engineering and ops to verify strict coexistence with zero collisions.
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(&engineering.Adapter{}); err != nil {
		t.Fatal(err)
	}
	if err := deliverables.Register(&ops.Adapter{}); err != nil {
		t.Fatal(err)
	}
	if err := deliverables.Register(supportAdapter); err != nil {
		t.Fatal(err)
	}

	engSteps, err := hatchet.EngineerSteps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	opsSteps, err := ops.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	supSteps, err := Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}

	stepReg := hatchet.NewRegistry()
	if err := stepReg.Register(engSteps...); err != nil {
		t.Fatal(err)
	}
	if err := stepReg.Register(opsSteps...); err != nil {
		t.Fatal(err)
	}
	if err := stepReg.Register(supSteps...); err != nil {
		t.Fatalf("register support steps alongside engineering and ops: %v", err)
	}

	ticket := sampleBillingTicket()
	baseIn := hatchet.StepInput{
		WorkerID:      "worker-gpu-1-prod",
		WorkflowRunID: "wf-run-support-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-hatchet-sup-1", DeployEnv: "prod"},
		Payload:       map[string]any{"input": map[string]any{"ticket": ticket}},
		Parents:       map[string]any{},
	}

	runStep := func(action string, in hatchet.StepInput) (any, error) {
		t.Helper()
		st, ok := stepReg.Get(action)
		if !ok {
			t.Fatalf("missing step %q", action)
		}
		return st.Run(ctx, in)
	}

	// 1. Prepare workspace + execute session.
	wsOut, err := runStep("support:prepare_workspace", baseIn)
	if err != nil {
		t.Fatalf("support:prepare_workspace: %v", err)
	}
	baseIn.Parents[deliverable.StepPrepareWorkspace] = toGenericMap(t, wsOut)

	sessOut, err := runStep("support:execute_session", baseIn)
	if err != nil {
		t.Fatalf("support:execute_session: %v", err)
	}
	baseIn.Parents[deliverable.StepExecuteSession] = toGenericMap(t, sessOut)

	// 2. Verify gate without approval MUST pause with NeedsHuman: true.
	gateOut, err := runStep("support:verify_gate", baseIn)
	if err != nil {
		t.Fatalf("support:verify_gate: %v", err)
	}
	gateRes, ok := gateOut.(deliverable.GateResult)
	if !ok || !gateRes.NeedsHuman || gateRes.Passed {
		t.Fatalf("unapproved support:verify_gate = %#v, want GateResult{NeedsHuman: true, Passed: false}", gateOut)
	}
	baseIn.Parents[deliverable.StepVerifyGate] = toGenericMap(t, gateOut)

	// Calling ship_deliverable on the unapproved gate MUST return ErrHumanWait (non-retryable human_wait).
	_, err = runStep("support:ship_deliverable", baseIn)
	if !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("unapproved support:ship_deliverable err = %v, want ErrHumanWait", err)
	}
	if kind := hatchet.Classify(err); kind != hatchet.ErrorKindHumanWait || !hatchet.ShouldNotRetry(kind) {
		t.Fatalf("hatchet error classification = %q, want human_wait/non-retryable", kind)
	}
	if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
		t.Fatal("zero external messages or mutations may be dispatched before approval")
	}

	// 3. Operator approves exact PayloadSHA; re-run verify_gate and ship_deliverable.
	payloadSHA := gateRes.Evidence["payload_sha"]
	approvals.Set(ApprovalRecord{
		ApprovalID:   "apr-hatchet-1",
		WorkstreamID: "ws-hatchet-sup-1",
		TicketID:     ticket.TicketID,
		PayloadSHA:   payloadSHA,
		Decision:     DecisionApproved,
		Approver:     "support-lead@ortusnova.dev",
		ApprovedAt:   now,
	})

	gateOut2, err := runStep("support:verify_gate", baseIn)
	if err != nil {
		t.Fatalf("approved support:verify_gate: %v", err)
	}
	gateRes2 := gateOut2.(deliverable.GateResult)
	if !gateRes2.Passed || gateRes2.NeedsHuman {
		t.Fatalf("approved support:verify_gate = %+v, want Passed=true NeedsHuman=false", gateRes2)
	}
	baseIn.Parents[deliverable.StepVerifyGate] = toGenericMap(t, gateOut2)

	shipOut, err := runStep("support:ship_deliverable", baseIn)
	if err != nil {
		t.Fatalf("approved support:ship_deliverable: %v", err)
	}
	shipRes := shipOut.(deliverable.ShipResult)
	if !shipRes.Shipped || shipRes.CommitSHA != payloadSHA {
		t.Fatalf("unexpected ship result: %+v", shipRes)
	}
	if len(replies.snapshot()) != 1 || len(actions.snapshot()) != 2 {
		t.Fatalf("expected 1 reply and 2 actions dispatched after approval, got replies=%d actions=%d",
			len(replies.snapshot()), len(actions.snapshot()))
	}
}

// --- Concurrent -race safety proof -------------------------------------------

func TestSupportAdapterConcurrentRaceSafety(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	approvals := NewMemoryApprovalStore()
	replies := &mockReplyDispatcher{}
	actions := &mockActionExecutor{}
	inbox := &mockInbox{}
	telemetry := &MemoryTelemetryRecorder{}

	adapter := &Adapter{
		Knowledge: &mockKnowledge{citations: []Citation{{SourceID: "kb-std", Title: "Standard Help Article"}}},
		Approvals: approvals,
		Inbox:     inbox,
		Replies:   replies,
		Actions:   actions,
		Telemetry: telemetry,
		Now:       func() time.Time { return now },
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}

	const workers = 12
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ticketID := fmt.Sprintf("SUP-CONC-%02d", idx)
			wsID := fmt.Sprintf("ws-conc-%02d", idx)
			ticket := Ticket{
				TicketID:      ticketID,
				Channel:       "email",
				CustomerEmail: fmt.Sprintf("user%d@example.com", idx),
				Subject:       fmt.Sprintf("General question #%d", idx),
				Body:          "How do I configure SSO?",
			}
			ws := deliverable.WorkstreamContext{
				WorkstreamID: wsID,
				RunID:        fmt.Sprintf("run-%02d", idx),
				Deliverable:  Kind,
				DeployEnv:    "prod",
				Attempt:      1,
				Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
			}

			// First pass must pause for human approval.
			out, err := deliverable.Run(ctx, reg, ws, nil)
			if !errors.Is(err, deliverable.ErrHumanWait) {
				errs <- fmt.Errorf("ticket %s pass 1: got %v, want ErrHumanWait", ticketID, err)
				return
			}

			// Approve even-numbered tickets with exact SHA and re-run; leave odd unapproved.
			if idx%2 == 0 {
				approvals.Set(ApprovalRecord{
					ApprovalID:   fmt.Sprintf("apr-%02d", idx),
					WorkstreamID: wsID,
					TicketID:     ticketID,
					PayloadSHA:   out.Gate.Evidence["payload_sha"],
					Decision:     DecisionApproved,
					Approver:     "reviewer@ortusnova.dev",
					ApprovedAt:   now,
				})
				out2, err2 := deliverable.Run(ctx, reg, ws, nil)
				if err2 != nil {
					errs <- fmt.Errorf("ticket %s pass 2: unexpected err: %v", ticketID, err2)
					return
				}
				if !out2.Ship.Shipped {
					errs <- fmt.Errorf("ticket %s pass 2: expected Shipped=true", ticketID)
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if got := len(replies.snapshot()); got != workers/2 {
		t.Fatalf("dispatched replies = %d, want %d (only approved tickets)", got, workers/2)
	}
	if got := len(inbox.snapshot()); got != workers {
		t.Fatalf("inbox HITL items = %d, want %d", got, workers)
	}
}

func TestMutatingActionsOnlyAndInlineApprovalAndDryRun(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 10, 30, 0, 0, time.UTC)
	ticket := Ticket{
		TicketID: "SUP-ACT-1",
		Channel:  "zendesk",
		Subject:  "Update enterprise seat quota",
		Body:     "Please raise seat quota to 250.",
	}

	t.Run("mutating_actions_only_without_reply_still_requires_hitl", func(t *testing.T) {
		approvals := NewMemoryApprovalStore()
		actions := &mockActionExecutor{}
		adapter := &Adapter{
			Drafter: &mockDrafter{fn: func(_ context.Context, _ DraftRequest) (ResponseDraft, error) {
				return ResponseDraft{
					TicketID:      ticket.TicketID,
					TriageSummary: "Proposed CRM quota mutation without outbound reply",
					Escalation: EscalationClassification{
						Required: false,
						Level:    EscalationNone,
						Severity: SeverityMedium,
						Category: "account_ops",
					},
					// Omit Mutating explicitly to verify fail-closed default (IsMutating() == true).
					ProposedActions: []ProposedAction{
						{
							ActionID: "act-quota-1",
							Kind:     "crm.set_seat_quota",
							Target:   "crm/accounts/acct-1",
							Summary:  "Increase seat quota to 250",
						},
					},
				}, nil
			}},
			Approvals: approvals,
			Actions:   actions,
			Now:       func() time.Time { return now },
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-act-only",
			RunID:        "run-act-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
		}

		out, err := deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("unapproved mutating-only err = %v, want ErrHumanWait", err)
		}
		if len(actions.snapshot()) != 0 {
			t.Fatal("mutating action must not execute before approval")
		}

		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-act-1",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   out.Gate.Evidence["payload_sha"],
			Decision:     DecisionApproved,
			Approver:     "ops@ortusnova.dev",
			ApprovedAt:   now,
		})
		out2, err := deliverable.Run(ctx, reg, ws, nil)
		if err != nil {
			t.Fatalf("approved mutating-only run failed: %v", err)
		}
		if !out2.Ship.Shipped || out2.Ship.Metadata["reply_dispatched"] != "false" || out2.Ship.Metadata["actions_executed"] != "1" {
			t.Fatalf("unexpected mutating-only ship result: %+v", out2.Ship)
		}
		if len(actions.snapshot()) != 1 {
			t.Fatalf("executed actions = %d, want 1", len(actions.snapshot()))
		}
	})

	t.Run("inline_approval_allowed_only_when_no_store_and_not_required", func(t *testing.T) {
		replies := &mockReplyDispatcher{}
		adapter := &Adapter{
			Knowledge: &mockKnowledge{citations: []Citation{{SourceID: "kb-1", Title: "Quota Guide"}}},
			Replies:   replies,
			Now:       func() time.Time { return now },
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-inline-1",
			RunID:        "run-inline-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
		}

		out, err := deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("err = %v, want ErrHumanWait", err)
		}

		// Re-run with inline exact-SHA approval event payload (Hatchet resume pattern).
		ws.Input = mustMarshalInput(t, SupportSpec{
			Ticket: &ticket,
			Approval: &ApprovalRecord{
				ApprovalID:   "apr-inline-1",
				WorkstreamID: ws.WorkstreamID,
				TicketID:     ticket.TicketID,
				PayloadSHA:   out.Gate.Evidence["payload_sha"],
				Decision:     DecisionApproved,
				Approver:     "operator@ortusnova.dev",
				ApprovedAt:   now,
			},
		})

		// When RequireApprovalStore is true, inline approval must still fail closed.
		adapter.Config.RequireApprovalStore = true
		_, err = deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("RequireApprovalStore=true err = %v, want ErrHumanWait", err)
		}
		if len(replies.snapshot()) != 0 {
			t.Fatal("must not dispatch when RequireApprovalStore=true and store is nil")
		}

		// With RequireApprovalStore=false, exact-SHA inline approval unblocks dispatch.
		adapter.Config.RequireApprovalStore = false
		out2, err := deliverable.Run(ctx, reg, ws, nil)
		if err != nil {
			t.Fatalf("inline exact-SHA approval failed: %v", err)
		}
		if !out2.Ship.Shipped || len(replies.snapshot()) != 1 {
			t.Fatalf("expected 1 dispatched reply, got ship=%+v replies=%d", out2.Ship, len(replies.snapshot()))
		}
	})

	t.Run("dry_run_still_requires_hitl_and_never_dispatches", func(t *testing.T) {
		approvals := NewMemoryApprovalStore()
		replies := &mockReplyDispatcher{}
		adapter := &Adapter{
			Config:    Config{DryRun: true},
			Approvals: approvals,
			Replies:   replies,
			Now:       func() time.Time { return now },
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-dry-1",
			RunID:        "run-dry-1",
			Deliverable:  Kind,
			DeployEnv:    "dev",
			Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
		}

		out, err := deliverable.Run(ctx, reg, ws, nil)
		if !errors.Is(err, deliverable.ErrHumanWait) {
			t.Fatalf("dry-run unapproved err = %v, want ErrHumanWait", err)
		}

		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-dry-1",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     ticket.TicketID,
			PayloadSHA:   out.Gate.Evidence["payload_sha"],
			Decision:     DecisionApproved,
			Approver:     "operator@ortusnova.dev",
			ApprovedAt:   now,
		})
		out2, err := deliverable.Run(ctx, reg, ws, nil)
		if err != nil {
			t.Fatalf("dry-run approved err: %v", err)
		}
		if !out2.Ship.Shipped || out2.Ship.Metadata["dry_run"] != "true" || out2.Ship.Metadata["reply_dispatched"] != "false" {
			t.Fatalf("unexpected dry-run ship result: %+v", out2.Ship)
		}
		if len(replies.snapshot()) != 0 {
			t.Fatal("dry-run must never invoke ReplyDispatcher")
		}
	})
}

func TestRedactionAndCrossTicketHardening(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 11, 0, 0, 0, time.UTC)

	t.Run("bearer_and_basic_with_non_space_whitespace_do_not_leak_tokens", func(t *testing.T) {
		in := "auth1=Bearer\tabcdefgh12345678\nauth2=Basic\nsecretcred987654"
		out, rep := RedactPII(in)
		for _, leak := range []string{"abcdefgh12345678", "secretcred987654"} {
			if strings.Contains(out, leak) {
				t.Fatalf("secret %q leaked in redacted output %q", leak, out)
			}
		}
		if rep.CountsByKind["secret"] != 2 {
			t.Fatalf("secret redaction count = %d, want 2 (out=%q)", rep.CountsByKind["secret"], out)
		}
	})

	t.Run("cross_ticket_draft_and_conflicting_spec_ticket_id_rejected", func(t *testing.T) {
		ticket := sampleBillingTicket()
		conflictingWS := deliverable.WorkstreamContext{
			WorkstreamID: "ws-conflict",
			RunID:        "run-conflict",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input:        mustMarshalInput(t, SupportSpec{TicketID: "SUP-OTHER", Ticket: &ticket}),
		}
		adapter := &Adapter{Now: func() time.Time { return now }}
		if _, err := adapter.PrepareWorkspace(ctx, conflictingWS); err == nil {
			t.Fatal("expected error for conflicting spec.TicketID and ticket.TicketID")
		}

		// A drafter returning a draft for another ticket must fail closed in ExecuteSession.
		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-xticket",
			RunID:        "run-xticket",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
		}
		badDraftAdapter := &Adapter{
			Drafter: &mockDrafter{fn: func(_ context.Context, req DraftRequest) (ResponseDraft, error) {
				d := sampleBillingDraft(req.Citations)
				d.TicketID = "SUP-9999"
				return d, nil
			}},
			Now: func() time.Time { return now },
		}
		space, err := badDraftAdapter.PrepareWorkspace(ctx, ws)
		if err != nil {
			t.Fatalf("PrepareWorkspace: %v", err)
		}
		if _, err := badDraftAdapter.ExecuteSession(ctx, ws, space); err == nil {
			t.Fatal("expected ExecuteSession to reject cross-ticket draft")
		}

		// VerifyGate and ShipDeliverable must also reject cross-ticket session payloads fail-closed.
		approvals := NewMemoryApprovalStore()
		replies := &mockReplyDispatcher{}
		actions := &mockActionExecutor{}
		otherDraft := sampleBillingDraft(nil)
		otherDraft.TicketID = "SUP-9999"
		otherSHA, err := ComputePayloadSHA(otherDraft)
		if err != nil {
			t.Fatal(err)
		}
		otherDraft.PayloadSHA = otherSHA
		otherJSON, _ := json.Marshal(otherDraft)
		approvals.Set(ApprovalRecord{
			ApprovalID:   "apr-other",
			WorkstreamID: ws.WorkstreamID,
			TicketID:     "SUP-9999",
			PayloadSHA:   otherSHA,
			Decision:     DecisionApproved,
			Approver:     "ops@ortusnova.dev",
			ApprovedAt:   now,
		})
		guardAdapter := &Adapter{
			Approvals: approvals,
			Replies:   replies,
			Actions:   actions,
			Now:       func() time.Time { return now },
		}
		tamperedSession := deliverable.SessionResult{
			SessionID: "sess-tampered",
			Metadata: map[string]string{
				"payload_sha": otherSHA,
				"draft_json":  string(otherJSON),
			},
		}
		if _, err := guardAdapter.VerifyGate(ctx, ws, space, tamperedSession); err == nil {
			t.Fatal("expected VerifyGate to reject cross-ticket draft")
		}
		if _, err := guardAdapter.ShipDeliverable(ctx, ws, space, tamperedSession, deliverable.GateResult{
			Passed:   true,
			GateName: GateNameHITL,
			Evidence: map[string]string{"payload_sha": otherSHA},
		}); err == nil {
			t.Fatal("expected ShipDeliverable to reject cross-ticket draft")
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatal("zero dispatches allowed on cross-ticket draft")
		}
	})

	t.Run("escalation_json_redacts_pii_and_internal_triage_telemetry_marks_not_required", func(t *testing.T) {
		wsRoot := t.TempDir()
		telemetry := &MemoryTelemetryRecorder{}
		replies := &mockReplyDispatcher{}
		actions := &mockActionExecutor{}
		ticket := Ticket{
			TicketID:    "SUP-INTERNAL-1",
			ExternalRef: "ext-alice@customer.org",
			Subject:     "Internal telemetry triage note",
			Body:        "Routine check without external reply",
		}
		adapter := &Adapter{
			Config: Config{WorkspaceRoot: wsRoot},
			Drafter: &mockDrafter{fn: func(_ context.Context, _ DraftRequest) (ResponseDraft, error) {
				return ResponseDraft{
					TicketID:      ticket.TicketID,
					TriageSummary: "Internal note only",
					Escalation: EscalationClassification{
						Required: false,
						Level:    EscalationNone,
						Severity: SeverityLow,
						Category: "internal_note",
						Reason:   "Checked account for alice@customer.org with SSN 123-45-6789",
					},
				}, nil
			}},
			Replies:   replies,
			Actions:   actions,
			Telemetry: telemetry,
			Now:       func() time.Time { return now },
		}
		reg := deliverable.NewRegistry()
		_ = reg.Register(adapter)

		ws := deliverable.WorkstreamContext{
			WorkstreamID: "ws-internal-1",
			RunID:        "run-internal-1",
			Deliverable:  Kind,
			DeployEnv:    "prod",
			Input:        mustMarshalInput(t, SupportSpec{Ticket: &ticket}),
		}

		out, err := deliverable.Run(ctx, reg, ws, nil)
		if err != nil {
			t.Fatalf("internal triage run failed: %v", err)
		}
		if len(replies.snapshot()) != 0 || len(actions.snapshot()) != 0 {
			t.Fatal("internal triage must not dispatch replies or actions")
		}
		escArtifact, err := os.ReadFile(filepath.Join(out.Workspace.RootDir, "escalation.json"))
		if err != nil {
			t.Fatalf("read escalation.json: %v", err)
		}
		combined := string(escArtifact) + "\n" + out.Session.Metadata["escalation_json"] + "\n" + out.Workspace.Metadata["redacted_ticket_json"]
		for _, leak := range []string{"alice@customer.org", "123-45-6789"} {
			if strings.Contains(combined, leak) {
				t.Fatalf("PII %q leaked into escalation/intake artifacts: %s", leak, combined)
			}
		}
		var shipSpan *OTLPSpan
		spans := telemetry.Spans()
		for i := range spans {
			if spans[i].Name == "support.ship_deliverable" {
				shipSpan = &spans[i]
				break
			}
		}
		if shipSpan == nil {
			t.Fatal("missing support.ship_deliverable span")
		}
		if got := shipSpan.AttributeMap()[AttrHITLStatus]; got != "not_required" {
			t.Fatalf("ship span hitl status = %q, want %q", got, "not_required")
		}
	})
}

func toGenericMap(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}
