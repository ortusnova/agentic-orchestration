package support

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// TicketSource loads ticket and thread history from an external support system
// when WorkstreamContext.Input supplies a ticket_id without an inline ticket.
type TicketSource interface {
	FetchTicket(ctx context.Context, ticketID, threadID string) (Ticket, error)
}

// KnowledgeQuery describes a retrieval query for grounding citations.
type KnowledgeQuery struct {
	TicketID string   `json:"ticket_id"`
	Subject  string   `json:"subject"`
	Body     string   `json:"body,omitempty"`
	Tags     []string `json:"tags,omitempty"`
	Limit    int      `json:"limit,omitempty"`
}

// KnowledgeRetriever fetches grounding documentation, runbooks, or KB articles
// that cite verifiable evidence for drafted support responses.
type KnowledgeRetriever interface {
	Retrieve(ctx context.Context, query KnowledgeQuery) ([]Citation, error)
}

// DraftRequest carries the normalized ticket, retrieved citations, and
// workstream metadata into a ResponseDrafter.
type DraftRequest struct {
	Workstream     deliverable.WorkstreamContext
	Spec           SupportSpec
	Ticket         Ticket
	RedactedTicket Ticket
	Citations      []Citation
	Now            time.Time
}

// ResponseDrafter triages the ticket, drafts a citation-grounded response,
// classifies escalation, and proposes any follow-up mutating actions.
type ResponseDrafter interface {
	DraftResponse(ctx context.Context, req DraftRequest) (ResponseDraft, error)
}

// ApprovalQuery identifies the exact drafted support payload to check for
// operator HITL approval.
type ApprovalQuery struct {
	WorkstreamID string `json:"workstream_id"`
	TicketID     string `json:"ticket_id"`
	PayloadSHA   string `json:"payload_sha"`
}

// ApprovalStore provides authoritative operator HITL approval lookup so both
// VerifyGate and ShipDeliverable can verify exact-SHA approval fail-closed.
type ApprovalStore interface {
	GetApproval(ctx context.Context, query ApprovalQuery) (ApprovalRecord, bool, error)
}

// HITLReviewRequest is delivered to an operator inbox when VerifyGate pauses
// with NeedsHuman: true awaiting exact-SHA approval.
type HITLReviewRequest struct {
	WorkstreamID    string                   `json:"workstream_id"`
	RunID           string                   `json:"run_id"`
	DeployEnv       string                   `json:"deploy_env"`
	TicketID        string                   `json:"ticket_id"`
	ThreadID        string                   `json:"thread_id"`
	PayloadSHA      string                   `json:"payload_sha"`
	Reason          string                   `json:"reason"`
	Escalation      EscalationClassification `json:"escalation"`
	Citations       []Citation               `json:"citations,omitempty"`
	ProposedActions []ProposedAction         `json:"proposed_actions,omitempty"`
	HasReply        bool                     `json:"has_reply"`
	SummaryMarkdown string                   `json:"summary_markdown"`
	CreatedAt       time.Time                `json:"created_at"`
}

// InboxReceipt identifies a queued operator HITL review item.
type InboxReceipt struct {
	ItemID string `json:"item_id"`
	URL    string `json:"url,omitempty"`
}

// InboxNotifier delivers HITL review items to the operator attention inbox.
type InboxNotifier interface {
	NotifyHITLReview(ctx context.Context, req HITLReviewRequest) (InboxReceipt, error)
}

// DispatchReplyRequest is the exact approved outbound reply payload handed to
// ReplyDispatcher in ShipDeliverable after fail-closed exact-SHA verification.
type DispatchReplyRequest struct {
	WorkstreamID string                   `json:"workstream_id"`
	RunID        string                   `json:"run_id"`
	TicketID     string                   `json:"ticket_id"`
	ThreadID     string                   `json:"thread_id"`
	PayloadSHA   string                   `json:"payload_sha"`
	Reply        ExternalReply            `json:"reply"`
	Escalation   EscalationClassification `json:"escalation"`
	Approval     ApprovalRecord           `json:"approval"`
}

// ReplyReceipt records the dispatched external customer/user reply.
type ReplyReceipt struct {
	MessageID    string    `json:"message_id"`
	URL          string    `json:"url,omitempty"`
	DispatchedAt time.Time `json:"dispatched_at,omitempty"`
}

// ReplyDispatcher sends an operator-approved external customer/user reply.
type ReplyDispatcher interface {
	DispatchReply(ctx context.Context, req DispatchReplyRequest) (ReplyReceipt, error)
}

// ExecuteActionRequest is one operator-approved mutating action handed to
// ActionExecutor in ShipDeliverable after fail-closed exact-SHA verification.
type ExecuteActionRequest struct {
	WorkstreamID string                   `json:"workstream_id"`
	RunID        string                   `json:"run_id"`
	TicketID     string                   `json:"ticket_id"`
	ThreadID     string                   `json:"thread_id"`
	PayloadSHA   string                   `json:"payload_sha"`
	Action       ProposedAction           `json:"action"`
	Escalation   EscalationClassification `json:"escalation"`
	Approval     ApprovalRecord           `json:"approval"`
}

// ActionReceipt records the outcome of an executed mutating action.
type ActionReceipt struct {
	ActionID   string    `json:"action_id"`
	ExternalID string    `json:"external_id,omitempty"`
	Status     string    `json:"status"`
	Summary    string    `json:"summary,omitempty"`
	ExecutedAt time.Time `json:"executed_at,omitempty"`
}

// ActionExecutor executes an operator-approved proposed mutating action
// (e.g., CRM update, refund, entitlement change, or account mutation).
type ActionExecutor interface {
	ExecuteAction(ctx context.Context, req ExecuteActionRequest) (ActionReceipt, error)
}

// MemoryApprovalStore is a thread-safe in-memory ApprovalStore for tests and
// local development.
type MemoryApprovalStore struct {
	mu      sync.RWMutex
	records map[string]ApprovalRecord
}

// NewMemoryApprovalStore returns an empty MemoryApprovalStore.
func NewMemoryApprovalStore() *MemoryApprovalStore {
	return &MemoryApprovalStore{records: make(map[string]ApprovalRecord)}
}

// Set stores or replaces the approval decision for (workstreamID, ticketID).
func (s *MemoryApprovalStore) Set(rec ApprovalRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = make(map[string]ApprovalRecord)
	}
	s.records[approvalKey(rec.WorkstreamID, rec.TicketID)] = rec
}

// Revoke removes the stored approval for (workstreamID, ticketID).
func (s *MemoryApprovalStore) Revoke(workstreamID, ticketID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, approvalKey(workstreamID, ticketID))
}

// GetApproval returns the approval record for query, if present.
func (s *MemoryApprovalStore) GetApproval(_ context.Context, query ApprovalQuery) (ApprovalRecord, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if rec, ok := s.records[approvalKey(query.WorkstreamID, query.TicketID)]; ok {
		return rec, true, nil
	}
	if rec, ok := s.records[approvalKey("", query.TicketID)]; ok {
		return rec, true, nil
	}
	return ApprovalRecord{}, false, nil
}

func approvalKey(workstreamID, ticketID string) string {
	return strings.TrimSpace(workstreamID) + "|" + strings.TrimSpace(ticketID)
}

// DefaultResponseDrafter provides deterministic triage, escalation
// classification, and citation-grounded response drafting when no external
// model-backed ResponseDrafter is injected.
type DefaultResponseDrafter struct{}

// DraftResponse triages the ticket, classifies escalation signals, and drafts
// a grounded response referencing any retrieved citations.
func (DefaultResponseDrafter) DraftResponse(_ context.Context, req DraftRequest) (ResponseDraft, error) {
	combined := collectTicketText(req.Ticket)
	lower := strings.ToLower(combined)

	esc := classifyTicketEscalation(req.Ticket, lower)
	citations := slices.Clone(req.Citations)

	var body strings.Builder
	body.WriteString("Thank you for contacting support regarding ")
	body.WriteString(firstNonEmpty(req.Ticket.Subject, req.Ticket.TicketID))
	body.WriteString(".\n\n")
	if esc.Required {
		fmt.Fprintf(&body, "We have triaged your request (%s) and flagged it for %s review so our specialist team can assist promptly.\n", esc.Category, esc.Level)
	} else {
		body.WriteString("Based on our documentation, here are the recommended next steps:\n")
	}
	if len(citations) > 0 {
		body.WriteString("\nReferences:\n")
		for i, c := range citations {
			fmt.Fprintf(&body, "[%d] %s", i+1, c.Title)
			if c.URI != "" {
				fmt.Fprintf(&body, " (%s)", c.URI)
			}
			body.WriteString("\n")
		}
	}

	recipient := firstNonEmpty(req.Ticket.CustomerEmail, req.Ticket.CustomerID, req.Ticket.ExternalRef, req.Ticket.TicketID)
	subject := req.Ticket.Subject
	if subject != "" && !strings.HasPrefix(strings.ToLower(subject), "re:") {
		subject = "Re: " + subject
	}

	return ResponseDraft{
		DraftID:       fmt.Sprintf("draft-%s-%s", safeName(req.Ticket.TicketID), safeName(req.Workstream.RunID)),
		TicketID:      req.Ticket.TicketID,
		ThreadID:      req.Ticket.ThreadID,
		TriageSummary: fmt.Sprintf("Triaged ticket %s (%s, severity=%s, escalation=%s)", req.Ticket.TicketID, esc.Category, esc.Severity, esc.Level),
		Reply: &ExternalReply{
			Channel:      firstNonEmpty(req.Ticket.Channel, req.Spec.Channel, "email"),
			RecipientRef: recipient,
			Subject:      subject,
			Body:         strings.TrimSpace(body.String()),
			Citations:    citations,
		},
		Citations:  citations,
		Escalation: esc,
		CreatedAt:  req.Now,
	}, nil
}

func collectTicketText(t Ticket) string {
	var sb strings.Builder
	sb.WriteString(t.Subject)
	sb.WriteString("\n")
	sb.WriteString(t.Body)
	for _, m := range t.Messages {
		sb.WriteString("\n")
		sb.WriteString(m.Body)
	}
	for _, tag := range t.Tags {
		sb.WriteString(" ")
		sb.WriteString(tag)
	}
	return sb.String()
}

func classifyTicketEscalation(t Ticket, lower string) EscalationClassification {
	var signals []string
	hasAny := func(terms ...string) bool {
		matched := false
		for _, term := range terms {
			if strings.Contains(lower, term) {
				signals = append(signals, term)
				matched = true
			}
		}
		return matched
	}

	switch {
	case hasAny("breach", "unauthorized access", "compromised", "vulnerability", "cve", "account takeover"):
		return EscalationClassification{
			Required:       true,
			Level:          EscalationSecurity,
			Severity:       SeverityCritical,
			Category:       "security",
			TargetQueue:    "security-incident",
			Reason:         "ticket contains security incident indicators requiring immediate specialist review",
			Confidence:     0.92,
			Signals:        signals,
			RequiresUrgent: true,
		}.Normalize()
	case hasAny("subpoena", "gdpr", "legal notice", "attorney", "lawsuit", "data deletion request"):
		return EscalationClassification{
			Required:    true,
			Level:       EscalationLegal,
			Severity:    SeverityHigh,
			Category:    "legal",
			TargetQueue: "legal-compliance",
			Reason:      "ticket contains legal or regulatory compliance indicators",
			Confidence:  0.88,
			Signals:     signals,
		}.Normalize()
	case hasAny("chargeback", "refund", "overcharged", "billing dispute", "invoice error"):
		return EscalationClassification{
			Required:    true,
			Level:       EscalationBilling,
			Severity:    SeverityHigh,
			Category:    "billing",
			TargetQueue: "billing-ops",
			Reason:      "ticket involves billing dispute or refund authorization",
			Confidence:  0.85,
			Signals:     signals,
		}.Normalize()
	case hasAny("outage", "production down", "500 error", "data loss", "regression", "crash"):
		return EscalationClassification{
			Required:       true,
			Level:          EscalationEngineering,
			Severity:       SeverityHigh,
			Category:       "engineering",
			TargetQueue:    "oncall-engineering",
			Reason:         "ticket reports service degradation or software defect requiring engineering investigation",
			Confidence:     0.82,
			Signals:        signals,
			RequiresUrgent: strings.Contains(lower, "outage") || strings.Contains(lower, "production down"),
		}.Normalize()
	case strings.EqualFold(t.Priority, "urgent") || strings.EqualFold(t.Priority, "critical"):
		return EscalationClassification{
			Required:       true,
			Level:          EscalationTier2,
			Severity:       SeverityHigh,
			Category:       "priority_support",
			TargetQueue:    "support-tier2",
			Reason:         "ticket marked urgent/critical priority",
			Confidence:     0.80,
			Signals:        []string{"priority:" + strings.ToLower(t.Priority)},
			RequiresUrgent: true,
		}.Normalize()
	default:
		return EscalationClassification{
			Required:   false,
			Level:      EscalationNone,
			Severity:   SeverityMedium,
			Category:   "general_support",
			Reason:     "standard support inquiry handled with grounded response draft",
			Confidence: 0.78,
		}.Normalize()
	}
}
