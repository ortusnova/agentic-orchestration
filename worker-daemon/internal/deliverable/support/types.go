// Package support implements the support Deliverable Adapter over Hatchet steps
// (openspec multi-domain-deliverables-and-intake, design D2).
//
// It handles ticket/thread intake with PII log redaction in PrepareWorkspace,
// citation-grounded response drafting and EscalationClassification in
// ExecuteSession, a mandatory Hatchet HITL approval gate in VerifyGate
// (returning GateResult{NeedsHuman: true} / deliverable.ErrHumanWait before any
// external customer reply or proposed mutating action), and fail-closed
// exact-SHA human approval re-verification in ShipDeliverable before invoking
// ReplyDispatcher or ActionExecutor.
package support

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// Deliverable kind, Hatchet workflow identifier, and trigger event names.
const (
	Kind            = "support"
	WorkflowSupport = "support"

	EventTicketReceived = "support.ticket.received"
	EventTicketUpdated  = "support.ticket.updated"
	EventReplyApproved  = "support.reply.approved"

	GateNameHITL      = "support-hitl-approval"
	GateNameGrounding = "support-grounding"
)

// EscalationLevel classifies the routing tier for a triaged support ticket.
type EscalationLevel string

// Supported EscalationLevel values.
const (
	EscalationNone          EscalationLevel = "none"
	EscalationTier2         EscalationLevel = "tier2"
	EscalationEngineering   EscalationLevel = "engineering"
	EscalationSecurity      EscalationLevel = "security"
	EscalationBilling       EscalationLevel = "billing"
	EscalationLegal         EscalationLevel = "legal"
	EscalationHumanTakeover EscalationLevel = "human_takeover"
)

// Severity classifies the urgency/impact of a support ticket.
type Severity string

// Supported Severity values.
const (
	SeverityLow      Severity = "low"
	SeverityMedium   Severity = "medium"
	SeverityHigh     Severity = "high"
	SeverityCritical Severity = "critical"
)

// ApprovalDecision records an operator's HITL decision for a drafted support payload.
type ApprovalDecision string

// Supported ApprovalDecision values.
const (
	DecisionPending  ApprovalDecision = "pending"
	DecisionApproved ApprovalDecision = "approved"
	DecisionRejected ApprovalDecision = "rejected"
)

// EscalationClassification captures structured triage severity, category,
// routing level, and escalation rationale propagated through session, gate,
// ship, and telemetry metadata.
type EscalationClassification struct {
	Required       bool            `json:"required"`
	Level          EscalationLevel `json:"level"`
	Severity       Severity        `json:"severity"`
	Category       string          `json:"category"`
	TargetQueue    string          `json:"target_queue,omitempty"`
	Reason         string          `json:"reason,omitempty"`
	Confidence     float64         `json:"confidence"`
	Signals        []string        `json:"signals,omitempty"`
	RequiresUrgent bool            `json:"requires_urgent,omitempty"`
}

// Normalize fills defaults and canonicalizes escalation metadata.
func (e EscalationClassification) Normalize() EscalationClassification {
	out := e
	out.Level = EscalationLevel(strings.ToLower(strings.TrimSpace(string(out.Level))))
	if out.Level == "" {
		if out.Required {
			out.Level = EscalationTier2
		} else {
			out.Level = EscalationNone
		}
	}
	if out.Level != EscalationNone {
		out.Required = true
	}
	out.Severity = Severity(strings.ToLower(strings.TrimSpace(string(out.Severity))))
	if out.Severity == "" {
		if out.Required {
			out.Severity = SeverityHigh
		} else {
			out.Severity = SeverityMedium
		}
	}
	out.Category = strings.TrimSpace(out.Category)
	if out.Category == "" {
		out.Category = "general"
	}
	out.TargetQueue = strings.TrimSpace(out.TargetQueue)
	if out.TargetQueue == "" && out.Required {
		out.TargetQueue = "support-" + string(out.Level)
	}
	out.Reason = strings.TrimSpace(out.Reason)
	if out.Confidence < 0 {
		out.Confidence = 0
	} else if out.Confidence > 1 {
		out.Confidence = 1
	}
	out.Signals = uniqueSortedStrings(out.Signals)
	return out
}

// Validate checks that escalation classification fields use known enum values.
func (e EscalationClassification) Validate() error {
	switch e.Level {
	case EscalationNone, EscalationTier2, EscalationEngineering, EscalationSecurity,
		EscalationBilling, EscalationLegal, EscalationHumanTakeover:
	default:
		return fmt.Errorf("support: unknown escalation level %q", e.Level)
	}
	switch e.Severity {
	case SeverityLow, SeverityMedium, SeverityHigh, SeverityCritical:
	default:
		return fmt.Errorf("support: unknown escalation severity %q", e.Severity)
	}
	if e.Confidence < 0 || e.Confidence > 1 {
		return fmt.Errorf("support: escalation confidence %.2f out of range [0,1]", e.Confidence)
	}
	return nil
}

// ThreadMessage is a single message within a support ticket conversation thread.
type ThreadMessage struct {
	MessageID  string    `json:"message_id,omitempty"`
	AuthorRole string    `json:"author_role"` // "customer", "agent", "system"
	AuthorRef  string    `json:"author_ref,omitempty"`
	Body       string    `json:"body"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
}

// Ticket is the normalized customer/user support ticket and thread payload.
type Ticket struct {
	TicketID      string            `json:"ticket_id"`
	ThreadID      string            `json:"thread_id,omitempty"`
	ExternalRef   string            `json:"external_ref,omitempty"`
	Channel       string            `json:"channel,omitempty"`
	CustomerID    string            `json:"customer_id,omitempty"`
	CustomerName  string            `json:"customer_name,omitempty"`
	CustomerEmail string            `json:"customer_email,omitempty"`
	CustomerPhone string            `json:"customer_phone,omitempty"`
	AccountTier   string            `json:"account_tier,omitempty"`
	Subject       string            `json:"subject"`
	Body          string            `json:"body,omitempty"`
	Priority      string            `json:"priority,omitempty"`
	Status        string            `json:"status,omitempty"`
	Tags          []string          `json:"tags,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	Messages      []ThreadMessage   `json:"messages,omitempty"`
	CreatedAt     time.Time         `json:"created_at,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at,omitempty"`
}

// Validate checks that the ticket carries an identifier and user-visible content.
func (t Ticket) Validate() error {
	if strings.TrimSpace(t.TicketID) == "" {
		return errors.New("support: ticket_id is required")
	}
	if strings.TrimSpace(t.Subject) == "" && strings.TrimSpace(t.Body) == "" && len(t.Messages) == 0 {
		return errors.New("support: ticket must include subject, body, or thread messages")
	}
	return nil
}

// Normalize canonicalizes optional fields on a Ticket copy.
func (t Ticket) Normalize() Ticket {
	out := t
	out.TicketID = strings.TrimSpace(out.TicketID)
	out.ThreadID = strings.TrimSpace(out.ThreadID)
	if out.ThreadID == "" {
		out.ThreadID = out.TicketID
	}
	out.Channel = strings.ToLower(strings.TrimSpace(out.Channel))
	if out.Channel == "" {
		out.Channel = "email"
	}
	out.Subject = strings.TrimSpace(out.Subject)
	out.Body = strings.TrimSpace(out.Body)
	out.Tags = uniqueSortedStrings(out.Tags)
	if out.Metadata != nil {
		out.Metadata = maps.Clone(out.Metadata)
	}
	if len(out.Messages) > 0 {
		out.Messages = slices.Clone(out.Messages)
	}
	return out
}

// SupportSpec is the JSON input payload carried in WorkstreamContext.Input for
// support deliverable workflows.
type SupportSpec struct {
	EventKind        string          `json:"event_kind,omitempty"`
	TicketID         string          `json:"ticket_id,omitempty"`
	ThreadID         string          `json:"thread_id,omitempty"`
	Channel          string          `json:"channel,omitempty"`
	Ticket           *Ticket         `json:"ticket,omitempty"`
	RequireCitations bool            `json:"require_citations,omitempty"`
	DryRun           bool            `json:"dry_run,omitempty"`
	Approval         *ApprovalRecord `json:"approval,omitempty"`
}

// Citation is a verifiable knowledge-base, runbook, or documentation reference
// grounding a drafted customer/user response.
type Citation struct {
	SourceID string  `json:"source_id"`
	Title    string  `json:"title"`
	URI      string  `json:"uri,omitempty"`
	Excerpt  string  `json:"excerpt,omitempty"`
	Score    float64 `json:"score,omitempty"`
}

// ExternalReply is a proposed outbound message to a customer or end user.
type ExternalReply struct {
	Channel      string            `json:"channel"`
	RecipientRef string            `json:"recipient_ref"`
	Subject      string            `json:"subject,omitempty"`
	Body         string            `json:"body"`
	Citations    []Citation        `json:"citations,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
}

// ProposedAction describes a proposed external/CRM/account/billing mutation
// drafted during support triage that must be human-approved before execution.
type ProposedAction struct {
	ActionID   string         `json:"action_id"`
	Kind       string         `json:"kind"`
	Target     string         `json:"target"`
	Summary    string         `json:"summary"`
	Parameters map[string]any `json:"parameters,omitempty"`
	Mutating   bool           `json:"mutating,omitempty"`
	ReadOnly   bool           `json:"read_only,omitempty"`
}

// IsMutating reports whether the action mutates external state. Actions fail
// closed and are treated as mutating unless explicitly marked ReadOnly.
func (a ProposedAction) IsMutating() bool {
	return a.Mutating || !a.ReadOnly
}

// Validate checks that a proposed action is well-formed and non-contradictory.
func (a ProposedAction) Validate() error {
	if a.Mutating && a.ReadOnly {
		return fmt.Errorf("support: proposed action %q cannot be both mutating and read_only", a.ActionID)
	}
	if strings.TrimSpace(a.ActionID) == "" {
		return errors.New("support: proposed action action_id is required")
	}
	if strings.TrimSpace(a.Kind) == "" {
		return fmt.Errorf("support: proposed action %q kind is required", a.ActionID)
	}
	if strings.TrimSpace(a.Target) == "" {
		return fmt.Errorf("support: proposed action %q target is required", a.ActionID)
	}
	return nil
}

// ResponseDraft captures the complete triage output produced by ExecuteSession:
// triage summary, citation-grounded external reply draft, EscalationClassification,
// and proposed mutating actions bound together by an exact SHA-256 PayloadSHA.
type ResponseDraft struct {
	DraftID         string                   `json:"draft_id"`
	TicketID        string                   `json:"ticket_id"`
	ThreadID        string                   `json:"thread_id,omitempty"`
	TriageSummary   string                   `json:"triage_summary"`
	Reply           *ExternalReply           `json:"reply,omitempty"`
	Citations       []Citation               `json:"citations,omitempty"`
	Escalation      EscalationClassification `json:"escalation"`
	ProposedActions []ProposedAction         `json:"proposed_actions,omitempty"`
	PayloadSHA      string                   `json:"payload_sha,omitempty"`
	SessionID       string                   `json:"session_id,omitempty"`
	Transcript      string                   `json:"transcript_ref,omitempty"`
	SnapshotRef     string                   `json:"snapshot_ref,omitempty"`
	StopReason      string                   `json:"stop_reason,omitempty"`
	CreatedAt       time.Time                `json:"created_at,omitempty"`
}

// HasExternalReply reports whether the draft includes an outbound customer/user message.
func (d ResponseDraft) HasExternalReply() bool {
	return d.Reply != nil && strings.TrimSpace(d.Reply.Body) != ""
}

// MutatingActions returns all proposed actions that mutate external state.
func (d ResponseDraft) MutatingActions() []ProposedAction {
	if len(d.ProposedActions) == 0 {
		return nil
	}
	out := make([]ProposedAction, 0, len(d.ProposedActions))
	for _, a := range d.ProposedActions {
		if a.IsMutating() {
			out = append(out, a)
		}
	}
	return out
}

// HasMutatingActions reports whether the draft proposes any external state mutation.
func (d ResponseDraft) HasMutatingActions() bool {
	return len(d.MutatingActions()) > 0
}

// RequiresHITL reports whether the draft MUST pause behind the mandatory Hatchet
// HITL approval gate before shipping. Any external customer/user reply or
// proposed mutating action unconditionally requires human approval.
func (d ResponseDraft) RequiresHITL() bool {
	return d.HasExternalReply() || d.HasMutatingActions()
}

// AllCitations returns the deduplicated list of citations grounding the draft.
func (d ResponseDraft) AllCitations() []Citation {
	seen := make(map[string]struct{}, len(d.Citations))
	out := make([]Citation, 0, len(d.Citations))
	add := func(c Citation) {
		key := strings.TrimSpace(c.SourceID) + "|" + strings.TrimSpace(c.URI) + "|" + strings.TrimSpace(c.Title)
		if key == "||" {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, c)
	}
	for _, c := range d.Citations {
		add(c)
	}
	if d.Reply != nil {
		for _, c := range d.Reply.Citations {
			add(c)
		}
	}
	return out
}

// Validate checks internal consistency of the drafted response and proposed actions.
func (d ResponseDraft) Validate() error {
	if strings.TrimSpace(d.TicketID) == "" {
		return errors.New("support: draft ticket_id is required")
	}
	if err := d.Escalation.Validate(); err != nil {
		return err
	}
	if d.HasExternalReply() {
		if strings.TrimSpace(d.Reply.Channel) == "" {
			return errors.New("support: external reply channel is required")
		}
		if strings.TrimSpace(d.Reply.RecipientRef) == "" {
			return errors.New("support: external reply recipient_ref is required")
		}
	}
	seenActions := make(map[string]struct{}, len(d.ProposedActions))
	for _, a := range d.ProposedActions {
		if err := a.Validate(); err != nil {
			return err
		}
		if _, dup := seenActions[a.ActionID]; dup {
			return fmt.Errorf("support: duplicate proposed action_id %q", a.ActionID)
		}
		seenActions[a.ActionID] = struct{}{}
	}
	return nil
}

// canonicalDispatchPayload defines the exact fields covered by PayloadSHA.
// Any modification to the reply body, recipient, subject, channel, citations,
// headers, or any proposed action alters the resulting SHA-256 digest.
type canonicalDispatchPayload struct {
	TicketID        string           `json:"ticket_id"`
	ThreadID        string           `json:"thread_id"`
	Reply           *ExternalReply   `json:"reply,omitempty"`
	Citations       []Citation       `json:"citations,omitempty"`
	ProposedActions []ProposedAction `json:"proposed_actions,omitempty"`
}

// ComputePayloadSHA returns the deterministic lowercase SHA-256 hex digest of
// the exact outbound reply, grounding citations, and proposed actions payload
// in draft.
func ComputePayloadSHA(draft ResponseDraft) (string, error) {
	var replyCopy *ExternalReply
	if draft.HasExternalReply() {
		r := *draft.Reply
		r.Channel = strings.ToLower(strings.TrimSpace(r.Channel))
		r.RecipientRef = strings.TrimSpace(r.RecipientRef)
		r.Subject = strings.TrimSpace(r.Subject)
		if r.Headers != nil {
			r.Headers = maps.Clone(r.Headers)
		}
		if len(r.Citations) > 0 {
			r.Citations = slices.Clone(r.Citations)
		}
		replyCopy = &r
	}
	var citationsCopy []Citation
	if len(draft.Citations) > 0 {
		citationsCopy = slices.Clone(draft.Citations)
	}
	var actionsCopy []ProposedAction
	if len(draft.ProposedActions) > 0 {
		actionsCopy = slices.Clone(draft.ProposedActions)
	}
	canonical := canonicalDispatchPayload{
		TicketID:        strings.TrimSpace(draft.TicketID),
		ThreadID:        firstNonEmpty(strings.TrimSpace(draft.ThreadID), strings.TrimSpace(draft.TicketID)),
		Reply:           replyCopy,
		Citations:       citationsCopy,
		ProposedActions: actionsCopy,
	}
	b, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("support: marshal canonical dispatch payload: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// ApprovalRecord represents a human operator's HITL approval or rejection for
// one exact drafted support payload SHA.
type ApprovalRecord struct {
	ApprovalID   string           `json:"approval_id"`
	WorkstreamID string           `json:"workstream_id,omitempty"`
	TicketID     string           `json:"ticket_id,omitempty"`
	PayloadSHA   string           `json:"payload_sha"`
	Decision     ApprovalDecision `json:"decision"`
	Approver     string           `json:"approver"`
	ApprovedAt   time.Time        `json:"approved_at,omitempty"`
	ExpiresAt    time.Time        `json:"expires_at,omitempty"`
	Note         string           `json:"note,omitempty"`
}

// MatchesExactSHA performs a constant-time comparison between two validated
// 64-character lowercase SHA-256 hex digests.
func MatchesExactSHA(got, want string) bool {
	g := strings.ToLower(strings.TrimSpace(got))
	w := strings.ToLower(strings.TrimSpace(want))
	if !isValidSHA256Hex(g) || !isValidSHA256Hex(w) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(g), []byte(w)) == 1
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// RenderSummaryMarkdown renders a deterministic, PII-redacted Markdown review
// brief for operator HITL inspection and workspace artifacts.
func (d ResponseDraft) RenderSummaryMarkdown() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Support Draft Review: %s\n\n", d.TicketID)
	sb.WriteString("## Triage & Escalation\n\n")
	fmt.Fprintf(&sb, "- **Ticket ID:** `%s`\n", d.TicketID)
	fmt.Fprintf(&sb, "- **Thread ID:** `%s`\n", firstNonEmpty(d.ThreadID, d.TicketID))
	fmt.Fprintf(&sb, "- **Payload SHA:** `%s`\n", d.PayloadSHA)
	fmt.Fprintf(&sb, "- **Escalation Required:** `%t`\n", d.Escalation.Required)
	fmt.Fprintf(&sb, "- **Escalation Level:** `%s`\n", d.Escalation.Level)
	fmt.Fprintf(&sb, "- **Severity:** `%s`\n", d.Escalation.Severity)
	fmt.Fprintf(&sb, "- **Category:** `%s`\n", d.Escalation.Category)
	if d.Escalation.TargetQueue != "" {
		fmt.Fprintf(&sb, "- **Target Queue:** `%s`\n", d.Escalation.TargetQueue)
	}
	if d.Escalation.Reason != "" {
		redactedReason, _ := RedactPII(d.Escalation.Reason)
		fmt.Fprintf(&sb, "- **Escalation Reason:** %s\n", redactedReason)
	}
	sb.WriteString("\n")

	if strings.TrimSpace(d.TriageSummary) != "" {
		redactedSummary, _ := RedactPII(d.TriageSummary)
		sb.WriteString("## Triage Summary\n\n")
		sb.WriteString(redactedSummary)
		sb.WriteString("\n\n")
	}

	citations := d.AllCitations()
	if len(citations) > 0 {
		sb.WriteString("## Grounding Citations\n\n")
		for _, c := range citations {
			fmt.Fprintf(&sb, "- `%s`: %s", c.SourceID, c.Title)
			if c.URI != "" {
				fmt.Fprintf(&sb, " (%s)", c.URI)
			}
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
	}

	if d.HasExternalReply() {
		redactedSubject, _ := RedactPII(d.Reply.Subject)
		redactedBody, _ := RedactPII(d.Reply.Body)
		sb.WriteString("## Drafted External Reply (PII-Redacted Preview)\n\n")
		fmt.Fprintf(&sb, "- **Channel:** `%s`\n", d.Reply.Channel)
		fmt.Fprintf(&sb, "- **Recipient Ref:** `%s`\n", HashCustomerRef(d.Reply.RecipientRef))
		if redactedSubject != "" {
			fmt.Fprintf(&sb, "- **Subject:** %s\n", redactedSubject)
		}
		sb.WriteString("\n")
		sb.WriteString(redactedBody)
		sb.WriteString("\n\n")
	}

	if len(d.ProposedActions) > 0 {
		sb.WriteString("## Proposed Actions\n\n")
		for _, a := range d.ProposedActions {
			redactedSummary, _ := RedactPII(a.Summary)
			fmt.Fprintf(&sb, "- `%s` (`%s` -> `%s`, mutating=`%t`): %s\n", a.ActionID, a.Kind, a.Target, a.IsMutating(), redactedSummary)
		}
		sb.WriteString("\n")
	}

	return sb.String()
}

func parseSpec(raw json.RawMessage) (SupportSpec, error) {
	if len(raw) == 0 {
		return SupportSpec{}, errors.New("support: input payload is required")
	}
	var spec SupportSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return SupportSpec{}, fmt.Errorf("support: decode input payload: %w", err)
	}
	spec.TicketID = strings.TrimSpace(spec.TicketID)
	spec.ThreadID = strings.TrimSpace(spec.ThreadID)
	spec.Channel = strings.ToLower(strings.TrimSpace(spec.Channel))
	if spec.Ticket != nil {
		norm := spec.Ticket.Normalize()
		if norm.TicketID == "" && spec.TicketID != "" {
			norm.TicketID = spec.TicketID
			if norm.ThreadID == "" {
				norm.ThreadID = spec.TicketID
			}
		} else if spec.TicketID != "" && norm.TicketID != "" && spec.TicketID != norm.TicketID {
			return SupportSpec{}, fmt.Errorf("support: input ticket_id %q does not match inline ticket.ticket_id %q", spec.TicketID, norm.TicketID)
		}
		spec.Ticket = &norm
		if spec.TicketID == "" {
			spec.TicketID = norm.TicketID
		}
		if spec.ThreadID == "" {
			spec.ThreadID = norm.ThreadID
		}
		if spec.Channel == "" {
			spec.Channel = norm.Channel
		}
	}
	if spec.TicketID == "" {
		return SupportSpec{}, errors.New("support: ticket_id is required")
	}
	if spec.ThreadID == "" {
		spec.ThreadID = spec.TicketID
	}
	if spec.EventKind == "" {
		spec.EventKind = EventTicketReceived
	}
	return spec, nil
}

func computeIntakeFingerprint(t Ticket) string {
	parts := []string{
		strings.ToLower(strings.TrimSpace(t.TicketID)),
		strings.ToLower(strings.TrimSpace(t.ThreadID)),
		strings.ToLower(strings.TrimSpace(t.Channel)),
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return "sup-" + hex.EncodeToString(sum[:8])
}

func uniqueSortedStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
