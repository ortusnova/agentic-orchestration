package support

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

const defaultKnowledgeLimit = 5

// Config controls adapter-wide support deliverable behavior.
type Config struct {
	// DryRun drafts responses and verifies HITL approval without dispatching
	// external replies or executing mutating actions. When true, per-event
	// inputs cannot disable dry_run.
	DryRun bool
	// WorkspaceRoot optionally persists PII-redacted intake and draft review
	// artifacts in isolated per-workstream subdirectories on the worker host.
	WorkspaceRoot string
	// RequireCitations rejects external replies in VerifyGate when zero
	// grounding citations are attached.
	RequireCitations bool
	// RequireApprovalStore refuses inline input approvals when no authoritative
	// ApprovalStore is configured on Adapter.Approvals.
	RequireApprovalStore bool
	// KnowledgeLimit bounds how many grounding citations are retrieved per
	// ExecuteSession (defaults to 5).
	KnowledgeLimit int
}

// Adapter implements deliverable.Adapter for Kind == "support", serving
// customer/user support ticket triage, grounded response drafting, escalation
// classification, mandatory Hatchet HITL gating, and exact-SHA-verified dispatch.
type Adapter struct {
	Config    Config
	Tickets   TicketSource
	Knowledge KnowledgeRetriever
	Drafter   ResponseDrafter
	Approvals ApprovalStore
	Inbox     InboxNotifier
	Replies   ReplyDispatcher
	Actions   ActionExecutor
	Telemetry TelemetryRecorder
	Log       *slog.Logger
	Now       func() time.Time
}

// Kind implements deliverable.Adapter.
func (*Adapter) Kind() string { return Kind }

// PrepareWorkspace performs ticket/thread intake validation and PII log
// redaction, writing optional PII-redacted workspace intake artifacts and
// emitting strictly PII-free structured logs and OTLP telemetry.
func (a *Adapter) PrepareWorkspace(ctx context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.Workspace{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	ticket, err := a.loadTicket(ctx, spec, deliverable.Workspace{})
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, err)
		return deliverable.Workspace{}, err
	}
	if err := ticket.Validate(); err != nil {
		a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, err)
		return deliverable.Workspace{}, err
	}
	ticket = ticket.Normalize()

	redactedTicket, redactionRep := RedactTicket(ticket)
	customerRef := HashCustomerRef(firstNonEmpty(ticket.CustomerEmail, ticket.CustomerID, ticket.ExternalRef))
	fingerprint := computeIntakeFingerprint(ticket)

	if a.Log != nil {
		a.Log.Info("support ticket intake prepared with pii log redaction",
			slog.String("workstream_id", ws.WorkstreamID),
			slog.String("ticket_id", ticket.TicketID),
			slog.String("thread_id", ticket.ThreadID),
			slog.String("channel", ticket.Channel),
			slog.String("customer_ref", customerRef),
			slog.String("redacted_subject", redactedTicket.Subject),
			slog.Int("message_count", len(ticket.Messages)),
			slog.Int("pii_redacted_count", redactionRep.TotalCount),
			slog.String("pii_redacted_kinds", strings.Join(redactionRep.Kinds(), ",")),
			slog.Bool("dry_run", dryRun),
		)
	}

	root, err := a.prepareDir(ws, ticket)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, err)
		return deliverable.Workspace{}, err
	}

	redactedJSON, err := json.Marshal(redactedTicket)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, err)
		return deliverable.Workspace{}, fmt.Errorf("support: marshal redacted ticket: %w", err)
	}

	if a.Config.WorkspaceRoot != "" && root != "" {
		if werr := writeWorkspaceArtifact(a.Config.WorkspaceRoot, root, "intake-redacted.json", redactedJSON); werr != nil {
			a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, werr)
			return deliverable.Workspace{}, werr
		}
	}

	a.recordSpan(ctx, ws, spec, "support.prepare_workspace", started, nil,
		StrAttr(AttrThreadID, ticket.ThreadID),
		StrAttr(AttrChannel, ticket.Channel),
		IntAttr(AttrPIIRedactedCount, int64(redactionRep.TotalCount)),
		StrAttr(AttrPIIRedactedKinds, strings.Join(redactionRep.Kinds(), ",")),
	)

	return deliverable.Workspace{
		RootDir: root,
		Metadata: map[string]string{
			"ticket_id":            ticket.TicketID,
			"thread_id":            ticket.ThreadID,
			"channel":              ticket.Channel,
			"customer_ref":         customerRef,
			"intake_fingerprint":   fingerprint,
			"message_count":        strconv.Itoa(len(ticket.Messages)),
			"pii_redacted":         strconv.FormatBool(redactionRep.TotalCount > 0),
			"pii_redacted_count":   strconv.Itoa(redactionRep.TotalCount),
			"pii_redacted_kinds":   strings.Join(redactionRep.Kinds(), ","),
			"redacted_subject":     redactedTicket.Subject,
			"redacted_ticket_json": string(redactedJSON),
			"dry_run":              strconv.FormatBool(dryRun),
		},
	}, nil
}

// ExecuteSession retrieves grounding citations, drafts a citation-grounded
// response with EscalationClassification and proposed mutating actions, and
// binds the exact dispatchable payload to a canonical SHA-256 PayloadSHA.
func (a *Adapter) ExecuteSession(ctx context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (deliverable.SessionResult, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.SessionResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	ticket, err := a.loadTicket(ctx, spec, space)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	if err := ticket.Validate(); err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	ticket = ticket.Normalize()
	redactedTicket, _ := RedactTicket(ticket)

	var citations []Citation
	if a.Knowledge != nil {
		limit := a.Config.KnowledgeLimit
		if limit <= 0 {
			limit = defaultKnowledgeLimit
		}
		citations, err = a.Knowledge.Retrieve(ctx, KnowledgeQuery{
			TicketID: ticket.TicketID,
			Subject:  redactedTicket.Subject,
			Body:     redactedTicket.Body,
			Tags:     slices.Clone(ticket.Tags),
			Limit:    limit,
		})
		if err != nil {
			err = fmt.Errorf("support: retrieve grounding knowledge: %w", err)
			a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
			return deliverable.SessionResult{}, err
		}
	}

	drafter := a.Drafter
	if drafter == nil {
		drafter = DefaultResponseDrafter{}
	}
	now := a.now()
	draft, err := drafter.DraftResponse(ctx, DraftRequest{
		Workstream:     ws,
		Spec:           spec,
		Ticket:         ticket,
		RedactedTicket: redactedTicket,
		Citations:      slices.Clone(citations),
		Now:            now,
	})
	if err != nil {
		err = fmt.Errorf("support: draft response: %w", err)
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}

	if draft.StopReason == "quota_exceeded" || draft.StopReason == "runaway_loop" {
		qerr := fmt.Errorf("%w: %s", deliverable.ErrQuotaStopped, draft.StopReason)
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, qerr)
		return deliverable.SessionResult{
			SessionID:   firstNonEmpty(draft.SessionID, defaultSessionID(ws, ticket.TicketID)),
			Transcript:  draft.Transcript,
			SnapshotRef: draft.SnapshotRef,
			StopReason:  draft.StopReason,
		}, qerr
	}

	if draft.TicketID == "" {
		draft.TicketID = ticket.TicketID
	} else if strings.TrimSpace(draft.TicketID) != ticket.TicketID {
		mismatchErr := fmt.Errorf("support: drafted ticket_id %q does not match intake ticket_id %q", draft.TicketID, ticket.TicketID)
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, mismatchErr)
		return deliverable.SessionResult{}, mismatchErr
	}
	if draft.ThreadID == "" {
		draft.ThreadID = ticket.ThreadID
	}
	if draft.DraftID == "" {
		draft.DraftID = fmt.Sprintf("draft-%s-%s", safeName(ticket.TicketID), safeName(ws.RunID))
	}
	if draft.SessionID == "" {
		draft.SessionID = defaultSessionID(ws, ticket.TicketID)
	}
	if draft.CreatedAt.IsZero() {
		draft.CreatedAt = now
	}
	if draft.Reply != nil {
		if draft.Reply.Channel == "" {
			draft.Reply.Channel = ticket.Channel
		}
		if draft.Reply.RecipientRef == "" {
			draft.Reply.RecipientRef = firstNonEmpty(ticket.CustomerEmail, ticket.CustomerID, ticket.ExternalRef, ticket.TicketID)
		}
	}
	draft.Escalation = draft.Escalation.Normalize()

	if err := draft.Validate(); err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}

	payloadSHA, err := ComputePayloadSHA(draft)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, err
	}
	draft.PayloadSHA = payloadSHA

	draftJSON, err := json.Marshal(draft)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, fmt.Errorf("support: marshal response draft: %w", err)
	}
	escJSON, err := marshalRedactedEscalation(draft.Escalation)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.execute_session", started, err)
		return deliverable.SessionResult{}, fmt.Errorf("support: marshal escalation classification: %w", err)
	}

	summaryMD := draft.RenderSummaryMarkdown()
	if a.Config.WorkspaceRoot != "" && space.RootDir != "" {
		if werr := writeWorkspaceArtifact(a.Config.WorkspaceRoot, space.RootDir, "draft-review.md", []byte(summaryMD)); werr != nil {
			a.recordSpan(ctx, ws, spec, "support.execute_session", started, werr)
			return deliverable.SessionResult{}, werr
		}
		if werr := writeWorkspaceArtifact(a.Config.WorkspaceRoot, space.RootDir, "escalation.json", escJSON); werr != nil {
			a.recordSpan(ctx, ws, spec, "support.execute_session", started, werr)
			return deliverable.SessionResult{}, werr
		}
	}

	allCitations := draft.AllCitations()
	mutating := draft.MutatingActions()
	meta := map[string]string{
		"ticket_id":               draft.TicketID,
		"thread_id":               draft.ThreadID,
		"channel":                 ticket.Channel,
		"draft_id":                draft.DraftID,
		"payload_sha":             payloadSHA,
		"draft_json":              string(draftJSON),
		"citation_count":          strconv.Itoa(len(allCitations)),
		"grounded":                strconv.FormatBool(len(allCitations) > 0),
		"has_external_reply":      strconv.FormatBool(draft.HasExternalReply()),
		"has_mutating_actions":    strconv.FormatBool(len(mutating) > 0),
		"proposed_action_count":   strconv.Itoa(len(draft.ProposedActions)),
		"requires_human_approval": strconv.FormatBool(draft.RequiresHITL() || draft.Escalation.Required),
		"dry_run":                 strconv.FormatBool(dryRun),
	}
	attachEscalationMetadata(meta, draft.Escalation, string(escJSON))

	if a.Log != nil {
		a.Log.Info("support response drafted and classified",
			slog.String("workstream_id", ws.WorkstreamID),
			slog.String("ticket_id", draft.TicketID),
			slog.String("payload_sha", payloadSHA),
			slog.String("escalation_level", string(draft.Escalation.Level)),
			slog.String("escalation_severity", string(draft.Escalation.Severity)),
			slog.String("escalation_category", draft.Escalation.Category),
			slog.Bool("escalation_required", draft.Escalation.Required),
			slog.Int("citation_count", len(allCitations)),
			slog.Int("proposed_action_count", len(draft.ProposedActions)),
			slog.Bool("has_external_reply", draft.HasExternalReply()),
			slog.Bool("has_mutating_actions", len(mutating) > 0),
		)
	}

	a.recordSpan(ctx, ws, spec, "support.execute_session", started, nil,
		StrAttr(AttrThreadID, draft.ThreadID),
		StrAttr(AttrChannel, ticket.Channel),
		StrAttr(AttrPayloadSHA, payloadSHA),
		BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
		StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
		StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
		StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		StrAttr(AttrEscalationQueue, draft.Escalation.TargetQueue),
		IntAttr(AttrCitationCount, int64(len(allCitations))),
		IntAttr(AttrProposedActionCount, int64(len(draft.ProposedActions))),
		BoolAttr(AttrHasExternalReply, draft.HasExternalReply()),
		BoolAttr(AttrHasMutatingActions, len(mutating) > 0),
	)

	return deliverable.SessionResult{
		SessionID:   draft.SessionID,
		Transcript:  draft.Transcript,
		SnapshotRef: draft.SnapshotRef,
		Summary:     summaryMD,
		StopReason:  draft.StopReason,
		Metadata:    meta,
	}, nil
}

// VerifyGate enforces the mandatory Hatchet HITL approval gate before any
// external customer/user reply or proposed mutating action is dispatched,
// returning GateResult{NeedsHuman: true} (deliverable.ErrHumanWait) until an
// exact-SHA operator approval is verified.
func (a *Adapter) VerifyGate(ctx context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	started := a.now()
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.GateResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	draft, err := decodeDraftFromSession(session)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, err)
		return deliverable.GateResult{}, err
	}
	draft.Escalation = draft.Escalation.Normalize()
	if err := draft.Validate(); err != nil {
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, err)
		return deliverable.GateResult{}, err
	}
	if strings.TrimSpace(draft.TicketID) != spec.TicketID {
		mismatchErr := fmt.Errorf("support: draft ticket_id %q does not match workstream ticket_id %q", draft.TicketID, spec.TicketID)
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, mismatchErr)
		return deliverable.GateResult{}, mismatchErr
	}

	expectedSHA, err := ComputePayloadSHA(draft)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, err)
		return deliverable.GateResult{}, err
	}
	escJSON, err := marshalRedactedEscalation(draft.Escalation)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, err)
		return deliverable.GateResult{}, fmt.Errorf("support: marshal escalation classification: %w", err)
	}

	allCitations := draft.AllCitations()
	mutating := draft.MutatingActions()
	channel := firstNonEmpty(session.Metadata["channel"], spec.Channel)
	if channel == "" && draft.Reply != nil {
		channel = draft.Reply.Channel
	}

	evidence := map[string]string{
		"ticket_id":             draft.TicketID,
		"thread_id":             firstNonEmpty(draft.ThreadID, draft.TicketID),
		"channel":               channel,
		"draft_id":              draft.DraftID,
		"payload_sha":           expectedSHA,
		"citation_count":        strconv.Itoa(len(allCitations)),
		"grounded":              strconv.FormatBool(len(allCitations) > 0),
		"has_external_reply":    strconv.FormatBool(draft.HasExternalReply()),
		"has_mutating_actions":  strconv.FormatBool(len(mutating) > 0),
		"proposed_action_count": strconv.Itoa(len(draft.ProposedActions)),
		"dry_run":               strconv.FormatBool(dryRun),
	}
	attachEscalationMetadata(evidence, draft.Escalation, string(escJSON))

	// Fail closed if session metadata SHA disagrees with recomputed canonical payload SHA.
	if sessionSHA := strings.TrimSpace(session.Metadata["payload_sha"]); sessionSHA != "" && !MatchesExactSHA(sessionSHA, expectedSHA) {
		reason := fmt.Sprintf("session payload_sha %q does not match canonical draft payload_sha %q; fresh human approval required", sessionSHA, expectedSHA)
		evidence["approval_status"] = string(approvalSHAMismatch)
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "waiting"),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      GateNameHITL,
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}
	if draft.PayloadSHA != "" && !MatchesExactSHA(draft.PayloadSHA, expectedSHA) {
		reason := fmt.Sprintf("draft payload_sha %q does not match canonical payload_sha %q; fresh human approval required", draft.PayloadSHA, expectedSHA)
		evidence["approval_status"] = string(approvalSHAMismatch)
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "waiting"),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      GateNameHITL,
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}
	draft.PayloadSHA = expectedSHA

	// Optional citation grounding bar before queuing/approving outbound customer replies.
	if draft.HasExternalReply() && (a.Config.RequireCitations || spec.RequireCitations) && len(allCitations) == 0 {
		reason := "drafted external support reply has zero grounding citations"
		evidence["approval_status"] = "blocked_ungrounded"
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "rejected_ungrounded"),
			IntAttr(AttrCitationCount, 0),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GateNameGrounding,
			VerdictReason: reason,
			Evidence:      evidence,
		}, nil
	}

	if !draft.RequiresHITL() && !draft.Escalation.Required {
		evidence["approval_status"] = "not_required"
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "not_required"),
			BoolAttr(AttrEscalationRequired, false),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		)
		return deliverable.GateResult{
			Passed:        true,
			GateName:      GateNameHITL,
			VerdictReason: "internal triage only; no external reply or mutating action",
			Evidence:      evidence,
		}, nil
	}

	outcome, err := a.evaluateApproval(ctx, ws, spec, draft, expectedSHA)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, err,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "error"),
		)
		return deliverable.GateResult{}, fmt.Errorf("support: verify human approval: %w", err)
	}

	switch outcome.status {
	case approvalGranted:
		evidence["approval_status"] = "approved"
		evidence["approved_sha"] = outcome.record.PayloadSHA
		evidence["approval_id"] = outcome.record.ApprovalID
		evidence["approved_by"] = outcome.record.Approver
		if !outcome.record.ApprovedAt.IsZero() {
			evidence["approved_at"] = outcome.record.ApprovedAt.UTC().Format(time.RFC3339)
		}
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrThreadID, draft.ThreadID),
			StrAttr(AttrChannel, channel),
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "approved"),
			StrAttr(AttrApprovedBy, outcome.record.Approver),
			StrAttr(AttrApprovalID, outcome.record.ApprovalID),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
			StrAttr(AttrEscalationQueue, draft.Escalation.TargetQueue),
			IntAttr(AttrCitationCount, int64(len(allCitations))),
			IntAttr(AttrProposedActionCount, int64(len(draft.ProposedActions))),
		)
		return deliverable.GateResult{
			Passed:        true,
			NeedsHuman:    false,
			GateName:      GateNameHITL,
			VerdictReason: fmt.Sprintf("exact-SHA human approval verified by %s", outcome.record.Approver),
			Evidence:      evidence,
		}, nil

	case approvalRejected:
		evidence["approval_status"] = "rejected"
		evidence["approval_id"] = outcome.record.ApprovalID
		evidence["approved_by"] = outcome.record.Approver
		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "rejected"),
			StrAttr(AttrApprovedBy, outcome.record.Approver),
			StrAttr(AttrApprovalID, outcome.record.ApprovalID),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    false,
			GateName:      GateNameHITL,
			VerdictReason: outcome.reason,
			Evidence:      evidence,
		}, nil

	default:
		evidence["approval_status"] = string(outcome.status)
		if a.Inbox != nil {
			receipt, ierr := a.Inbox.NotifyHITLReview(ctx, HITLReviewRequest{
				WorkstreamID:    ws.WorkstreamID,
				RunID:           ws.RunID,
				DeployEnv:       ws.DeployEnv,
				TicketID:        draft.TicketID,
				ThreadID:        firstNonEmpty(draft.ThreadID, draft.TicketID),
				PayloadSHA:      expectedSHA,
				Reason:          outcome.reason,
				Escalation:      draft.Escalation,
				Citations:       allCitations,
				ProposedActions: slices.Clone(draft.ProposedActions),
				HasReply:        draft.HasExternalReply(),
				SummaryMarkdown: draft.RenderSummaryMarkdown(),
				CreatedAt:       a.now(),
			})
			if ierr != nil {
				a.recordSpan(ctx, ws, spec, "support.verify_gate", started, ierr,
					StrAttr(AttrPayloadSHA, expectedSHA),
					StrAttr(AttrHITLStatus, "inbox_error"),
				)
				return deliverable.GateResult{}, fmt.Errorf("support: notify HITL inbox: %w", ierr)
			}
			if receipt.ItemID != "" {
				evidence["inbox_item_id"] = receipt.ItemID
			}
			if receipt.URL != "" {
				evidence["inbox_item_url"] = receipt.URL
			}
		}

		a.recordSpan(ctx, ws, spec, "support.verify_gate", started, nil,
			StrAttr(AttrThreadID, draft.ThreadID),
			StrAttr(AttrChannel, channel),
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "waiting"),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
			StrAttr(AttrEscalationQueue, draft.Escalation.TargetQueue),
			IntAttr(AttrCitationCount, int64(len(allCitations))),
			IntAttr(AttrProposedActionCount, int64(len(draft.ProposedActions))),
			BoolAttr(AttrHasExternalReply, draft.HasExternalReply()),
			BoolAttr(AttrHasMutatingActions, len(mutating) > 0),
		)
		return deliverable.GateResult{
			Passed:        false,
			NeedsHuman:    true,
			GateName:      GateNameHITL,
			VerdictReason: outcome.reason,
			Evidence:      evidence,
		}, nil
	}
}

// ShipDeliverable re-verifies exact-SHA human approval fail-closed before
// invoking ReplyDispatcher or ActionExecutor, dispatching strictly the approved
// payload and recording structured escalation and telemetry metadata.
func (a *Adapter) ShipDeliverable(ctx context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	started := a.now()
	if gate.NeedsHuman {
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrHumanWait, gate.VerdictReason)
	}
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: cannot ship unverified gate %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec, err := parseSpec(ws.Input)
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	dryRun := a.effectiveDryRun(spec)

	draft, err := decodeDraftFromSession(session)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, err)
		return deliverable.ShipResult{}, err
	}
	draft.Escalation = draft.Escalation.Normalize()
	if err := draft.Validate(); err != nil {
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, err)
		return deliverable.ShipResult{}, err
	}
	if strings.TrimSpace(draft.TicketID) != spec.TicketID {
		mismatchErr := fmt.Errorf("support: draft ticket_id %q does not match workstream ticket_id %q", draft.TicketID, spec.TicketID)
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, mismatchErr)
		return deliverable.ShipResult{}, mismatchErr
	}

	expectedSHA, err := ComputePayloadSHA(draft)
	if err != nil {
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, err)
		return deliverable.ShipResult{}, err
	}

	// Defense-in-depth: gate evidence payload_sha must match the exact payload
	// currently being shipped.
	if !MatchesExactSHA(gate.Evidence["payload_sha"], expectedSHA) {
		waitErr := fmt.Errorf("%w: gate evidence payload_sha %q does not match drafted payload_sha %q",
			deliverable.ErrHumanWait, gate.Evidence["payload_sha"], expectedSHA)
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, waitErr,
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, "sha_mismatch"),
		)
		return deliverable.ShipResult{}, waitErr
	}

	var approval ApprovalRecord
	if draft.RequiresHITL() || draft.Escalation.Required {
		outcome, aerr := a.evaluateApproval(ctx, ws, spec, draft, expectedSHA)
		if aerr != nil {
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, aerr,
				StrAttr(AttrPayloadSHA, expectedSHA),
				StrAttr(AttrHITLStatus, "error"),
			)
			return deliverable.ShipResult{}, fmt.Errorf("support: re-verify human approval: %w", aerr)
		}
		switch outcome.status {
		case approvalGranted:
			approval = outcome.record
		case approvalRejected:
			rejErr := fmt.Errorf("%w: %s", deliverable.ErrGateFailed, outcome.reason)
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, rejErr,
				StrAttr(AttrPayloadSHA, expectedSHA),
				StrAttr(AttrHITLStatus, "rejected"),
			)
			return deliverable.ShipResult{}, rejErr
		default:
			waitErr := fmt.Errorf("%w: %s", deliverable.ErrHumanWait, outcome.reason)
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, waitErr,
				StrAttr(AttrPayloadSHA, expectedSHA),
				StrAttr(AttrHITLStatus, string(outcome.status)),
			)
			return deliverable.ShipResult{}, waitErr
		}
	}

	escJSON, err := marshalRedactedEscalation(draft.Escalation)
	if err != nil {
		return deliverable.ShipResult{}, fmt.Errorf("support: marshal escalation classification: %w", err)
	}
	hitlStatus := "not_required"
	if draft.RequiresHITL() || draft.Escalation.Required {
		hitlStatus = "approved"
	}
	allCitations := draft.AllCitations()
	mutatingActions := draft.MutatingActions()
	channel := firstNonEmpty(session.Metadata["channel"], spec.Channel)
	if channel == "" && draft.Reply != nil {
		channel = draft.Reply.Channel
	}

	meta := map[string]string{
		"ticket_id":             draft.TicketID,
		"thread_id":             firstNonEmpty(draft.ThreadID, draft.TicketID),
		"channel":               channel,
		"draft_id":              draft.DraftID,
		"payload_sha":           expectedSHA,
		"approved_sha":          approval.PayloadSHA,
		"approval_id":           approval.ApprovalID,
		"approved_by":           approval.Approver,
		"citation_count":        strconv.Itoa(len(allCitations)),
		"grounded":              strconv.FormatBool(len(allCitations) > 0),
		"reply_dispatched":      "false",
		"actions_executed":      "0",
		"proposed_action_count": strconv.Itoa(len(draft.ProposedActions)),
		"dry_run":               strconv.FormatBool(dryRun),
	}
	if !approval.ApprovedAt.IsZero() {
		meta["approved_at"] = approval.ApprovedAt.UTC().Format(time.RFC3339)
	}
	attachEscalationMetadata(meta, draft.Escalation, string(escJSON))

	if dryRun {
		a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, nil,
			StrAttr(AttrThreadID, draft.ThreadID),
			StrAttr(AttrChannel, channel),
			StrAttr(AttrPayloadSHA, expectedSHA),
			StrAttr(AttrHITLStatus, hitlStatus),
			StrAttr(AttrApprovedBy, approval.Approver),
			StrAttr(AttrApprovalID, approval.ApprovalID),
			BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
			StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
			StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
			StrAttr(AttrEscalationCategory, draft.Escalation.Category),
			StrAttr(AttrEscalationQueue, draft.Escalation.TargetQueue),
			IntAttr(AttrCitationCount, int64(len(allCitations))),
			BoolAttr(AttrReplyDispatched, false),
			IntAttr(AttrActionsExecuted, 0),
		)
		return deliverable.ShipResult{
			Shipped:   true,
			CommitSHA: expectedSHA,
			Metadata:  meta,
		}, nil
	}

	var artifactURL string
	replyDispatched := false
	if draft.HasExternalReply() {
		if a.Replies == nil {
			err := errors.New("support: reply dispatcher is not configured")
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, err)
			return deliverable.ShipResult{}, err
		}
		replyReceipt, rerr := a.Replies.DispatchReply(ctx, DispatchReplyRequest{
			WorkstreamID: ws.WorkstreamID,
			RunID:        ws.RunID,
			TicketID:     draft.TicketID,
			ThreadID:     firstNonEmpty(draft.ThreadID, draft.TicketID),
			PayloadSHA:   expectedSHA,
			Reply:        cloneExternalReply(*draft.Reply),
			Escalation:   draft.Escalation,
			Approval:     approval,
		})
		if rerr != nil {
			rerr = fmt.Errorf("support: dispatch approved reply: %w", rerr)
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, rerr,
				StrAttr(AttrPayloadSHA, expectedSHA),
			)
			return deliverable.ShipResult{}, rerr
		}
		replyDispatched = true
		artifactURL = replyReceipt.URL
		meta["reply_dispatched"] = "true"
		meta["reply_message_id"] = replyReceipt.MessageID
		if replyReceipt.URL != "" {
			meta["reply_url"] = replyReceipt.URL
		}
	}

	actionReceipts := make([]ActionReceipt, 0, len(mutatingActions))
	if len(mutatingActions) > 0 {
		if a.Actions == nil {
			err := errors.New("support: action executor is not configured")
			a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, err)
			return deliverable.ShipResult{}, err
		}
		for _, act := range mutatingActions {
			rec, aerr := a.Actions.ExecuteAction(ctx, ExecuteActionRequest{
				WorkstreamID: ws.WorkstreamID,
				RunID:        ws.RunID,
				TicketID:     draft.TicketID,
				ThreadID:     firstNonEmpty(draft.ThreadID, draft.TicketID),
				PayloadSHA:   expectedSHA,
				Action:       cloneProposedAction(act),
				Escalation:   draft.Escalation,
				Approval:     approval,
			})
			if aerr != nil {
				aerr = fmt.Errorf("support: execute approved action %s: %w", act.ActionID, aerr)
				a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, aerr,
					StrAttr(AttrPayloadSHA, expectedSHA),
				)
				return deliverable.ShipResult{}, aerr
			}
			actionReceipts = append(actionReceipts, rec)
		}
		receiptsJSON, merr := json.Marshal(actionReceipts)
		if merr != nil {
			return deliverable.ShipResult{}, fmt.Errorf("support: marshal action receipts: %w", merr)
		}
		meta["actions_executed"] = strconv.Itoa(len(actionReceipts))
		meta["action_receipts_json"] = string(receiptsJSON)
	}

	if a.Log != nil {
		a.Log.Info("support deliverable dispatched after exact-sha hitl verification",
			slog.String("workstream_id", ws.WorkstreamID),
			slog.String("ticket_id", draft.TicketID),
			slog.String("payload_sha", expectedSHA),
			slog.String("approved_by", approval.Approver),
			slog.String("approval_id", approval.ApprovalID),
			slog.String("escalation_level", string(draft.Escalation.Level)),
			slog.String("escalation_severity", string(draft.Escalation.Severity)),
			slog.Bool("reply_dispatched", replyDispatched),
			slog.Int("actions_executed", len(actionReceipts)),
		)
	}

	a.recordSpan(ctx, ws, spec, "support.ship_deliverable", started, nil,
		StrAttr(AttrThreadID, draft.ThreadID),
		StrAttr(AttrChannel, channel),
		StrAttr(AttrPayloadSHA, expectedSHA),
		StrAttr(AttrHITLStatus, hitlStatus),
		StrAttr(AttrApprovedBy, approval.Approver),
		StrAttr(AttrApprovalID, approval.ApprovalID),
		BoolAttr(AttrEscalationRequired, draft.Escalation.Required),
		StrAttr(AttrEscalationLevel, string(draft.Escalation.Level)),
		StrAttr(AttrEscalationSeverity, string(draft.Escalation.Severity)),
		StrAttr(AttrEscalationCategory, draft.Escalation.Category),
		StrAttr(AttrEscalationQueue, draft.Escalation.TargetQueue),
		IntAttr(AttrCitationCount, int64(len(allCitations))),
		BoolAttr(AttrReplyDispatched, replyDispatched),
		IntAttr(AttrActionsExecuted, int64(len(actionReceipts))),
	)

	return deliverable.ShipResult{
		Shipped:     true,
		ArtifactURL: artifactURL,
		CommitSHA:   expectedSHA,
		Metadata:    meta,
	}, nil
}

type approvalStatus string

const (
	approvalGranted     approvalStatus = "approved"
	approvalPending     approvalStatus = "pending"
	approvalRejected    approvalStatus = "rejected"
	approvalSHAMismatch approvalStatus = "sha_mismatch"
	approvalExpired     approvalStatus = "expired"
	approvalInvalid     approvalStatus = "invalid"
)

type approvalOutcome struct {
	status approvalStatus
	record ApprovalRecord
	reason string
}

func (a *Adapter) evaluateApproval(ctx context.Context, ws deliverable.WorkstreamContext, spec SupportSpec, draft ResponseDraft, expectedSHA string) (approvalOutcome, error) {
	var (
		rec   ApprovalRecord
		found bool
	)

	if a.Approvals != nil {
		// Authoritative ApprovalStore always wins; inline input approval can never
		// bypass or override it.
		r, ok, err := a.Approvals.GetApproval(ctx, ApprovalQuery{
			WorkstreamID: ws.WorkstreamID,
			TicketID:     draft.TicketID,
			PayloadSHA:   expectedSHA,
		})
		if err != nil {
			return approvalOutcome{}, err
		}
		if !ok {
			return approvalOutcome{
				status: approvalPending,
				reason: fmt.Sprintf("awaiting human approval for exact payload_sha %s before external reply or mutating action", expectedSHA),
			}, nil
		}
		if spec.Approval != nil && strings.TrimSpace(spec.Approval.PayloadSHA) != "" && !MatchesExactSHA(spec.Approval.PayloadSHA, expectedSHA) {
			return approvalOutcome{
				status: approvalSHAMismatch,
				record: r,
				reason: fmt.Sprintf("inline approval payload_sha %q does not match drafted payload_sha %s", spec.Approval.PayloadSHA, expectedSHA),
			}, nil
		}
		rec = r
		found = true
	} else {
		if a.Config.RequireApprovalStore {
			return approvalOutcome{
				status: approvalPending,
				reason: "authoritative approval store is required but not configured (fail-closed)",
			}, nil
		}
		if spec.Approval != nil {
			rec = *spec.Approval
			found = true
		}
	}

	if !found {
		return approvalOutcome{
			status: approvalPending,
			reason: fmt.Sprintf("awaiting human approval for exact payload_sha %s before external reply or mutating action", expectedSHA),
		}, nil
	}

	decision := ApprovalDecision(strings.ToLower(strings.TrimSpace(string(rec.Decision))))
	if decision == DecisionRejected {
		reason := fmt.Sprintf("operator %q rejected drafted support payload %s", firstNonEmpty(rec.Approver, "unknown"), expectedSHA)
		if note := strings.TrimSpace(rec.Note); note != "" {
			redactedNote, _ := RedactPII(note)
			reason += ": " + redactedNote
		}
		return approvalOutcome{
			status: approvalRejected,
			record: rec,
			reason: reason,
		}, nil
	}
	if decision == "" || decision == DecisionPending {
		return approvalOutcome{
			status: approvalPending,
			record: rec,
			reason: fmt.Sprintf("human approval for payload_sha %s is still pending", expectedSHA),
		}, nil
	}
	if decision != DecisionApproved {
		return approvalOutcome{
			status: approvalInvalid,
			record: rec,
			reason: fmt.Sprintf("unsupported approval decision %q for payload_sha %s (fail-closed)", rec.Decision, expectedSHA),
		}, nil
	}

	if strings.TrimSpace(rec.Approver) == "" {
		return approvalOutcome{
			status: approvalInvalid,
			record: rec,
			reason: fmt.Sprintf("approval for payload_sha %s is missing human approver identity (fail-closed)", expectedSHA),
		}, nil
	}
	if rec.WorkstreamID != "" && rec.WorkstreamID != ws.WorkstreamID {
		return approvalOutcome{
			status: approvalInvalid,
			record: rec,
			reason: fmt.Sprintf("approval workstream_id %q does not match active workstream %q (fail-closed)", rec.WorkstreamID, ws.WorkstreamID),
		}, nil
	}
	if rec.TicketID != "" && rec.TicketID != draft.TicketID {
		return approvalOutcome{
			status: approvalInvalid,
			record: rec,
			reason: fmt.Sprintf("approval ticket_id %q does not match ticket %q (fail-closed)", rec.TicketID, draft.TicketID),
		}, nil
	}
	if !MatchesExactSHA(rec.PayloadSHA, expectedSHA) {
		return approvalOutcome{
			status: approvalSHAMismatch,
			record: rec,
			reason: fmt.Sprintf("approval payload_sha %q does not match exact drafted payload_sha %s; re-approval required", rec.PayloadSHA, expectedSHA),
		}, nil
	}
	if !rec.ExpiresAt.IsZero() && a.now().After(rec.ExpiresAt) {
		return approvalOutcome{
			status: approvalExpired,
			record: rec,
			reason: fmt.Sprintf("human approval for payload_sha %s expired at %s; re-approval required", expectedSHA, rec.ExpiresAt.UTC().Format(time.RFC3339)),
		}, nil
	}

	return approvalOutcome{
		status: approvalGranted,
		record: rec,
	}, nil
}

func (a *Adapter) loadTicket(ctx context.Context, spec SupportSpec, space deliverable.Workspace) (Ticket, error) {
	if spec.Ticket != nil {
		return *spec.Ticket, nil
	}
	if a.Tickets != nil {
		t, err := a.Tickets.FetchTicket(ctx, spec.TicketID, spec.ThreadID)
		if err != nil {
			return Ticket{}, fmt.Errorf("support: fetch ticket %s: %w", spec.TicketID, err)
		}
		if t.TicketID == "" {
			t.TicketID = spec.TicketID
		}
		if t.ThreadID == "" {
			t.ThreadID = spec.ThreadID
		}
		if t.Channel == "" {
			t.Channel = spec.Channel
		}
		return t, nil
	}
	if raw := space.Metadata["redacted_ticket_json"]; raw != "" {
		var t Ticket
		if err := json.Unmarshal([]byte(raw), &t); err != nil {
			return Ticket{}, fmt.Errorf("support: decode workspace ticket: %w", err)
		}
		return t, nil
	}
	return Ticket{}, fmt.Errorf("support: ticket %q payload missing and no TicketSource is configured", spec.TicketID)
}

func (a *Adapter) effectiveDryRun(spec SupportSpec) bool {
	return a.Config.DryRun || spec.DryRun
}

func (a *Adapter) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

func (a *Adapter) prepareDir(ws deliverable.WorkstreamContext, ticket Ticket) (string, error) {
	name := safeName(firstNonEmpty(ws.WorkstreamID, ticket.TicketID, ws.RunID))
	if a.Config.WorkspaceRoot == "" {
		return "/support/" + name, nil
	}
	dir := filepath.Join(a.Config.WorkspaceRoot, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("support: create workspace dir: %w", err)
	}
	return dir, nil
}

func (a *Adapter) recordSpan(ctx context.Context, ws deliverable.WorkstreamContext, spec SupportSpec, name string, started time.Time, err error, extra ...Attribute) {
	if a.Telemetry == nil {
		return
	}
	span := OTLPSpan{
		TraceID:      randomHex(16),
		SpanID:       randomHex(8),
		Name:         name,
		WorkstreamID: ws.WorkstreamID,
		TicketID:     spec.TicketID,
		DeployEnv:    ws.DeployEnv,
		DryRun:       a.effectiveDryRun(spec),
		StartTime:    started,
		EndTime:      a.now(),
		Status:       "ok",
		Attributes: append([]Attribute{
			StrAttr(AttrRunID, ws.RunID),
			IntAttr(AttrAttempt, int64(ws.Attempt)),
		}, extra...),
	}
	if err != nil {
		redactedErr, _ := RedactPII(err.Error())
		span.Status = "error"
		span.ErrorMessage = redactedErr
	}
	a.Telemetry.RecordSpan(ctx, span)
}

func marshalRedactedEscalation(esc EscalationClassification) ([]byte, error) {
	redacted := esc
	if redacted.Reason != "" {
		redacted.Reason, _ = RedactPII(redacted.Reason)
	}
	return json.Marshal(redacted)
}

func attachEscalationMetadata(dst map[string]string, esc EscalationClassification, escJSON string) {
	dst["escalation_required"] = strconv.FormatBool(esc.Required)
	dst["escalation_level"] = string(esc.Level)
	dst["escalation_severity"] = string(esc.Severity)
	dst["escalation_category"] = esc.Category
	dst["escalation_queue"] = esc.TargetQueue
	dst["escalation_confidence"] = strconv.FormatFloat(esc.Confidence, 'f', 2, 64)
	dst["escalation_urgent"] = strconv.FormatBool(esc.RequiresUrgent)
	if esc.Reason != "" {
		redactedReason, _ := RedactPII(esc.Reason)
		dst["escalation_reason"] = redactedReason
	}
	if len(esc.Signals) > 0 {
		dst["escalation_signals"] = strings.Join(esc.Signals, ",")
	}
	if escJSON != "" {
		dst["escalation_json"] = escJSON
	}
}

func decodeDraftFromSession(session deliverable.SessionResult) (ResponseDraft, error) {
	raw := session.Metadata["draft_json"]
	if raw == "" {
		return ResponseDraft{}, errors.New("support: session metadata is missing draft_json")
	}
	var draft ResponseDraft
	if err := json.Unmarshal([]byte(raw), &draft); err != nil {
		return ResponseDraft{}, fmt.Errorf("support: decode draft_json: %w", err)
	}
	return draft, nil
}

func cloneExternalReply(r ExternalReply) ExternalReply {
	out := r
	if r.Headers != nil {
		out.Headers = maps.Clone(r.Headers)
	}
	if len(r.Citations) > 0 {
		out.Citations = slices.Clone(r.Citations)
	}
	return out
}

func cloneProposedAction(a ProposedAction) ProposedAction {
	out := a
	if a.Parameters != nil {
		out.Parameters = maps.Clone(a.Parameters)
	}
	return out
}

func defaultSessionID(ws deliverable.WorkstreamContext, ticketID string) string {
	return fmt.Sprintf("support-%s-%s", safeName(ticketID), safeName(ws.RunID))
}

func writeWorkspaceArtifact(root, dir, name string, data []byte) error {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("support: resolve workspace root: %w", err)
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("support: resolve workspace dir: %w", err)
	}
	rel, err := filepath.Rel(absRoot, absDir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("support: workspace dir %q escapes root", dir)
	}
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return fmt.Errorf("support: create workspace dir: %w", err)
	}
	r, err := os.OpenRoot(absDir)
	if err != nil {
		return fmt.Errorf("support: open workspace dir: %w", err)
	}
	defer func() { _ = r.Close() }()

	f, err := r.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("support: write %s: %w", name, err)
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		return fmt.Errorf("support: write %s: %w", name, werr)
	}
	if cerr != nil {
		return fmt.Errorf("support: close %s: %w", name, cerr)
	}
	return nil
}

func safeName(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.', c == '_':
		default:
			b[i] = '_'
		}
	}
	out := strings.Trim(string(b), ".")
	if out == "" || out == "." || out == ".." {
		return "support"
	}
	return out
}
