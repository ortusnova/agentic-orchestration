package support

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Canonical OTLP correlation attribute keys for support deliverable workflows.
const (
	AttrWorkstreamID        = cp.AttrWorkstreamID
	AttrDeployEnv           = cp.AttrDeployEnv
	AttrRunID               = "run.id"
	AttrAttempt             = cp.AttrAttempt
	AttrDeliverableStep     = cp.AttrDeliverableStep
	AttrTicketID            = "support.ticket_id"
	AttrThreadID            = "support.thread_id"
	AttrChannel             = "support.channel"
	AttrPayloadSHA          = "support.payload_sha"
	AttrPIIRedactedCount    = "support.pii_redacted_count"
	AttrPIIRedactedKinds    = "support.pii_redacted_kinds"
	AttrEscalationRequired  = "support.escalation.required"
	AttrEscalationLevel     = "support.escalation.level"
	AttrEscalationSeverity  = "support.escalation.severity"
	AttrEscalationCategory  = "support.escalation.category"
	AttrEscalationQueue     = "support.escalation.queue"
	AttrHITLStatus          = "support.hitl.status"
	AttrApprovedBy          = "support.hitl.approved_by"
	AttrApprovalID          = "support.hitl.approval_id"
	AttrCitationCount       = "support.citation_count"
	AttrProposedActionCount = "support.proposed_action_count"
	AttrHasExternalReply    = "support.has_external_reply"
	AttrHasMutatingActions  = "support.has_mutating_actions"
	AttrReplyDispatched     = "support.reply_dispatched"
	AttrActionsExecuted     = "support.actions_executed"
	AttrDryRun              = "support.dry_run"
)

// Attribute aliases the shared cp.OTLPAttribute type.
type Attribute = cp.OTLPAttribute

// StrAttr creates a string OTLP attribute.
func StrAttr(key, value string) Attribute { return cp.StrAttr(key, value) }

// IntAttr creates an integer OTLP attribute.
func IntAttr(key string, value int64) Attribute { return cp.IntAttr(key, value) }

// FloatAttr creates a floating-point OTLP attribute.
func FloatAttr(key string, value float64) Attribute { return cp.FloatAttr(key, value) }

// BoolAttr creates a boolean OTLP attribute.
func BoolAttr(key string, value bool) Attribute { return cp.BoolAttr(key, value) }

// OTLPSpan is one structured OTLP trace span emitted by support workflows.
// Span attributes are strictly PII-free and carry workstream.id, tenant.id,
// and ticket_id correlation tags alongside escalation and HITL audit metadata.
type OTLPSpan struct {
	TraceID      string      `json:"trace_id"`
	SpanID       string      `json:"span_id"`
	ParentSpanID string      `json:"parent_span_id,omitempty"`
	TenantID     string      `json:"tenant_id,omitempty"`
	Name         string      `json:"name"`
	WorkstreamID string      `json:"workstream_id"`
	TicketID     string      `json:"ticket_id"`
	DeployEnv    string      `json:"deploy_env"`
	DryRun       bool        `json:"dry_run,omitempty"`
	StartTime    time.Time   `json:"start_time"`
	EndTime      time.Time   `json:"end_time"`
	Status       string      `json:"status"` // "ok" or "error"
	ErrorMessage string      `json:"error_message,omitempty"`
	Attributes   []Attribute `json:"attributes,omitempty"`
}

// AttributeMap flattens span attributes into a string map for inspection.
func (s OTLPSpan) AttributeMap() map[string]string {
	out := make(map[string]string, len(s.Attributes)+4)
	if s.WorkstreamID != "" {
		out[AttrWorkstreamID] = s.WorkstreamID
	}
	if s.TicketID != "" {
		out[AttrTicketID] = s.TicketID
	}
	if s.DeployEnv != "" {
		out[AttrDeployEnv] = s.DeployEnv
	}
	out[AttrDryRun] = strconv.FormatBool(s.DryRun)
	for _, a := range s.Attributes {
		switch {
		case a.StringValue != nil:
			out[a.Key] = *a.StringValue
		case a.IntValue != nil:
			out[a.Key] = strconv.FormatInt(*a.IntValue, 10)
		case a.FloatValue != nil:
			out[a.Key] = strconv.FormatFloat(*a.FloatValue, 'f', -1, 64)
		case a.BoolValue != nil:
			out[a.Key] = strconv.FormatBool(*a.BoolValue)
		}
	}
	return out
}

func (s OTLPSpan) toCPSpan() cp.OTLPSpan {
	var resAttrs []cp.OTLPAttribute
	if s.TicketID != "" {
		resAttrs = append(resAttrs, cp.StrAttr(AttrTicketID, s.TicketID))
	}
	attrs := make([]cp.OTLPAttribute, 0, len(s.Attributes)+2)
	if s.TicketID != "" {
		attrs = append(attrs, cp.StrAttr(AttrTicketID, s.TicketID))
	}
	attrs = append(attrs, cp.BoolAttr(AttrDryRun, s.DryRun))
	attrs = append(attrs, s.Attributes...)
	errMsg := s.ErrorMessage
	if errMsg != "" {
		errMsg, _ = RedactPII(errMsg)
	}
	return cp.OTLPSpan{
		TraceID:       s.TraceID,
		SpanID:        s.SpanID,
		ParentSpanID:  s.ParentSpanID,
		ServiceName:   "worker-daemon-support",
		ScopeName:     "worker-daemon/deliverable/support",
		Name:          firstNonEmpty(s.Name, "support.step"),
		TenantID:      s.TenantID,
		WorkstreamID:  s.WorkstreamID,
		DeployEnv:     s.DeployEnv,
		StartTime:     s.StartTime,
		EndTime:       s.EndTime,
		Status:        s.Status,
		ErrorMessage:  errMsg,
		ResourceAttrs: resAttrs,
		Attributes:    attrs,
	}
}

// TelemetryRecorder receives structured OTLP spans emitted during support
// deliverable lifecycle steps.
type TelemetryRecorder interface {
	RecordSpan(ctx context.Context, span OTLPSpan)
}

// CPSpanRecorderAdapter adapts a shared cp.SpanRecorder to support.TelemetryRecorder.
type CPSpanRecorderAdapter struct {
	Recorder cp.SpanRecorder
}

// RecordSpan delegates to Recorder.
func (a *CPSpanRecorderAdapter) RecordSpan(ctx context.Context, span OTLPSpan) {
	if a == nil || a.Recorder == nil {
		return
	}
	a.Recorder.RecordSpan(ctx, span.toCPSpan())
}

// MemoryTelemetryRecorder stores emitted OTLPSpans in memory for tests and diagnostics.
type MemoryTelemetryRecorder struct {
	mu    sync.RWMutex
	spans []OTLPSpan
}

// RecordSpan appends span to the in-memory log.
func (m *MemoryTelemetryRecorder) RecordSpan(_ context.Context, span OTLPSpan) {
	m.mu.Lock()
	m.spans = append(m.spans, span)
	m.mu.Unlock()
}

// Spans returns a copy of all recorded spans.
func (m *MemoryTelemetryRecorder) Spans() []OTLPSpan {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.spans)
}

// BuildOTLPTracePayload delegates OTLP/HTTP JSON serialization to the shared cp package.
func BuildOTLPTracePayload(span OTLPSpan) map[string]any {
	return cp.BuildOTLPTracePayload(span.toCPSpan())
}

// StepTelemetryObserver implements deliverable.StepObserver so deliverable.Run
// emits structured OTLP spans tagged with workstream.id and support.ticket_id.
type StepTelemetryObserver struct {
	Recorder TelemetryRecorder
	Now      func() time.Time

	mu     sync.Mutex
	starts map[string]time.Time
}

// OnStepStart records the start timestamp of step.
func (o *StepTelemetryObserver) OnStepStart(_ context.Context, ws deliverable.WorkstreamContext, step string) {
	if o == nil || o.Recorder == nil {
		return
	}
	now := time.Now().UTC()
	if o.Now != nil {
		now = o.Now()
	}
	o.mu.Lock()
	if o.starts == nil {
		o.starts = make(map[string]time.Time)
	}
	o.starts[ws.RunID+":"+step] = now
	o.mu.Unlock()
}

// OnStepEnd emits a structured OTLP span for the completed step.
func (o *StepTelemetryObserver) OnStepEnd(ctx context.Context, ws deliverable.WorkstreamContext, step string, err error) {
	if o == nil || o.Recorder == nil {
		return
	}
	now := time.Now().UTC()
	if o.Now != nil {
		now = o.Now()
	}
	o.mu.Lock()
	start := o.starts[ws.RunID+":"+step]
	delete(o.starts, ws.RunID+":"+step)
	o.mu.Unlock()
	if start.IsZero() {
		start = now
	}
	var ticketID string
	var dryRun bool
	if spec, perr := parseSpec(ws.Input); perr == nil {
		ticketID = spec.TicketID
		dryRun = spec.DryRun
	}
	traceID := cp.NewTraceID()
	parentSpanID := ""
	if tc, ok := cp.TraceContextFrom(ctx); ok {
		traceID = tc.TraceID
		parentSpanID = tc.SpanID
	}
	span := OTLPSpan{
		TraceID:      traceID,
		SpanID:       cp.NewSpanID(),
		ParentSpanID: parentSpanID,
		TenantID:     ws.TenantID,
		Name:         "support." + step,
		WorkstreamID: ws.WorkstreamID,
		TicketID:     ticketID,
		DeployEnv:    ws.DeployEnv,
		DryRun:       dryRun,
		StartTime:    start,
		EndTime:      now,
		Status:       "ok",
		Attributes: []Attribute{
			StrAttr(AttrDeliverableStep, step),
			StrAttr(AttrRunID, ws.RunID),
			IntAttr(AttrAttempt, int64(ws.Attempt)),
		},
	}
	if err != nil {
		redactedErr, _ := RedactPII(err.Error())
		span.Status = "error"
		span.ErrorMessage = redactedErr
	}
	o.Recorder.RecordSpan(ctx, span)
}

func randomHex(nBytes int) string {
	if nBytes == 16 {
		return cp.NewTraceID()
	}
	return cp.NewSpanID()
}
