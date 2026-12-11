package support

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Canonical OTLP correlation attribute keys for support deliverable workflows
// (docs/telemetry.md plus support triage, escalation, and HITL gate tags).
const (
	AttrWorkstreamID        = "workstream.id"
	AttrDeployEnv           = "deploy.env"
	AttrRunID               = "run.id"
	AttrAttempt             = "attempt"
	AttrDeliverableStep     = "deliverable.step"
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

// Attribute is a single OTLP key-value pair serialized in OTLP/HTTP JSON format.
type Attribute struct {
	Key         string   `json:"key"`
	StringValue *string  `json:"string_value,omitempty"`
	IntValue    *int64   `json:"int_value,omitempty"`
	FloatValue  *float64 `json:"float_value,omitempty"`
	BoolValue   *bool    `json:"bool_value,omitempty"`
}

// StrAttr creates a string OTLP attribute.
func StrAttr(key, value string) Attribute {
	return Attribute{Key: key, StringValue: &value}
}

// IntAttr creates an integer OTLP attribute.
func IntAttr(key string, value int64) Attribute {
	return Attribute{Key: key, IntValue: &value}
}

// FloatAttr creates a floating-point OTLP attribute.
func FloatAttr(key string, value float64) Attribute {
	return Attribute{Key: key, FloatValue: &value}
}

// BoolAttr creates a boolean OTLP attribute.
func BoolAttr(key string, value bool) Attribute {
	return Attribute{Key: key, BoolValue: &value}
}

// OTLPSpan is one structured OTLP trace span emitted by support workflows.
// Span attributes are strictly PII-free and carry workstream.id and ticket_id
// correlation tags alongside escalation and HITL audit metadata.
type OTLPSpan struct {
	TraceID      string      `json:"trace_id"`
	SpanID       string      `json:"span_id"`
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

// TelemetryRecorder receives structured OTLP spans emitted during support
// deliverable lifecycle steps.
type TelemetryRecorder interface {
	RecordSpan(ctx context.Context, span OTLPSpan)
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

type otlpKV struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
}

func toOTLPKV(a Attribute) otlpKV {
	switch {
	case a.StringValue != nil:
		v := *a.StringValue
		return otlpKV{Key: a.Key, Value: otlpAnyValue{StringValue: &v}}
	case a.IntValue != nil:
		v := strconv.FormatInt(*a.IntValue, 10)
		return otlpKV{Key: a.Key, Value: otlpAnyValue{IntValue: &v}}
	case a.FloatValue != nil:
		v := *a.FloatValue
		return otlpKV{Key: a.Key, Value: otlpAnyValue{DoubleValue: &v}}
	case a.BoolValue != nil:
		v := *a.BoolValue
		return otlpKV{Key: a.Key, Value: otlpAnyValue{BoolValue: &v}}
	default:
		empty := ""
		return otlpKV{Key: a.Key, Value: otlpAnyValue{StringValue: &empty}}
	}
}

// BuildOTLPTracePayload serializes span into an OTLP/HTTP JSON
// ExportTraceServiceRequest document carrying workstream.id and support.ticket_id.
func BuildOTLPTracePayload(span OTLPSpan) map[string]any {
	traceID := span.TraceID
	if traceID == "" {
		traceID = randomHex(16)
	}
	spanID := span.SpanID
	if spanID == "" {
		spanID = randomHex(8)
	}
	start := span.StartTime
	if start.IsZero() {
		start = time.Now().UTC()
	}
	end := span.EndTime
	if end.IsZero() || end.Before(start) {
		end = start
	}

	resourceAttrs := []otlpKV{
		toOTLPKV(StrAttr("service.name", "worker-daemon-support")),
		toOTLPKV(StrAttr(AttrDeployEnv, firstNonEmpty(span.DeployEnv, "unknown"))),
	}
	if span.WorkstreamID != "" {
		resourceAttrs = append(resourceAttrs, toOTLPKV(StrAttr(AttrWorkstreamID, span.WorkstreamID)))
	}
	if span.TicketID != "" {
		resourceAttrs = append(resourceAttrs, toOTLPKV(StrAttr(AttrTicketID, span.TicketID)))
	}

	seen := map[string]struct{}{}
	spanAttrs := make([]otlpKV, 0, len(span.Attributes)+4)
	addAttr := func(a Attribute) {
		if _, dup := seen[a.Key]; dup {
			return
		}
		seen[a.Key] = struct{}{}
		spanAttrs = append(spanAttrs, toOTLPKV(a))
	}
	if span.WorkstreamID != "" {
		addAttr(StrAttr(AttrWorkstreamID, span.WorkstreamID))
	}
	if span.TicketID != "" {
		addAttr(StrAttr(AttrTicketID, span.TicketID))
	}
	if span.DeployEnv != "" {
		addAttr(StrAttr(AttrDeployEnv, span.DeployEnv))
	}
	addAttr(BoolAttr(AttrDryRun, span.DryRun))
	for _, a := range span.Attributes {
		addAttr(a)
	}

	statusCode := 1 // STATUS_CODE_OK
	if span.Status == "error" || span.ErrorMessage != "" {
		statusCode = 2 // STATUS_CODE_ERROR
	}
	statusObj := map[string]any{"code": statusCode}
	if span.ErrorMessage != "" {
		redactedErr, _ := RedactPII(span.ErrorMessage)
		statusObj["message"] = redactedErr
	}

	return map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": resourceAttrs,
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": "worker-daemon/deliverable/support"},
						"spans": []map[string]any{
							{
								"traceId":           traceID,
								"spanId":            spanID,
								"name":              firstNonEmpty(span.Name, "support.step"),
								"kind":              1,
								"startTimeUnixNano": strconv.FormatInt(start.UnixNano(), 10),
								"endTimeUnixNano":   strconv.FormatInt(end.UnixNano(), 10),
								"attributes":        spanAttrs,
								"status":            statusObj,
							},
						},
					},
				},
			},
		},
	}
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
	span := OTLPSpan{
		TraceID:      randomHex(16),
		SpanID:       randomHex(8),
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
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return strings.Repeat("0", nBytes*2)
	}
	return hex.EncodeToString(b)
}
