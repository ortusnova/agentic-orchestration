package ops

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Canonical OTLP correlation attribute keys for ops workflows.
const (
	AttrWorkstreamID        = cp.AttrWorkstreamID
	AttrIncidentFingerprint = "incident.fingerprint"
	AttrDeployEnv           = cp.AttrDeployEnv
	AttrRunID               = "run.id"
	AttrAttempt             = cp.AttrAttempt
	AttrOpsWorkflow         = "ops.workflow"
	AttrOpsWorkClass        = "ops.work_class"
	AttrOpsDryRun           = "ops.dry_run"
	AttrOpsEventKind        = "ops.event_kind"
	AttrOpsAction           = "ops.recommended_action"
	AttrOpsEscalated        = "ops.escalated"
	AttrOpsEscalationKind   = "ops.escalation_kind"
	AttrOpsDeduplicated     = "ops.deduplicated"
	AttrACPSessionID        = "acp.session_id"
	AttrDeliverableStep     = cp.AttrDeliverableStep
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

// OTLPSpan is one structured OTLP trace span emitted by ops workflows carrying
// workstream.id, tenant.id, and incident.fingerprint correlation tags.
type OTLPSpan struct {
	TraceID             string      `json:"trace_id"`
	SpanID              string      `json:"span_id"`
	ParentSpanID        string      `json:"parent_span_id,omitempty"`
	TenantID            string      `json:"tenant_id,omitempty"`
	Name                string      `json:"name"`
	WorkstreamID        string      `json:"workstream_id"`
	IncidentFingerprint string      `json:"incident_fingerprint"`
	DeployEnv           string      `json:"deploy_env"`
	Workflow            string      `json:"workflow"`
	DryRun              bool        `json:"dry_run,omitempty"`
	StartTime           time.Time   `json:"start_time"`
	EndTime             time.Time   `json:"end_time"`
	Status              string      `json:"status"` // "ok" or "error"
	ErrorMessage        string      `json:"error_message,omitempty"`
	Attributes          []Attribute `json:"attributes,omitempty"`
}

// AttributeMap flattens span attributes into a string map for quick inspection.
func (s OTLPSpan) AttributeMap() map[string]string {
	out := make(map[string]string, len(s.Attributes)+4)
	if s.WorkstreamID != "" {
		out[AttrWorkstreamID] = s.WorkstreamID
	}
	if s.IncidentFingerprint != "" {
		out[AttrIncidentFingerprint] = s.IncidentFingerprint
	}
	if s.DeployEnv != "" {
		out[AttrDeployEnv] = s.DeployEnv
	}
	if s.Workflow != "" {
		out[AttrOpsWorkflow] = s.Workflow
	}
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
	if s.IncidentFingerprint != "" {
		resAttrs = append(resAttrs, cp.StrAttr(AttrIncidentFingerprint, s.IncidentFingerprint))
	}
	attrs := make([]cp.OTLPAttribute, 0, len(s.Attributes)+3)
	if s.IncidentFingerprint != "" {
		attrs = append(attrs, cp.StrAttr(AttrIncidentFingerprint, s.IncidentFingerprint))
	}
	if s.Workflow != "" {
		attrs = append(attrs, cp.StrAttr(AttrOpsWorkflow, s.Workflow))
	}
	attrs = append(attrs, cp.BoolAttr(AttrOpsDryRun, s.DryRun))
	attrs = append(attrs, s.Attributes...)
	return cp.OTLPSpan{
		TraceID:       s.TraceID,
		SpanID:        s.SpanID,
		ParentSpanID:  s.ParentSpanID,
		ServiceName:   "worker-daemon-ops",
		ScopeName:     "worker-daemon/deliverable/ops",
		Name:          firstNonEmpty(s.Name, "ops.step"),
		TenantID:      s.TenantID,
		WorkstreamID:  s.WorkstreamID,
		DeployEnv:     s.DeployEnv,
		StartTime:     s.StartTime,
		EndTime:       s.EndTime,
		Status:        s.Status,
		ErrorMessage:  s.ErrorMessage,
		ResourceAttrs: resAttrs,
		Attributes:    attrs,
	}
}

// TelemetryRecorder receives structured OTLP spans emitted during ops lifecycle steps.
type TelemetryRecorder interface {
	RecordSpan(ctx context.Context, span OTLPSpan)
}

// CPSpanRecorderAdapter adapts a shared cp.SpanRecorder to ops.TelemetryRecorder.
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

// OTLPHTTPExporter forwards structured OTLP/HTTP JSON trace spans through
// Control Plane's authenticated OTLP forwarding endpoint
// (/api/v1/telemetry/otlp/v1/traces) via the shared cp.OTLPExporter.
type OTLPHTTPExporter struct {
	Endpoint       string
	TokenFile      string
	BearerToken    secret.Secret
	TokenFunc      func(ctx context.Context) (string, error)
	IdentityHeader string
	WorkerID       string
	Client         *http.Client
	Timeout        time.Duration
	Log            *slog.Logger
}

// RecordSpan forwards span via cp.OTLPExporter with Bearer authentication.
func (e *OTLPHTTPExporter) RecordSpan(ctx context.Context, span OTLPSpan) {
	if e == nil {
		return
	}
	exp := &cp.OTLPExporter{
		ControlPlaneURL: e.Endpoint,
		TokenFile:       e.TokenFile,
		BearerToken:     e.BearerToken,
		TokenFunc:       e.TokenFunc,
		IdentityHeader:  e.IdentityHeader,
		WorkerID:        e.WorkerID,
		HTTP:            e.Client,
		Timeout:         e.Timeout,
		Log:             e.Log,
	}
	exp.RecordSpan(ctx, span.toCPSpan())
}

// StepTelemetryObserver implements deliverable.StepObserver so deliverable.Run
// emits structured OTLP spans tagged with workstream.id and incident.fingerprint.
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
	var fp, workflow string
	var dryRun bool
	if spec, perr := parseSpec(ws.Input); perr == nil {
		fp = spec.IncidentFingerprint
		workflow = spec.Workflow
		dryRun = spec.DryRun
	}
	if fp == "" {
		fp = ws.Labels[AttrIncidentFingerprint]
	}
	traceID := cp.NewTraceID()
	parentSpanID := ""
	if tc, ok := cp.TraceContextFrom(ctx); ok {
		traceID = tc.TraceID
		parentSpanID = tc.SpanID
	}
	span := OTLPSpan{
		TraceID:             traceID,
		SpanID:              cp.NewSpanID(),
		ParentSpanID:        parentSpanID,
		TenantID:            ws.TenantID,
		Name:                "ops." + step,
		WorkstreamID:        ws.WorkstreamID,
		IncidentFingerprint: fp,
		DeployEnv:           ws.DeployEnv,
		Workflow:            workflow,
		DryRun:              dryRun,
		StartTime:           start,
		EndTime:             now,
		Status:              "ok",
		Attributes: []Attribute{
			StrAttr(AttrDeliverableStep, step),
			StrAttr(AttrRunID, ws.RunID),
			IntAttr(AttrAttempt, int64(ws.Attempt)),
		},
	}
	if err != nil {
		span.Status = "error"
		span.ErrorMessage = err.Error()
	}
	o.Recorder.RecordSpan(ctx, span)
}

func randomHex(nBytes int) string {
	if nBytes == 16 {
		return cp.NewTraceID()
	}
	return cp.NewSpanID()
}
