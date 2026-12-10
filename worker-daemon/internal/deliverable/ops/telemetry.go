package ops

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// Canonical OTLP correlation attribute keys for ops workflows (docs/telemetry.md
// plus incident.fingerprint correlation for autonomous-ops-and-steward-loops).
const (
	AttrWorkstreamID        = "workstream.id"
	AttrIncidentFingerprint = "incident.fingerprint"
	AttrDeployEnv           = "deploy.env"
	AttrRunID               = "run.id"
	AttrAttempt             = "attempt"
	AttrOpsWorkflow         = "ops.workflow"
	AttrOpsWorkClass        = "ops.work_class"
	AttrOpsDryRun           = "ops.dry_run"
	AttrOpsEventKind        = "ops.event_kind"
	AttrOpsAction           = "ops.recommended_action"
	AttrOpsEscalated        = "ops.escalated"
	AttrOpsEscalationKind   = "ops.escalation_kind"
	AttrOpsDeduplicated     = "ops.deduplicated"
	AttrACPSessionID        = "acp.session_id"
	AttrDeliverableStep     = "deliverable.step"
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

// OTLPSpan is one structured OTLP trace span emitted by ops workflows carrying
// workstream.id and incident.fingerprint correlation tags.
type OTLPSpan struct {
	TraceID             string      `json:"trace_id"`
	SpanID              string      `json:"span_id"`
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

// TelemetryRecorder receives structured OTLP spans emitted during ops lifecycle steps.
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

// BuildOTLPTracePayload serializes span into an OTLP/HTTP JSON ExportTraceServiceRequest
// document carrying workstream.id and incident.fingerprint on both resource and span.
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
		toOTLPKV(StrAttr("service.name", "worker-daemon-ops")),
		toOTLPKV(StrAttr(AttrDeployEnv, firstNonEmpty(span.DeployEnv, "unknown"))),
	}
	if span.WorkstreamID != "" {
		resourceAttrs = append(resourceAttrs, toOTLPKV(StrAttr(AttrWorkstreamID, span.WorkstreamID)))
	}
	if span.IncidentFingerprint != "" {
		resourceAttrs = append(resourceAttrs, toOTLPKV(StrAttr(AttrIncidentFingerprint, span.IncidentFingerprint)))
	}

	seen := map[string]struct{}{}
	spanAttrs := make([]otlpKV, 0, len(span.Attributes)+5)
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
	if span.IncidentFingerprint != "" {
		addAttr(StrAttr(AttrIncidentFingerprint, span.IncidentFingerprint))
	}
	if span.DeployEnv != "" {
		addAttr(StrAttr(AttrDeployEnv, span.DeployEnv))
	}
	if span.Workflow != "" {
		addAttr(StrAttr(AttrOpsWorkflow, span.Workflow))
	}
	addAttr(BoolAttr(AttrOpsDryRun, span.DryRun))
	for _, a := range span.Attributes {
		addAttr(a)
	}

	statusCode := 1 // STATUS_CODE_OK
	if span.Status == "error" || span.ErrorMessage != "" {
		statusCode = 2 // STATUS_CODE_ERROR
	}
	statusObj := map[string]any{"code": statusCode}
	if span.ErrorMessage != "" {
		statusObj["message"] = span.ErrorMessage
	}

	return map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": resourceAttrs,
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": "worker-daemon/deliverable/ops"},
						"spans": []map[string]any{
							{
								"traceId":           traceID,
								"spanId":            spanID,
								"name":              firstNonEmpty(span.Name, "ops.step"),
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

// OTLPHTTPExporter posts structured OTLP/HTTP JSON trace spans to an OTel collector.
type OTLPHTTPExporter struct {
	Endpoint string
	Client   *http.Client
	Timeout  time.Duration
	Log      *slog.Logger
}

// RecordSpan posts span to <Endpoint>/v1/traces in OTLP/HTTP JSON format.
func (e *OTLPHTTPExporter) RecordSpan(ctx context.Context, span OTLPSpan) {
	if e == nil {
		return
	}
	ep := strings.TrimRight(strings.TrimSpace(e.Endpoint), "/")
	if ep == "" {
		return
	}
	b, err := json.Marshal(BuildOTLPTracePayload(span))
	if err != nil {
		return
	}
	timeout := e.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, ep+"/v1/traces", bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	client := e.Client
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		if e.Log != nil {
			e.Log.Warn("ops otlp trace export failed", slog.String("error", err.Error()))
		}
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest && e.Log != nil {
		e.Log.Warn("ops otlp trace export rejected", slog.Int("status", resp.StatusCode))
	}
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
	span := OTLPSpan{
		TraceID:             randomHex(16),
		SpanID:              randomHex(8),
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
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return strings.Repeat("0", nBytes*2)
	}
	return hex.EncodeToString(b)
}
