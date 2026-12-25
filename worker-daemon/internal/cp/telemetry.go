package cp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// OTLPTracesPath is the Control Plane OTLP/HTTP JSON forwarding endpoint.
// Remote workers forward telemetry strictly through Control Plane with Bearer
// authentication rather than posting directly to internal collectors.
const OTLPTracesPath = "/api/v1/telemetry/otlp/v1/traces"

// Canonical correlated OpenTelemetry attribute keys (PRODUCT.md Invariant 12).
const (
	AttrWorkstreamID           = "workstream.id"
	AttrJobID                  = "job.id"
	AttrAttempt                = "attempt"
	AttrTenantID               = "tenant.id"
	AttrDeployEnv              = "deploy.env"
	AttrDeliverableStep        = "deliverable.step"
	AttrSessionID              = "session.id"
	AttrGenAISystem            = "gen_ai.system"
	AttrGenAIRequestModel      = "gen_ai.request.model"
	AttrGenAIUsageInputTokens  = "gen_ai.usage.input_tokens"  // #nosec G101 -- OTLP attribute key, not a credential
	AttrGenAIUsageOutputTokens = "gen_ai.usage.output_tokens" // #nosec G101 -- OTLP attribute key, not a credential

	HeaderTraceparent = "traceparent"
)

// TraceContext holds a parsed W3C traceparent context.
type TraceContext struct {
	TraceID string
	SpanID  string
	Flags   string
}

type traceCtxKey struct{}

// WithTraceContext attaches a W3C TraceContext to ctx.
func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	if strings.TrimSpace(tc.TraceID) == "" {
		return ctx
	}
	return context.WithValue(ctx, traceCtxKey{}, tc)
}

// TraceContextFrom extracts a W3C TraceContext from ctx, if present.
func TraceContextFrom(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceCtxKey{}).(TraceContext)
	if !ok || tc.TraceID == "" {
		return TraceContext{}, false
	}
	return tc, true
}

// FormatTraceparent formats a W3C traceparent header value ("00-<trace>-<span>-<flags>").
func FormatTraceparent(traceID, spanID string, sampled bool) string {
	tid := strings.ToLower(strings.TrimSpace(traceID))
	sid := strings.ToLower(strings.TrimSpace(spanID))
	if !isHexLen(tid, 32) {
		tid = NewTraceID()
	}
	if !isHexLen(sid, 16) {
		sid = NewSpanID()
	}
	flags := "00"
	if sampled {
		flags = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", tid, sid, flags)
}

// ParseTraceparent parses a W3C traceparent header ("00-<32hex>-<16hex>-<2hex>").
func ParseTraceparent(raw string) (TraceContext, bool) {
	parts := strings.Split(strings.TrimSpace(raw), "-")
	if len(parts) != 4 || parts[0] != "00" {
		return TraceContext{}, false
	}
	tid := strings.ToLower(parts[1])
	sid := strings.ToLower(parts[2])
	flags := strings.ToLower(parts[3])
	if !isHexLen(tid, 32) || tid == strings.Repeat("0", 32) {
		return TraceContext{}, false
	}
	if !isHexLen(sid, 16) || sid == strings.Repeat("0", 16) {
		return TraceContext{}, false
	}
	if !isHexLen(flags, 2) {
		return TraceContext{}, false
	}
	return TraceContext{TraceID: tid, SpanID: sid, Flags: flags}, true
}

func isHexLen(s string, want int) bool {
	if len(s) != want {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// NewTraceID generates a random 16-byte (32-hex) W3C trace ID.
func NewTraceID() string { return randomHexBytes(16) }

// NewSpanID generates a random 8-byte (16-hex) W3C span ID.
func NewSpanID() string { return randomHexBytes(8) }

func randomHexBytes(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return strings.Repeat("1", n*2)
	}
	return hex.EncodeToString(b)
}

// OTLPAttribute is a single typed key-value attribute serialized to OTLP/HTTP JSON.
type OTLPAttribute struct {
	Key         string   `json:"key"`
	StringValue *string  `json:"string_value,omitempty"`
	IntValue    *int64   `json:"int_value,omitempty"`
	FloatValue  *float64 `json:"float_value,omitempty"`
	BoolValue   *bool    `json:"bool_value,omitempty"`
}

// StrAttr creates a string OTLP attribute.
func StrAttr(key, value string) OTLPAttribute {
	return OTLPAttribute{Key: key, StringValue: &value}
}

// IntAttr creates an integer OTLP attribute.
func IntAttr(key string, value int64) OTLPAttribute {
	return OTLPAttribute{Key: key, IntValue: &value}
}

// FloatAttr creates a floating-point OTLP attribute.
func FloatAttr(key string, value float64) OTLPAttribute {
	return OTLPAttribute{Key: key, FloatValue: &value}
}

// BoolAttr creates a boolean OTLP attribute.
func BoolAttr(key string, value bool) OTLPAttribute {
	return OTLPAttribute{Key: key, BoolValue: &value}
}

// OTLPSpan is one correlated OpenTelemetry span emitted by worker-daemon and
// its deliverable adapters, forwarded through Control Plane.
type OTLPSpan struct {
	TraceID       string          `json:"trace_id"`
	SpanID        string          `json:"span_id"`
	ParentSpanID  string          `json:"parent_span_id,omitempty"`
	ServiceName   string          `json:"service_name,omitempty"`
	ScopeName     string          `json:"scope_name,omitempty"`
	Name          string          `json:"name"`
	TenantID      string          `json:"tenant_id,omitempty"`
	WorkstreamID  string          `json:"workstream_id,omitempty"`
	JobID         string          `json:"job_id,omitempty"`
	Attempt       int             `json:"attempt,omitempty"`
	DeployEnv     string          `json:"deploy_env,omitempty"`
	Model         string          `json:"model,omitempty"`
	StartTime     time.Time       `json:"start_time"`
	EndTime       time.Time       `json:"end_time"`
	Status        string          `json:"status"` // "ok" or "error"
	ErrorMessage  string          `json:"error_message,omitempty"`
	ResourceAttrs []OTLPAttribute `json:"resource_attrs,omitempty"`
	Attributes    []OTLPAttribute `json:"attributes,omitempty"`
}

// SpanRecorder receives correlated OTLP spans.
type SpanRecorder interface {
	RecordSpan(ctx context.Context, span OTLPSpan)
}

// MemorySpanRecorder stores emitted spans in memory for tests.
type MemorySpanRecorder struct {
	mu    sync.RWMutex
	spans []OTLPSpan
}

// RecordSpan appends span to m.
func (m *MemorySpanRecorder) RecordSpan(_ context.Context, span OTLPSpan) {
	m.mu.Lock()
	m.spans = append(m.spans, span)
	m.mu.Unlock()
}

// Spans returns a copy of all recorded spans.
func (m *MemorySpanRecorder) Spans() []OTLPSpan {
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

func toOTLPKV(a OTLPAttribute) otlpKV {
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
// ExportTraceServiceRequest carrying canonical correlation attributes
// (workstream.id, job.id, attempt, tenant.id, deploy.env, gen_ai.*).
func BuildOTLPTracePayload(span OTLPSpan) map[string]any {
	traceID := strings.TrimSpace(span.TraceID)
	if traceID == "" {
		traceID = NewTraceID()
	}
	spanID := strings.TrimSpace(span.SpanID)
	if spanID == "" {
		spanID = NewSpanID()
	}
	start := span.StartTime
	if start.IsZero() {
		start = time.Now().UTC()
	}
	end := span.EndTime
	if end.IsZero() || end.Before(start) {
		end = start
	}
	svc := strings.TrimSpace(span.ServiceName)
	if svc == "" {
		svc = "worker-daemon"
	}
	scope := strings.TrimSpace(span.ScopeName)
	if scope == "" {
		scope = "worker-daemon"
	}
	deployEnv := strings.TrimSpace(span.DeployEnv)
	if deployEnv == "" {
		deployEnv = "unknown"
	}

	seenRes := map[string]struct{}{}
	resAttrs := make([]otlpKV, 0, len(span.ResourceAttrs)+5)
	addRes := func(a OTLPAttribute) {
		if _, dup := seenRes[a.Key]; dup {
			return
		}
		seenRes[a.Key] = struct{}{}
		resAttrs = append(resAttrs, toOTLPKV(a))
	}
	addRes(StrAttr("service.name", svc))
	addRes(StrAttr(AttrDeployEnv, deployEnv))
	if span.TenantID != "" {
		addRes(StrAttr(AttrTenantID, span.TenantID))
	}
	if span.WorkstreamID != "" {
		addRes(StrAttr(AttrWorkstreamID, span.WorkstreamID))
	}
	if span.JobID != "" {
		addRes(StrAttr(AttrJobID, span.JobID))
	}
	for _, a := range span.ResourceAttrs {
		addRes(a)
	}

	seenSpan := map[string]struct{}{}
	spanAttrs := make([]otlpKV, 0, len(span.Attributes)+7)
	addSpan := func(a OTLPAttribute) {
		if _, dup := seenSpan[a.Key]; dup {
			return
		}
		seenSpan[a.Key] = struct{}{}
		spanAttrs = append(spanAttrs, toOTLPKV(a))
	}
	if span.WorkstreamID != "" {
		addSpan(StrAttr(AttrWorkstreamID, span.WorkstreamID))
	}
	if span.JobID != "" {
		addSpan(StrAttr(AttrJobID, span.JobID))
	}
	if span.Attempt > 0 {
		addSpan(IntAttr(AttrAttempt, int64(span.Attempt)))
	}
	if span.TenantID != "" {
		addSpan(StrAttr(AttrTenantID, span.TenantID))
	}
	if span.DeployEnv != "" {
		addSpan(StrAttr(AttrDeployEnv, span.DeployEnv))
	}
	if span.Model != "" {
		addSpan(StrAttr(AttrGenAIRequestModel, span.Model))
	}
	for _, a := range span.Attributes {
		addSpan(a)
	}

	statusCode := 1 // STATUS_CODE_OK
	if span.Status == "error" || span.ErrorMessage != "" {
		statusCode = 2 // STATUS_CODE_ERROR
	}
	statusObj := map[string]any{"code": statusCode}
	if span.ErrorMessage != "" {
		statusObj["message"] = span.ErrorMessage
	}

	spanName := strings.TrimSpace(span.Name)
	if spanName == "" {
		spanName = "worker.span"
	}
	spanObj := map[string]any{
		"traceId":           traceID,
		"spanId":            spanID,
		"name":              spanName,
		"kind":              1,
		"startTimeUnixNano": strconv.FormatInt(start.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(end.UnixNano(), 10),
		"attributes":        spanAttrs,
		"status":            statusObj,
	}
	if strings.TrimSpace(span.ParentSpanID) != "" {
		spanObj["parentSpanId"] = strings.TrimSpace(span.ParentSpanID)
	}

	return map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": resAttrs,
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": scope},
						"spans": []map[string]any{spanObj},
					},
				},
			},
		},
	}
}

// OTLPExporter forwards OTLP/HTTP JSON trace spans to Control Plane's
// Bearer-authenticated OTLP forwarding endpoint (/api/v1/telemetry/otlp/v1/traces).
type OTLPExporter struct {
	// ControlPlaneURL is ao-control's HTTP(S) base URL. Spans are posted to
	// <ControlPlaneURL>/api/v1/telemetry/otlp/v1/traces.
	ControlPlaneURL string
	// TokenFile, BearerToken, or TokenFunc provides the Bearer token for
	// Control Plane authentication.
	TokenFile      string
	BearerToken    string
	TokenFunc      func(ctx context.Context) (string, error)
	IdentityHeader string
	WorkerID       string
	TenantID       string
	DeployEnv      string
	HTTP           *http.Client
	Timeout        time.Duration
	Log            *slog.Logger
}

// Endpoint returns the resolved Control Plane OTLP/HTTP traces URL.
func (e *OTLPExporter) Endpoint() string {
	if e == nil {
		return ""
	}
	base := strings.TrimRight(strings.TrimSpace(e.ControlPlaneURL), "/")
	if base == "" {
		return ""
	}
	if strings.HasSuffix(base, OTLPTracesPath) {
		return base
	}
	return base + OTLPTracesPath
}

// RecordSpan forwards span to Control Plane's OTLP endpoint with Bearer auth,
// X-Tenant-ID, and W3C traceparent propagation.
func (e *OTLPExporter) RecordSpan(ctx context.Context, span OTLPSpan) {
	if e == nil {
		return
	}
	endpoint := e.Endpoint()
	if endpoint == "" {
		return
	}
	if span.TraceID == "" {
		if tc, ok := TraceContextFrom(ctx); ok {
			span.TraceID = tc.TraceID
			if span.ParentSpanID == "" {
				span.ParentSpanID = tc.SpanID
			}
		} else {
			span.TraceID = NewTraceID()
		}
	}
	if span.SpanID == "" {
		span.SpanID = NewSpanID()
	}
	if span.TenantID == "" {
		if tid := TenantIDFromContext(ctx); tid != "" {
			span.TenantID = tid
		} else {
			span.TenantID = strings.TrimSpace(e.TenantID)
		}
	}
	if span.DeployEnv == "" {
		span.DeployEnv = strings.TrimSpace(e.DeployEnv)
	}

	tok, err := e.resolveToken(ctx)
	if err != nil {
		if e.Log != nil {
			e.Log.Warn("otlp trace export skipped: missing bearer token", slog.String("error", scrubTelemetrySecret(err.Error(), "")))
		}
		return
	}
	if span.ErrorMessage != "" {
		span.ErrorMessage = scrubTelemetrySecret(span.ErrorMessage, tok)
	}

	payload, err := json.Marshal(BuildOTLPTracePayload(span))
	if err != nil {
		return
	}
	timeout := e.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	// Detach caller cancellation so terminal/cancelled step error spans are
	// still flushed within the bounded export timeout.
	reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(payload)) // #nosec G704 -- operator-configured Control Plane URL
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	req.Header.Set(HeaderTraceparent, FormatTraceparent(span.TraceID, span.SpanID, true))
	if hdr := strings.TrimSpace(e.IdentityHeader); hdr != "" && strings.TrimSpace(e.WorkerID) != "" {
		req.Header.Set(hdr, strings.TrimSpace(e.WorkerID))
	}
	if span.TenantID != "" {
		req.Header.Set(HeaderTenantID, span.TenantID)
	}

	client := e.HTTP
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	resp, err := client.Do(req) // #nosec G704 -- operator-configured Control Plane URL
	if err != nil {
		if e.Log != nil {
			e.Log.Warn("control-plane otlp trace export failed", slog.String("error", scrubTelemetrySecret(err.Error(), tok)))
		}
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest && e.Log != nil {
		e.Log.Warn("control-plane otlp trace export rejected", slog.Int("status", resp.StatusCode))
	}
}

func scrubTelemetrySecret(msg, resolvedTok string) string {
	if msg == "" {
		return ""
	}
	out := msg
	if t := strings.TrimSpace(resolvedTok); t != "" {
		out = strings.ReplaceAll(out, t, "[redacted]")
	}
	// Redact every inline "Bearer <token>" substring in error text or logs.
	pos := 0
	for pos < len(out) {
		lower := strings.ToLower(out[pos:])
		rel := strings.Index(lower, "bearer ")
		if rel < 0 {
			break
		}
		start := pos + rel + len("bearer ")
		end := start
		for end < len(out) && out[end] != ' ' && out[end] != '\t' && out[end] != '\n' && out[end] != '\r' && out[end] != '"' && out[end] != '\'' && out[end] != ',' && out[end] != ';' {
			end++
		}
		if end == start {
			pos = start
			continue
		}
		if out[start:end] == "[redacted]" {
			pos = end
			continue
		}
		out = out[:start] + "[redacted]" + out[end:]
		pos = start + len("[redacted]")
	}
	return out
}

func (e *OTLPExporter) resolveToken(ctx context.Context) (string, error) {
	if e.TokenFunc != nil {
		tok, err := e.TokenFunc(ctx)
		if err != nil {
			return "", err
		}
		tok = strings.TrimSpace(tok)
		if tok == "" {
			return "", fmt.Errorf("empty bearer token")
		}
		return tok, nil
	}
	if strings.TrimSpace(e.TokenFile) != "" {
		b, err := os.ReadFile(e.TokenFile) // #nosec G304 -- operator-configured token file path
		if err != nil {
			return "", err
		}
		tok := strings.TrimSpace(string(b))
		clear(b)
		if tok == "" {
			return "", fmt.Errorf("token file %s is empty", e.TokenFile)
		}
		return tok, nil
	}
	if tok := strings.TrimSpace(e.BearerToken); tok != "" {
		return tok, nil
	}
	return "", fmt.Errorf("bearer token required for Control Plane OTLP forwarding")
}
