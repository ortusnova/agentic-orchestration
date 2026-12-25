package ports

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// TraceSpan describes a single correlated span emitted by any control-plane
// subsystem (HTTP routes, interactive sessions, remote tasks, MCP tools).
type TraceSpan struct {
	Name        string
	TraceID     string
	SpanID      string
	ParentID    string
	ServiceName string
	TenantID    domain.TenantID
	SessionID   string
	Principal   string
	StartTime   time.Time
	EndTime     time.Time
	StatusError string
	Attributes  map[string]any
}

// AuditEvent captures a structured security/compliance audit event emitted by
// HTTP middleware or domain services.
type AuditEvent struct {
	Timestamp  time.Time
	Action     string
	Method     string
	Path       string
	StatusCode int
	TenantID   domain.TenantID
	Principal  string
	Roles      []domain.Role
	TraceID    string
	RequestID  string
	Duration   time.Duration
	Metadata   map[string]any
}

// ObservabilityProvider abstracts trace span emission and structured audit
// logging so control-plane components stay vendor-neutral (OpenObserve, Jaeger,
// Tempo, Datadog, or self-hosted stdout).
type ObservabilityProvider interface {
	EmitSpan(ctx context.Context, span TraceSpan) error
	RecordAudit(ctx context.Context, event AuditEvent)
	Close() error
}

// NoopObservabilityProvider discards trace spans and optionally logs audits to
// a structured slog.Logger.
type NoopObservabilityProvider struct {
	Log *slog.Logger
}

// EmitSpan implements ObservabilityProvider.
func (n NoopObservabilityProvider) EmitSpan(context.Context, TraceSpan) error { return nil }

// RecordAudit implements ObservabilityProvider.
func (n NoopObservabilityProvider) RecordAudit(ctx context.Context, ev AuditEvent) {
	logAuditEvent(ctx, n.Log, ev)
}

// Close implements ObservabilityProvider.
func (n NoopObservabilityProvider) Close() error { return nil }

// OTLPConfig configures OTLPObservabilityProvider.
type OTLPConfig struct {
	Endpoint    string
	Headers     map[string]string
	ServiceName string
	HTTPClient  *http.Client
	Logger      *slog.Logger
}

// OTLPObservabilityProvider exports OTLP/HTTP JSON trace spans and structured
// audit events. When Endpoint is empty, EmitSpan is a no-op while RecordAudit
// still logs structured audit entries.
type OTLPObservabilityProvider struct {
	endpoint    string
	headers     map[string]string
	serviceName string
	client      *http.Client
	log         *slog.Logger
}

// NewOTLPObservabilityProvider constructs an OTLPObservabilityProvider.
func NewOTLPObservabilityProvider(cfg OTLPConfig) *OTLPObservabilityProvider {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	svc := strings.TrimSpace(cfg.ServiceName)
	if svc == "" {
		svc = "ao-control"
	}
	return &OTLPObservabilityProvider{
		endpoint:    strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/"),
		headers:     maps.Clone(cfg.Headers),
		serviceName: svc,
		client:      client,
		log:         log,
	}
}

// Close releases idle HTTP connections.
func (p *OTLPObservabilityProvider) Close() error {
	if p != nil && p.client != nil {
		p.client.CloseIdleConnections()
	}
	return nil
}

// RecordAudit emits a structured audit log entry.
func (p *OTLPObservabilityProvider) RecordAudit(ctx context.Context, ev AuditEvent) {
	if p == nil {
		return
	}
	logAuditEvent(ctx, p.log, ev)
}

func logAuditEvent(ctx context.Context, log *slog.Logger, ev AuditEvent) {
	if log == nil {
		return
	}
	log.LogAttrs(ctx, slog.LevelInfo, "audit",
		slog.String("action", ev.Action),
		slog.String("method", ev.Method),
		slog.String("path", ev.Path),
		slog.Int("status", ev.StatusCode),
		slog.String("tenant_id", string(ev.TenantID)),
		slog.String("principal", ev.Principal),
		slog.String("trace_id", ev.TraceID),
		slog.String("request_id", ev.RequestID),
		slog.Int64("duration_ms", ev.Duration.Milliseconds()),
	)
}

// EmitSpan posts a single OTLP/HTTP JSON trace span to the configured endpoint.
func (p *OTLPObservabilityProvider) EmitSpan(ctx context.Context, span TraceSpan) error {
	if p == nil || p.endpoint == "" {
		return nil
	}
	payload := p.buildOTLPPayload(span)
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	target := p.endpoint
	if !strings.HasSuffix(target, "/v1/traces") {
		target += "/v1/traces"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw)) // #nosec G704 -- operator-configured OTLP collector endpoint
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if len(span.TraceID) == 32 && len(span.SpanID) == 16 {
		req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-01", span.TraceID, span.SpanID))
	}
	for k, v := range p.headers {
		req.Header.Set(k, v)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("otlp trace export returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (p *OTLPObservabilityProvider) buildOTLPPayload(span TraceSpan) map[string]any {
	svc := strings.TrimSpace(span.ServiceName)
	if svc == "" {
		svc = p.serviceName
	}
	traceID := strings.TrimSpace(span.TraceID)
	if len(traceID) != 32 {
		traceID = randomHex(16)
	}
	spanID := strings.TrimSpace(span.SpanID)
	if len(spanID) != 16 {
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

	attrs := make([]map[string]any, 0, len(span.Attributes)+5)
	if !span.TenantID.IsEmpty() {
		attrs = append(attrs,
			otlpStringAttr("tenant.id", string(span.TenantID)),
			otlpStringAttr("ao.tenant_id", string(span.TenantID)),
		)
	}
	if span.SessionID != "" {
		attrs = append(attrs, otlpStringAttr("session.id", span.SessionID))
	}
	if span.Principal != "" {
		attrs = append(attrs, otlpStringAttr("enduser.id", span.Principal))
	}
	for k, v := range span.Attributes {
		if k == "" || v == nil {
			continue
		}
		attrs = append(attrs, otlpAnyAttr(k, v))
	}

	status := map[string]any{"code": 1} // STATUS_CODE_OK
	if span.StatusError != "" {
		status = map[string]any{"code": 2, "message": span.StatusError}
	}
	spanObj := map[string]any{
		"traceId":           traceID,
		"spanId":            spanID,
		"name":              span.Name,
		"kind":              2, // SPAN_KIND_SERVER
		"startTimeUnixNano": fmt.Sprintf("%d", start.UnixNano()),
		"endTimeUnixNano":   fmt.Sprintf("%d", end.UnixNano()),
		"attributes":        attrs,
		"status":            status,
	}
	if span.ParentID != "" {
		spanObj["parentSpanId"] = span.ParentID
	}

	return map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": []map[string]any{
						otlpStringAttr("service.name", svc),
					},
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": "agentic-orchestration"},
						"spans": []map[string]any{spanObj},
					},
				},
			},
		},
	}
}

func otlpStringAttr(key, value string) map[string]any {
	return map[string]any{
		"key":   key,
		"value": map[string]any{"stringValue": value},
	}
}

func otlpAnyAttr(key string, value any) map[string]any {
	switch v := value.(type) {
	case string:
		return otlpStringAttr(key, v)
	case bool:
		return map[string]any{"key": key, "value": map[string]any{"boolValue": v}}
	case int:
		return map[string]any{"key": key, "value": map[string]any{"intValue": fmt.Sprintf("%d", v)}}
	case int64:
		return map[string]any{"key": key, "value": map[string]any{"intValue": fmt.Sprintf("%d", v)}}
	case float64:
		return map[string]any{"key": key, "value": map[string]any{"doubleValue": v}}
	default:
		return otlpStringAttr(key, fmt.Sprint(v))
	}
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
