package orgctx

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
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const TraceparentHeader = "Traceparent"

// SpanKind follows the OTLP SpanKind enum values.
type SpanKind int

const (
	SpanKindInternal SpanKind = 1
	SpanKindServer   SpanKind = 2
	SpanKindClient   SpanKind = 3
)

// TraceContext holds a W3C Trace Context identifier triple.
type TraceContext struct {
	TraceID string
	SpanID  string
	Flags   string
}

// String formats tc as a W3C traceparent header value.
func (tc TraceContext) String() string {
	flags := tc.Flags
	if len(flags) != 2 {
		flags = "01"
	}
	return "00-" + tc.TraceID + "-" + tc.SpanID + "-" + flags
}

// ParseTraceparent parses a W3C traceparent header value fail-closed.
func ParseTraceparent(raw string) (TraceContext, bool) {
	parts := strings.Split(strings.TrimSpace(raw), "-")
	if len(parts) < 4 {
		return TraceContext{}, false
	}
	ver := strings.ToLower(parts[0])
	traceID := strings.ToLower(parts[1])
	spanID := strings.ToLower(parts[2])
	flags := strings.ToLower(parts[3])

	if len(ver) != 2 || ver == "ff" || !isLowerHex(ver) {
		return TraceContext{}, false
	}
	if len(traceID) != 32 || !isLowerHex(traceID) || isAllZeroHex(traceID) {
		return TraceContext{}, false
	}
	if len(spanID) != 16 || !isLowerHex(spanID) || isAllZeroHex(spanID) {
		return TraceContext{}, false
	}
	if len(flags) != 2 || !isLowerHex(flags) {
		return TraceContext{}, false
	}
	return TraceContext{TraceID: traceID, SpanID: spanID, Flags: flags}, true
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isAllZeroHex(s string) bool {
	for i := range len(s) {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

type (
	traceCtxKeyType    struct{}
	correlationKeyType struct{}
)

// CorrelationAttrs holds tenant and execution correlation metadata propagated
// across spans and outbound requests.
type CorrelationAttrs struct {
	TenantID     string
	WorkstreamID string
	JobID        string
}

// WithTraceContext attaches tc to ctx.
func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, traceCtxKeyType{}, tc)
}

// TraceContextFromContext extracts a W3C TraceContext from ctx if present.
func TraceContextFromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceCtxKeyType{}).(TraceContext)
	if !ok || tc.TraceID == "" || tc.SpanID == "" {
		return TraceContext{}, false
	}
	return tc, true
}

// ExtractTraceContext extracts a valid W3C traceparent header from h.
func ExtractTraceContext(h http.Header) (TraceContext, bool) {
	if h == nil {
		return TraceContext{}, false
	}
	return ParseTraceparent(h.Get(TraceparentHeader))
}

// InjectTraceContext writes the active W3C traceparent header from ctx into h.
func InjectTraceContext(ctx context.Context, h http.Header) {
	if h == nil {
		return
	}
	if tc, ok := TraceContextFromContext(ctx); ok {
		h.Set(TraceparentHeader, tc.String())
	}
}

// WithCorrelation attaches tenant/workstream/job correlation attributes to ctx.
func WithCorrelation(ctx context.Context, attrs CorrelationAttrs) context.Context {
	return context.WithValue(ctx, correlationKeyType{}, attrs)
}

// CorrelationFromContext extracts correlation attributes from ctx.
func CorrelationFromContext(ctx context.Context) CorrelationAttrs {
	if ctx == nil {
		return CorrelationAttrs{}
	}
	c, _ := ctx.Value(correlationKeyType{}).(CorrelationAttrs)
	return c
}

// TelemetryConfigError represents an invalid telemetry exporter configuration.
type TelemetryConfigError struct {
	Message string
}

func (e *TelemetryConfigError) Error() string { return e.Message }

// TelemetryConfig configures the lightweight OTLP/HTTP trace exporter.
type TelemetryConfig struct {
	Endpoint     string
	BearerToken  secret.Secret
	DeployEnv    string
	ServiceName  string
	CloseTimeout time.Duration
	Redactor     *SecretRedactor
	HTTPClient   *http.Client
	Logger       *slog.Logger
}

// Validate checks TelemetryConfig fail-closed, rejecting invalid schemes or
// embedded URL userinfo credentials.
func (cfg TelemetryConfig) Validate() error {
	ep := strings.TrimSpace(cfg.Endpoint)
	if ep == "" {
		return nil
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return &TelemetryConfigError{Message: fmt.Sprintf("invalid otlp endpoint %q", cfg.Endpoint)}
	}
	if u.User != nil {
		return &TelemetryConfigError{Message: "otlp endpoint must not contain embedded userinfo credentials"}
	}
	return nil
}

type exportedSpan struct {
	traceID      string
	spanID       string
	parentSpanID string
	name         string
	kind         SpanKind
	start        time.Time
	end          time.Time
	attrs        map[string]string
	errMsg       string
}

// Tracer emits correlated OTLP/HTTP JSON trace spans without external SDK
// dependencies. A nil Tracer is safe to use and still creates/propagates W3C
// traceparent contexts.
type Tracer struct {
	tracesURL    string
	bearerToken  secret.Secret
	deployEnv    string
	serviceName  string
	closeTimeout time.Duration
	redactor     *SecretRedactor
	client       *http.Client
	logger       *slog.Logger

	drainCtx    context.Context
	drainCancel context.CancelFunc

	ch     chan exportedSpan
	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

// NewTracer constructs a Tracer targeting an OTLP/HTTP endpoint (direct or
// forwarded via ao-control). Returns nil when Endpoint is empty or invalid.
func NewTracer(cfg TelemetryConfig) *Tracer {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if ep == "" {
		return nil
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	red := cfg.Redactor
	if red == nil {
		red = NewSecretRedactor()
	}
	tok := secret.New(strings.TrimSpace(cfg.BearerToken.Expose()))
	if !tok.IsEmpty() {
		red.AddSecretValues(tok)
	}
	if err := cfg.Validate(); err != nil {
		log.Warn("org-context otlp: invalid endpoint configuration; disabling exporter", slog.String("error", red.ScrubText(err.Error())))
		return nil
	}
	if !strings.HasSuffix(ep, "/v1/traces") {
		ep += "/v1/traces"
	}
	svc := strings.TrimSpace(cfg.ServiceName)
	if svc == "" {
		svc = ServerName
	}
	env := strings.TrimSpace(cfg.DeployEnv)
	if env == "" {
		env = "unknown"
	}
	closeTimeout := cfg.CloseTimeout
	if closeTimeout <= 0 {
		closeTimeout = 5 * time.Second
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = httpx.NewOutboundClient(httpx.OutboundPolicy{
			Timeout:              5 * time.Second,
			AllowPrivateNetworks: true,
			AllowLoopback:        isExplicitLoopbackURL(ep),
			AllowedHosts:         pinnedOutboundHosts(ep),
			RedirectMode:         httpx.RedirectReject,
		})
	} else {
		cloned := *hc
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = httpx.RejectRedirect
		}
		hc = &cloned
	}
	drainCtx, drainCancel := context.WithCancel(context.Background())
	t := &Tracer{
		tracesURL:    ep,
		bearerToken:  tok,
		deployEnv:    env,
		serviceName:  svc,
		closeTimeout: closeTimeout,
		redactor:     red,
		client:       hc,
		logger:       log,
		drainCtx:     drainCtx,
		drainCancel:  drainCancel,
		ch:           make(chan exportedSpan, 256),
	}
	t.wg.Go(t.loop)
	return t
}

// Secrets returns configured telemetry secrets for SecretRedactor registration.
func (t *Tracer) Secrets() []secret.Secret {
	if t == nil || t.bearerToken.IsEmpty() {
		return nil
	}
	return []secret.Secret{t.bearerToken}
}

// Span represents an active in-flight trace span.
type Span struct {
	tracer       *Tracer
	traceID      string
	spanID       string
	parentSpanID string
	name         string
	kind         SpanKind
	start        time.Time
	mu           sync.Mutex
	attrs        map[string]string
	errMsg       string
	ended        bool
}

// StartSpan starts a child span (or root span if ctx has no TraceContext),
// attaches the new span's TraceContext to the returned context for downstream
// W3C traceparent propagation, and pre-populates correlation attributes.
func (t *Tracer) StartSpan(ctx context.Context, name string, kind SpanKind, attrs map[string]string) (context.Context, *Span) {
	var traceID, parentSpanID, flags string
	if parent, ok := TraceContextFromContext(ctx); ok {
		traceID = parent.TraceID
		parentSpanID = parent.SpanID
		flags = parent.Flags
	} else {
		traceID = randomHexBytes(16)
		flags = "01"
	}
	spanID := randomHexBytes(8)

	merged := make(map[string]string, len(attrs)+4)
	corr := CorrelationFromContext(ctx)
	if corr.TenantID != "" {
		merged["tenant.id"] = corr.TenantID
	}
	if corr.WorkstreamID != "" {
		merged["workstream.id"] = corr.WorkstreamID
	}
	if corr.JobID != "" {
		merged["job.id"] = corr.JobID
	}
	if t != nil {
		merged["deploy.env"] = t.deployEnv
	}
	maps.Copy(merged, attrs)

	sp := &Span{
		tracer:       t,
		traceID:      traceID,
		spanID:       spanID,
		parentSpanID: parentSpanID,
		name:         name,
		kind:         kind,
		start:        time.Now().UTC(),
		attrs:        merged,
	}
	childCtx := WithTraceContext(ctx, TraceContext{
		TraceID: traceID,
		SpanID:  spanID,
		Flags:   flags,
	})
	return childCtx, sp
}

// SetAttribute records a string attribute on the span.
func (s *Span) SetAttribute(k, v string) {
	if s == nil || k == "" || v == "" {
		return
	}
	s.mu.Lock()
	if !s.ended {
		s.attrs[k] = v
	}
	s.mu.Unlock()
}

// SetError marks the span as errored with a sanitized message.
func (s *Span) SetError(err error) {
	if s == nil || err == nil {
		return
	}
	s.mu.Lock()
	if !s.ended {
		s.errMsg = err.Error()
	}
	s.mu.Unlock()
}

// End finalizes the span and enqueues it for asynchronous OTLP/HTTP export.
func (s *Span) End() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	ev := exportedSpan{
		traceID:      s.traceID,
		spanID:       s.spanID,
		parentSpanID: s.parentSpanID,
		name:         s.name,
		kind:         s.kind,
		start:        s.start,
		end:          time.Now().UTC(),
		attrs:        maps.Clone(s.attrs),
		errMsg:       s.errMsg,
	}
	s.mu.Unlock()

	if s.tracer != nil {
		s.tracer.enqueue(ev)
	}
}

func (t *Tracer) enqueue(ev exportedSpan) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	select {
	case t.ch <- ev:
	default:
		t.logger.Warn("org-context otlp: export queue full, dropping span", slog.String("span_name", ev.name))
	}
}

// Close flushes queued spans up to the bounded CloseTimeout deadline and shuts
// down the background export worker cleanly.
func (t *Tracer) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		close(t.ch)
	}
	t.mu.Unlock()

	timer := time.AfterFunc(t.closeTimeout, t.drainCancel)
	t.wg.Wait()
	timer.Stop()
	t.drainCancel()
}

func (t *Tracer) loop() {
	for ev := range t.ch {
		if t.drainCtx.Err() != nil {
			return
		}
		t.sendSpan(ev)
	}
}

type otlpKV struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
}

func otlpStrKV(k, v string) otlpKV {
	val := v
	return otlpKV{Key: k, Value: otlpAnyValue{StringValue: &val}}
}

func (t *Tracer) buildPayload(ev exportedSpan) map[string]any {
	keys := make([]string, 0, len(ev.attrs))
	for k := range ev.attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	spanAttrs := make([]otlpKV, 0, len(keys))
	for _, k := range keys {
		spanAttrs = append(spanAttrs, otlpStrKV(k, ev.attrs[k]))
	}

	status := map[string]any{"code": 1} // OK
	if ev.errMsg != "" {
		msg := ev.errMsg
		if t.redactor != nil {
			msg = t.redactor.ScrubText(msg)
		}
		status = map[string]any{"code": 2, "message": msg} // ERROR
	}

	spanObj := map[string]any{
		"traceId":           ev.traceID,
		"spanId":            ev.spanID,
		"name":              ev.name,
		"kind":              int(ev.kind),
		"startTimeUnixNano": strconv.FormatInt(ev.start.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(ev.end.UnixNano(), 10),
		"attributes":        spanAttrs,
		"status":            status,
	}
	if ev.parentSpanID != "" {
		spanObj["parentSpanId"] = ev.parentSpanID
	}

	return map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []otlpKV{
					otlpStrKV("service.name", t.serviceName),
					otlpStrKV("deploy.env", t.deployEnv),
				},
			},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": t.serviceName, "version": ServerVersion},
				"spans": []map[string]any{spanObj},
			}},
		}},
	}
}

func (t *Tracer) sendSpan(ev exportedSpan) {
	b, err := json.Marshal(t.buildPayload(ev))
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(t.drainCtx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.tracesURL, bytes.NewReader(b)) // #nosec G704 -- operator-configured OTLP endpoint
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if !t.bearerToken.IsEmpty() {
		req.Header.Set("Authorization", "Bearer "+t.bearerToken.Expose())
	}
	resp, err := t.client.Do(req) // #nosec G704 -- operator-configured OTLP endpoint
	if err != nil {
		errMsg := err.Error()
		if t.redactor != nil {
			errMsg = t.redactor.ScrubText(errMsg)
		}
		t.logger.Warn("org-context otlp: trace export failed", slog.String("error", errMsg))
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.logger.Warn("org-context otlp: collector returned error", slog.Int("status", resp.StatusCode))
	}
}

func randomHexBytes(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
