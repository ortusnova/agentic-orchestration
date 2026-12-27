package egress

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// otlpEvent is one telemetry event (LLM call or quota/runaway breach) exported
// via OTLP/HTTP JSON using Go's standard library only.
type otlpEvent struct {
	Start        time.Time
	End          time.Time
	TenantID     string
	JobID        string
	Workstream   string
	Attempt      uint64
	Principal    string
	DelegatedBy  string
	SessionID    string
	SessionMode  string
	TraceID      string
	SpanID       string
	ParentSpanID string
	System       string
	Model        string
	StatusCode   int
	Usage        UsageTokens
	CostUSD      *float64
	StopReason   string // non-empty on quota_exceeded / runaway_loop breach
	SpanName     string // optional OTLP span name (defaults to "gen_ai.chat")

	// Channel is the meter that answered: empty for the TLS-MITM path, and
	// GatewayChannel for the OpenAI-compatible gateway.
	Channel string
	// Alias is the logical model alias the worker requested, which the
	// gateway rewrote to Usage.Model before dialing a backend.
	Alias string
	// Backend is the identifier of the backend that served the request.
	Backend string
	// Requested is the upstream model ID the alias resolved to (the
	// serving target's), and Served the model the gateway rewrote the
	// request's model to: gen_ai.response.model is Served when set, else
	// Requested.
	Requested string
	Served    string
	// Fallbacks is how many ordered targets failed before this one served.
	Fallbacks int
	// Protocol, AuthMode and Billing name the serving target's outward
	// provider: its protocol driver, auth/transport and billing mode.
	Protocol     GatewayProtocol
	AuthMode     string
	Billing      GatewayBillingMode
	Account      string
	FailureClass string
	// Estimated: the metered usage is the gateway's conservative estimate,
	// because the serving backend does not report usage.
	Estimated bool
	// WindowTokens, WindowEstimatedTokens and WindowSeconds carry rolling
	// window state for subscription-billed providers.
	WindowTokens          int64
	WindowEstimatedTokens int64
	WindowSeconds         int64
	QuotaUsedPct          *float64
	CalibrationSamples    int
	Confidence            QuotaConfidence
}

// responseModel is the resolved upstream model a gen_ai.response.model
// attribute names.
func (ev otlpEvent) responseModel() string {
	if ev.Served != "" {
		return ev.Served
	}
	if ev.Requested != "" {
		return ev.Requested
	}
	return ev.Model
}

// GatewayChannel tags telemetry of requests the OpenAI-compatible gateway
// served, apart from the TLS-MITM path's.
const GatewayChannel = "gateway"

const (
	defaultOTLPRequestTimeout = 5 * time.Second
	defaultOTLPDrainTimeout   = 2 * time.Second
)

type otlpExporter struct {
	endpoint       string
	deployEnv      string
	client         *http.Client
	log            *slog.Logger
	requestTimeout time.Duration
	drainTimeout   time.Duration

	shutdownCancel  context.CancelFunc
	stopParentWatch func() bool

	ch          chan otlpEvent
	wg          sync.WaitGroup
	mu          sync.Mutex
	closed      bool
	parentTimer *time.Timer
}

func newOTLPExporter(ctx context.Context, endpoint, deployEnv string, log *slog.Logger) *otlpExporter {
	ep := strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if ep == "" {
		return nil
	}
	if deployEnv == "" {
		deployEnv = "unknown"
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	shutdownCtx, shutdownCancel := context.WithCancel(context.WithoutCancel(ctx))
	e := &otlpExporter{
		endpoint:       ep,
		deployEnv:      deployEnv,
		client:         &http.Client{Timeout: defaultOTLPRequestTimeout},
		log:            log,
		requestTimeout: defaultOTLPRequestTimeout,
		drainTimeout:   defaultOTLPDrainTimeout,
		shutdownCancel: shutdownCancel,
		ch:             make(chan otlpEvent, 256),
	}
	e.stopParentWatch = context.AfterFunc(ctx, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.closed || e.parentTimer != nil {
			return
		}
		drain := e.drainTimeout
		if drain <= 0 {
			drain = defaultOTLPDrainTimeout
		}
		e.parentTimer = time.AfterFunc(drain, e.shutdownCancel)
	})
	e.wg.Add(1)
	go e.loop(shutdownCtx)
	return e
}

func (e *otlpExporter) emit(ev otlpEvent) {
	if e == nil {
		return
	}
	ev.CostUSD = cloneFloat64Ptr(ev.CostUSD)
	ev.QuotaUsedPct = cloneFloat64Ptr(ev.QuotaUsedPct)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	select {
	case e.ch <- ev:
	default:
		e.log.Warn("otlp export queue full, dropping event", slog.String("job", ev.JobID))
	}
}

// close drains queued OTLP events within a bounded grace window and stops the
// background worker, cancelling in-flight exports if the collector hangs.
func (e *otlpExporter) close() {
	if e == nil {
		return
	}
	if e.stopParentWatch != nil {
		e.stopParentWatch()
	}
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
	drain := e.drainTimeout
	e.mu.Unlock()

	if drain <= 0 {
		drain = defaultOTLPDrainTimeout
	}
	timer := time.AfterFunc(drain, e.shutdownCancel)
	e.wg.Wait()
	timer.Stop()
	e.mu.Lock()
	if e.parentTimer != nil {
		e.parentTimer.Stop()
		e.parentTimer = nil
	}
	e.mu.Unlock()
	e.shutdownCancel()
}

func (e *otlpExporter) loop(ctx context.Context) {
	defer func() {
		if rec := recover(); rec != nil {
			e.log.Error("otlp export loop panic recovered", slog.Any("panic", rec))
		}
		e.wg.Done()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-e.ch:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				return
			}
			e.sendEvent(ctx, ev)
		}
	}
}

func (e *otlpExporter) sendEvent(ctx context.Context, ev otlpEvent) {
	if ctx.Err() != nil {
		return
	}
	timeout := e.requestTimeout
	if timeout <= 0 {
		timeout = defaultOTLPRequestTimeout
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	e.postJSON(reqCtx, e.endpoint+"/v1/metrics", e.buildMetricsPayload(ev))
	if ctx.Err() != nil {
		return
	}
	e.postJSON(reqCtx, e.endpoint+"/v1/traces", e.buildTracesPayload(ev))
}

func (e *otlpExporter) postJSON(ctx context.Context, url string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		e.log.Warn("otlp export failed", slog.String("url", url), slog.String("error", err.Error()))
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		e.log.Warn("otlp collector returned error", slog.String("url", url), slog.Int("status", resp.StatusCode))
	}
}

type otlpKV struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

func kvStr(k, v string) otlpKV {
	return otlpKV{Key: k, Value: otlpAnyValue{StringValue: &v}}
}

func kvInt(k string, v int64) otlpKV {
	s := strconv.FormatInt(v, 10)
	return otlpKV{Key: k, Value: otlpAnyValue{IntValue: &s}}
}

func kvFloat(k string, v float64) otlpKV {
	return otlpKV{Key: k, Value: otlpAnyValue{DoubleValue: &v}}
}

func (e *otlpExporter) resourceAttrs() []otlpKV {
	return []otlpKV{
		kvStr("service.name", "ao-control-egress"),
		kvStr("deploy.env", e.deployEnv),
	}
}

func (e *otlpExporter) baseAttrs(ev otlpEvent) []otlpKV {
	attrs := []otlpKV{
		kvStr("workstream.id", ev.Workstream),
		kvStr("job.id", ev.JobID),
		kvInt("attempt", int64(ev.Attempt)), // #nosec G115 -- attempt counter is small
		kvStr("deploy.env", e.deployEnv),
	}
	if ev.TenantID != "" {
		attrs = append(attrs, kvStr("tenant.id", ev.TenantID))
	}
	if ev.Principal != "" {
		attrs = append(attrs, kvStr("principal", ev.Principal))
	}
	if ev.DelegatedBy != "" {
		attrs = append(attrs, kvStr("delegated_by", ev.DelegatedBy))
	}
	if ev.SessionID != "" {
		attrs = append(attrs, kvStr("session.id", ev.SessionID))
	}
	if ev.SessionMode != "" {
		attrs = append(attrs, kvStr("session.mode", ev.SessionMode))
	}
	if ev.System != "" {
		attrs = append(attrs, kvStr("gen_ai.system", ev.System))
	}
	if ev.Alias != "" {
		// The gateway: the worker named a logical alias, which the
		// rewrite replaced in the upstream request; both are kept, and
		// the resolved model is the serving target's, whatever the
		// upstream echoes back.
		attrs = append(attrs, kvStr("gen_ai.request.model", ev.Alias))
		if model := ev.responseModel(); model != "" {
			attrs = append(attrs, kvStr("gen_ai.response.model", model))
		}
	} else if ev.Model != "" {
		attrs = append(attrs, kvStr("gen_ai.request.model", ev.Model))
	}
	if ev.Backend != "" {
		attrs = append(attrs, kvStr("llm.gateway.backend", ev.Backend))
	}
	if ev.Protocol != "" {
		attrs = append(attrs, kvStr("llm.gateway.provider_protocol", string(ev.Protocol)))
	}
	if ev.AuthMode != "" {
		attrs = append(attrs, kvStr("llm.gateway.auth_mode", ev.AuthMode))
	}
	if ev.Billing != "" {
		norm := ev.Billing.Normalize()
		attrs = append(attrs,
			kvStr("billing_mode", string(norm)),
			kvStr("llm.gateway.billing_mode", string(norm)),
		)
	}
	if ev.Account != "" {
		attrs = append(attrs, kvStr("llm.account", ev.Account))
	}
	if ev.FailureClass != "" {
		attrs = append(attrs, kvStr("llm.gateway.failure_class", ev.FailureClass))
	}
	if ev.Estimated {
		attrs = append(attrs, kvStr("llm.gateway.usage_estimated", "true"))
	}
	if ev.Fallbacks > 0 {
		attrs = append(attrs, kvInt("llm.gateway.fallback_count", int64(ev.Fallbacks))) // #nosec G115 -- a target list bounds it
	}
	if ev.StopReason != "" {
		attrs = append(attrs, kvStr("egress.stop_reason", ev.StopReason))
	}
	return attrs
}

func (e *otlpExporter) buildMetricsPayload(ev otlpEvent) map[string]any {
	startNano := strconv.FormatInt(ev.Start.UnixNano(), 10)
	endNano := strconv.FormatInt(ev.End.UnixNano(), 10)
	attrs := e.baseAttrs(ev)

	sumInt := func(name, unit string, val int64) map[string]any {
		return map[string]any{
			"name": name,
			"unit": unit,
			"sum": map[string]any{
				"aggregationTemporality": 1, // DELTA
				"isMonotonic":            true,
				"dataPoints": []map[string]any{{
					"attributes":        attrs,
					"startTimeUnixNano": startNano,
					"timeUnixNano":      endNano,
					"asInt":             strconv.FormatInt(val, 10),
				}},
			},
		}
	}
	sumDouble := func(name, unit string, val float64) map[string]any {
		return map[string]any{
			"name": name,
			"unit": unit,
			"sum": map[string]any{
				"aggregationTemporality": 1, // DELTA
				"isMonotonic":            true,
				"dataPoints": []map[string]any{{
					"attributes":        attrs,
					"startTimeUnixNano": startNano,
					"timeUnixNano":      endNano,
					"asDouble":          val,
				}},
			},
		}
	}

	gaugeInt := func(name, unit string, val int64) map[string]any {
		return map[string]any{
			"name": name,
			"unit": unit,
			"gauge": map[string]any{
				"dataPoints": []map[string]any{{
					"attributes":   attrs,
					"timeUnixNano": endNano,
					"asInt":        strconv.FormatInt(val, 10),
				}},
			},
		}
	}
	gaugeDouble := func(name, unit string, val float64) map[string]any {
		return map[string]any{
			"name": name,
			"unit": unit,
			"gauge": map[string]any{
				"dataPoints": []map[string]any{{
					"attributes":   attrs,
					"timeUnixNano": endNano,
					"asDouble":     val,
				}},
			},
		}
	}

	var metrics []map[string]any
	if ev.Channel == GatewayChannel {
		metrics = append(metrics, map[string]any{
			"name": "llm.gateway.fallback_count",
			"unit": "1",
			"sum": map[string]any{
				"aggregationTemporality": 1, // DELTA
				"isMonotonic":            true,
				"dataPoints": []map[string]any{{
					"attributes":        attrs,
					"startTimeUnixNano": startNano,
					"timeUnixNano":      endNano,
					"asInt":             strconv.Itoa(ev.Fallbacks),
				}},
			},
		})
	}
	if ev.StopReason != "" {
		metrics = append(metrics, sumInt("egress.quota.breaches", "1", 1))
	} else {
		billing := BillingAPI
		if ev.Billing != "" {
			billing = ev.Billing.Normalize()
		}
		metrics = append(metrics,
			sumInt("egress.llm.tokens.input", "{token}", ev.Usage.InputTokens+ev.Usage.CacheReadTokens+ev.Usage.CacheWriteTokens),
			sumInt("egress.llm.tokens.output", "{token}", ev.Usage.OutputTokens),
			sumInt("egress.llm.tokens.cache_read", "{token}", ev.Usage.CacheReadTokens),
			sumInt("egress.llm.tokens.cache_write", "{token}", ev.Usage.CacheWriteTokens),
			sumInt("egress.llm.tokens.total", "{token}", ev.Usage.Total()),
		)
		if billing == BillingAPI && ev.CostUSD != nil {
			metrics = append(metrics, sumDouble("egress.llm.cost.usd", "USD", *ev.CostUSD))
		}
		if billing == BillingSubscription && ev.WindowSeconds > 0 {
			metrics = append(metrics, gaugeInt("egress.llm.subscription.window_tokens", "{token}", ev.WindowTokens))
			if ev.QuotaUsedPct != nil {
				metrics = append(metrics, gaugeDouble("egress.llm.subscription.estimated_quota_used_pct", "%", *ev.QuotaUsedPct))
			}
		}
		// The warning metric of a backend that reports no usage: its tokens
		// are this gate's conservative estimate, so the series is visible to
		// whoever watches the billing.
		if ev.Estimated {
			metrics = append(metrics, sumInt("egress.llm.usage.estimated", "1", 1))
		}
	}

	return map[string]any{
		"resourceMetrics": []map[string]any{{
			"resource": map[string]any{"attributes": e.resourceAttrs()},
			"scopeMetrics": []map[string]any{{
				"scope":   map[string]any{"name": "ao-control-egress"},
				"metrics": metrics,
			}},
		}},
	}
}

func (e *otlpExporter) buildTracesPayload(ev otlpEvent) map[string]any {
	attrs := e.baseAttrs(ev)
	attrs = append(attrs,
		kvInt("http.response.status_code", int64(ev.StatusCode)),
		kvInt("gen_ai.usage.input_tokens", ev.Usage.InputTokens),
		kvInt("gen_ai.usage.output_tokens", ev.Usage.OutputTokens),
		kvInt("gen_ai.usage.cache_read_input_tokens", ev.Usage.CacheReadTokens),
		kvInt("gen_ai.usage.cache_creation_input_tokens", ev.Usage.CacheWriteTokens),
		kvInt("gen_ai.usage.total_tokens", ev.Usage.Total()),
	)
	billing := BillingAPI
	if ev.Billing != "" {
		billing = ev.Billing.Normalize()
	}
	if ev.StopReason == "" && billing == BillingAPI && ev.CostUSD != nil {
		attrs = append(attrs,
			kvFloat("egress.llm.cost.usd", *ev.CostUSD),
			kvFloat("cost_usd", *ev.CostUSD),
		)
	}
	if billing == BillingSubscription && ev.WindowSeconds > 0 {
		attrs = append(attrs,
			kvInt("llm.subscription.window_tokens", ev.WindowTokens),
			kvInt("llm.subscription.window_seconds", ev.WindowSeconds),
		)
		if ev.WindowEstimatedTokens > 0 {
			attrs = append(attrs, kvInt("llm.subscription.estimated_window_tokens", ev.WindowEstimatedTokens))
		}
		if ev.Confidence != "" {
			attrs = append(attrs,
				kvStr("llm.subscription.confidence", string(ev.Confidence)),
				kvInt("llm.subscription.calibration_samples", int64(ev.CalibrationSamples)),
			)
		}
		if ev.QuotaUsedPct != nil {
			attrs = append(attrs, kvFloat("llm.subscription.estimated_quota_used_pct", *ev.QuotaUsedPct))
		}
	}
	status := map[string]any{"code": 1} // OK
	if ev.StopReason != "" || ev.StatusCode >= 400 {
		status = map[string]any{"code": 2, "message": ev.StopReason} // ERROR
	}
	spanName := ev.SpanName
	if spanName == "" {
		spanName = "gen_ai.chat"
	}
	traceID := ev.TraceID
	if !isValidHexID(traceID, 32) {
		traceID = randomHex(16)
	}
	spanID := ev.SpanID
	if !isValidHexID(spanID, 16) {
		spanID = randomHex(8)
	}
	span := map[string]any{
		"traceId":           traceID,
		"spanId":            spanID,
		"name":              spanName,
		"kind":              3, // SPAN_KIND_CLIENT
		"startTimeUnixNano": strconv.FormatInt(ev.Start.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(ev.End.UnixNano(), 10),
		"attributes":        attrs,
		"status":            status,
	}
	if isValidHexID(ev.ParentSpanID, 16) {
		span["parentSpanId"] = ev.ParentSpanID
	}
	return map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{"attributes": e.resourceAttrs()},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": "ao-control-egress"},
				"spans": []map[string]any{span},
			}},
		}},
	}
}

// parseTraceParent extracts a W3C Trace Context traceparent header
// ("00-<32-hex-trace-id>-<16-hex-parent-id>-<2-hex-flags>").
func parseTraceParent(raw string) (traceID, parentSpanID string, ok bool) {
	parts := strings.Split(strings.TrimSpace(raw), "-")
	if len(parts) != 4 {
		return "", "", false
	}
	if len(parts[0]) != 2 || parts[0] == "ff" || !isHexString(parts[0]) {
		return "", "", false
	}
	tid := strings.ToLower(parts[1])
	pid := strings.ToLower(parts[2])
	flags := strings.ToLower(parts[3])
	if !isValidHexID(tid, 32) || !isValidHexID(pid, 16) || len(flags) != 2 || !isHexString(flags) {
		return "", "", false
	}
	return tid, pid, true
}

// childTraceContext extracts inbound W3C traceparent from r (or mints a fresh
// trace ID) and generates a child span ID and outbound W3C traceparent header.
func childTraceContext(r *http.Request) (traceID, spanID, parentSpanID, outboundTraceParent string) {
	if r != nil {
		if tid, pid, ok := parseTraceParent(r.Header.Get("Traceparent")); ok {
			traceID = tid
			parentSpanID = pid
		}
	}
	if traceID == "" {
		traceID = randomHex(16)
	}
	spanID = randomHex(8)
	return traceID, spanID, parentSpanID, "00-" + traceID + "-" + spanID + "-01"
}

func isValidHexID(s string, wantLen int) bool {
	if len(s) != wantLen || !isHexString(s) {
		return false
	}
	for i := range len(s) {
		if s[i] != '0' {
			return true
		}
	}
	return false
}

func isHexString(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
