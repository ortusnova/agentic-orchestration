package acpgateway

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

// OTLPEvent represents one redacted ACP gateway session telemetry record
// exported to OpenObserve via OTLP/HTTP JSON (/v1/metrics and /v1/traces).
// Prompt text, completion text, tool inputs, and tokens are never included.
type OTLPEvent struct {
	Start                 time.Time
	End                   time.Time
	TenantID              string
	WorkstreamID          string
	JobID                 string
	Attempt               uint64
	TraceID               string
	SpanID                string
	ParentSpanID          string
	Principal             string
	DelegatedBy           string
	SessionMode           string
	Provider              string
	Adapter               string
	Agent                 string
	Model                 string
	BillingMode           BillingMode
	Account               string
	InputTokens           int64
	OutputTokens          int64
	CacheReadTokens       int64
	CacheWriteTokens      int64
	TotalTokens           int64
	CostUSD               *float64
	Estimated             bool
	WindowTokens          int64
	WindowEstimatedTokens int64
	WindowSeconds         int64
	QuotaUsedPct          *float64
	CalibrationSamples    int
	Confidence            QuotaConfidence
	StopCause             string
	FallbackCount         int64
	Errored               bool
}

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
	onEmit         func(OTLPEvent)

	shutdownCancel  context.CancelFunc
	stopParentWatch func() bool

	ch          chan OTLPEvent
	wg          sync.WaitGroup
	mu          sync.Mutex
	closed      bool
	parentTimer *time.Timer
}

func newOTLPExporter(ctx context.Context, endpoint, deployEnv string) *otlpExporter {
	return newOTLPExporterWithHook(ctx, endpoint, deployEnv, nil, nil)
}

func newOTLPExporterWithHook(ctx context.Context, endpoint, deployEnv string, log *slog.Logger, onEmit func(OTLPEvent)) *otlpExporter {
	ep := strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if ep == "" && onEmit == nil {
		return nil
	}
	if strings.TrimSpace(deployEnv) == "" {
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
		onEmit:         onEmit,
		shutdownCancel: shutdownCancel,
	}
	if ep != "" {
		e.ch = make(chan OTLPEvent, 256)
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
	}
	return e
}

func (e *otlpExporter) emit(ev OTLPEvent) {
	if e == nil {
		return
	}
	if e.onEmit != nil {
		e.onEmit(ev)
	}
	if e.endpoint == "" {
		return
	}
	if ev.Start.IsZero() {
		ev.Start = time.Now().UTC()
	}
	if ev.End.IsZero() || ev.End.Before(ev.Start) {
		ev.End = time.Now().UTC()
	}
	if strings.TrimSpace(ev.WorkstreamID) == "" {
		ev.WorkstreamID = ev.JobID
	}
	if ev.CostUSD != nil {
		c := *ev.CostUSD
		ev.CostUSD = &c
	}
	if ev.QuotaUsedPct != nil {
		p := *ev.QuotaUsedPct
		ev.QuotaUsedPct = &p
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	select {
	case e.ch <- ev:
	default:
		e.log.Warn("acp-gateway otlp: export queue full, dropping event",
			slog.String("job_id", ev.JobID),
		)
	}
}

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
		if e.ch != nil {
			close(e.ch)
		}
	}
	drain := e.drainTimeout
	e.mu.Unlock()

	if e.ch != nil {
		if drain <= 0 {
			drain = defaultOTLPDrainTimeout
		}
		timer := time.AfterFunc(drain, e.shutdownCancel)
		e.wg.Wait()
		timer.Stop()
	}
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
			e.log.Error("acp-gateway otlp: panic recovered in export loop", slog.Any("panic", rec))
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

func (e *otlpExporter) sendEvent(ctx context.Context, ev OTLPEvent) {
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

func (e *otlpExporter) postJSON(ctx context.Context, targetURL string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		e.log.Warn("acp-gateway otlp: export failed",
			slog.String("url", targetURL),
			slog.String("error", err.Error()),
		)
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		e.log.Warn("acp-gateway otlp: collector returned error",
			slog.String("url", targetURL),
			slog.Int("status", resp.StatusCode),
		)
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
		kvStr("service.name", "acp-gateway"),
		kvStr("deploy.env", e.deployEnv),
	}
}

func (e *otlpExporter) eventAttrs(ev OTLPEvent) []otlpKV {
	attrs := []otlpKV{
		kvStr("workstream.id", ev.WorkstreamID),
		kvStr("job.id", ev.JobID),
		kvInt("attempt", int64(ev.Attempt)), // #nosec G115 -- attempt counter is small
		kvStr("deploy.env", e.deployEnv),
		kvStr("acp.agent", ev.Agent),
		kvStr("acp.model", ev.Model),
		kvStr("acp.stop_cause", ev.StopCause),
		kvInt("acp.fallback_count", ev.FallbackCount),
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
	if ev.SessionMode != "" {
		attrs = append(attrs, kvStr("session.mode", ev.SessionMode))
	}
	if ev.Provider != "" {
		attrs = append(attrs, kvStr("acp.provider", ev.Provider))
	}
	if ev.Adapter != "" {
		attrs = append(attrs, kvStr("acp.adapter", ev.Adapter))
	}
	if sys := acpGenAISystem(ev); sys != "" {
		attrs = append(attrs, kvStr("gen_ai.system", sys))
	}
	if ev.Model != "" {
		attrs = append(attrs, kvStr("gen_ai.request.model", ev.Model))
	}
	if ev.BillingMode != "" {
		norm := ev.BillingMode.Normalize()
		attrs = append(attrs,
			kvStr("billing_mode", string(norm)),
			kvStr("acp.billing_mode", string(norm)),
		)
	}
	if ev.Account != "" {
		attrs = append(attrs, kvStr("acp.account", ev.Account))
	}
	if ev.Estimated {
		attrs = append(attrs, kvStr("acp.usage_estimated", "true"))
	}
	return attrs
}

func (ev OTLPEvent) totalTokens() int64 {
	if ev.TotalTokens > 0 {
		return ev.TotalTokens
	}
	return ev.InputTokens + ev.OutputTokens + ev.CacheReadTokens + ev.CacheWriteTokens
}

func (ev OTLPEvent) normalizedBilling() BillingMode {
	if ev.BillingMode == "" {
		return ""
	}
	return ev.BillingMode.Normalize()
}

func (e *otlpExporter) buildMetricsPayload(ev OTLPEvent) map[string]any {
	startNano := strconv.FormatInt(ev.Start.UnixNano(), 10)
	endNano := strconv.FormatInt(ev.End.UnixNano(), 10)
	attrs := e.eventAttrs(ev)
	durMs := float64(ev.End.Sub(ev.Start).Microseconds()) / 1000.0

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

	metrics := []map[string]any{
		sumInt("acp.sessions", "1", 1),
		sumInt("acp.fallback_count", "1", ev.FallbackCount),
		sumDouble("acp.session.duration_ms", "ms", durMs),
	}

	total := ev.totalTokens()
	billing := ev.normalizedBilling()
	if !ev.Errored || total > 0 {
		metrics = append(metrics,
			sumInt("acp.tokens.input", "{token}", ev.InputTokens),
			sumInt("acp.tokens.output", "{token}", ev.OutputTokens),
			sumInt("acp.tokens.cache_read", "{token}", ev.CacheReadTokens),
			sumInt("acp.tokens.cache_write", "{token}", ev.CacheWriteTokens),
			sumInt("acp.tokens.total", "{token}", total),
		)
	}
	if billing == BillingModeAPI && ev.CostUSD != nil {
		metrics = append(metrics, sumDouble("egress.llm.cost.usd", "USD", *ev.CostUSD))
	}
	if billing == BillingModeSubscription && ev.WindowSeconds > 0 {
		metrics = append(metrics, gaugeInt("acp.subscription.window_tokens", "{token}", ev.WindowTokens))
		if ev.QuotaUsedPct != nil {
			metrics = append(metrics, gaugeDouble("acp.subscription.estimated_quota_used_pct", "%", *ev.QuotaUsedPct))
		}
	}

	return map[string]any{
		"resourceMetrics": []map[string]any{{
			"resource": map[string]any{"attributes": e.resourceAttrs()},
			"scopeMetrics": []map[string]any{{
				"scope":   map[string]any{"name": "acp-gateway"},
				"metrics": metrics,
			}},
		}},
	}
}

func (e *otlpExporter) buildTracesPayload(ev OTLPEvent) map[string]any {
	status := map[string]any{"code": 1} // OK
	if ev.Errored || ev.FallbackCount > 0 {
		status = map[string]any{"code": 2, "message": ev.StopCause} // ERROR
	}
	attrs := e.eventAttrs(ev)
	total := ev.totalTokens()
	billing := ev.normalizedBilling()
	if !ev.Errored || total > 0 {
		attrs = append(attrs,
			kvInt("gen_ai.usage.input_tokens", ev.InputTokens),
			kvInt("gen_ai.usage.output_tokens", ev.OutputTokens),
			kvInt("gen_ai.usage.cache_read_input_tokens", ev.CacheReadTokens),
			kvInt("gen_ai.usage.cache_creation_input_tokens", ev.CacheWriteTokens),
			kvInt("gen_ai.usage.total_tokens", total),
		)
	}
	if billing == BillingModeAPI && ev.CostUSD != nil {
		attrs = append(attrs, kvFloat("egress.llm.cost.usd", *ev.CostUSD))
	}
	if billing == BillingModeSubscription && ev.WindowSeconds > 0 {
		attrs = append(attrs,
			kvInt("acp.subscription.window_tokens", ev.WindowTokens),
			kvInt("acp.subscription.window_seconds", ev.WindowSeconds),
		)
		if ev.WindowEstimatedTokens > 0 {
			attrs = append(attrs, kvInt("acp.subscription.estimated_window_tokens", ev.WindowEstimatedTokens))
		}
		if ev.Confidence != "" {
			attrs = append(attrs,
				kvStr("acp.subscription.confidence", string(ev.Confidence)),
				kvInt("acp.subscription.calibration_samples", int64(ev.CalibrationSamples)),
			)
		}
		if ev.QuotaUsedPct != nil {
			attrs = append(attrs, kvFloat("acp.subscription.estimated_quota_used_pct", *ev.QuotaUsedPct))
		}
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
		"name":              "acp.session",
		"kind":              2, // SPAN_KIND_SERVER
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
				"scope": map[string]any{"name": "acp-gateway"},
				"spans": []map[string]any{span},
			}},
		}},
	}
}

func acpGenAISystem(ev OTLPEvent) string {
	lower := strings.ToLower(strings.TrimSpace(ev.Provider + " " + ev.Agent + " " + ev.Model))
	switch {
	case strings.Contains(lower, "anthropic") || strings.Contains(lower, "claude"):
		return "anthropic"
	case strings.Contains(lower, "openai") || strings.Contains(lower, "gpt-") || strings.Contains(lower, "codex"):
		return "openai"
	case strings.Contains(lower, "google") || strings.Contains(lower, "gemini") || strings.Contains(lower, "agy"):
		return "google"
	case strings.Contains(lower, "bedrock"):
		return "aws.bedrock"
	case ev.Provider != "":
		return ev.Provider
	case ev.Adapter != "":
		return ev.Adapter
	default:
		return "acp"
	}
}

// parseTraceParent parses a W3C Trace Context traceparent header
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
