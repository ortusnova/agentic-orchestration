package apihttp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

type secretReplacement struct {
	pattern *regexp.Regexp
	replace string
}

var secretPatterns = []secretReplacement{
	{
		pattern: regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
		replace: "[REDACTED_PRIVATE_KEY]",
	},
	{
		pattern: regexp.MustCompile(`(?i)\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}`),
		replace: "${1}[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`(?i)\b(Basic\s+)[A-Za-z0-9+/=]{8,}`),
		replace: "${1}[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\bsk-(?:ant-|proj-)?[A-Za-z0-9_-]{16,}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{20,}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`),
		replace: "[REDACTED]",
	},
	{
		pattern: regexp.MustCompile(`(?i)(\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|viewer[_-]?token|hatchet[_-]?token|operator[_-]?token|auth[_-]?token|session[_-]?token|password|passwd|secret|token)["']?\s*[:=]\s*["']?)([^\s"',;}\]]{4,})`),
		replace: "${1}[REDACTED]",
	},
}

// SecretRedactor deterministically strips configured literal secrets and common
// credential patterns (Bearer/Basic headers, GitHub tokens, OpenAI/Anthropic/
// Google API keys, AWS access keys, JWTs, PEM private keys, and key=value
// secret assignments) from strings and arbitrary JSON-like values.
type SecretRedactor struct {
	mu       sync.RWMutex
	literals []string
}

// NewSecretRedactor constructs a SecretRedactor seeded with optional literal
// secret values (minimum 4 non-space bytes).
func NewSecretRedactor(secrets ...string) *SecretRedactor {
	r := &SecretRedactor{}
	r.Add(secrets...)
	return r
}

// Add registers additional literal secret values to redact (longest matched first).
func (r *SecretRedactor) Add(secrets ...string) {
	if r == nil || len(secrets) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	seen := make(map[string]struct{}, len(r.literals)+len(secrets))
	for _, s := range r.literals {
		seen[s] = struct{}{}
	}
	for _, raw := range secrets {
		clean := strings.TrimSpace(raw)
		if len(clean) >= 4 {
			seen[clean] = struct{}{}
		}
	}
	merged := make([]string, 0, len(seen))
	for s := range seen {
		merged = append(merged, s)
	}
	sort.Slice(merged, func(i, j int) bool {
		if len(merged[i]) != len(merged[j]) {
			return len(merged[i]) > len(merged[j])
		}
		return merged[i] < merged[j]
	})
	r.literals = merged
}

// Scrub redacts all configured literal secrets and known secret patterns in text.
// A nil receiver still applies all built-in regex patterns fail-closed.
func (r *SecretRedactor) Scrub(text string) string {
	if text == "" {
		return text
	}
	out := text
	if r != nil {
		r.mu.RLock()
		lits := slices.Clone(r.literals)
		r.mu.RUnlock()
		for _, lit := range lits {
			if strings.Contains(out, lit) {
				out = strings.ReplaceAll(out, lit, "[REDACTED]")
			}
		}
	}
	for _, sr := range secretPatterns {
		out = sr.pattern.ReplaceAllString(out, sr.replace)
	}
	return out
}

// ScrubValue recursively scrubs strings inside maps and slices, returning a new
// value without mutating the caller's input collections.
func (r *SecretRedactor) ScrubValue(v any) any {
	switch x := v.(type) {
	case string:
		return r.Scrub(x)
	case []string:
		out := make([]string, len(x))
		for i, s := range x {
			out[i] = r.Scrub(s)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = r.ScrubValue(item)
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(x))
		for k, val := range x {
			out[k] = r.Scrub(val)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = r.ScrubValue(val)
		}
		return out
	default:
		return v
	}
}

// ---------------------------------------------------------------------------
// W3C traceparent / X-Request-ID / OpenObserve OTLP trace correlation
// ---------------------------------------------------------------------------

var traceparentPattern = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)

// TraceContext carries W3C traceparent, correlation_id, and request_id metadata
// propagated across control-plane routes, dispatchers, and OTLP spans.
type TraceContext struct {
	TraceID       string
	SpanID        string
	Flags         string
	ParentSpanID  string
	CorrelationID string
	RequestID     string
}

// Traceparent formats the canonical W3C traceparent header value.
func (t TraceContext) Traceparent() string {
	flags := t.Flags
	if flags == "" {
		flags = "01"
	}
	return "00-" + t.TraceID + "-" + t.SpanID + "-" + flags
}

// Child derives a child span sharing the same trace, correlation, and request IDs.
func (t TraceContext) Child() TraceContext {
	return TraceContext{
		TraceID:       t.TraceID,
		SpanID:        randomHexBytes(8),
		Flags:         t.Flags,
		ParentSpanID:  t.SpanID,
		CorrelationID: t.CorrelationID,
		RequestID:     t.RequestID,
	}
}

// ParseTraceparent parses and validates a W3C traceparent string.
func ParseTraceparent(raw string) (TraceContext, bool) {
	clean := strings.ToLower(strings.TrimSpace(raw))
	if clean == "" {
		return TraceContext{}, false
	}
	m := traceparentPattern.FindStringSubmatch(clean)
	if len(m) != 5 {
		return TraceContext{}, false
	}
	version, traceID, spanID, flags := m[1], m[2], m[3], m[4]
	if version == "ff" || traceID == "00000000000000000000000000000000" || spanID == "0000000000000000" {
		return TraceContext{}, false
	}
	return TraceContext{
		TraceID: traceID,
		SpanID:  spanID,
		Flags:   flags,
	}, true
}

// ResolveTraceContext parses an incoming W3C traceparent (deriving a child span)
// or mints a fresh root trace context, preserving correlation and request IDs.
func ResolveTraceContext(traceparent, correlationID, requestID string) TraceContext {
	corr := strings.TrimSpace(correlationID)
	if corr == "" {
		corr = "corr-" + randomHexBytes(8)
	}
	reqID := strings.TrimSpace(requestID)
	if reqID == "" {
		reqID = corr
	}
	if parsed, ok := ParseTraceparent(traceparent); ok {
		return TraceContext{
			TraceID:       parsed.TraceID,
			SpanID:        randomHexBytes(8),
			Flags:         parsed.Flags,
			ParentSpanID:  parsed.SpanID,
			CorrelationID: corr,
			RequestID:     reqID,
		}
	}
	return TraceContext{
		TraceID:       randomHexBytes(16),
		SpanID:        randomHexBytes(8),
		Flags:         "01",
		CorrelationID: corr,
		RequestID:     reqID,
	}
}

// TraceContextFromRequest extracts W3C traceparent and X-Request-ID/X-Correlation-ID
// headers from r into a child TraceContext.
func TraceContextFromRequest(r *http.Request, fallbackTraceparent, fallbackCorrelation string) TraceContext {
	tp := ""
	corr := strings.TrimSpace(fallbackCorrelation)
	reqID := ""
	if r != nil {
		tp = strings.TrimSpace(r.Header.Get("traceparent"))
		if c := strings.TrimSpace(r.Header.Get("X-Correlation-Id")); c != "" && corr == "" {
			corr = c
		}
		reqID = strings.TrimSpace(r.Header.Get("X-Request-ID"))
	}
	if tp == "" {
		tp = strings.TrimSpace(fallbackTraceparent)
	}
	return ResolveTraceContext(tp, corr, reqID)
}

func randomHexBytes(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand failure is practically unreachable on Linux; fall back to
		// monotonic nanoseconds encoded as hex so identifiers remain non-empty.
		return fmt.Sprintf("%0*x", n*2, time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

// SpanRecord represents one OTLP span emitted to OpenObserve or a test collector.
type SpanRecord struct {
	Name        string
	Trace       TraceContext
	StartTime   time.Time
	EndTime     time.Time
	Attributes  map[string]any
	StatusOK    bool
	StatusError string
}

// SpanEmitter emits control-plane telemetry spans (e.g. OpenObserve OTLP/HTTP).
type SpanEmitter interface {
	EmitSpan(ctx context.Context, span SpanRecord)
}

// OTLPHTTPExporterConfig configures OTLP/HTTP JSON trace export to OpenObserve.
type OTLPHTTPExporterConfig struct {
	Endpoint    string
	ServiceName string
	DeployEnv   string
	Headers     map[string]string
	HTTPClient  *http.Client
	Redactor    *SecretRedactor
	Logger      *slog.Logger
}

// OTLPHTTPExporter sends lightweight OTLP/HTTP JSON trace payloads to OpenObserve.
// Failures are logged with secrets scrubbed and never fail caller requests.
type OTLPHTTPExporter struct {
	endpoint    string
	serviceName string
	deployEnv   string
	headers     map[string]string
	client      *http.Client
	redactor    *SecretRedactor
	logger      *slog.Logger
}

// NewOTLPHTTPExporter constructs an OTLPHTTPExporter, returning nil when endpoint
// is empty so callers can treat telemetry export as optional. Base collector
// URLs automatically get `/v1/traces` appended (matching ports/observability.go).
func NewOTLPHTTPExporter(cfg OTLPHTTPExporterConfig) *OTLPHTTPExporter {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if ep == "" {
		return nil
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil
	}
	if !strings.HasSuffix(u.Path, "/v1/traces") {
		u.Path = strings.TrimRight(u.Path, "/") + "/v1/traces"
	}
	svc := strings.TrimSpace(cfg.ServiceName)
	if svc == "" {
		svc = "ao-control"
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Second}
	}
	hdrs := make(map[string]string, len(cfg.Headers))
	maps.Copy(hdrs, cfg.Headers)
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &OTLPHTTPExporter{
		endpoint:    u.String(),
		serviceName: svc,
		deployEnv:   strings.TrimSpace(cfg.DeployEnv),
		headers:     hdrs,
		client:      hc,
		redactor:    cfg.Redactor,
		logger:      log,
	}
}

// EmitSpan serializes span into OTLP JSON and POSTs it to the configured endpoint.
func (e *OTLPHTTPExporter) EmitSpan(ctx context.Context, span SpanRecord) {
	if e == nil || e.endpoint == "" {
		return
	}
	attrs := make([]map[string]any, 0, len(span.Attributes)+5)
	if tid, err := tenantIDFromContext(ctx, ""); err == nil && !tid.IsEmpty() {
		attrs = append(attrs, otlpStringAttr("tenant.id", string(tid)))
	}
	if e.deployEnv != "" {
		attrs = append(attrs, otlpStringAttr("deploy.env", e.deployEnv))
	}
	if span.Trace.CorrelationID != "" {
		attrs = append(attrs, otlpStringAttr("correlation_id", e.redactor.Scrub(span.Trace.CorrelationID)))
	}
	if span.Trace.RequestID != "" {
		attrs = append(attrs, otlpStringAttr("request_id", e.redactor.Scrub(span.Trace.RequestID)))
	}
	keys := make([]string, 0, len(span.Attributes))
	for k := range span.Attributes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		attrs = append(attrs, otlpAnyAttr(k, e.redactor.ScrubValue(span.Attributes[k])))
	}

	statusCode := 1 // STATUS_CODE_OK
	statusMsg := ""
	if !span.StatusOK {
		statusCode = 2 // STATUS_CODE_ERROR
		statusMsg = e.redactor.Scrub(span.StatusError)
	}
	spanDoc := map[string]any{
		"traceId":           span.Trace.TraceID,
		"spanId":            span.Trace.SpanID,
		"name":              span.Name,
		"kind":              2, // SPAN_KIND_SERVER
		"startTimeUnixNano": strconv.FormatInt(span.StartTime.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(span.EndTime.UnixNano(), 10),
		"attributes":        attrs,
		"status": map[string]any{
			"code":    statusCode,
			"message": statusMsg,
		},
	}
	if span.Trace.ParentSpanID != "" {
		spanDoc["parentSpanId"] = span.Trace.ParentSpanID
	}

	payload := map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": []map[string]any{
						otlpStringAttr("service.name", e.serviceName),
					},
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{"name": "ao-control.api_http"},
						"spans": []map[string]any{spanDoc},
					},
				},
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	//nolint:gosec // G704: OTLP endpoint is server-configured and scheme-validated at startup, never request-controlled.
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, e.endpoint, bytes.NewReader(raw))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if span.Trace.TraceID != "" && span.Trace.SpanID != "" {
		req.Header.Set("traceparent", span.Trace.Traceparent())
	}
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	//nolint:gosec // G704: OTLP endpoint is server-configured and scheme-validated at startup, never request-controlled.
	resp, err := e.client.Do(req)
	if err != nil {
		e.logger.Warn("otlp span export failed",
			slog.String("span_name", span.Name),
			slog.String("error", e.redactor.Scrub(err.Error())))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
}

func otlpStringAttr(key, value string) map[string]any {
	return map[string]any{
		"key":   key,
		"value": map[string]any{"stringValue": value},
	}
}

func otlpAnyAttr(key string, value any) map[string]any {
	switch v := value.(type) {
	case bool:
		return map[string]any{"key": key, "value": map[string]any{"boolValue": v}}
	case int:
		return map[string]any{"key": key, "value": map[string]any{"intValue": strconv.Itoa(v)}}
	case int64:
		return map[string]any{"key": key, "value": map[string]any{"intValue": strconv.FormatInt(v, 10)}}
	case float64:
		return map[string]any{"key": key, "value": map[string]any{"doubleValue": v}}
	case string:
		return otlpStringAttr(key, v)
	default:
		return otlpStringAttr(key, fmt.Sprint(v))
	}
}

// ---------------------------------------------------------------------------
// Shared HTTP JSON / domain error helpers for C2b routes
// ---------------------------------------------------------------------------

const maxJSONBodyBytes int64 = 1 << 20 // 1 MiB

var errBodyTooLarge = errors.New("request body too large")

func readLimitedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = maxJSONBodyBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return nil, errBodyTooLarge
		}
		return nil, err
	}
	return raw, nil
}

// decodeRequestJSON is the canonical bounded JSON decoder for api/http.
// It wraps r.Body in http.MaxBytesReader and writes HTTP 413 Request Entity
// Too Large when the body exceeds maxBytes, or HTTP 400 Bad Request on empty
// (when !allowEmpty), malformed JSON, or trailing tokens.
func decodeRequestJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any, allowEmpty bool) bool {
	if r == nil || r.Body == nil {
		if allowEmpty {
			return true
		}
		writeError(w, http.StatusBadRequest, "bad_request", "request body is required")
		return false
	}
	raw, err := readLimitedBody(w, r, maxBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum allowed size")
			return false
		}
		writeError(w, http.StatusBadRequest, "bad_request", "failed to read request body")
		return false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return true
		}
		writeError(w, http.StatusBadRequest, "bad_request", "request body is required")
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON payload")
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "bad_request", "trailing data in JSON payload")
		return false
	}
	return true
}

var defaultErrorRedactor = NewSecretRedactor()

func clientSafe5xxMessage(status int) string {
	switch status {
	case http.StatusBadGateway:
		return "upstream service unavailable"
	case http.StatusServiceUnavailable:
		return "service temporarily unavailable"
	case http.StatusGatewayTimeout:
		return "upstream service timed out"
	default:
		return "internal server error"
	}
}

func mapDomainErrorStatus(code domain.ErrorCode) int {
	switch code {
	case domain.ErrCodeValidation:
		return http.StatusBadRequest
	case domain.ErrCodeUnauthorized:
		return http.StatusUnauthorized
	case domain.ErrCodeForbidden:
		return http.StatusForbidden
	case domain.ErrCodeNotFound:
		return http.StatusNotFound
	case domain.ErrCodeConflict, domain.ErrCodeInvalidTransition, domain.ErrCodeImmutableAudit:
		return http.StatusConflict
	case domain.ErrCodeFailedPrecondition:
		return http.StatusPreconditionFailed
	case domain.ErrCodeStoreClosed:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// writeDomainError is the canonical HTTP error mapper for api/http.
// Known *domain.Error codes are mapped consistently and secret-scrubbed; any
// HTTP 500 or unknown internal/SQL error is logged server-side (redacted) and
// returns ONLY a generic client-safe "internal server error" message.
func writeDomainError(w http.ResponseWriter, err error) {
	writeDomainErrorWithRedactor(w, err, nil)
}

func writeDomainErrorWithRedactor(w http.ResponseWriter, err error, redactor *SecretRedactor) {
	if redactor == nil {
		redactor = defaultErrorRedactor
	}
	if err == nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	if de, ok := errors.AsType[*domain.Error](err); ok {
		status := mapDomainErrorStatus(de.Code)
		if status == http.StatusInternalServerError {
			slog.Error("api_http internal domain error",
				slog.String("code", string(de.Code)),
				slog.String("error", redactor.Scrub(err.Error())),
			)
			writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
		msg := de.Message
		if msg == "" {
			msg = string(de.Code)
		}
		writeError(w, status, string(de.Code), redactor.Scrub(msg))
		return
	}
	slog.Error("api_http internal server error",
		slog.String("error", redactor.Scrub(err.Error())),
	)
	writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}
