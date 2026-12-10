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
	Start         time.Time
	End           time.Time
	WorkstreamID  string
	JobID         string
	Attempt       uint64
	Agent         string
	Model         string
	StopCause     string
	FallbackCount int64
	Errored       bool
}

type otlpExporter struct {
	endpoint  string
	deployEnv string
	client    *http.Client
	log       *slog.Logger

	ch     chan OTLPEvent
	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

func newOTLPExporter(endpoint, deployEnv string, log *slog.Logger) *otlpExporter {
	ep := strings.TrimRight(strings.TrimSpace(endpoint), "/")
	if ep == "" {
		return nil
	}
	if strings.TrimSpace(deployEnv) == "" {
		deployEnv = "unknown"
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	e := &otlpExporter{
		endpoint:  ep,
		deployEnv: deployEnv,
		client:    &http.Client{Timeout: 5 * time.Second},
		log:       log,
		ch:        make(chan OTLPEvent, 256),
	}
	e.wg.Add(1)
	go e.loop()
	return e
}

func (e *otlpExporter) emit(ev OTLPEvent) {
	if e == nil {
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
	e.mu.Lock()
	if !e.closed {
		e.closed = true
		close(e.ch)
	}
	e.mu.Unlock()
	e.wg.Wait()
}

func (e *otlpExporter) loop() {
	defer e.wg.Done()
	for ev := range e.ch {
		e.sendEvent(ev)
	}
}

func (e *otlpExporter) sendEvent(ev OTLPEvent) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e.postJSON(ctx, e.endpoint+"/v1/metrics", e.buildMetricsPayload(ev))
	e.postJSON(ctx, e.endpoint+"/v1/traces", e.buildTracesPayload(ev))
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

func (e *otlpExporter) resourceAttrs() []otlpKV {
	return []otlpKV{
		kvStr("service.name", "acp-gateway"),
		kvStr("deploy.env", e.deployEnv),
	}
}

func (e *otlpExporter) eventAttrs(ev OTLPEvent) []otlpKV {
	return []otlpKV{
		kvStr("workstream.id", ev.WorkstreamID),
		kvStr("job.id", ev.JobID),
		kvInt("attempt", int64(ev.Attempt)), // #nosec G115 -- attempt counter is small
		kvStr("deploy.env", e.deployEnv),
		kvStr("acp.agent", ev.Agent),
		kvStr("acp.model", ev.Model),
		kvStr("acp.stop_cause", ev.StopCause),
		kvInt("acp.fallback_count", ev.FallbackCount),
	}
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

	metrics := []map[string]any{
		sumInt("acp.sessions", "1", 1),
		sumInt("acp.fallback_count", "1", ev.FallbackCount),
		sumDouble("acp.session.duration_ms", "ms", durMs),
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
	span := map[string]any{
		"traceId":           randomHex(16),
		"spanId":            randomHex(8),
		"name":              "acp.session",
		"kind":              2, // SPAN_KIND_SERVER
		"startTimeUnixNano": strconv.FormatInt(ev.Start.UnixNano(), 10),
		"endTimeUnixNano":   strconv.FormatInt(ev.End.UnixNano(), 10),
		"attributes":        e.eventAttrs(ev),
		"status":            status,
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

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
