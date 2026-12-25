package apihttp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	// OTLPRelayTracesPath is the authenticated control-plane OTLP/HTTP traces relay.
	OTLPRelayTracesPath = "/api/v1/telemetry/otlp/v1/traces"
	// OTLPRelayMetricsPath is the authenticated control-plane OTLP/HTTP metrics relay.
	OTLPRelayMetricsPath = "/api/v1/telemetry/otlp/v1/metrics"

	defaultOTLPRelayMaxBodyBytes int64 = 4 << 20 // 4 MiB
)

// OTLPRelayGrant carries the verified token grant identity resolved by
// OTLPRelayConfig.IntrospectGrant.
type OTLPRelayGrant struct {
	TenantID     string
	WorkstreamID string
	Job          string
	Attempt      uint64
	Flow         string
}

// OTLPRelayConfig configures the authenticated control-plane OTLP relay.
type OTLPRelayConfig struct {
	UpstreamEndpoint string
	UpstreamHeaders  map[string]string
	DeployEnv        string
	ControlTokens    []string
	IntrospectGrant  func(ctx context.Context, token string) (*OTLPRelayGrant, error)
	MultiTenant      bool
	DefaultTenantID  domain.TenantID
	Redactor         *SecretRedactor
	HTTPClient       *http.Client
	MaxBodyBytes     int64
	Logger           *slog.Logger
}

type otlpRelayHandler struct {
	upstreamBase    string
	upstreamHeaders map[string]string
	deployEnv       string
	controlDigests  [][sha256.Size]byte
	introspect      func(ctx context.Context, token string) (*OTLPRelayGrant, error)
	multiTenant     bool
	defaultTenantID domain.TenantID
	redactor        *SecretRedactor
	client          *http.Client
	maxBodyBytes    int64
	log             *slog.Logger
}

// RegisterOTLPRelayRoutes mounts authenticated OTLP/HTTP trace and metric relay
// endpoints on mux:
//   - POST /api/v1/telemetry/otlp/v1/traces
//   - POST /api/v1/telemetry/otlp/v1/metrics
func RegisterOTLPRelayRoutes(mux *http.ServeMux, cfg OTLPRelayConfig) {
	if mux == nil {
		return
	}
	var digests [][sha256.Size]byte
	for _, raw := range cfg.ControlTokens {
		if tok := strings.TrimSpace(raw); tok != "" {
			digests = append(digests, sha256.Sum256([]byte(tok)))
		}
	}
	maxBytes := cfg.MaxBodyBytes
	if maxBytes <= 0 {
		maxBytes = defaultOTLPRelayMaxBodyBytes
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	redactor := cfg.Redactor
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	defTenant := cfg.DefaultTenantID.Normalized()
	if !cfg.MultiTenant && defTenant.IsEmpty() {
		defTenant = domain.DefaultTenantID
	}

	upstreamBase := normalizeOTLPBaseEndpoint(cfg.UpstreamEndpoint)
	hdrs := make(map[string]string, len(cfg.UpstreamHeaders))
	maps.Copy(hdrs, cfg.UpstreamHeaders)

	h := &otlpRelayHandler{
		upstreamBase:    upstreamBase,
		upstreamHeaders: hdrs,
		deployEnv:       strings.TrimSpace(cfg.DeployEnv),
		controlDigests:  digests,
		introspect:      cfg.IntrospectGrant,
		multiTenant:     cfg.MultiTenant,
		defaultTenantID: defTenant,
		redactor:        redactor,
		client:          hc,
		maxBodyBytes:    maxBytes,
		log:             log,
	}

	mux.Handle("POST "+OTLPRelayTracesPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.serveSignal(w, r, "traces", "resourceSpans", "/v1/traces")
	}))
	mux.Handle("POST "+OTLPRelayMetricsPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.serveSignal(w, r, "metrics", "resourceMetrics", "/v1/metrics")
	}))
}

func normalizeOTLPBaseEndpoint(raw string) string {
	ep := strings.TrimRight(strings.TrimSpace(raw), "/")
	if ep == "" {
		return ""
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return ""
	}
	for _, suffix := range []string{"/v1/traces", "/v1/metrics", "/v1/logs"} {
		if trimmed, ok := strings.CutSuffix(u.Path, suffix); ok {
			u.Path = trimmed
			break
		}
	}
	u.Path = strings.TrimRight(u.Path, "/")
	return u.String()
}

func (h *otlpRelayHandler) authenticate(r *http.Request) (OTLPRelayGrant, int, string, string) {
	if len(h.controlDigests) == 0 && h.introspect == nil {
		return OTLPRelayGrant{}, http.StatusUnauthorized, "unauthorized", "telemetry relay authentication is not configured"
	}
	scheme, rawTok, ok := strings.Cut(strings.TrimSpace(r.Header.Get("Authorization")), " ")
	if !ok || !strings.EqualFold(scheme, "bearer") || strings.TrimSpace(rawTok) == "" {
		return OTLPRelayGrant{}, http.StatusUnauthorized, "unauthorized", "bearer token is required"
	}
	tok := strings.TrimSpace(rawTok)

	if h.introspect != nil {
		grant, err := h.introspect(r.Context(), tok)
		if err != nil {
			return OTLPRelayGrant{}, http.StatusServiceUnavailable, "introspect_unavailable", "token introspection temporarily unavailable"
		}
		if grant != nil {
			tid := domain.TenantID(grant.TenantID).Normalized()
			if tid.IsEmpty() {
				if h.multiTenant {
					return OTLPRelayGrant{}, http.StatusForbidden, "tenant_required", "token grant lacks verified tenant_id"
				}
				tid = h.defaultTenantID
			}
			if err := tid.Validate(); err != nil {
				return OTLPRelayGrant{}, http.StatusForbidden, "invalid_tenant", "token grant carries invalid tenant_id"
			}
			out := *grant
			out.TenantID = string(tid)
			return out, 0, "", ""
		}
	}

	if h.matchesControlToken(tok) {
		rawTid := strings.TrimSpace(firstNonEmpty(r.Header.Get("X-Tenant-ID"), r.Header.Get("X-Ortus-Tenant-ID")))
		tid := domain.TenantID(rawTid).Normalized()
		if tid.IsEmpty() {
			if h.multiTenant {
				return OTLPRelayGrant{}, http.StatusForbidden, "tenant_required", "control token telemetry relay requires X-Tenant-ID in multi-tenant mode"
			}
			tid = h.defaultTenantID
		}
		if err := tid.Validate(); err != nil {
			return OTLPRelayGrant{}, http.StatusBadRequest, "invalid_tenant", "invalid tenant identifier"
		}
		attempt := uint64(0)
		if rawAtt := strings.TrimSpace(r.Header.Get("X-Attempt")); rawAtt != "" {
			if n, err := strconv.ParseUint(rawAtt, 10, 64); err == nil {
				attempt = n
			}
		}
		return OTLPRelayGrant{
			TenantID:     string(tid),
			WorkstreamID: strings.TrimSpace(r.Header.Get("X-Workstream-ID")),
			Job:          strings.TrimSpace(r.Header.Get("X-Job-ID")),
			Attempt:      attempt,
			Flow:         "control",
		}, 0, "", ""
	}

	return OTLPRelayGrant{}, http.StatusUnauthorized, "unauthorized", "invalid bearer token"
}

func (h *otlpRelayHandler) matchesControlToken(tok string) bool {
	if len(h.controlDigests) == 0 || tok == "" {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	matched := 0
	for i := range h.controlDigests {
		matched |= subtle.ConstantTimeCompare(got[:], h.controlDigests[i][:])
	}
	return matched == 1
}

func (h *otlpRelayHandler) serveSignal(w http.ResponseWriter, r *http.Request, signal, topKey, upstreamSuffix string) {
	grant, errStatus, errCode, errMsg := h.authenticate(r)
	if errStatus != 0 {
		if errStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ao-telemetry"`)
		}
		writeError(w, errStatus, errCode, errMsg)
		return
	}

	raw, err := readLimitedBody(w, r, h.maxBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "telemetry payload exceeds maximum size")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request", "failed to read telemetry payload")
		return
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "telemetry payload must not be empty")
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil || payload == nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "telemetry payload must be a valid OTLP JSON object")
		return
	}

	// Recursively scrub any secret material from inbound OTLP payloads BEFORE
	// enriching authoritative attributes and forwarding upstream.
	if scrubbed, ok := h.redactor.ScrubValue(payload).(map[string]any); ok && scrubbed != nil {
		payload = scrubbed
	}

	enrichOTLPResourceAttributes(payload, topKey, grant, h.deployEnv)

	encoded, err := json.Marshal(payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode_error", "failed to encode telemetry payload")
		return
	}

	if h.upstreamBase == "" {
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":    "accepted",
			"signal":    signal,
			"relayed":   false,
			"tenant_id": grant.TenantID,
		})
		return
	}

	target := h.upstreamBase + upstreamSuffix
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target, bytes.NewReader(encoded)) // #nosec G704 -- operator-configured OTLP collector endpoint
	if err != nil {
		writeError(w, http.StatusBadGateway, "relay_error", "failed to construct upstream OTLP request")
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if tp := strings.TrimSpace(r.Header.Get("traceparent")); tp != "" {
		req.Header.Set("traceparent", tp)
	}
	if ts := strings.TrimSpace(r.Header.Get("tracestate")); ts != "" {
		req.Header.Set("tracestate", ts)
	}
	for k, v := range h.upstreamHeaders {
		req.Header.Set(k, v)
	}

	resp, err := h.client.Do(req) // #nosec G704 -- operator-configured OTLP collector endpoint
	if err != nil {
		h.log.Warn("otlp relay upstream request failed",
			slog.String("signal", signal),
			slog.String("tenant_id", grant.TenantID),
			slog.String("error", h.redactor.Scrub(err.Error())),
		)
		writeError(w, http.StatusBadGateway, "relay_unreachable", h.redactor.Scrub("failed to forward telemetry upstream: "+err.Error()))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		writeError(w, http.StatusBadGateway, "relay_upstream_error", fmt.Sprintf("upstream OTLP collector returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(h.redactor.Scrub(string(respBody)))))
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":          "accepted",
		"signal":          signal,
		"relayed":         true,
		"tenant_id":       grant.TenantID,
		"upstream_status": resp.StatusCode,
	})
}

func enrichOTLPResourceAttributes(payload map[string]any, topKey string, grant OTLPRelayGrant, deployEnv string) {
	items, ok := payload[topKey].([]any)
	if !ok {
		return
	}
	overrides := map[string]map[string]any{
		"tenant.id":    otlpStringAttr("tenant.id", grant.TenantID),
		"ao.tenant_id": otlpStringAttr("ao.tenant_id", grant.TenantID),
	}
	if deployEnv != "" {
		overrides["deploy.env"] = otlpStringAttr("deploy.env", deployEnv)
	}
	if grant.WorkstreamID != "" {
		overrides["workstream.id"] = otlpStringAttr("workstream.id", grant.WorkstreamID)
	}
	if grant.Job != "" {
		overrides["job.id"] = otlpStringAttr("job.id", grant.Job)
	}
	if grant.Attempt > 0 {
		overrides["attempt"] = map[string]any{
			"key":   "attempt",
			"value": map[string]any{"intValue": strconv.FormatUint(grant.Attempt, 10)},
		}
	}

	for _, rawItem := range items {
		itemMap, ok := rawItem.(map[string]any)
		if !ok || itemMap == nil {
			continue
		}
		resMap, _ := itemMap["resource"].(map[string]any)
		if resMap == nil {
			resMap = map[string]any{}
			itemMap["resource"] = resMap
		}
		existingAttrs, _ := resMap["attributes"].([]any)
		filtered := make([]any, 0, len(existingAttrs)+len(overrides))
		for _, ra := range existingAttrs {
			am, ok := ra.(map[string]any)
			if !ok {
				continue
			}
			k := stringFromMap(am, "key")
			if _, replaced := overrides[k]; replaced {
				continue
			}
			filtered = append(filtered, am)
		}
		for _, key := range []string{"tenant.id", "ao.tenant_id", "deploy.env", "workstream.id", "job.id", "attempt"} {
			if attr, present := overrides[key]; present {
				filtered = append(filtered, attr)
			}
		}
		resMap["attributes"] = filtered
	}
}
