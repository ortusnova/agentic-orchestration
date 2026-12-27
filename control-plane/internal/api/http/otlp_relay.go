package apihttp

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"mime"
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
	// OTLPRelayLogsPath is the authenticated control-plane OTLP/HTTP logs relay.
	OTLPRelayLogsPath = "/api/v1/telemetry/otlp/v1/logs"

	defaultOTLPRelayMaxBodyBytes int64 = 4 << 20 // 4 MiB
)

// OTLPRelayGrant carries the verified token grant identity resolved by
// OTLPRelayConfig.IntrospectGrant or OTLPRelayConfig.Authenticator.
type OTLPRelayGrant struct {
	TenantID     string
	Principal    string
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
	Authenticator    *Authenticator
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
	auth            *Authenticator
	multiTenant     bool
	defaultTenantID domain.TenantID
	redactor        *SecretRedactor
	client          *http.Client
	maxBodyBytes    int64
	log             *slog.Logger
}

// RegisterOTLPRelayRoutes mounts authenticated OTLP/HTTP trace, metric, and log
// relay endpoints on mux:
//   - POST /api/v1/telemetry/otlp/v1/traces
//   - POST /api/v1/telemetry/otlp/v1/metrics
//   - POST /api/v1/telemetry/otlp/v1/logs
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
		auth:            cfg.Authenticator,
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
	mux.Handle("POST "+OTLPRelayLogsPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.serveSignal(w, r, "logs", "resourceLogs", "/v1/logs")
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
	if len(h.controlDigests) == 0 && h.introspect == nil && h.auth == nil {
		return OTLPRelayGrant{}, http.StatusUnauthorized, "unauthorized", "telemetry relay authentication is not configured"
	}
	scheme, rawTok, hasSep := strings.Cut(strings.TrimSpace(r.Header.Get("Authorization")), " ")
	hasBearer := hasSep && strings.EqualFold(scheme, "bearer") && strings.TrimSpace(rawTok) != ""
	if !hasBearer {
		if h.auth != nil {
			return h.authenticateViaPrincipal(r)
		}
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
		attempt := parseHeaderAttempt(r)
		return OTLPRelayGrant{
			TenantID:     string(tid),
			Principal:    strings.TrimSpace(r.Header.Get("X-Ortus-Principal")),
			WorkstreamID: strings.TrimSpace(r.Header.Get("X-Workstream-ID")),
			Job:          strings.TrimSpace(r.Header.Get("X-Job-ID")),
			Attempt:      attempt,
			Flow:         "control",
		}, 0, "", ""
	}

	if h.auth != nil {
		return h.authenticateViaPrincipal(r)
	}

	return OTLPRelayGrant{}, http.StatusUnauthorized, "unauthorized", "invalid bearer token"
}

func (h *otlpRelayHandler) authenticateViaPrincipal(r *http.Request) (OTLPRelayGrant, int, string, string) {
	authedReq := h.auth.ensureAuthenticated(r)
	if csrfMsg := h.auth.checkOrigin(authedReq); csrfMsg != "" {
		return OTLPRelayGrant{}, http.StatusForbidden, "csrf_forbidden", csrfMsg
	}
	res, _ := authResultFromContext(authedReq.Context())
	if !res.principal.IsAuthenticated() {
		status := res.errStatus
		if status == 0 {
			status = http.StatusUnauthorized
		}
		code := res.errCode
		if code == "" {
			code = "unauthorized"
		}
		msg := res.errMsg
		if msg == "" {
			msg = "invalid bearer token"
		}
		return OTLPRelayGrant{}, status, code, msg
	}
	if !res.principal.CanOperate() {
		return OTLPRelayGrant{}, http.StatusForbidden, "role_required", "telemetry relay requires operator role"
	}
	tid := res.principal.TenantID.Normalized()
	if tid.IsEmpty() {
		if h.multiTenant {
			return OTLPRelayGrant{}, http.StatusForbidden, "tenant_required", "principal lacks verified tenant_id"
		}
		tid = h.defaultTenantID
	}
	if err := tid.Validate(); err != nil {
		return OTLPRelayGrant{}, http.StatusForbidden, "invalid_tenant", "principal carries invalid tenant_id"
	}
	return OTLPRelayGrant{
		TenantID:     string(tid),
		Principal:    res.principal.CanonicalID(),
		WorkstreamID: strings.TrimSpace(r.Header.Get("X-Workstream-ID")),
		Job:          strings.TrimSpace(r.Header.Get("X-Job-ID")),
		Attempt:      parseHeaderAttempt(r),
		Flow:         "operator",
	}, 0, "", ""
}

func parseHeaderAttempt(r *http.Request) uint64 {
	if rawAtt := strings.TrimSpace(r.Header.Get("X-Attempt")); rawAtt != "" {
		if n, err := strconv.ParseUint(rawAtt, 10, 64); err == nil {
			return n
		}
	}
	return 0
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

	if ct := strings.TrimSpace(r.Header.Get("Content-Type")); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil || !strings.EqualFold(mediaType, "application/json") {
			writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "OTLP/HTTP JSON (application/json) is required; set OTEL_EXPORTER_OTLP_PROTOCOL=http/json")
			return
		}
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
	if ce := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); ce != "" && ce != "identity" {
		if ce != "gzip" {
			writeError(w, http.StatusUnsupportedMediaType, "unsupported_encoding", "unsupported Content-Encoding; expected gzip or identity")
			return
		}
		gz, gzErr := gzip.NewReader(bytes.NewReader(raw))
		if gzErr != nil {
			writeError(w, http.StatusBadRequest, "invalid_gzip", "invalid gzip telemetry payload")
			return
		}
		decompressed, dErr := io.ReadAll(io.LimitReader(gz, h.maxBodyBytes+1))
		_ = gz.Close()
		if dErr != nil {
			writeError(w, http.StatusBadRequest, "invalid_gzip", "failed to decompress gzip telemetry payload")
			return
		}
		if int64(len(decompressed)) > h.maxBodyBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "decompressed telemetry payload exceeds maximum size")
			return
		}
		raw = decompressed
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
		writeError(w, http.StatusBadGateway, "relay_unreachable", "failed to forward telemetry upstream")
		return
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		h.log.Warn("otlp relay upstream returned non-2xx",
			slog.String("signal", signal),
			slog.String("tenant_id", grant.TenantID),
			slog.Int("upstream_status", resp.StatusCode),
			slog.String("response_body", strings.TrimSpace(h.redactor.Scrub(string(respBody)))),
		)
		writeError(w, http.StatusBadGateway, "relay_upstream_error", fmt.Sprintf("upstream OTLP collector returned HTTP %d", resp.StatusCode))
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
	if grant.Principal != "" {
		overrides["ao.principal"] = otlpStringAttr("ao.principal", grant.Principal)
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
	orderedKeys := []string{"tenant.id", "ao.tenant_id", "deploy.env", "ao.principal", "workstream.id", "job.id", "attempt"}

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
		resMap["attributes"] = overwriteOTLPAttributes(resMap["attributes"], overrides, orderedKeys, true)

		// Defense-in-depth: scrub/overwrite authoritative identity attributes on
		// nested scope, span, span event, span link, metric dataPoint, and
		// exemplar attribute arrays so spoofed tenant.id / workstream.id / job.id
		// values cannot pass through into telemetry backends.
		if scopeSpans, ok := itemMap["scopeSpans"].([]any); ok {
			for _, rs := range scopeSpans {
				sm, ok := rs.(map[string]any)
				if !ok || sm == nil {
					continue
				}
				scrubOTLPScopeMap(sm, overrides, orderedKeys)
				if spans, ok := sm["spans"].([]any); ok {
					for _, rawSpan := range spans {
						sp, ok := rawSpan.(map[string]any)
						if !ok || sp == nil {
							continue
						}
						if _, has := sp["attributes"]; has {
							sp["attributes"] = overwriteOTLPAttributes(sp["attributes"], overrides, orderedKeys, false)
						}
						if events, ok := sp["events"].([]any); ok {
							for _, rawEv := range events {
								ev, ok := rawEv.(map[string]any)
								if !ok || ev == nil {
									continue
								}
								if _, has := ev["attributes"]; has {
									ev["attributes"] = overwriteOTLPAttributes(ev["attributes"], overrides, orderedKeys, false)
								}
							}
						}
						if links, ok := sp["links"].([]any); ok {
							for _, rawLink := range links {
								lk, ok := rawLink.(map[string]any)
								if !ok || lk == nil {
									continue
								}
								if _, has := lk["attributes"]; has {
									lk["attributes"] = overwriteOTLPAttributes(lk["attributes"], overrides, orderedKeys, false)
								}
							}
						}
					}
				}
			}
		}

		if scopeMetrics, ok := itemMap["scopeMetrics"].([]any); ok {
			for _, rm := range scopeMetrics {
				sm, ok := rm.(map[string]any)
				if !ok || sm == nil {
					continue
				}
				scrubOTLPScopeMap(sm, overrides, orderedKeys)
				if metrics, ok := sm["metrics"].([]any); ok {
					for _, rawMetric := range metrics {
						mm, ok := rawMetric.(map[string]any)
						if !ok || mm == nil {
							continue
						}
						for _, metricKind := range []string{"gauge", "sum", "histogram", "exponentialHistogram", "summary"} {
							container, ok := mm[metricKind].(map[string]any)
							if !ok || container == nil {
								continue
							}
							dps, ok := container["dataPoints"].([]any)
							if !ok {
								continue
							}
							for _, rawDP := range dps {
								dp, ok := rawDP.(map[string]any)
								if !ok || dp == nil {
									continue
								}
								if _, has := dp["attributes"]; has {
									dp["attributes"] = overwriteOTLPAttributes(dp["attributes"], overrides, orderedKeys, false)
								}
								if exemplars, ok := dp["exemplars"].([]any); ok {
									for _, rawEx := range exemplars {
										ex, ok := rawEx.(map[string]any)
										if !ok || ex == nil {
											continue
										}
										if _, has := ex["filteredAttributes"]; has {
											ex["filteredAttributes"] = overwriteOTLPAttributes(ex["filteredAttributes"], overrides, orderedKeys, false)
										}
									}
								}
							}
						}
					}
				}
			}
		}

		if scopeLogs, ok := itemMap["scopeLogs"].([]any); ok {
			for _, rl := range scopeLogs {
				sm, ok := rl.(map[string]any)
				if !ok || sm == nil {
					continue
				}
				scrubOTLPScopeMap(sm, overrides, orderedKeys)
				if records, ok := sm["logRecords"].([]any); ok {
					for _, rawRec := range records {
						lr, ok := rawRec.(map[string]any)
						if !ok || lr == nil {
							continue
						}
						if _, has := lr["attributes"]; has {
							lr["attributes"] = overwriteOTLPAttributes(lr["attributes"], overrides, orderedKeys, false)
						}
					}
				}
			}
		}
	}
}

func scrubOTLPScopeMap(container map[string]any, overrides map[string]map[string]any, orderedKeys []string) {
	scope, ok := container["scope"].(map[string]any)
	if !ok || scope == nil {
		return
	}
	if _, has := scope["attributes"]; has {
		scope["attributes"] = overwriteOTLPAttributes(scope["attributes"], overrides, orderedKeys, false)
	}
}

// overwriteOTLPAttributes strips any incoming entries whose key matches an
// authoritative identity key (case-insensitively). When stampAll is true
// (resource.attributes), every key in overrides is stamped unconditionally;
// when stampAll is false (nested scope/span/event/dataPoint attributes), any
// matched key is overwritten in place with its verified authoritative value.
func overwriteOTLPAttributes(rawAttrs any, overrides map[string]map[string]any, orderedKeys []string, stampAll bool) []any {
	existingAttrs, _ := rawAttrs.([]any)
	filtered := make([]any, 0, len(existingAttrs)+len(overrides))
	matched := make(map[string]bool, len(overrides))
	for _, ra := range existingAttrs {
		am, ok := ra.(map[string]any)
		if !ok {
			continue
		}
		lowerKey := strings.ToLower(strings.TrimSpace(stringFromMap(am, "key")))
		if _, replaced := overrides[lowerKey]; replaced {
			matched[lowerKey] = true
			continue
		}
		filtered = append(filtered, am)
	}
	for _, key := range orderedKeys {
		attr, present := overrides[key]
		if !present {
			continue
		}
		if stampAll || matched[key] {
			filtered = append(filtered, attr)
		}
	}
	return filtered
}
