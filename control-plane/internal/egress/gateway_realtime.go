package egress

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"
)

// GatewayRealtimePath serves WebSocket GET /v1/llm/realtime?model=<alias> for
// OpenAI Realtime-compatible speech-to-speech backends (such as llama-server
// serving LFM3-Audio-2B).
const GatewayRealtimePath = "/v1/llm/realtime"

func isWebSocketUpgrade(r *http.Request) bool {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	for tok := range strings.SplitSeq(r.Header.Get("Connection"), ",") {
		if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
			return true
		}
	}
	return false
}

// realtimeStatusWriter wraps http.ResponseWriter to observe the HTTP response
// status code while preserving Hijacker/Flusher/ResponseController support for
// RFC 6455 WebSocket upgrades.
type realtimeStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *realtimeStatusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *realtimeStatusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := w.ResponseWriter.(http.Hijacker); ok {
		return h.Hijack()
	}
	return nil, nil, errors.New("hijack not supported")
}

func (w *realtimeStatusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *realtimeStatusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// serveGatewayRealtime authenticates a caller, enforces WorkClass/quota/runaway
// admission fail-closed, resolves the requested logical alias from ?model=<alias>,
// rewrites it to the backend's upstream model ID, reverse-proxies the RFC 6455
// WebSocket upgrade bidirectionally to the backend's /realtime endpoint, and
// emits correlated OTLP telemetry.
func (g *Gate) serveGatewayRealtime(w http.ResponseWriter, r *http.Request) {
	start := time.Now().UTC()
	if g.cfg.LLMGateway == nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusNotFound,
			Type:    "invalid_request_error",
			Message: "the gateway has no aliases configured",
		})
		return
	}
	caller, ok := g.authenticateGateway(w, r)
	if !ok {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusMethodNotAllowed,
			Type:    "invalid_request_error",
			Message: "GET only",
		})
		return
	}
	if !isWebSocketUpgrade(r) {
		w.Header().Set("Upgrade", "websocket")
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusUpgradeRequired,
			Type:    "invalid_request_error",
			Message: "WebSocket upgrade required on /v1/llm/realtime",
		})
		return
	}

	grant := caller.grant
	traceID, spanID, parentSpanID, outboundTP := childTraceContext(r)
	aliasName := strings.TrimSpace(r.URL.Query().Get("model"))
	if aliasName == "" {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "query parameter model=<alias> is required",
		})
		return
	}

	emitBreach := func(breach *Breach) {
		g.log.Warn("egress gateway realtime blocked",
			slog.String("worker", caller.worker),
			slog.String("tenant_id", grant.TenantID),
			slog.String("job", grant.EffectiveJob()),
			slog.String("workstream_id", grant.Workstream()),
			slog.String("alias", aliasName),
			slog.String("stop_reason", breach.StopReason),
			slog.String("scope", breach.Scope),
		)
		if g.meter != nil {
			g.meter.otlp.emit(otlpEvent{
				Start:        start,
				End:          time.Now().UTC(),
				SpanName:     "gen_ai.realtime",
				TenantID:     grant.TenantID,
				JobID:        grant.EffectiveJob(),
				Workstream:   grant.Workstream(),
				Attempt:      grant.Attempt,
				Principal:    grant.Principal,
				DelegatedBy:  grant.DelegatedBy,
				SessionID:    grant.SessionID,
				SessionMode:  grant.EffectiveSessionMode(),
				TraceID:      traceID,
				SpanID:       spanID,
				ParentSpanID: parentSpanID,
				Alias:        aliasName,
				Channel:      GatewayChannel,
				StatusCode:   http.StatusTooManyRequests,
				StopReason:   breach.StopReason,
			})
		}
		writeBreachResponse(w, breach)
	}

	// Enforce WorkClass admission fail-closed before resolving or upgrading.
	if !caller.internal {
		if breach := g.checkWorkClassAdmission(grant); breach != nil {
			emitBreach(breach)
			return
		}
	}

	// Enforce quota ceilings and runaway locks BEFORE upgrading the WebSocket.
	if g.meter != nil && g.meter.store != nil {
		if caller.internal {
			g.meter.store.recordRequest(grant)
		} else {
			reqHash := hashPromptRequest(r.Method, r.URL.RequestURI(), nil)
			if breach := g.meter.store.checkAndTrack(grant, reqHash); breach != nil {
				emitBreach(breach)
				return
			}
		}
	}

	alias, _, resolveErr := g.cfg.LLMGateway.Resolve(aliasName)
	if resolveErr != nil || len(alias.Targets) == 0 {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "model_not_found",
			Message: "unknown model alias",
		})
		return
	}

	var (
		chosenBackend GatewayBackend
		chosenTarget  GatewayTarget
		picked        bool
	)
	for _, target := range alias.Targets {
		be, ok := g.cfg.LLMGateway.Lookup(target.Backend)
		if !ok || be.Auth() != GatewayTransportKindDirect {
			continue
		}
		chosenBackend = be
		chosenTarget = target
		picked = true
		break
	}
	if !picked {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: "alias has no direct WebSocket-capable backend for /v1/llm/realtime",
		})
		return
	}

	// Enforce fail-closed rolling window cap for subscription-billed backends.
	billingMode := BillingAPI
	if g.meter != nil && g.meter.pricing != nil {
		billingMode = g.meter.pricing.EffectiveBillingMode(chosenBackend.BillingMode, chosenTarget.Model)
	}
	if !caller.internal && g.meter != nil && g.meter.store != nil && billingMode == BillingSubscription {
		if breach := g.meter.store.checkRollingWindow(
			grant.TenantID, chosenBackend.Name, chosenBackend.Account, chosenTarget.Model,
			chosenBackend.EstimatedWindowTokens, grant,
		); breach != nil {
			emitBreach(breach)
			return
		}
	}

	base, err := url.Parse(chosenBackend.BaseURL)
	if err != nil {
		writeGatewayError(w, &GatewayError{
			Status:  http.StatusBadGateway,
			Type:    "api_error",
			Message: "invalid realtime backend base_url",
		})
		return
	}

	g.log.Info("egress gateway realtime",
		slog.String("worker", caller.worker),
		slog.String("tenant_id", grant.TenantID),
		slog.String("job", grant.EffectiveJob()),
		slog.String("alias", aliasName),
		slog.String("backend", chosenBackend.Name),
		slog.String("model", chosenTarget.Model),
	)

	targetPath := strings.TrimRight(base.Path, "/") + "/realtime"
	sw := &realtimeStatusWriter{ResponseWriter: w}
	usage := UsageTokens{Model: chosenTarget.Model}
	var costUSD *float64
	if g.meter != nil && g.meter.pricing != nil {
		costUSD = g.meter.pricing.CostUSDForBilling(billingMode, chosenTarget.Model, usage)
	}
	var (
		respMu         sync.Mutex
		upstreamStatus int
		errSnippet     string
		retryAfter     string
		meterOnce      sync.Once
		quotaSnap      *SubscriptionQuotaStatus
	)
	recordMeterOnce := func(code int, snippet, retryHdr string) {
		meterOnce.Do(func() {
			if g.meter == nil || g.meter.store == nil {
				return
			}
			var errHash string
			if code >= 400 {
				errHash = hashErrorSignature(code, snippet)
			}
			quotaTrip := billingMode == BillingSubscription && IsUpstreamQuotaTrip(code, snippet)
			var observedCooldown time.Duration
			if quotaTrip {
				observedCooldown = ParseRetryAfter(retryHdr, g.meter.store.nowFn().UTC(), gatewayBreakerCooldown)
			}
			quotaSnap = g.meter.store.recordResponse(responseRecord{
				Grant:                 grant,
				Usage:                 usage,
				CostUSD:               costUSD,
				BillingMode:           billingMode,
				Provider:              chosenBackend.Name,
				Account:               chosenBackend.Account,
				Model:                 chosenTarget.Model,
				SubscriptionWindow:    chosenBackend.SubscriptionWindow,
				EstimatedWindowTokens: chosenBackend.EstimatedWindowTokens,
				StatusCode:            code,
				ErrHash:               errHash,
				QuotaTrip:             quotaTrip,
				ObservedCooldown:      observedCooldown,
				Internal:              caller.internal,
			})
		})
	}
	proxy := &httputil.ReverseProxy{
		Transport:     g.directTransport(),
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = base.Scheme
			pr.Out.URL.Host = base.Host
			pr.Out.URL.Path = targetPath
			pr.Out.URL.RawPath = ""
			q := pr.In.URL.Query()
			q.Set("model", chosenTarget.Model)
			pr.Out.URL.RawQuery = q.Encode()
			pr.Out.Host = base.Host
			// Strip all caller auth, identity, cookie, tenant, and Pomerium
			// headers via the shared gateway header-stripping helper.
			stripCallerAuthHeaders(pr.Out.Header, g.IdentityHeader())
			pr.Out.Header.Set("Traceparent", outboundTP)
			for k, v := range chosenBackend.Headers {
				pr.Out.Header.Set(k, v)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			retryHdr := resp.Header.Get("Retry-After")
			var snippet string
			if resp.StatusCode >= 400 && resp.Body != nil {
				snippetBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
				resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(snippetBytes), resp.Body))
				snippet = string(snippetBytes)
			}
			respMu.Lock()
			upstreamStatus = resp.StatusCode
			retryAfter = retryHdr
			errSnippet = snippet
			respMu.Unlock()
			// Commit metering & runaway-lock state BEFORE ReverseProxy flushes
			// the HTTP response to the caller so rapid follow-up requests observe
			// any newly tripped lock deterministically.
			recordMeterOnce(resp.StatusCode, snippet, retryHdr)
			return nil
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, dialErr error) {
			snippet := "realtime upstream unavailable"
			if dialErr != nil {
				snippet = dialErr.Error()
			}
			respMu.Lock()
			upstreamStatus = http.StatusBadGateway
			errSnippet = snippet
			respMu.Unlock()
			recordMeterOnce(http.StatusBadGateway, snippet, "")
			writeGatewayError(rw, &GatewayError{
				Status:  http.StatusBadGateway,
				Type:    "api_error",
				Message: "realtime upstream unavailable",
			})
		},
	}
	proxy.ServeHTTP(sw, r)

	respMu.Lock()
	statusCode := upstreamStatus
	capturedSnippet := errSnippet
	capturedRetryAfter := retryAfter
	respMu.Unlock()
	if statusCode == 0 {
		statusCode = sw.status
	}
	if statusCode == 0 {
		statusCode = http.StatusSwitchingProtocols
	}
	if g.meter != nil {
		// Fallback for any path where neither ModifyResponse nor ErrorHandler fired.
		recordMeterOnce(statusCode, capturedSnippet, capturedRetryAfter)
		ev := otlpEvent{
			Start:        start,
			End:          time.Now().UTC(),
			SpanName:     "gen_ai.realtime",
			TenantID:     grant.TenantID,
			JobID:        grant.EffectiveJob(),
			Workstream:   grant.Workstream(),
			Attempt:      grant.Attempt,
			Principal:    grant.Principal,
			DelegatedBy:  grant.DelegatedBy,
			SessionID:    grant.SessionID,
			SessionMode:  grant.EffectiveSessionMode(),
			TraceID:      traceID,
			SpanID:       spanID,
			ParentSpanID: parentSpanID,
			System:       genAISystem(chosenBackend.Name),
			Model:        chosenTarget.Model,
			Alias:        aliasName,
			Requested:    chosenTarget.Model,
			Served:       chosenTarget.Model,
			Backend:      chosenBackend.Name,
			Protocol:     chosenBackend.Protocol,
			AuthMode:     gatewayAuthMode(chosenBackend),
			Billing:      billingMode,
			Account:      chosenBackend.Account,
			Channel:      GatewayChannel,
			StatusCode:   statusCode,
			Usage:        usage,
			CostUSD:      costUSD,
		}
		if quotaSnap != nil {
			ev.WindowTokens = quotaSnap.TotalTokens
			ev.WindowEstimatedTokens = quotaSnap.EstimatedWindowTokens
			ev.WindowSeconds = quotaSnap.WindowSeconds
			ev.QuotaUsedPct = cloneFloat64Ptr(quotaSnap.EstimatedQuotaUsedPct)
			ev.CalibrationSamples = quotaSnap.CalibrationSamples
			ev.Confidence = quotaSnap.Confidence
		}
		g.meter.otlp.emit(ev)
	}
}
