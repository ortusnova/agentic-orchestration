package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

// Gateway endpoint paths: protocol-native endpoints under the fixed internal
// /v1/llm prefix. Clients point their OpenAI, Anthropic, or Bedrock base URLs
// at <gate>/v1/llm so each protocol travels natively without flattening.
const (
	// GatewayChatPath serves POST /v1/llm/chat/completions (openai-chat).
	GatewayChatPath = "/v1/llm/chat/completions"
	// GatewayResponsesPath serves POST /v1/llm/responses (openai-responses).
	GatewayResponsesPath = "/v1/llm/responses"
	// GatewayEmbeddingsPath serves POST /v1/llm/embeddings (openai-chat).
	GatewayEmbeddingsPath = "/v1/llm/embeddings"
	// GatewayRerankPath serves POST /v1/llm/rerank (OpenAI/Jina/llama-server rerank).
	GatewayRerankPath = "/v1/llm/rerank"
	// GatewayMessagesPath serves POST /v1/llm/messages (anthropic-messages).
	GatewayMessagesPath = "/v1/llm/messages"
	// GatewayAnthropicMessagesV1Path serves POST /v1/llm/v1/messages for
	// Anthropic SDKs configured with ANTHROPIC_BASE_URL=<gate>/v1/llm.
	GatewayAnthropicMessagesV1Path = "/v1/llm/v1/messages"
	// GatewayBedrockModelPrefix serves POST /v1/llm/model/{alias}/converse and
	// /v1/llm/model/{alias}/converse-stream (bedrock-converse).
	GatewayBedrockModelPrefix = "/v1/llm/model/"
	// GatewayBedrockScopedPrefix serves POST /v1/llm/bedrock/model/{alias}/converse
	// and /v1/llm/bedrock/model/{alias}/converse-stream.
	GatewayBedrockScopedPrefix = "/v1/llm/bedrock/model/"
	// GatewayModelsPath is the same catalog as GatewayPath, under the
	// prefix a worker's OpenAI client is pointed at.
	GatewayModelsPath = "/v1/llm/models"
)

// matchGatewayInferencePath recognizes all protocol-native gateway inference
// routes and extracts the normalized gateway path plus (for Bedrock Converse)
// the URL-embedded model alias.
func matchGatewayInferencePath(u *url.URL) (gatewayPath, bedrockAlias string, ok bool) {
	if u == nil {
		return "", "", false
	}
	p := u.Path
	switch p {
	case GatewayChatPath, GatewayResponsesPath, GatewayEmbeddingsPath, GatewayRerankPath:
		return strings.TrimPrefix(p, "/v1/llm"), "", true
	case GatewayMessagesPath, GatewayAnthropicMessagesV1Path, "/v1/llm/anthropic/messages", "/v1/llm/anthropic/v1/messages":
		return "/messages", "", true
	}
	escaped := u.EscapedPath()
	var rest string
	switch {
	case strings.HasPrefix(escaped, GatewayBedrockModelPrefix):
		rest = strings.TrimPrefix(escaped, GatewayBedrockModelPrefix)
	case strings.HasPrefix(escaped, GatewayBedrockScopedPrefix):
		rest = strings.TrimPrefix(escaped, GatewayBedrockScopedPrefix)
	default:
		return "", "", false
	}
	var op string
	switch {
	case strings.HasSuffix(rest, "/converse-stream"):
		op = "converse-stream"
		rest = strings.TrimSuffix(rest, "/converse-stream")
	case strings.HasSuffix(rest, "/converse"):
		op = "converse"
		rest = strings.TrimSuffix(rest, "/converse")
	default:
		return "", "", false
	}
	if rest == "" || strings.Contains(rest, "/") {
		return "", "", false
	}
	alias, err := url.PathUnescape(rest)
	if err != nil || strings.TrimSpace(alias) == "" || alias == "." || alias == ".." {
		return "", "", false
	}
	return "/model/" + alias + "/" + op, alias, true
}

// DefaultGatewayTimeout bounds a dial to an upstream backend that declares no
// timeout of its own; it is the budget for the upstream's response headers
// (and so for a pre-stream failover), not for the streamed body.
const DefaultGatewayTimeout = 60 * time.Second

// gatewayBreakerThreshold is how many consecutive pre-stream failures of a
// target open its circuit; once open it is skipped until the cooldown passes,
// and a single success closes it again.
const gatewayBreakerThreshold = 3

// gatewayBreakerCooldown is how long an open target is skipped before one
// probe request is let through.
const gatewayBreakerCooldown = 30 * time.Second

// PlaceholderCredential is the non-secret credential cp-egress gives a nono
// backend when its config declares none: nono replaces it with the real key
// on its way upstream, so cp-egress never holds, stores or logs the key.
const PlaceholderCredential = "cp-egress-placeholder" // #nosec G101 -- a placeholder, not a credential

func gatewayBreakerKey(tenantID, backend string) string {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return backend
	}
	return tid + "\x00" + backend
}

type gatewayTenantContextKey struct{}

func withGatewayTenantID(ctx context.Context, tenantID string) context.Context {
	tid := strings.TrimSpace(tenantID)
	if tid == "" {
		return ctx
	}
	return context.WithValue(ctx, gatewayTenantContextKey{}, tid)
}

func gatewayTenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	tid, _ := ctx.Value(gatewayTenantContextKey{}).(string)
	return strings.TrimSpace(tid)
}

// gatewayBreakers tracks each backend's circuit breaker isolated per tenant.
type gatewayBreakers struct {
	mu    sync.Mutex
	state map[string]*gatewayBreaker
	now   func() time.Time
}

type gatewayBreaker struct {
	failures   int
	openUntil  time.Time
	probing    bool
	lastStatus int
}

func newGatewayBreakers(now func() time.Time) *gatewayBreakers {
	if now == nil {
		now = time.Now
	}
	return &gatewayBreakers{state: map[string]*gatewayBreaker{}, now: now}
}

// acquire checks whether key may be dialed now and reserves the single
// in-flight half-open probe slot when the cooldown has elapsed.
func (b *gatewayBreakers) acquire(key string) (allowed, probing bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.state[key]
	if !ok || st.openUntil.IsZero() {
		return true, false
	}
	if b.now().Before(st.openUntil) || st.probing {
		return false, false
	}
	st.probing = true
	return true, true
}

func (b *gatewayBreakers) releaseProbe(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.state[key]; ok {
		st.probing = false
	}
}

func (b *gatewayBreakers) success(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.state, key)
}

// failureOfClass records one pre-stream failure of class c and reports whether
// the circuit just opened.
func (b *gatewayBreakers) failureOfClass(key string, c FailureClass) bool {
	return b.failureWithStatus(key, c, 0)
}

func (b *gatewayBreakers) failureWithStatus(key string, c FailureClass, status int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.state[key]
	if !ok {
		st = &gatewayBreaker{}
		b.state[key] = st
	}
	st.probing = false
	st.failures++
	if status != 0 {
		st.lastStatus = status
	}
	threshold := gatewayBreakerThreshold
	if c == FailureAuthConfigError {
		threshold = 1
	}
	if st.failures < threshold {
		return false
	}
	st.openUntil = b.now().Add(gatewayBreakerCooldown)
	return true
}

func (b *gatewayBreakers) lastFailureStatus(key string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.state[key]; ok {
		return st.lastStatus
	}
	return 0
}

var errClientCanceled = errors.New("gateway client context canceled")

func gatewaySpanName(path string) string {
	switch path {
	case "/embeddings":
		return "gen_ai.embeddings"
	case "/rerank":
		return "gen_ai.rerank"
	default:
		return "gen_ai.chat"
	}
}

// serveGateway serves one request of the protocol-native gateway: it admits
// the caller by Pomerium's identity header and introspected job/session token
// (or, when absent, an internal control-plane bearer token or verified session
// token), maps the logical alias to its ordered targets, refuses fail-closed
// before dialing anything, dials the first healthy protocol-compatible backend
// and streams its answer unbuffered, then meters it and exports its telemetry.
func (g *Gate) serveGateway(w http.ResponseWriter, r *http.Request, path, bedrockAlias string) {
	start := time.Now().UTC()
	caller, ok := g.authenticateGateway(w, r)
	if !ok {
		return
	}
	worker, grant := caller.worker, caller.grant
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeGatewayError(w, &GatewayError{Status: http.StatusMethodNotAllowed, Type: "invalid_request_error", Message: "POST only"})
		return
	}

	traceID, spanID, parentSpanID, outboundTP := childTraceContext(r)
	attrs := []any{
		slog.String("worker", worker),
		slog.String("job", grant.EffectiveJob()),
		slog.Uint64("attempt", grant.Attempt),
		slog.String("workstream_id", grant.Workstream()),
		slog.String("path", r.URL.Path),
	}
	if grant.TenantID != "" {
		attrs = append(attrs, slog.String("tenant_id", grant.TenantID))
	}
	if grant.Principal != "" {
		attrs = append(attrs, slog.String("principal", grant.Principal))
	}
	if grant.DelegatedBy != "" {
		attrs = append(attrs, slog.String("delegated_by", grant.DelegatedBy))
	}
	if grant.SessionID != "" {
		attrs = append(attrs, slog.String("session_id", grant.SessionID))
	}
	if mode := grant.EffectiveSessionMode(); mode != "" {
		attrs = append(attrs, slog.String("session_mode", mode))
	}

	var body []byte
	if r.Body != nil {
		var err error
		body, err = io.ReadAll(io.LimitReader(r.Body, maxLLMRequestBody+1))
		_ = r.Body.Close()
		if err != nil {
			writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: "the request body cannot be read"})
			return
		}
		if len(body) > maxLLMRequestBody {
			writeGatewayError(w, &GatewayError{Status: http.StatusRequestEntityTooLarge, Type: "invalid_request_error", Message: "the request body exceeds the gateway's metering limit"})
			return
		}
	}
	// Fail-closed WorkClass, quota & runaway watchdog check BEFORE dialing nono,
	// SigV4, OAuth, or any local backend, over the body exactly as the caller sent it.
	// Trusted cluster-internal control-plane services still record request counts
	// without applying per-job runaway loop or budget lockouts.
	if caller.internal {
		g.meter.store.recordRequest(grant)
	} else {
		var breach *Breach
		if wcBreach := g.checkWorkClassAdmission(grant); wcBreach != nil {
			breach = wcBreach
		} else {
			breach = g.meter.store.checkAndTrack(grant, hashPromptRequest(r.Method, r.URL.Path, body))
		}
		if breach != nil {
			g.log.Warn("egress gateway blocked",
				append(attrs, slog.String("stop_reason", breach.StopReason), slog.String("scope", breach.Scope))...)
			model := bedrockAlias
			if model == "" {
				model, _ = gatewayRequestBodyModel(body)
			}
			g.meter.otlp.emit(otlpEvent{
				Start:        start,
				End:          time.Now().UTC(),
				SpanName:     gatewaySpanName(path),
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
				Alias:        model,
				Channel:      GatewayChannel,
				StatusCode:   http.StatusTooManyRequests,
				StopReason:   breach.StopReason,
			})
			writeBreachResponse(w, breach)
			return
		}
	}

	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: "the request body is not a JSON object"})
		return
	}
	requested := bedrockAlias
	if requested == "" {
		requested, _ = fields["model"].(string)
	}
	alias, target, ok := g.gatewayRefusalForTenant(w, r, grant.TenantID, requested)
	if !ok {
		return
	}

	out := g.tryGatewayTargetsWithTrace(w, r, caller.internal, grant, *alias, attrs, body, path, start, traceID, spanID, parentSpanID, outboundTP)
	if out == nil {
		return
	}

	// Bill and meter at the serving target, not at whatever the upstream's
	// chunks echo back as model: a fallback is billed its own price and
	// mode, and the alias is never billed as an upstream model.
	usage := out.usage
	model := out.requested
	if model == "" {
		model = target.Model
	}
	usage.Model = model
	billing := g.meter.pricing.EffectiveBillingMode(out.billing, model)
	costUSD := g.gatewayCost(out, model)

	var errHash string
	if out.status >= 400 {
		errHash = hashErrorSignature(out.status, out.errSnippet)
	}
	quotaTrip := billing == BillingSubscription && IsUpstreamQuotaTrip(out.status, out.errSnippet)
	var observedCooldown time.Duration
	if quotaTrip {
		observedCooldown = ParseRetryAfter(out.retryAfter, g.meter.store.nowFn().UTC(), gatewayBreakerCooldown)
	}
	quotaSnap := g.meter.store.recordResponse(responseRecord{
		Grant:                 grant,
		Usage:                 usage,
		CostUSD:               costUSD,
		BillingMode:           billing,
		Provider:              out.backend,
		Account:               out.account,
		Model:                 model,
		SubscriptionWindow:    out.subscriptionWindow,
		EstimatedWindowTokens: out.estimatedWindowTokens,
		StatusCode:            out.status,
		ErrHash:               errHash,
		QuotaTrip:             quotaTrip,
		ObservedCooldown:      observedCooldown,
		Internal:              caller.internal,
	})
	ev := otlpEvent{
		Start:        start,
		End:          time.Now().UTC(),
		SpanName:     gatewaySpanName(path),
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
		System:       genAISystem(out.backend),
		Model:        model,
		Alias:        alias.Name,
		Requested:    out.requested,
		Served:       model,
		Backend:      out.backend,
		Protocol:     out.protocol,
		AuthMode:     out.authMode,
		Billing:      billing,
		Account:      out.account,
		Fallbacks:    out.fallbacks,
		Channel:      GatewayChannel,
		StatusCode:   out.status,
		Usage:        usage,
		CostUSD:      costUSD,
		Estimated:    out.estimated,
	}
	if quotaSnap != nil {
		ev.WindowTokens = quotaSnap.TotalTokens
		ev.WindowEstimatedTokens = quotaSnap.EstimatedWindowTokens
		ev.WindowSeconds = quotaSnap.WindowSeconds
		ev.QuotaUsedPct = cloneFloat64Ptr(quotaSnap.EstimatedQuotaUsedPct)
		ev.CalibrationSamples = quotaSnap.CalibrationSamples
		ev.Confidence = quotaSnap.Confidence
	}
	if out.failure != "" {
		ev.FailureClass = string(out.failure)
	}
	g.meter.otlp.emit(ev)
	logAttrs := append(attrs,
		slog.String("alias", alias.Name),
		slog.String("backend", out.backend),
		slog.String("protocol", string(out.protocol)),
		slog.String("auth_mode", out.authMode),
		slog.String("billing_mode", string(billing)),
		slog.String("model", model),
		slog.Int("status", out.status),
		slog.Int("fallbacks", out.fallbacks),
		slog.Int64("input_tokens", usage.InputTokens),
		slog.Int64("output_tokens", usage.OutputTokens),
		slog.Int64("cache_read_tokens", usage.CacheReadTokens),
		slog.Int64("cache_write_tokens", usage.CacheWriteTokens),
	)
	if out.account != "" {
		logAttrs = append(logAttrs, slog.String("account", out.account))
	}
	if costUSD != nil {
		logAttrs = append(logAttrs, slog.Float64("cost_usd", *costUSD))
	}
	if out.estimated {
		logAttrs = append(logAttrs, slog.Bool("usage_estimated", true))
	}
	g.log.Info("egress gateway request", logAttrs...)
}

// gatewayCost is the marginal USD of a served request: nil for a local or
// subscription backend (never fake $0.0000), and the serving model's priced
// tokens for an api backend.
func (g *Gate) gatewayCost(out *gatewayOutcome, model string) *float64 {
	return g.meter.pricing.CostUSDForBilling(out.billing, model, out.usage)
}

// gatewayOutcome is what served a gateway request, once its body is complete.
type gatewayOutcome struct {
	usage      UsageTokens
	errSnippet string
	retryAfter string
	status     int
	backend    string
	// requested is the upstream model ID the serving target declares.
	requested string
	fallbacks int
	// protocol, authMode, billing and account name the serving target's outward
	// provider, for telemetry and rolling window accounting.
	protocol              GatewayProtocol
	authMode              string
	billing               GatewayBillingMode
	account               string
	subscriptionWindow    time.Duration
	estimatedWindowTokens int64
	// failure is the normalized class of a response that failed.
	failure FailureClass
	// estimated: the backend reports no usage and usage is the gateway's
	// conservative estimate.
	estimated bool
}

// gatewayCandidate is one target the router may dial for a request: its
// backend and driver, the body its driver's Sanitize made of the request, and
// what that body requires of it.
type gatewayCandidate struct {
	target  GatewayTarget
	backend GatewayBackend
	driver  OutwardDriver
	body    []byte
	needs   RequestNeeds
}

// gatewayPrepareTarget checks one target against what the request requires of
// a backend, before anything is dialed, and returns the request body the
// target's driver accepts. The router never sends a target a request it cannot
// honour (and so never silently drops client tools): a driver that cannot carry
// an OpenAI option drops it if it implements OutwardOptionDriver, a worker's
// declared requirement the backend lacks returns the lacking capability's name,
// and OpenAI stream_options: {"include_usage": true} is injected only when the
// target advertises supports_stream_options and the client omitted it.
func gatewayPrepareTarget(driver OutwardDriver, be GatewayBackend, path string, body []byte, needs RequestNeeds) ([]byte, RequestNeeds, string) {
	caps := be.DeclaredCapabilities.Normalize(driver.DefaultCapabilities())
	if s, ok := driver.(OutwardOptionDriver); ok && !caps.SupportsStreamOptions && needs.StreamOptions {
		sanitized, sanitizedNeeds, err := s.Sanitize(body, needs)
		if err != nil {
			return body, needs, "supports_stream_options"
		}
		body, needs = sanitized, sanitizedNeeds
	}
	if lacking := needs.Unsupported(caps); lacking != "" {
		return body, needs, lacking
	}
	if checker, ok := driver.(OutwardPathChecker); ok && !checker.SupportsGatewayPath(path) {
		return body, needs, "protocol:" + string(driver.Protocol())
	}
	if needs.Stream && caps.SupportsStreamOptions && !needs.StreamOptions {
		_, body = prepareLLMRequest("", path, body)
	}
	return body, needs, ""
}

// gatewaySkip is one target the capability filter passed over.
type gatewaySkip struct {
	Target  GatewayTarget
	Lacking string
}

// unsupportedCapabilityError is the fail-closed 400 of an alias with no
// target compatible with the request's needs: it names what no target
// supports, and never drops what the worker declared.
func unsupportedCapabilityError(alias string, needs RequestNeeds, skipped []gatewaySkip) *GatewayError {
	lacking := map[string]bool{}
	for _, s := range skipped {
		lacking[s.Lacking] = true
	}
	names := make([]string, 0, len(lacking))
	for k := range lacking {
		names = append(names, k)
	}
	slices.Sort(names)
	request := "the request"
	if needs.ClientTools {
		request = "the request's client-defined tools"
	}
	return &GatewayError{
		Status:  http.StatusBadRequest,
		Type:    "invalid_request_error",
		Code:    "unsupported_capability",
		Message: fmt.Sprintf("no configured target of the alias %q supports %s (%s): the gateway does not drop what the request declares", alias, request, strings.Join(names, ", ")),
	}
}

// tryGatewayTargets dials the alias's targets in order, failing over to the
// next compatible one while no response headers are committed. Each target's
// failure is normalized to a FailureClass: a RetryableFailover or
// AuthConfigError passes to the next target and counts against the target's
// circuit (an auth/config error opens it at once), a ClientError is served as
// it is. The first status that is neither is served, and its answer is billed
// and metered at that target's own billing mode. It answers the worker itself
// and returns nil when no target served.
func (g *Gate) tryGatewayTargets(w http.ResponseWriter, r *http.Request, grant Grant, alias GatewayAlias, attrs []any, body []byte, path string, start time.Time) *gatewayOutcome {
	traceID, spanID, parentSpanID, outboundTP := childTraceContext(r)
	return g.tryGatewayTargetsWithTrace(w, r, false, grant, alias, attrs, body, path, start, traceID, spanID, parentSpanID, outboundTP)
}

func (g *Gate) tryGatewayTargetsWithTrace(w http.ResponseWriter, r *http.Request, internal bool, grant Grant, alias GatewayAlias, attrs []any, body []byte, path string, start time.Time, traceID, spanID, parentSpanID, outboundTP string) *gatewayOutcome {
	needs := requestNeeds(path, body)
	cfg := g.cfg.LLMGateway
	candidates := make([]gatewayCandidate, 0, len(alias.Targets))
	var skipped []gatewaySkip
	for _, target := range alias.Targets {
		be, ok := cfg.Lookup(target.Backend)
		if !ok {
			continue
		}
		driver, hasDriver := gatewayDriver(cfg.protocols, be)
		if !hasDriver {
			continue
		}
		candidateBody, targetNeeds, lacking := gatewayPrepareTarget(driver, be, path, body, needs)
		if lacking != "" {
			skipped = append(skipped, gatewaySkip{Target: target, Lacking: lacking})
			continue
		}
		candidates = append(candidates, gatewayCandidate{target: target, backend: be, driver: driver, body: candidateBody, needs: targetNeeds})
	}
	for _, s := range skipped {
		g.log.Info("egress gateway skips an incompatible target", append(attrs,
			slog.String("alias", alias.Name),
			slog.String("backend", s.Target.Backend),
			slog.String("lacking", s.Lacking))...)
	}
	if len(candidates) == 0 {
		writeGatewayError(w, unsupportedCapabilityError(alias.Name, needs, skipped))
		return nil
	}

	var lastErr string
	var lastStatus int
	var skippedStatus int
	var rollingBreach *Breach
	lastFailure := FailureRetryableFailover
	tried := 0
	for _, candidate := range candidates {
		target, be, driver := candidate.target, candidate.backend, candidate.driver
		if !internal && g.meter != nil && g.meter.store != nil {
			effectiveBilling := g.meter.pricing.EffectiveBillingMode(be.BillingMode, target.Model)
			if effectiveBilling == BillingSubscription {
				if rwBreach := g.meter.store.checkRollingWindow(
					grant.TenantID, be.Name, be.Account, target.Model,
					be.EstimatedWindowTokens, grant,
				); rwBreach != nil {
					rollingBreach = rwBreach
					g.log.Warn("egress gateway skips rolling-window capped target", append(attrs,
						slog.String("alias", alias.Name),
						slog.String("backend", target.Backend),
						slog.String("model", target.Model))...)
					continue
				}
			}
		}
		outURL, protocol, err := gatewayServiceTarget(be, driver, path, target.Model)
		if err != nil {
			writeGatewayError(w, err)
			return nil
		}
		encoded, err := driver.EncodeRequest(&CanonicalRequest{Method: r.Method, Path: path, Body: candidate.body, Header: r.Header, Needs: candidate.needs}, target.Model)
		if err != nil {
			writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: err.Error()})
			return nil
		}
		key := gatewayBreakerKey(grant.TenantID, target.Backend)
		allowed, probing := g.breakers.acquire(key)
		if !allowed {
			if st := g.breakers.lastFailureStatus(key); st != 0 {
				skippedStatus = st
			}
			g.log.Info("egress gateway skips an unhealthy target", append(attrs,
				slog.String("alias", alias.Name), slog.String("backend", target.Backend))...)
			continue
		}
		// Every path below closes resp's body: the failover paths reap it,
		// the served path streams it to the worker.
		dialCtx := withGatewayTenantID(r.Context(), grant.TenantID)
		resp, err := g.dialGatewayTarget(dialCtx, r, be, outURL, encoded, outboundTP) //nolint:bodyclose // every branch below closes resp.Body (failover reaps it, served path streams and closes it)
		if err != nil {
			if errors.Is(err, errClientCanceled) || r.Context().Err() != nil {
				if probing {
					g.breakers.releaseProbe(key)
				}
				g.log.Info("egress gateway request canceled by client", append(attrs,
					slog.String("alias", alias.Name), slog.String("backend", target.Backend))...)
				return nil
			}
			failure := ClassifyError(err)
			if failure == FailureClientError {
				if probing {
					g.breakers.releaseProbe(key)
				}
				g.log.Info("egress gateway refused request", append(attrs,
					slog.String("backend", target.Backend), slog.String("failure_class", string(failure)))...)
				writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: err.Error()})
				return &gatewayOutcome{
					status:                http.StatusBadRequest,
					backend:               target.Backend,
					protocol:              protocol,
					authMode:              gatewayAuthMode(be),
					billing:               be.BillingMode,
					account:               be.Account,
					subscriptionWindow:    be.SubscriptionWindow,
					estimatedWindowTokens: be.EstimatedWindowTokens,
					fallbacks:             tried,
					errSnippet:            err.Error(),
					failure:               failure,
				}
			}
			lastErr = err.Error()
			lastFailure = failure
			tried++
			g.gatewayTargetFailed(attrs, alias, target, key, string(failure), lastErr)
			continue
		}
		if failure := ClassifyStatus(resp.StatusCode); failure.FailsOver() {
			retryAfter := resp.Header.Get("Retry-After")
			snippet := reapGatewayResponse(resp)
			if IsUpstreamQuotaTrip(resp.StatusCode, snippet) {
				billing := g.meter.pricing.EffectiveBillingMode(be.BillingMode, target.Model)
				if billing == BillingSubscription {
					cooldown := ParseRetryAfter(retryAfter, g.meter.store.nowFn().UTC(), gatewayBreakerCooldown)
					qSnap := g.meter.store.recordQuotaTrip(
						grant.TenantID,
						be.Name,
						be.Account,
						target.Model,
						be.SubscriptionWindow,
						be.EstimatedWindowTokens,
						cooldown,
					)
					logTripAttrs := append(attrs,
						slog.String("provider", qSnap.Provider),
						slog.String("account", qSnap.Account),
						slog.String("model", qSnap.Model),
						slog.Int("calibration_samples", qSnap.CalibrationSamples),
						slog.String("confidence", string(qSnap.Confidence)),
						slog.Int64("tokens_consumed_in_window", qSnap.TokensConsumedInWindow),
						slog.Int64("observed_cooldown_seconds", int64(cooldown/time.Second)),
					)
					if qSnap.EstimatedWindowCapacityTokens != nil {
						logTripAttrs = append(logTripAttrs, slog.Int64("estimated_window_capacity_tokens", *qSnap.EstimatedWindowCapacityTokens))
					}
					g.log.Warn("egress subscription quota trip calibrated", logTripAttrs...)
				}
			}
			lastErr = fmt.Sprintf("upstream HTTP %d: %s", resp.StatusCode, snippet)
			lastStatus = resp.StatusCode
			lastFailure = failure
			tried++
			// Trip the target's circuit, so a target that answered a
			// pre-stream failure is not dialed again until its cooldown.
			g.gatewayTargetFailedWithStatus(attrs, alias, target, key, string(failure), snippet, resp.StatusCode)
			continue
		}
		g.breakers.success(key)
		retryAfter := resp.Header.Get("Retry-After")
		out := g.commitGatewayResponse(r.Context(), w, resp, be, driver, candidate.needs, path, candidate.body)
		out.retryAfter = retryAfter
		out.backend = target.Backend
		out.requested = target.Model
		out.protocol = protocol
		out.authMode = gatewayAuthMode(be)
		out.billing = be.BillingMode
		out.account = be.Account
		out.subscriptionWindow = be.SubscriptionWindow
		out.estimatedWindowTokens = be.EstimatedWindowTokens
		out.fallbacks = tried
		return out
	}

	if rollingBreach != nil && tried == 0 && skippedStatus == 0 {
		g.meter.otlp.emit(otlpEvent{
			Start:        start,
			End:          time.Now().UTC(),
			SpanName:     gatewaySpanName(path),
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
			Alias:        alias.Name,
			Channel:      GatewayChannel,
			StatusCode:   http.StatusTooManyRequests,
			StopReason:   rollingBreach.StopReason,
		})
		writeBreachResponse(w, rollingBreach)
		return nil
	}

	effectiveStatus := lastStatus
	if effectiveStatus == 0 {
		effectiveStatus = skippedStatus
	}
	reason := lastErr
	if reason == "" && effectiveStatus != 0 {
		reason = fmt.Sprintf("upstream HTTP %d", effectiveStatus)
	}
	g.log.Warn("egress gateway exhausted its targets", append(attrs,
		slog.String("alias", alias.Name), slog.Int("tried", tried), slog.String("error", reason))...)
	status := http.StatusBadGateway
	errType := "upstream_error"
	errCode := "upstream_unavailable"
	switch effectiveStatus {
	case http.StatusTooManyRequests:
		status = http.StatusTooManyRequests
		errType = "rate_limit_error"
		errCode = "rate_limit_exceeded"
	case http.StatusUnauthorized:
		status = http.StatusUnauthorized
		errType = "authentication_error"
		errCode = "authentication_error"
	}
	g.meter.otlp.emit(otlpEvent{
		Start:        start,
		End:          time.Now().UTC(),
		SpanName:     gatewaySpanName(path),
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
		Alias:        alias.Name,
		Channel:      GatewayChannel,
		StatusCode:   status,
		FailureClass: string(lastFailure),
		Fallbacks:    tried,
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(gatewayErrorBody{Error: gatewayErrorDetail{
		Message: "every configured target of the alias " + alias.Name + " failed before answering",
		Type:    errType,
		Code:    errCode,
	}})
	return nil
}

func (g *Gate) gatewayTargetFailed(attrs []any, alias GatewayAlias, target GatewayTarget, key, failure, detail string) {
	g.gatewayTargetFailedWithStatus(attrs, alias, target, key, failure, detail, 0)
}

func (g *Gate) gatewayTargetFailedWithStatus(attrs []any, alias GatewayAlias, target GatewayTarget, key, failure, detail string, status int) {
	opened := g.breakers.failureWithStatus(key, FailureClass(failure), status)
	g.log.Warn("egress gateway failover", append(attrs,
		slog.String("alias", alias.Name),
		slog.String("backend", target.Backend),
		slog.String("failure_class", failure),
		slog.String("error", detail),
		slog.Bool("breaker_open", opened),
	)...)
}

// gatewayTargetURLWithRawPath joins the backend's base URL with the service
// endpoint path (and optional percent-encoded rawPath) keeping the backend's
// own path prefix.
func gatewayTargetURLWithRawPath(be GatewayBackend, path, rawPath string) (*url.URL, error) {
	base, err := url.Parse(be.BaseURL)
	if err != nil {
		return nil, err
	}
	if base.Scheme == "http" && !be.AllowHTTP {
		return nil, fmt.Errorf("backend %q has no https base URL", be.BaseURL)
	}
	if !strings.HasPrefix(path, "/") {
		return nil, fmt.Errorf("backend %q has no service path for %q", be.BaseURL, path)
	}
	out := *base
	out.Path = strings.TrimRight(base.Path, "/") + path
	if rawPath != "" {
		out.RawPath = strings.TrimRight(base.EscapedPath(), "/") + rawPath
	} else {
		out.RawPath = ""
	}
	return &out, nil
}

// dialGatewayTarget sends the driver-encoded body to one backend and returns
// its response once its headers arrive. The backend's registered transport
// decides how: through unmodified nono, with the config's non-secret headers,
// or at its own base URL from the gate. The timeout bounds headers only so
// long streaming responses are not aborted mid-stream.
func (g *Gate) dialGatewayTarget(ctx context.Context, client *http.Request, be GatewayBackend, outURL *url.URL, body []byte, outboundTP string) (*http.Response, error) {
	timeout := be.Timeout
	if timeout <= 0 {
		timeout = DefaultGatewayTimeout
	}
	dialCtx, dialCancel := context.WithCancel(ctx)
	timer := time.AfterFunc(timeout, dialCancel)

	dialURL := outURL
	if be.Auth() == GatewayTransportKindNono && be.UpstreamHost != "" {
		copied := *outURL
		copied.Host = be.UpstreamHost
		dialURL = &copied
	}
	outReq, err := g.gatewayRequest(dialCtx, client, dialURL, body)
	if err != nil {
		timer.Stop()
		dialCancel()
		return nil, err
	}
	if outboundTP != "" {
		outReq.Header.Set("Traceparent", outboundTP)
	}
	applyGatewayHeaders(outReq, be)
	transport, ok := gatewayTransport(g.cfg.LLMGateway.transports, be)
	if !ok {
		timer.Stop()
		dialCancel()
		return nil, &AuthConfigError{Backend: be.Name, Detail: fmt.Sprintf("no transport is registered for %q", be.TransportKind)}
	}
	resp, err := transport.RoundTrip(dialCtx, g, be, outReq)
	stopped := timer.Stop()
	if err != nil {
		dialCancel()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w: %w", errClientCanceled, ctx.Err())
		}
		if _, ok := errors.AsType[*nonoConnectError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*AuthConfigError](err); ok {
			return nil, err
		}
		if !stopped {
			return nil, fmt.Errorf("backend %q timed out: %w", be.BaseURL, context.DeadlineExceeded)
		}
		return nil, err
	}
	if !stopped {
		_ = resp.Body.Close()
		dialCancel()
		return nil, fmt.Errorf("backend %q timed out: %w", be.BaseURL, context.DeadlineExceeded)
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: dialCancel}
	return resp, nil
}

// applyGatewayHeaders sets the backend's declared non-secret headers on out,
// and for a nono backend the placeholder credential when it declares none, so
// no real key is ever held here.
func applyGatewayHeaders(out *http.Request, be GatewayBackend) {
	auth := false
	for k, v := range be.Headers {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "x-api-key") {
			auth = true
		}
		out.Header.Set(k, v)
	}
	if be.Protocol == GatewayProtocolAnthropicMessages && out.Header.Get("Anthropic-Version") == "" {
		out.Header.Set("Anthropic-Version", "2023-06-01")
	}
	if be.Auth() != GatewayTransportKindNono {
		return
	}
	// The worker's own Authorization/X-Api-Key was its job or session token,
	// which no upstream may see: a nono backend without a declared credential
	// header gets the protocol-appropriate placeholder, which nono replaces
	// with the real key.
	if !auth {
		if be.Protocol == GatewayProtocolAnthropicMessages {
			out.Header.Set("X-Api-Key", PlaceholderCredential)
		} else {
			out.Header.Set("Authorization", "Bearer "+PlaceholderCredential)
		}
	}
}

// isStrippedCallerHeader reports whether header k carries caller credentials,
// cookies, proxy auth, worker identity, tenant metadata, or Pomerium assertions
// that must never be forwarded to upstream LLM/realtime backends.
func isStrippedCallerHeader(k, identityHeader string) bool {
	lk := strings.ToLower(k)
	switch {
	case strings.EqualFold(k, "Authorization"),
		strings.EqualFold(k, "Proxy-Authorization"),
		strings.EqualFold(k, "Proxy-Connection"),
		strings.EqualFold(k, "X-Api-Key"),
		strings.EqualFold(k, "Api-Key"),
		strings.EqualFold(k, "X-Goog-Api-Key"),
		strings.EqualFold(k, "X-Session-Token"),
		strings.EqualFold(k, "X-Amz-Security-Token"),
		strings.EqualFold(k, "X-Amz-Date"),
		strings.EqualFold(k, "X-Amz-Content-Sha256"),
		strings.EqualFold(k, "X-Amz-Signature"),
		strings.EqualFold(k, "X-Amz-Credential"),
		strings.EqualFold(k, "Cookie"),
		strings.EqualFold(k, "X-Tenant-ID"),
		strings.EqualFold(k, JobHeader),
		strings.EqualFold(k, identityHeader),
		strings.EqualFold(k, DefaultIdentityHeader),
		strings.HasPrefix(lk, "x-pomerium-"):
		return true
	}
	return false
}

// stripCallerAuthHeaders deletes every caller auth, identity, cookie, and
// tenant header from h in place so upstream backends never see caller tokens.
func stripCallerAuthHeaders(h http.Header, identityHeader string) {
	for k := range h {
		if isStrippedCallerHeader(k, identityHeader) {
			h.Del(k)
		}
	}
}

// gatewayRequest builds the upstream request from the worker's, keeping the
// request's safe headers while stripping hop-by-hop, identity, and credential headers.
func (g *Gate) gatewayRequest(ctx context.Context, client *http.Request, outURL *url.URL, body []byte) (*http.Request, error) {
	// The URL is a declared backend's base_url, a configuration value.
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, outURL.String(), bytes.NewReader(body)) // #nosec G704 -- a declared backend, never a worker's URL
	if err != nil {
		return nil, err
	}
	connHop := connectionHeaderTokens(client.Header)
	for k, vals := range client.Header {
		lk := strings.ToLower(k)
		if isHopByHop(k) ||
			connHop[lk] ||
			strings.EqualFold(k, "Content-Length") ||
			strings.EqualFold(k, "Accept-Encoding") ||
			strings.EqualFold(k, "Host") ||
			isStrippedCallerHeader(k, g.identityHeader) {
			continue
		}
		for _, v := range vals {
			out.Header.Add(k, v)
		}
	}
	out.Header.Del("Proxy-Authorization")
	out.Header.Del("Proxy-Connection")
	out.Header.Set("Accept-Encoding", "identity")
	out.Header.Set("Content-Type", "application/json")
	out.ContentLength = int64(len(body))
	return out, nil
}

func connectionHeaderTokens(h http.Header) map[string]bool {
	var out map[string]bool
	for _, v := range h.Values("Connection") {
		for tok := range strings.SplitSeq(v, ",") {
			t := strings.ToLower(strings.TrimSpace(tok))
			if t == "" {
				continue
			}
			if out == nil {
				out = map[string]bool{}
			}
			out[t] = true
		}
	}
	return out
}

// gatewayRoundTrip returns the transport a backend's requests take: nono's
// tunnel through unmodified nono, or cp-egress's own per-backend-scoped direct
// transport.
func (g *Gate) gatewayRoundTrip(be GatewayBackend) http.RoundTripper {
	if be.Auth() == GatewayTransportKindNono {
		return g.llmTransportFor(g.cfg.Nono)
	}
	return g.directTransportFor(be)
}

type directBackendScopeKey struct{}

type directBackendScope struct {
	loopbackHostPort string
}

type scopedDirectTransport struct {
	base  *http.Transport
	scope directBackendScope
}

func (s *scopedDirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := context.WithValue(req.Context(), directBackendScopeKey{}, s.scope)
	return s.base.RoundTrip(req.Clone(ctx))
}

func directBackendScopeFromContext(ctx context.Context) (directBackendScope, bool) {
	if ctx == nil {
		return directBackendScope{}, false
	}
	sc, ok := ctx.Value(directBackendScopeKey{}).(directBackendScope)
	return sc, ok
}

func isExplicitLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimRight(strings.TrimSpace(host), "."))
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	if h == "localhost" {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return ip.Zone() == "" && ip.Unmap().IsLoopback()
	}
	return false
}

func explicitLoopbackHostPort(rawURL string) (string, bool) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", false
	}
	host := strings.ToLower(strings.TrimRight(strings.TrimSpace(u.Hostname()), "."))
	if !isExplicitLoopbackHost(host) {
		return "", false
	}
	port := httpx.EffectivePort(u)
	if port == "" {
		return "", false
	}
	return net.JoinHostPort(host, port), true
}

func normalizeDialHostPort(addr string) (host, hostPort string, ok bool) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(h) == "" || strings.TrimSpace(p) == "" {
		return "", "", false
	}
	nh := strings.ToLower(strings.TrimRight(strings.TrimSpace(h), "."))
	return nh, net.JoinHostPort(nh, strings.TrimSpace(p)), true
}

func (g *Gate) declaredLoopbackHostPorts() map[string]struct{} {
	if g == nil || g.cfg.LLMGateway == nil {
		return nil
	}
	var out map[string]struct{}
	for _, be := range g.cfg.LLMGateway.backends {
		if hp, ok := explicitLoopbackHostPort(be.BaseURL); ok {
			if out == nil {
				out = make(map[string]struct{})
			}
			out[hp] = struct{}{}
		}
	}
	return out
}

// directTransportFor returns a per-backend-scoped RoundTripper backed by
// g.directTransport(). Only a backend whose own operator-configured BaseURL
// explicitly targets a loopback host:port may dial that exact host:port;
// custom Root CAs and other AllowHTTP backends never enable loopback globally.
func (g *Gate) directTransportFor(be GatewayBackend) http.RoundTripper {
	hp, _ := explicitLoopbackHostPort(be.BaseURL)
	return &scopedDirectTransport{
		base:  g.directTransport(),
		scope: directBackendScope{loopbackHostPort: hp},
	}
}

// directTransport reaches a backend by its own name and certificate; it keeps
// its connections for the gate's lifetime, enforces post-DNS IP filtering
// (always blocking link-local/cloud metadata, unspecified, broadcast, multicast,
// and IPv6 transition ranges; blocking loopback unless the specific backend
// explicitly declared that exact loopback host:port), and trusts both system
// CAs and any CA configured on LLMMetering.
func (g *Gate) directTransport() *http.Transport {
	g.directMu.Lock()
	defer g.directMu.Unlock()
	if g.directTr != nil {
		return g.directTr
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if g.meter != nil && g.meter.rootCAs != nil {
		tlsCfg.RootCAs = g.meter.rootCAs
	}
	tr := httpx.NewOutboundTransport(httpx.OutboundPolicy{
		AllowPrivateNetworks:  true,
		AllowLoopback:         false,
		DisableCompression:    true,
		TLSHandshakeTimeout:   10 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: -1, // dialGatewayTarget enforces per-backend header timeout
		MaxIdleConnsPerHost:   16,
		TLSConfig:             tlsCfg,
	})
	strictDial := tr.DialContext
	declaredLoopback := g.declaredLoopbackHostPorts()
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, normHP, ok := normalizeDialHostPort(addr)
		if ok && isExplicitLoopbackHost(host) {
			if scope, hasScope := directBackendScopeFromContext(ctx); hasScope {
				if scope.loopbackHostPort != "" && scope.loopbackHostPort == normHP {
					return httpx.SafeDialContext(httpx.OutboundPolicy{
						AllowPrivateNetworks: false,
						AllowLoopback:        true,
						AllowedHosts:         []string{scope.loopbackHostPort},
						RequireAllowedHosts:  true,
					})(ctx, network, addr)
				}
			} else if _, allowed := declaredLoopback[normHP]; allowed {
				return httpx.SafeDialContext(httpx.OutboundPolicy{
					AllowPrivateNetworks: false,
					AllowLoopback:        true,
					AllowedHosts:         []string{normHP},
					RequireAllowedHosts:  true,
				})(ctx, network, addr)
			}
		}
		return strictDial(ctx, network, addr)
	}
	g.directTr = tr
	return g.directTr
}

type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

// reapGatewayResponse drains, bounded, a response the gateway will not serve,
// and returns a log-safe snippet of it, closed.
func reapGatewayResponse(resp *http.Response) string {
	defer func() { _ = resp.Body.Close() }()
	if resp.Body == nil {
		return ""
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	return strings.TrimSpace(string(b))
}

// commitGatewayResponse copies resp's headers and status to the worker,
// streaming the body unbuffered (flushing every read) while a tee parses its
// token usage. A backend that reports no usage (supports_usage_reporting:
// false) is metered by a conservative estimate over request and response bytes,
// and a driver whose response or stream is not OpenAI's translates it into
// canonical events first.
func (g *Gate) commitGatewayResponse(ctx context.Context, w http.ResponseWriter, resp *http.Response, be GatewayBackend, driver OutwardDriver, needs RequestNeeds, gatewayPath string, reqBody []byte) *gatewayOutcome {
	defer func() { _ = resp.Body.Close() }()
	caps := be.DeclaredCapabilities.Normalize(driver.DefaultCapabilities())
	flusher, canFlush := w.(http.Flusher)

	if streamDriver, translates := driver.(OutwardStreamDriver); needs.Stream && translates {
		body := drainBody(resp.Body)
		copyHeaders(w.Header(), resp.Header)
		w.Header().Del("Content-Length")
		if resp.StatusCode >= 400 {
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(body)
			if canFlush {
				flusher.Flush()
			}
			return &gatewayOutcome{
				status:     resp.StatusCode,
				errSnippet: strings.TrimSpace(string(body)),
				failure:    ClassifyStatus(resp.StatusCode),
			}
		}
		events, err := streamDriver.DecodeStream(bytes.NewReader(body))
		if err == nil && hasSSEEvent(events) {
			w.Header().Set("Content-Type", "text/event-stream")
		}
		w.WriteHeader(resp.StatusCode)
		if canFlush {
			flusher.Flush()
		}
		for _, ev := range events {
			writeCanonicalEvent(w, ev)
			if canFlush {
				flusher.Flush()
			}
		}
		// The driver's translation is the answer the worker saw: a backend
		// that reports usage says so through it; one that reports none is
		// counted at the conservative estimate of request and answer bytes.
		reported := usageOfEvents(events)
		estimate := EstimateTokens(reqBody, body)
		if !caps.SupportsUsageReporting {
			g.log.Warn("egress gateway estimates usage of a backend that reports none",
				slog.String("backend", be.Name), slog.Bool("supports_usage_reporting", false))
		}
		out := &gatewayOutcome{status: resp.StatusCode}
		out.usage, out.estimated = countedTokens(reported, caps.SupportsUsageReporting, &estimate)
		return out
	}

	if needs.Stream {
		copyHeaders(w.Header(), resp.Header)
		// Chunked framing: every chunk is flushed as it arrives, and EOF is
		// delivered only after usage accounting has the whole body.
		w.Header().Del("Content-Length")
		w.WriteHeader(resp.StatusCode)
		if canFlush {
			flusher.Flush()
		}
		usage, errSnippet, streamedBytes := streamParseUsage(ctx, w, resp, g.log)
		out := &gatewayOutcome{usage: usage, errSnippet: errSnippet, status: resp.StatusCode}
		if resp.StatusCode >= 400 {
			out.failure = ClassifyStatus(resp.StatusCode)
		}
		if !caps.SupportsUsageReporting {
			g.log.Warn("egress gateway estimates usage of a backend that reports none",
				slog.String("backend", be.Name), slog.Bool("supports_usage_reporting", false),
				slog.Bool("streamed", true))
			estimate := estimateTokensFromLengths(int64(len(reqBody)), streamedBytes)
			out.usage, out.estimated = countedTokens(UsageTokens{}, false, &estimate)
		}
		return out
	}

	body := drainBody(resp.Body)
	copyHeaders(w.Header(), resp.Header)
	w.Header().Del("Content-Length")
	if resp.StatusCode >= 400 {
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		if canFlush {
			flusher.Flush()
		}
		return &gatewayOutcome{
			errSnippet: strings.TrimSpace(string(body)),
			status:     resp.StatusCode,
			failure:    ClassifyStatus(resp.StatusCode),
		}
	}

	if gatewayPath == "/embeddings" && resp.Header.Get("Content-Encoding") == "" {
		if dims := gatewayRequestedEmbeddingDimensions(reqBody); dims > 0 {
			truncated, truncErr := truncateMatryoshkaEmbeddings(body, dims, be.MatryoshkaDimensions)
			if truncErr != nil {
				writeGatewayError(w, truncErr)
				if canFlush {
					flusher.Flush()
				}
				return &gatewayOutcome{
					status:     truncErr.Status,
					errSnippet: truncErr.Message,
				}
			}
			body = truncated
		}
	}

	events, decErr := driver.DecodeResponse(&OutwardResponse{
		StatusCode:  resp.StatusCode,
		ContentType: resp.Header.Get("Content-Type"),
		Body:        body,
	})
	if decErr == nil && len(events) > 0 {
		if hasSSEEvent(events) {
			w.Header().Set("Content-Type", "text/event-stream")
		} else if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(resp.StatusCode)
		for _, ev := range events {
			writeCanonicalEvent(w, ev)
		}
	} else {
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
	}
	if canFlush {
		flusher.Flush()
	}

	reported := usageOfEvents(events)
	if reported.Total() == 0 {
		reported, _ = parseResponseUsage(bytes.NewReader(body), resp.Header.Get("Content-Type"), resp.Header.Get("Content-Encoding"), resp.StatusCode)
	}
	out := &gatewayOutcome{usage: reported, status: resp.StatusCode}
	if !caps.SupportsUsageReporting {
		g.log.Warn("egress gateway estimates usage of a backend that reports none",
			slog.String("backend", be.Name), slog.Bool("supports_usage_reporting", false))
		estimate := EstimateTokens(reqBody, body)
		out.usage, out.estimated = countedTokens(reported, false, &estimate)
	}
	return out
}

func hasSSEEvent(events []CanonicalStreamEvent) bool {
	for _, ev := range events {
		if ev.SSE {
			return true
		}
	}
	return false
}

// writeCanonicalEvent frames one canonical event for the worker: each is a
// server-sent event of its own.
func writeCanonicalEvent(w io.Writer, ev CanonicalStreamEvent) {
	if ev.Event != "" {
		_, _ = io.WriteString(w, "event: "+ev.Event+"\n")
	}
	if !ev.SSE {
		_, _ = w.Write(ev.Data)
		return
	}
	_, _ = io.WriteString(w, "data: ")
	_, _ = w.Write(ev.Data)
	_, _ = io.WriteString(w, "\n\n")
}

// usageOfEvents returns the usage the first event reporting any carries.
func usageOfEvents(events []CanonicalStreamEvent) UsageTokens {
	for _, ev := range events {
		if ev.Usage != nil {
			return *ev.Usage
		}
	}
	return UsageTokens{}
}

// streamParseUsage streams resp's body to w unbuffered while a tee parses its
// token usage, and returns the usage, error snippet, and total bytes streamed.
// It stops draining upstream promptly if ctx is canceled or downstream writes
// fail, and guards the parser goroutine against panics.
func streamParseUsage(ctx context.Context, w http.ResponseWriter, resp *http.Response, log *slog.Logger) (UsageTokens, string, int64) {
	return streamParseUsageWith(ctx, w, resp, log, parseResponseUsage)
}

func streamParseUsageWith(
	ctx context.Context,
	w http.ResponseWriter,
	resp *http.Response,
	log *slog.Logger,
	parser func(io.Reader, string, string, int) (UsageTokens, string),
) (UsageTokens, string, int64) {
	if ctx == nil {
		ctx = context.Background()
	}
	flusher, canFlush := w.(http.Flusher)
	pr, pw := io.Pipe()
	type parseResult struct {
		usage      UsageTokens
		errSnippet string
	}
	done := make(chan parseResult, 1)
	go func() {
		var res parseResult
		defer func() {
			if rec := recover(); rec != nil {
				if log != nil {
					log.Error("egress stream usage parser panicked", slog.Any("panic", rec))
				}
				_ = pr.Close()
			}
			done <- res
		}()
		u, errSnippet := parser(pr, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Encoding"), resp.StatusCode)
		_, _ = io.Copy(io.Discard, pr)
		res = parseResult{usage: u, errSnippet: errSnippet}
	}()

	var streamedBytes int64
	buf := make([]byte, 8<<10)
	for ctx.Err() == nil {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			streamedBytes += int64(n)
			if _, werr := w.Write(buf[:n]); werr != nil {
				break
			}
			if canFlush {
				flusher.Flush()
			}
			_, _ = pw.Write(buf[:n])
		}
		if rerr != nil {
			break
		}
	}
	_ = pw.Close()
	parsed := <-done
	return parsed.usage, parsed.errSnippet, streamedBytes
}

// gatewayRequestBodyModel is the model a body names, for the telemetry of a
// request the gate stopped before resolving it.
func gatewayRequestBodyModel(body []byte) (string, bool) {
	var fields struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &fields); err != nil {
		return "", false
	}
	return fields.Model, true
}

// gatewayRequestedEmbeddingDimensions extracts a positive integer "dimensions"
// parameter from an OpenAI /v1/embeddings request body.
func gatewayRequestedEmbeddingDimensions(body []byte) int {
	var fields struct {
		Dimensions int `json:"dimensions"`
	}
	if err := json.Unmarshal(body, &fields); err != nil || fields.Dimensions <= 0 {
		return 0
	}
	return fields.Dimensions
}

// truncateMatryoshkaEmbeddings slices float embedding vectors in an OpenAI
// /v1/embeddings JSON response that exceed dims down to dims and L2
// re-normalizes them — ONLY when dims is explicitly listed in the backend's
// allowed Matryoshka dimensions. If an upstream returns vectors longer than
// dims for a backend that does not declare Matryoshka support for dims, it
// fails closed with HTTP 400 so non-Matryoshka embeddings are never silently
// corrupted. Responses that already match dims, use non-float encoding, or
// fail parsing are returned untouched.
func truncateMatryoshkaEmbeddings(body []byte, dims int, allowed []int) ([]byte, *GatewayError) {
	if dims <= 0 || len(body) == 0 {
		return body, nil
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(body, &root) == nil {
		rawData, ok := root["data"]
		if !ok {
			return body, nil
		}
		var items []map[string]json.RawMessage
		if json.Unmarshal(rawData, &items) == nil && len(items) > 0 {
			modified := false
			for i, item := range items {
				rawVec, ok := item["embedding"]
				if !ok {
					continue
				}
				var vec []float64
				if json.Unmarshal(rawVec, &vec) != nil || len(vec) <= dims {
					continue
				}
				if !slices.Contains(allowed, dims) {
					msg := fmt.Sprintf("requested dimensions=%d does not match upstream embedding dimension %d; backend does not allow Matryoshka truncation to %d", dims, len(vec), dims)
					if len(allowed) > 0 {
						msg = fmt.Sprintf("requested dimensions=%d is not in allowed matryoshka_dimensions %v (upstream returned %d)", dims, allowed, len(vec))
					}
					return nil, &GatewayError{
						Status:  http.StatusBadRequest,
						Type:    "invalid_request_error",
						Message: msg,
					}
				}
				truncated := vec[:dims]
				var sumSq float64
				for _, v := range truncated {
					sumSq += v * v
				}
				if norm := math.Sqrt(sumSq); norm > 0 {
					for j := range truncated {
						truncated[j] /= norm
					}
				}
				encoded, marshalErr := json.Marshal(truncated)
				if marshalErr != nil {
					// Best-effort fallback: leave the original response untouched if re-encoding fails.
					modified = false
					break
				}
				items[i]["embedding"] = encoded
				modified = true
			}
			if modified {
				if encodedData, marshalErr := json.Marshal(items); marshalErr == nil {
					root["data"] = encodedData
					if out, outErr := json.Marshal(root); outErr == nil {
						return out, nil
					}
				}
			}
		}
	}
	return body, nil
}
