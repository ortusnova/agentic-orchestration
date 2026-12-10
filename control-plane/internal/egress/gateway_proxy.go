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
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Gateway endpoint paths: the OpenAI-compatible API under the fixed internal
// prefix. A worker is handed a base_url of <gate>/v1/llm, so its client asks
// for /v1/llm/chat/completions and the gateway serves the OpenAI API's paths.
const (
	// GatewayChatPath serves POST /v1/llm/chat/completions.
	GatewayChatPath = "/v1/llm/chat/completions"
	// GatewayResponsesPath serves POST /v1/llm/responses.
	GatewayResponsesPath = "/v1/llm/responses"
	// GatewayModelsPath is the same catalog as GatewayPath, under the
	// prefix a worker's OpenAI client is pointed at.
	GatewayModelsPath = "/v1/llm/models"
)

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

// gatewayBreakers tracks each target's per-alias circuit breaker.
type gatewayBreakers struct {
	mu    sync.Mutex
	state map[string]*gatewayBreaker
	now   func() time.Time
}

type gatewayBreaker struct {
	failures  int
	openUntil time.Time
}

func newGatewayBreakers(now func() time.Time) *gatewayBreakers {
	if now == nil {
		now = time.Now
	}
	return &gatewayBreakers{state: map[string]*gatewayBreaker{}, now: now}
}

// available reports whether key may be dialed now: closed, or open and past
// its cooldown (the single probe).
func (b *gatewayBreakers) available(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.state[key]
	return !ok || !b.now().Before(st.openUntil)
}

func (b *gatewayBreakers) success(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.state, key)
}

// failure records one pre-stream failure and reports whether the circuit just
// opened.
func (b *gatewayBreakers) failure(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.state[key]
	if !ok {
		st = &gatewayBreaker{}
		b.state[key] = st
	}
	st.failures++
	if st.failures < gatewayBreakerThreshold {
		return false
	}
	st.openUntil = b.now().Add(gatewayBreakerCooldown)
	return true
}

func rerouteError(alias string, target GatewayTarget, detail string) error {
	return &GatewayError{
		Status:  http.StatusBadRequest,
		Type:    "invalid_request_error",
		Code:    "unsupported_route",
		Message: fmt.Sprintf("the alias %q's target on backend %q cannot be routed from the gateway's fixed endpoints: %s", alias, target.Backend, detail),
	}
}

// serveGateway serves one request of the OpenAI-compatible gateway: it admits
// the worker by Pomerium's identity header and the introspected job token, maps
// the logical alias to its ordered targets, refuses fail-closed before dialing
// anything, dials the first healthy backend and streams its answer unbuffered,
// then meters it and exports its telemetry.
func (g *Gate) serveGateway(w http.ResponseWriter, r *http.Request, path string) {
	start := time.Now().UTC()
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeGatewayError(w, &GatewayError{Status: http.StatusMethodNotAllowed, Type: "invalid_request_error", Message: "POST only"})
		return
	}
	worker := strings.TrimSpace(r.Header.Get(g.identityHeader))
	if worker == "" {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		writeGatewayError(w, &GatewayError{Status: http.StatusUnauthorized, Type: "invalid_request_error", Message: "the gateway needs Pomerium's worker identity: the identity header is missing or empty"})
		return
	}
	token := bearer(r.Header.Get("Authorization"))
	if token == "" {
		token = proxyToken(r)
	}
	grant, ok, err := g.admit(r.Context(), token)
	if err != nil {
		unavailable(w)
		return
	}
	if !ok {
		g.log.Info("egress gateway refused", slog.String("worker", worker), slog.String("path", r.URL.Path), slog.String("reason", "no live egress token"))
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		writeGatewayError(w, &GatewayError{Status: http.StatusUnauthorized, Type: "invalid_request_error", Message: "the job token does not admit the egress flow"})
		return
	}

	attrs := []any{
		slog.String("worker", worker),
		slog.String("job", grant.Job),
		slog.Uint64("attempt", grant.Attempt),
		slog.String("workstream_id", grant.Workstream()),
		slog.String("path", r.URL.Path),
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxLLMRequestBody+1))
	_ = r.Body.Close()
	if err != nil {
		writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: "the request body cannot be read"})
		return
	}
	if len(body) > maxLLMRequestBody {
		writeGatewayError(w, &GatewayError{Status: http.StatusRequestEntityTooLarge, Type: "invalid_request_error", Message: "the request body exceeds the gateway's metering limit"})
		return
	}
	// Fail-closed quota & runaway watchdog check BEFORE dialing nono or any
	// local backend, over the body exactly as the worker sent it.
	if breach := g.meter.store.checkAndTrack(grant, hashPromptRequest(r.Method, r.URL.Path, body)); breach != nil {
		g.log.Warn("egress gateway blocked",
			append(attrs, slog.String("stop_reason", breach.StopReason), slog.String("scope", breach.Scope))...)
		model, _ := gatewayRequestBodyModel(body)
		g.meter.otlp.emit(otlpEvent{
			Start:      start,
			End:        time.Now().UTC(),
			JobID:      grant.Job,
			Workstream: grant.Workstream(),
			Attempt:    grant.Attempt,
			Alias:      model,
			Channel:    GatewayChannel,
			StatusCode: http.StatusTooManyRequests,
			StopReason: breach.StopReason,
		})
		writeBreachResponse(w, breach)
		return
	}

	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: "the request body is not a JSON object"})
		return
	}
	requested, _ := fields["model"].(string)
	alias, target, ok := g.gatewayRefusal(w, r, requested)
	if !ok {
		return
	}

	kept, err := rewriteGatewayModel(body, target.Model)
	if err != nil {
		writeGatewayError(w, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: err.Error()})
		return
	}
	// The path is the fixed gateway endpoint, never an upstream host: the
	// rewrite only adds the streaming usage option OpenAI-compatible
	// clients need, and prepares the targets' bodies the same way.
	_, prepared := prepareLLMRequest("", path, kept)
	out := g.tryGatewayTargets(w, r, grant, *alias, attrs, prepared, path, start)
	if out == nil {
		return
	}

	// Price at the serving target's upstream model, not at whatever the
	// upstream's chunks echo back as model: a fallback is billed its own
	// price, and the alias is never billed as an upstream model.
	usage := out.usage
	model := out.requested
	if model == "" {
		model = target.Model
	}
	usage.Model = model
	costUSD := g.meter.pricing.CostUSD(model, usage)

	var errHash string
	if out.status >= 400 {
		errHash = hashErrorSignature(out.status, out.errSnippet)
	}
	g.meter.store.recordResponse(grant, usage, costUSD, out.status, errHash)
	g.meter.otlp.emit(otlpEvent{
		Start:      start,
		End:        time.Now().UTC(),
		JobID:      grant.Job,
		Workstream: grant.Workstream(),
		Attempt:    grant.Attempt,
		System:     genAISystem(out.backend),
		Model:      model,
		Alias:      alias.Name,
		Requested:  out.requested,
		Served:     model,
		Backend:    out.backend,
		Fallbacks:  out.fallbacks,
		Channel:    GatewayChannel,
		StatusCode: out.status,
		Usage:      usage,
		CostUSD:    costUSD,
	})
	g.log.Info("egress gateway request",
		append(attrs,
			slog.String("alias", alias.Name),
			slog.String("backend", out.backend),
			slog.String("model", model),
			slog.Int("status", out.status),
			slog.Int("fallbacks", out.fallbacks),
			slog.Int64("input_tokens", usage.InputTokens),
			slog.Int64("output_tokens", usage.OutputTokens),
			slog.Int64("cache_read_tokens", usage.CacheReadTokens),
			slog.Int64("cache_write_tokens", usage.CacheWriteTokens),
			slog.Float64("cost_usd", costUSD),
		)...)
}

// gatewayOutcome is what served a gateway request, once its body is complete.
type gatewayOutcome struct {
	usage      UsageTokens
	errSnippet string
	status     int
	backend    string
	// requested is the upstream model ID the serving target declares.
	requested string
	fallbacks int
}

// tryGatewayTargets dials the alias's targets in order, failing over to the
// next healthy one while no response headers are committed: a transport or
// dial error, the target's timeout, HTTP 5xx or an upstream HTTP 429. The first
// status that is neither (any other 4xx, a 2xx/3xx) is served as it is, so a
// client error never fails over. It answers the worker itself and returns nil
// when no target could be dialed.
func (g *Gate) tryGatewayTargets(w http.ResponseWriter, r *http.Request, grant Grant, alias GatewayAlias, attrs []any, body []byte, path string, start time.Time) *gatewayOutcome {
	var lastErr string
	var lastStatus int
	tried := 0
	for _, target := range alias.Targets {
		be, ok := g.cfg.LLMGateway.Lookup(target.Backend)
		if !ok {
			continue
		}
		key := alias.Name + "\x00" + target.Backend + "\x00" + target.Model
		if !g.breakers.available(key) {
			g.log.Info("egress gateway skips an unhealthy target", append(attrs,
				slog.String("alias", alias.Name), slog.String("backend", target.Backend))...)
			continue
		}
		outURL, err := gatewayTargetURL(be, path)
		if err != nil {
			writeGatewayError(w, rerouteError(alias.Name, target, err.Error()))
			return nil
		}
		// Every path below closes resp's body: the failover paths reap it,
		// the served path streams it to the worker.
		resp, err := g.dialGatewayTarget(r.Context(), r, be, outURL, body) //nolint:bodyclose
		if err != nil {
			if nce, ok := errors.AsType[*nonoConnectError](err); ok && nce.status < 500 && nce.status != http.StatusTooManyRequests {
				// nono refused the request itself (its policy, its credential):
				// the worker's error, not a target to fail over from.
				g.log.Info("egress gateway refused by nono", append(attrs,
					slog.String("backend", target.Backend), slog.Int("status", nce.status))...)
				if nce.contentType != "" {
					w.Header().Set("Content-Type", nce.contentType)
				}
				w.Header().Set("Cache-Control", "no-store")
				w.WriteHeader(nce.status)
				_, _ = w.Write(nce.body)
				return &gatewayOutcome{status: nce.status, backend: target.Backend, fallbacks: tried, errSnippet: string(nce.body)}
			}
			lastErr = err.Error()
			tried++
			g.gatewayTargetFailed(attrs, alias, target, key, "transport", lastErr)
			continue
		}
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			snippet := reapGatewayResponse(resp)
			lastErr = fmt.Sprintf("upstream HTTP %d: %s", resp.StatusCode, snippet)
			lastStatus = resp.StatusCode
			tried++
			g.gatewayTargetFailed(attrs, alias, target, key, fmt.Sprintf("HTTP %d", resp.StatusCode), snippet)
			continue
		}
		g.breakers.success(key)
		usage, errSnippet := commitGatewayResponse(w, resp)
		return &gatewayOutcome{usage: usage, errSnippet: errSnippet, status: resp.StatusCode, backend: target.Backend, requested: target.Model, fallbacks: tried}
	}

	reason := lastErr
	if reason == "" && lastStatus != 0 {
		reason = fmt.Sprintf("upstream HTTP %d", lastStatus)
	}
	g.log.Warn("egress gateway exhausted its targets", append(attrs,
		slog.String("alias", alias.Name), slog.Int("tried", tried), slog.String("error", reason))...)
	status := http.StatusBadGateway
	if lastStatus == http.StatusTooManyRequests {
		status = http.StatusServiceUnavailable
	}
	g.meter.otlp.emit(otlpEvent{
		Start:      start,
		End:        time.Now().UTC(),
		JobID:      grant.Job,
		Workstream: grant.Workstream(),
		Attempt:    grant.Attempt,
		Alias:      alias.Name,
		Channel:    GatewayChannel,
		StatusCode: status,
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(gatewayErrorBody{Error: gatewayErrorDetail{
		Message: "every configured target of the alias " + alias.Name + " failed before answering",
		Type:    "upstream_error",
		Code:    "upstream_unavailable",
	}})
	return nil
}

func (g *Gate) gatewayTargetFailed(attrs []any, alias GatewayAlias, target GatewayTarget, key, cause, detail string) {
	opened := g.breakers.failure(key)
	g.log.Warn("egress gateway failover", append(attrs,
		slog.String("alias", alias.Name),
		slog.String("backend", target.Backend),
		slog.String("cause", cause),
		slog.String("error", detail),
		slog.Bool("breaker_open", opened),
	)...)
}

// gatewayTargetURL joins the backend's base URL with the OpenAI path a worker
// asked for, keeping the backend's own path prefix.
func gatewayTargetURL(be GatewayBackend, path string) (*url.URL, error) {
	base, err := url.Parse(be.BaseURL)
	if err != nil {
		return nil, err
	}
	if base.Scheme == "http" && !be.AllowHTTP {
		return nil, fmt.Errorf("backend %q has no https base URL", be.BaseURL)
	}
	out := *base
	out.Path = strings.TrimRight(base.Path, "/") + path
	out.RawPath = ""
	return &out, nil
}

// dialGatewayTarget sends the rewritten body to one backend and returns its
// response once its headers arrive. A nono backend is dialed through
// unmodified nono with the config's non-secret placeholder headers; a direct
// backend is dialed at its own base URL. The timeout bounds headers only.
func (g *Gate) dialGatewayTarget(ctx context.Context, client *http.Request, be GatewayBackend, outURL *url.URL, body []byte) (*http.Response, error) {
	timeout := be.Timeout
	if timeout <= 0 {
		timeout = DefaultGatewayTimeout
	}
	dctx, cancel := context.WithTimeout(ctx, timeout)
	var outReq *http.Request
	var err error
	if be.Transport == GatewayTransportNono {
		outReq, err = gatewayRequest(dctx, client, outURL, body, gatewayUpstreamHost(be))
	} else {
		outReq, err = gatewayRequest(dctx, client, outURL, body, "")
	}
	if err != nil {
		cancel()
		return nil, err
	}
	applyGatewayHeaders(outReq, be)
	resp, err := g.gatewayRoundTrip(be).RoundTrip(outReq)
	if err != nil {
		cancel()
		if _, ok := errors.AsType[*nonoConnectError](err); ok {
			return nil, err
		}
		if dctx.Err() != nil {
			return nil, fmt.Errorf("backend %q timed out: %w", be.BaseURL, dctx.Err())
		}
		return nil, err
	}
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

// gatewayUpstreamHost is the host nono's CONNECT names for a backend: its
// declared upstream_host, else its base URL's host.
func gatewayUpstreamHost(be GatewayBackend) string {
	if be.UpstreamHost != "" {
		return be.UpstreamHost
	}
	u, err := url.Parse(be.BaseURL)
	if err != nil {
		return ""
	}
	host := u.Host
	if u.Port() == "" {
		if u.Scheme == "https" {
			host = net.JoinHostPort(u.Hostname(), "443")
		} else {
			host = net.JoinHostPort(u.Hostname(), "80")
		}
	}
	return host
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
	if be.Transport != GatewayTransportNono {
		return
	}
	// The worker's own Authorization was its job token, which no upstream may
	// see: a nono backend without a declared credential header gets the
	// placeholder, which nono replaces with the real key.
	if !auth {
		out.Header.Set("Authorization", "Bearer "+PlaceholderCredential)
	}
}

// gatewayRequest builds the upstream request from the worker's, keeping the
// request's headers but neither its body nor the gate's own credentials.
func gatewayRequest(ctx context.Context, client *http.Request, outURL *url.URL, body []byte, upstreamHost string) (*http.Request, error) {
	// The URL is a declared backend's base_url, a configuration value.
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, outURL.String(), bytes.NewReader(body)) // #nosec G704 -- a declared backend, never a worker's URL
	if err != nil {
		return nil, err
	}
	for k, vals := range client.Header {
		switch {
		case isHopByHop(k),
			strings.EqualFold(k, "Content-Length"),
			strings.EqualFold(k, "Accept-Encoding"),
			strings.EqualFold(k, "Host"),
			strings.EqualFold(k, "Authorization"),
			strings.EqualFold(k, DefaultIdentityHeader):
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
	if upstreamHost != "" {
		out.Host = upstreamHost
	}
	return out, nil
}

// gatewayRoundTrip returns the transport a backend's requests take: nono's
// tunnel through unmodified nono, or cp-egress's own to a declared internal
// endpoint.
func (g *Gate) gatewayRoundTrip(be GatewayBackend) http.RoundTripper {
	if be.Transport == GatewayTransportNono {
		return g.llmTransportFor(g.cfg.Nono)
	}
	return g.directTransport()
}

// directGateway reaches a direct backend by its own name and certificate; it
// keeps its connections for the gate's lifetime.
func (g *Gate) directTransport() *http.Transport {
	g.directMu.Lock()
	defer g.directMu.Unlock()
	if g.directTr != nil {
		return g.directTr
	}
	g.directTr = &http.Transport{
		Proxy:               nil,
		DisableCompression:  true,
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     60 * time.Second,
		MaxIdleConnsPerHost: 16,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
	}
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
// token usage. It returns the usage once the body ends.
func commitGatewayResponse(w http.ResponseWriter, resp *http.Response) (UsageTokens, string) {
	defer func() { _ = resp.Body.Close() }()
	copyHeaders(w.Header(), resp.Header)
	// Chunked framing: every chunk is flushed as it arrives, and EOF is
	// delivered only after usage accounting has the whole body.
	w.Header().Del("Content-Length")
	w.WriteHeader(resp.StatusCode)
	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	pr, pw := io.Pipe()
	type parseResult struct {
		usage      UsageTokens
		errSnippet string
	}
	done := make(chan parseResult, 1)
	go func() {
		u, errSnippet := parseResponseUsage(pr, resp.Header.Get("Content-Type"), resp.Header.Get("Content-Encoding"), resp.StatusCode)
		_, _ = io.Copy(io.Discard, pr)
		done <- parseResult{usage: u, errSnippet: errSnippet}
	}()

	buf := make([]byte, 8<<10)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			_, _ = w.Write(buf[:n])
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
	return parsed.usage, parsed.errSnippet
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
