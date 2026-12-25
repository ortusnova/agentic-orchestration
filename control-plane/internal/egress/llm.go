package egress

import (
	"bufio"
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// maxLLMRequestBody caps the request body buffered for prompt-hash loop
// detection and OpenAI stream_options normalization.
const maxLLMRequestBody = 32 << 20

// LLMMetering configures selective TLS-intercepting LLM token/cost metering,
// hard quotas, runaway-loop detection, OTLP export, and control endpoints on
// cp-egress in front of unmodified upstream nono.
type LLMMetering struct {
	// Hosts lists declared LLM provider hosts (e.g., "api.anthropic.com",
	// "api.openai.com"). Non-LLM hosts remain on the blind CONNECT pipe.
	Hosts []string
	// CACert and CAKey are the cp-egress CA certificate and key used to sign
	// dynamic leaf certificates for client TLS termination and to verify
	// upstream nono's TLS interception certificate.
	CACert, CAKey string
	// PricingFile optionally points to a versioned JSON model pricing table.
	PricingFile string
	// StateFile optionally persists cumulative spend, locks, and overrides
	// across cp-egress restarts using atomic rename writes.
	StateFile string
	// OTLPEndpoint optionally names the OTLP/HTTP collector base URL
	// (e.g., "http://otel-collector:4318") for metrics and gen_ai.* spans.
	OTLPEndpoint string
	// DeployEnv tags emitted OTLP metrics and spans with deploy.env.
	DeployEnv string
	// Limits configures per-job and per-workstream soft/hard caps and
	// runaway-loop thresholds.
	Limits QuotaLimits
	// Gateway, when set, is the declarative gateway config the MITM path
	// resolves model aliases against, failing closed on any other. Nil
	// leaves the tunnel's requests as they were.
	Gateway *LLMGatewayConfig
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
}

type cachedLeaf struct {
	cert     *tls.Certificate
	notAfter time.Time
}

type nonoConnectError struct {
	status      int
	contentType string
	body        []byte
}

func (e *nonoConnectError) Error() string {
	return fmt.Sprintf("nono refused CONNECT with HTTP %d", e.status)
}

type llmMeter struct {
	cfg     LLMMetering
	hosts   map[string]bool // lower-cased hostnames (and optional host:port)
	caCert  *x509.Certificate
	caKey   crypto.Signer
	rootCAs *x509.CertPool
	pricing *PricingConfig
	store   *quotaStore
	otlp    *otlpExporter
	log     *slog.Logger

	leafMu sync.Mutex
	leaves map[string]*cachedLeaf

	trMu       sync.Mutex
	transports map[string]*http.Transport
}

func newLLMMeter(cfg LLMMetering, log *slog.Logger) (*llmMeter, error) {
	hosts := map[string]bool{}
	for _, raw := range cfg.Hosts {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			continue
		}
		hosts[h] = true
		if hostOnly, _, err := net.SplitHostPort(h); err == nil && hostOnly != "" {
			hosts[hostOnly] = true
		}
	}
	if len(hosts) == 0 && cfg.Gateway == nil {
		return nil, errors.New("llm metering: at least one host, or a gateway, is required")
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	var (
		caCert *x509.Certificate
		signer crypto.Signer
	)
	if len(hosts) > 0 || cfg.CAKey != "" {
		if cfg.CACert == "" || cfg.CAKey == "" {
			return nil, errors.New("llm metering: CA certificate and key are required")
		}
		pair, err := tls.LoadX509KeyPair(cfg.CACert, cfg.CAKey)
		if err != nil {
			return nil, fmt.Errorf("llm metering CA: %w", err)
		}
		caCert, err = x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			return nil, fmt.Errorf("llm metering CA cert: %w", err)
		}
		var ok bool
		signer, ok = pair.PrivateKey.(crypto.Signer)
		if !ok {
			return nil, errors.New("llm metering CA key does not implement crypto.Signer")
		}
		pool.AddCert(caCert)
	} else if cfg.CACert != "" {
		pemBytes, err := os.ReadFile(cfg.CACert) // #nosec G304 -- operator-configured CA cert path
		if err != nil {
			return nil, fmt.Errorf("llm metering CA cert: %w", err)
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("llm metering CA cert: no PEM certificates found in %s", cfg.CACert)
		}
	}

	pricing, err := LoadPricing(cfg.PricingFile)
	if err != nil {
		return nil, err
	}
	store, err := newQuotaStore(cfg.Limits, cfg.StateFile, pricing.Version, cfg.Now, log)
	if err != nil {
		return nil, err
	}
	otlp := newOTLPExporter(cfg.OTLPEndpoint, cfg.DeployEnv, log)

	return &llmMeter{
		cfg:        cfg,
		hosts:      hosts,
		caCert:     caCert,
		caKey:      signer,
		rootCAs:    pool,
		pricing:    pricing,
		store:      store,
		otlp:       otlp,
		log:        log,
		leaves:     map[string]*cachedLeaf{},
		transports: map[string]*http.Transport{},
	}, nil
}

func (m *llmMeter) close() {
	if m == nil {
		return
	}
	m.trMu.Lock()
	for _, tr := range m.transports {
		tr.CloseIdleConnections()
	}
	m.trMu.Unlock()
	if m.otlp != nil {
		m.otlp.close()
	}
}

func (m *llmMeter) matches(hostport string) bool {
	if m == nil {
		return false
	}
	hp := strings.ToLower(strings.TrimSpace(hostport))
	if m.hosts[hp] {
		return true
	}
	if h, _, err := net.SplitHostPort(hp); err == nil {
		return m.hosts[h]
	}
	return false
}

func (m *llmMeter) leafFor(host string) (*tls.Certificate, error) {
	name := strings.ToLower(strings.TrimSpace(host))
	if h, _, err := net.SplitHostPort(name); err == nil && h != "" {
		name = h
	}
	now := time.Now()
	m.leafMu.Lock()
	if cached, ok := m.leaves[name]; ok && cached.notAfter.Sub(now) > time.Hour {
		m.leafMu.Unlock()
		return cached.cert, nil
	}
	m.leafMu.Unlock()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	notAfter := now.Add(24 * time.Hour)
	if notAfter.After(m.caCert.NotAfter) {
		notAfter = m.caCert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(name); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, m.caCert, &key.PublicKey, m.caKey)
	if err != nil {
		return nil, err
	}
	tlsCert := &tls.Certificate{
		Certificate: [][]byte{der, m.caCert.Raw},
		PrivateKey:  key,
	}
	m.leafMu.Lock()
	m.leaves[name] = &cachedLeaf{cert: tlsCert, notAfter: notAfter}
	m.leafMu.Unlock()
	return tlsCert, nil
}

// transportFor returns an HTTP/1.1 transport that tunnels TLS connections over
// HTTP CONNECT through the given unmodified nono proxy.
func (g *Gate) llmTransportFor(nonoAddr string) *http.Transport {
	m := g.meter
	m.trMu.Lock()
	defer m.trMu.Unlock()
	if tr, ok := m.transports[nonoAddr]; ok {
		return tr
	}
	tr := &http.Transport{
		DisableCompression:  true,
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     60 * time.Second,
		MaxIdleConnsPerHost: 16,
		DialTLSContext: func(ctx context.Context, _ string, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", nonoAddr)
			if err != nil {
				return nil, err
			}
			deadline := time.Now().Add(30 * time.Second)
			if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
				deadline = d
			}
			_ = raw.SetDeadline(deadline)
			_, err = fmt.Fprintf(raw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: %s\r\n\r\n", addr, addr, g.nonoAuth)
			br := bufio.NewReader(raw)
			var resp *http.Response
			if err == nil {
				resp, err = http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
			}
			if err != nil {
				_ = raw.Close()
				return nil, err
			}
			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
				_ = resp.Body.Close()
				_ = raw.Close()
				return nil, &nonoConnectError{
					status:      resp.StatusCode,
					contentType: resp.Header.Get("Content-Type"),
					body:        body,
				}
			}
			_ = resp.Body.Close()
			_ = raw.SetDeadline(time.Time{})

			serverName := addr
			if h, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				serverName = h
			}
			tlsConn := tls.Client(&bufConn{Conn: raw, r: br}, &tls.Config{
				ServerName: serverName,
				RootCAs:    m.rootCAs,
				MinVersion: tls.VersionTLS12,
				NextProtos: []string{"http/1.1"},
			})
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				_ = raw.Close()
				return nil, err
			}
			return tlsConn, nil
		},
	}
	m.transports[nonoAddr] = tr
	return tr
}

// serveLLM handles a CONNECT targeting a declared LLM host: terminates client
// TLS using cp-egress-ca, checks quotas/watchdog before dialing nono, forwards
// HTTP requests through unmodified upstream nono, streams responses unbuffered
// while tee-parsing token usage, updates spend state, and exports OTLP telemetry.
func (g *Gate) serveLLM(w http.ResponseWriter, r *http.Request, worker string, grant Grant, host, nono, profile string) {
	client, buf, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "the connection cannot be tunnelled", http.StatusInternalServerError)
		return
	}
	attrs := []any{
		slog.String("worker", worker),
		slog.String("job", grant.Job),
		slog.String("workstream_id", grant.Workstream()),
		slog.Uint64("attempt", grant.Attempt),
		slog.String("host", host),
	}
	if profile != "" {
		attrs = append(attrs, slog.String("profile", profile))
	}
	g.log.Info("egress llm tunnel", attrs...)
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
		_ = client.Close()
		return
	}

	targetHost := host
	if h, _, splitErr := net.SplitHostPort(host); splitErr == nil && h != "" {
		targetHost = h
	}
	tlsConn := tls.Server(&bufConn{Conn: client, r: buf.Reader}, &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetCertificate: func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
			name := targetHost
			if chi != nil && strings.TrimSpace(chi.ServerName) != "" {
				name = chi.ServerName
			}
			return g.meter.leafFor(name)
		},
	})
	if err := tlsConn.HandshakeContext(r.Context()); err != nil {
		_ = client.Close()
		g.log.Warn("egress llm client tls handshake failed", append(attrs, slog.String("error", err.Error()))...)
		return
	}

	targetHostPort := host
	if _, _, splitErr := net.SplitHostPort(targetHostPort); splitErr != nil {
		targetHostPort = net.JoinHostPort(targetHostPort, "443")
	}

	handler := http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		g.handleLLMHTTP(rw, req, grant, targetHostPort, targetHost, nono, attrs)
	})
	serveConn(tlsConn, handler)
}

func (g *Gate) handleLLMHTTP(w http.ResponseWriter, r *http.Request, grant Grant, targetHostPort, targetHost, nono string, attrs []any) {
	start := time.Now().UTC()
	system := genAISystem(targetHost)
	traceID, spanID, parentSpanID, outboundTP := childTraceContext(r)

	var bodyBytes []byte
	if r.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(io.LimitReader(r.Body, maxLLMRequestBody+1))
		_ = r.Body.Close()
		if err != nil {
			http.Error(w, "failed to read request body", http.StatusBadRequest)
			return
		}
		if len(bodyBytes) > maxLLMRequestBody {
			http.Error(w, "request body exceeds metering limit", http.StatusRequestEntityTooLarge)
			return
		}
	}

	reqModel, preparedBody := prepareLLMRequest(targetHost, r.URL.Path, bodyBytes)
	reqHash := hashPromptRequest(r.Method, r.URL.Path, bodyBytes)

	// Fail closed on any undeclared alias or raw upstream model ID BEFORE
	// dialing nono, when the gateway's aliases are configured; a declared
	// alias's model is rewritten to its first target's upstream model ID.
	var resolvedBackend *GatewayBackend
	if g.cfg.LLMGateway != nil && isGatewayModelRequest(r, bodyBytes) {
		alias, target, ok := g.gatewayRefusal(w, r, reqModel)
		if !ok {
			return
		}
		// The TLS-MITM path forwards only to the host the CONNECT reached,
		// so the target is the alias's first compatible one on that host: a
		// target that lacks what the request needs (client tools, streaming,
		// the responses API) is skipped, and an alias with no compatible
		// target at all fails closed rather than dropping what the worker
		// declared.
		compatible, skipErr := g.mitmGatewayTarget(r, alias, targetHost, bodyBytes)
		if skipErr != nil {
			writeGatewayError(w, skipErr)
			return
		}
		if compatible != nil {
			target = compatible
		}
		rewritten, err := g.rewriteGatewayTarget(alias, target, targetHost, preparedBody)
		if err != nil {
			writeGatewayError(w, err)
			return
		}
		preparedBody = rewritten
		if target != nil {
			if target.Model != "" {
				reqModel = target.Model
			}
			if be, ok := g.cfg.LLMGateway.Lookup(target.Backend); ok {
				beCopy := be
				resolvedBackend = &beCopy
			}
		}
		reqHash = hashPromptRequest(r.Method, r.URL.Path, rewritten)
	}

	// Fail-closed WorkClass, quota, rolling-window & runaway watchdog check BEFORE dialing nono.
	var breach *Breach
	if wcBreach := g.checkWorkClassAdmission(grant); wcBreach != nil {
		breach = wcBreach
	} else {
		breach = g.meter.store.checkAndTrack(grant, reqHash)
	}
	if breach == nil && resolvedBackend != nil {
		effectiveBilling := g.meter.pricing.EffectiveBillingMode(resolvedBackend.BillingMode, reqModel)
		if effectiveBilling == BillingSubscription {
			breach = g.meter.store.checkRollingWindow(
				grant.TenantID, resolvedBackend.Name, resolvedBackend.Account, reqModel,
				resolvedBackend.EstimatedWindowTokens, grant,
			)
		}
	}
	if breach != nil {
		end := time.Now().UTC()
		breachAttrs := append(attrs,
			slog.String("stop_reason", breach.StopReason),
			slog.String("scope", breach.Scope),
			slog.Float64("limit_usd", breach.LimitUSD),
			slog.Int64("total_tokens", breach.TotalTokens),
			slog.Int64("limit_tokens", breach.LimitTokens),
		)
		if breach.SpendUSD != nil {
			breachAttrs = append(breachAttrs, slog.Float64("spend_usd", *breach.SpendUSD))
		}
		g.log.Warn("egress llm blocked", breachAttrs...)
		g.meter.otlp.emit(otlpEvent{
			Start:        start,
			End:          end,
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
			System:       system,
			Model:        reqModel,
			StatusCode:   http.StatusTooManyRequests,
			StopReason:   breach.StopReason,
		})
		writeBreachResponse(w, breach)
		return
	}

	outURL := &url.URL{
		Scheme:   "https",
		Host:     targetHostPort,
		Path:     r.URL.Path,
		RawPath:  r.URL.RawPath,
		RawQuery: r.URL.RawQuery,
	}
	var bodyReader io.Reader
	if len(preparedBody) > 0 {
		bodyReader = bytes.NewReader(preparedBody)
	}
	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), bodyReader)
	if err != nil {
		http.Error(w, "invalid upstream request", http.StatusBadRequest)
		return
	}
	copyHeaders(outReq.Header, r.Header)
	outReq.Header.Del("Proxy-Authorization")
	outReq.Header.Del("Proxy-Connection")
	outReq.Header.Set("Accept-Encoding", normalizeAcceptEncoding(r.Header.Get("Accept-Encoding")))
	if outboundTP != "" {
		outReq.Header.Set("Traceparent", outboundTP)
	}
	if len(preparedBody) > 0 {
		outReq.ContentLength = int64(len(preparedBody))
		outReq.Header.Del("Transfer-Encoding")
	}
	if r.Host != "" {
		outReq.Host = r.Host
	}

	resp, err := g.llmTransportFor(nono).RoundTrip(outReq)
	if err != nil {
		if nce, ok := errors.AsType[*nonoConnectError](err); ok {
			g.log.Info("egress refused", append(attrs, slog.Int("status", nce.status), slog.String("reason", "nono refused"))...)
			if nce.contentType != "" {
				w.Header().Set("Content-Type", nce.contentType)
			}
			w.WriteHeader(nce.status)
			_, _ = w.Write(nce.body)
			return
		}
		g.log.Warn("egress llm upstream unreachable", append(attrs, slog.String("error", err.Error()))...)
		http.Error(w, "egress is unreachable", http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	copyHeaders(w.Header(), resp.Header)
	// Use chunked transfer framing so every chunk streams unbuffered while
	// EOF is delivered only after usage accounting and quota state updates
	// finish (preventing a back-to-back request from racing quota enforcement).
	w.Header().Del("Content-Length")
	w.WriteHeader(resp.StatusCode)
	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	// Tee response bytes into incremental SSE/JSON parser while streaming unbuffered to client.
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
			chunk := buf[:n]
			_, _ = w.Write(chunk)
			if canFlush {
				flusher.Flush()
			}
			_, _ = pw.Write(chunk)
		}
		if rerr != nil {
			break
		}
	}
	_ = pw.Close()
	parsed := <-done

	model := parsed.usage.Model
	if model == "" {
		model = reqModel
	}
	parsed.usage.Model = model

	var (
		declaredMode          GatewayBillingMode
		provider              = system
		account               string
		subWindow             time.Duration
		estimatedWindowTokens int64
	)
	if resolvedBackend != nil {
		declaredMode = resolvedBackend.BillingMode
		provider = resolvedBackend.Name
		account = resolvedBackend.Account
		subWindow = resolvedBackend.SubscriptionWindow
		estimatedWindowTokens = resolvedBackend.EstimatedWindowTokens
	}
	billingMode := g.meter.pricing.EffectiveBillingMode(declaredMode, model)
	costUSD := g.meter.pricing.CostUSDForBilling(billingMode, model, parsed.usage)

	var errHash string
	if resp.StatusCode >= 400 {
		errHash = hashErrorSignature(resp.StatusCode, parsed.errSnippet)
	}
	quotaTrip := billingMode == BillingSubscription && IsUpstreamQuotaTrip(resp.StatusCode, parsed.errSnippet)
	var observedCooldown time.Duration
	if quotaTrip {
		observedCooldown = ParseRetryAfter(resp.Header.Get("Retry-After"), g.meter.store.nowFn().UTC(), gatewayBreakerCooldown)
	}
	quotaSnap := g.meter.store.recordResponse(responseRecord{
		Grant:                 grant,
		Usage:                 parsed.usage,
		CostUSD:               costUSD,
		BillingMode:           billingMode,
		Provider:              provider,
		Account:               account,
		Model:                 model,
		SubscriptionWindow:    subWindow,
		EstimatedWindowTokens: estimatedWindowTokens,
		StatusCode:            resp.StatusCode,
		ErrHash:               errHash,
		QuotaTrip:             quotaTrip,
		ObservedCooldown:      observedCooldown,
	})

	end := time.Now().UTC()
	ev := otlpEvent{
		Start:        start,
		End:          end,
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
		System:       system,
		Model:        model,
		Billing:      billingMode,
		Account:      account,
		StatusCode:   resp.StatusCode,
		Usage:        parsed.usage,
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

	logAttrs := append(attrs,
		slog.String("method", r.Method),
		slog.String("path", r.URL.Path),
		slog.Int("status", resp.StatusCode),
		slog.String("model", model),
		slog.String("billing_mode", string(billingMode)),
		slog.Int64("input_tokens", parsed.usage.InputTokens),
		slog.Int64("output_tokens", parsed.usage.OutputTokens),
		slog.Int64("cache_read_tokens", parsed.usage.CacheReadTokens),
		slog.Int64("cache_write_tokens", parsed.usage.CacheWriteTokens),
	)
	if account != "" {
		logAttrs = append(logAttrs, slog.String("account", account))
	}
	if costUSD != nil {
		logAttrs = append(logAttrs, slog.Float64("cost_usd", *costUSD))
	}
	g.log.Info("egress llm request", logAttrs...)
}

// gatewayModelEndpoints are the request paths that name a model the gateway
// resolves against its aliases.
var gatewayModelEndpoints = []string{"/chat/completions", "/responses", "/embeddings", "/rerank"}

// mitmGatewayTarget picks the alias's first target compatible with a request's
// needs, among those whose backend is on host (the CONNECT's): the TLS-MITM
// path forwards only to the host it reached, so a target elsewhere is not a
// route it can take. A compatible target on the host is returned; an alias
// with a compatible target only elsewhere is nil, so the first target's
// rewrite refuses it unsupported_route as before; an alias with no compatible
// target at all fails closed with unsupported_capability.
func (g *Gate) mitmGatewayTarget(r *http.Request, alias *GatewayAlias, host string, body []byte) (*GatewayTarget, error) {
	if g.cfg.LLMGateway == nil || g.cfg.LLMGateway.transports == nil {
		return nil, nil
	}
	needs := requestBodyNeeds(r.URL.Path, body)
	var skipped []gatewaySkip
	var onHost *GatewayTarget
	for _, target := range alias.Targets {
		be, ok := g.cfg.LLMGateway.Lookup(target.Backend)
		if !ok {
			continue
		}
		driver, ok := gatewayDriver(g.cfg.LLMGateway.protocols, be)
		if !ok {
			continue
		}
		if _, _, lacking := gatewayPrepareTarget(driver, be, r.URL.Path, body, needs); lacking != "" {
			skipped = append(skipped, gatewaySkip{Target: target, Lacking: lacking})
			continue
		}
		if onHost == nil {
			if u, err := url.Parse(be.BaseURL); err == nil && sameGatewayHost(u.Hostname(), host) {
				t := target
				onHost = &t
			}
		}
	}
	if onHost == nil && len(skipped) > 0 {
		compatible := len(alias.Targets) > len(skipped)
		if !compatible {
			return nil, unsupportedCapabilityError(alias.Name, needs, skipped)
		}
	}
	return onHost, nil
}

// rewriteGatewayTarget rewrites body's model to the alias's first target's
// upstream model ID, after checking the CONNECT reached the target's own
// backend host: a target on another host (another backend, or direct) is a
// routing cp-egress does not do, so the gateway refuses it with a 400 before
// dialing anything rather than send it to the wrong upstream.
func (g *Gate) rewriteGatewayTarget(alias *GatewayAlias, target *GatewayTarget, targetHost string, body []byte) ([]byte, error) {
	if target == nil {
		return body, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "model_not_found", Message: "the gateway resolved no target"}
	}
	be, ok := g.cfg.LLMGateway.Lookup(target.Backend)
	if !ok {
		return body, &GatewayError{
			Status:  http.StatusInternalServerError,
			Type:    "server_error",
			Message: fmt.Sprintf("the alias %q names the undefined backend %q", alias.Name, target.Backend),
		}
	}
	u, err := url.Parse(be.BaseURL)
	if err != nil || !sameGatewayHost(u.Hostname(), targetHost) {
		return body, &GatewayError{
			Status:  http.StatusBadRequest,
			Type:    "invalid_request_error",
			Code:    "unsupported_route",
			Message: (&gatewayAliasReroute{Alias: alias.Name, Target: *target, Host: targetHost}).Error(),
		}
	}
	out, err := rewriteGatewayModel(body, target.Model)
	if err != nil {
		return body, &GatewayError{Status: http.StatusBadRequest, Type: "invalid_request_error", Message: err.Error()}
	}
	return out, nil
}

// sameGatewayHost reports whether an upstream host names the same host as the
// gateway's CONNECT reached, case-insensitively.
func sameGatewayHost(a, b string) bool {
	return a != "" && strings.EqualFold(strings.TrimSuffix(a, "."), strings.TrimSuffix(b, "."))
}

// isGatewayModelRequest reports whether r is a request whose model the gateway
// resolves: a POST to a completions or responses path with a JSON body.
func isGatewayModelRequest(r *http.Request, body []byte) bool {
	if r.Method != http.MethodPost || len(body) == 0 {
		return false
	}
	for _, ep := range gatewayModelEndpoints {
		if strings.HasSuffix(r.URL.Path, ep) {
			return true
		}
	}
	return false
}

func writeBreachResponse(w http.ResponseWriter, b *Breach) {
	w.Header().Set(StopReasonHeader, b.StopReason)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	payload := map[string]any{
		"error": map[string]any{
			"type":    b.StopReason,
			"message": b.Message,
		},
		"stop_reason":   b.StopReason,
		"scope":         b.Scope,
		"subject_id":    b.SubjectID,
		"job":           b.Job,
		"workstream_id": b.WorkstreamID,
		"limit_usd":     b.LimitUSD,
		"total_tokens":  b.TotalTokens,
		"limit_tokens":  b.LimitTokens,
	}
	if b.TenantID != "" {
		payload["tenant_id"] = b.TenantID
	}
	if b.Principal != "" {
		payload["principal"] = b.Principal
	}
	if b.SessionID != "" {
		payload["session_id"] = b.SessionID
	}
	if b.SpendUSD != nil {
		payload["spend_usd"] = *b.SpendUSD
	}
	_ = json.NewEncoder(w).Encode(payload)
}

func hashPromptRequest(method, path string, body []byte) string {
	h := sha256.New()
	_, _ = io.WriteString(h, method)
	_, _ = io.WriteString(h, "\x00")
	_, _ = io.WriteString(h, path)
	_, _ = io.WriteString(h, "\x00")
	_, _ = h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func hashErrorSignature(status int, snippet string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d\x00%s", status, snippet)))
	return hex.EncodeToString(sum[:])
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		if isHopByHop(k) {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isHopByHop(k string) bool {
	switch strings.ToLower(k) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"proxy-connection", "te", "trailer", "transfer-encoding", "upgrade":
		return true
	}
	return false
}

// requireControlAuth checks Authorization: Bearer <AO_CONTROL_TOKEN> in
// constant time; answers 401 when missing or mismatched.
func (g *Gate) requireControlAuth(w http.ResponseWriter, r *http.Request) bool {
	if t := bearer(r.Header.Get("Authorization")); t == "" || subtle.ConstantTimeCompare([]byte(t), []byte(g.controlToken)) != 1 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="sortie-control"`)
		http.Error(w, "the control token is required", http.StatusUnauthorized)
		return false
	}
	return true
}

// serveUsage serves GET /v1/usage for authenticated operators and workbench.
func (g *Gate) serveUsage(w http.ResponseWriter, r *http.Request) {
	if g.meter == nil {
		http.Error(w, "LLM metering is not enabled on this egress gate", http.StatusNotFound)
		return
	}
	if !g.requireControlAuth(w, r) {
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	q := r.URL.Query()
	tenantID := strings.TrimSpace(q.Get("tenant_id"))
	if tenantID == "" {
		tenantID = strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	}
	if g.cfg.MultiTenant && tenantID == "" {
		http.Error(w, "tenant_id is required in multi-tenant mode", http.StatusBadRequest)
		return
	}
	snap := g.meter.store.snapshotForTenant(tenantID, q.Get("job"), q.Get("workstream_id"), q.Get("principal"), q.Get("session_id"))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(snap)
}

// serveBudgetOverride serves POST /v1/budget-override for authenticated operators.
func (g *Gate) serveBudgetOverride(w http.ResponseWriter, r *http.Request) {
	if g.meter == nil {
		http.Error(w, "LLM metering is not enabled on this egress gate", http.StatusNotFound)
		return
	}
	if !g.requireControlAuth(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req BudgetOverrideRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		http.Error(w, "the budget override request is not JSON", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.TenantID) == "" {
		req.TenantID = strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
	}
	if g.cfg.MultiTenant && strings.TrimSpace(req.TenantID) == "" {
		http.Error(w, "tenant_id is required in multi-tenant mode", http.StatusBadRequest)
		return
	}
	if !g.cfg.MultiTenant && strings.TrimSpace(req.TenantID) == "" && strings.TrimSpace(g.cfg.DefaultTenantID) != "" {
		req.TenantID = strings.TrimSpace(g.cfg.DefaultTenantID)
	}
	subject, rec, err := g.meter.store.applyOverride(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"subject":  subject,
		"override": rec,
	})
}
