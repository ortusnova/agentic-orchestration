package aocli

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"mime"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultTelemetryListenAddr = "127.0.0.1:4318"
	defaultTelemetryQueueSize  = 256
	defaultTelemetryMaxBytes   = 4 << 20 // 4 MiB
)

// TelemetryProxyConfig configures the loopback OTLP/HTTP proxy that forwards
// local harness/UI telemetry to ao-control's authenticated OTLP relay.
type TelemetryProxyConfig struct {
	ListenAddr       string
	AllowNonLoopback bool
	UpstreamBaseURL  string
	ExecutionMode    string
	HostName         string
	QueueSize        int
	MaxBodyBytes     int64
	Sync             bool
	RetryInterval    time.Duration
	MaxRetries       int
	HTTPClient       *http.Client
	ResolveAuth      func(ctx context.Context) (resolvedClientAuth, error)
	Now              func() time.Time
	Stderr           io.Writer
}

type queuedTelemetryItem struct {
	signal      string
	relayPath   string
	body        []byte
	traceparent string
	tracestate  string
	enqueuedAt  time.Time
}

// TelemetryProxy serves standard OTLP/HTTP JSON endpoints on loopback
// (/v1/traces, /v1/metrics, /v1/logs, plus /healthz) and forwards payloads to
// ao-control's authenticated /api/v1/telemetry/otlp/v1/* relay using refreshed
// operator credentials.
type TelemetryProxy struct {
	cfg          TelemetryProxyConfig
	upstreamBase string
	client       *http.Client
	nowFn        func() time.Time

	queue chan queuedTelemetryItem

	forwarded atomic.Int64
	failed    atomic.Int64
	dropped   atomic.Int64

	statMu          sync.RWMutex
	lastError       string
	lastForwardedAt time.Time
}

// NewTelemetryProxy validates cfg and constructs a TelemetryProxy.
func NewTelemetryProxy(cfg TelemetryProxyConfig) (*TelemetryProxy, error) {
	if strings.TrimSpace(cfg.ListenAddr) == "" {
		cfg.ListenAddr = defaultTelemetryListenAddr
	}
	if !cfg.AllowNonLoopback && !isLoopbackListenAddr(cfg.ListenAddr) {
		return nil, fmt.Errorf("telemetry-proxy refuses non-loopback listen address %q (pass --allow-non-loopback to override)", cfg.ListenAddr)
	}
	up := strings.TrimRight(strings.TrimSpace(cfg.UpstreamBaseURL), "/")
	if !strings.HasPrefix(up, "http://") && !strings.HasPrefix(up, "https://") {
		return nil, fmt.Errorf("telemetry-proxy requires a valid http(s) control-plane URL (got %q)", cfg.UpstreamBaseURL)
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = defaultTelemetryQueueSize
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultTelemetryMaxBytes
	}
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = 2 * time.Second
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if strings.TrimSpace(cfg.ExecutionMode) == "" {
		cfg.ExecutionMode = "direct"
	}
	if strings.TrimSpace(cfg.HostName) == "" {
		if hn, err := os.Hostname(); err == nil {
			cfg.HostName = strings.TrimSpace(hn)
		}
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: DefaultTimeout}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	if cfg.Stderr == nil {
		cfg.Stderr = io.Discard
	}
	return &TelemetryProxy{
		cfg:          cfg,
		upstreamBase: up,
		client:       hc,
		nowFn:        nowFn,
		queue:        make(chan queuedTelemetryItem, cfg.QueueSize),
	}, nil
}

// Handler returns the HTTP handler serving /healthz and OTLP/HTTP endpoints.
func (p *TelemetryProxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", p.handleHealthz)
	mux.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		p.handleSignal(w, r, "traces", "resourceSpans", "/api/v1/telemetry/otlp/v1/traces")
	})
	mux.HandleFunc("POST /v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		p.handleSignal(w, r, "metrics", "resourceMetrics", "/api/v1/telemetry/otlp/v1/metrics")
	})
	mux.HandleFunc("POST /v1/logs", func(w http.ResponseWriter, r *http.Request) {
		p.handleSignal(w, r, "logs", "resourceLogs", "/api/v1/telemetry/otlp/v1/logs")
	})
	return mux
}

// StartWorker runs the background forwarding worker until ctx is cancelled,
// draining any queued items before returning.
func (p *TelemetryProxy) StartWorker(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				p.drainQueue(ctx)
				return
			case item := <-p.queue:
				p.forwardWithRetry(ctx, item)
			}
		}
	}()
	return done
}

// Run starts the HTTP listener and background forwarding worker and blocks
// until ctx is cancelled, then gracefully shuts down and drains queued telemetry.
func (p *TelemetryProxy) Run(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", p.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", p.cfg.ListenAddr, err)
	}
	srv := &http.Server{
		Handler:           p.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	workerDone := p.StartWorker(ctx)

	errCh := make(chan error, 1)
	go func() {
		if serr := srv.Serve(ln); serr != nil && !errors.Is(serr, http.ErrServerClosed) {
			errCh <- serr
		}
		close(errCh)
	}()

	_, _ = fmt.Fprintf(p.cfg.Stderr, "ao telemetry-proxy listening on http://%s -> %s (mode=%s)\n",
		ln.Addr().String(), p.upstreamBase, p.cfg.ExecutionMode)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			return err
		}
	}

	shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	<-workerDone
	return nil
}

func (p *TelemetryProxy) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	p.statMu.RLock()
	lastErr := p.lastError
	lastFwd := p.lastForwardedAt
	p.statMu.RUnlock()

	resp := map[string]any{
		"status":         "ok",
		"listen":         p.cfg.ListenAddr,
		"upstream":       p.upstreamBase,
		"execution_mode": p.cfg.ExecutionMode,
		"queued":         len(p.queue),
		"forwarded":      p.forwarded.Load(),
		"failed":         p.failed.Load(),
		"dropped":        p.dropped.Load(),
	}
	if lastErr != "" {
		resp["last_error"] = lastErr
	}
	if !lastFwd.IsZero() {
		resp["last_forwarded_at"] = lastFwd.UTC().Format(time.RFC3339)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func (p *TelemetryProxy) handleSignal(w http.ResponseWriter, r *http.Request, signal, topKey, relayPath string) {
	if ct := strings.TrimSpace(r.Header.Get("Content-Type")); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil || !strings.EqualFold(mediaType, "application/json") {
			writeProxyError(w, http.StatusUnsupportedMediaType, "unsupported_media_type",
				"OTLP/HTTP JSON (application/json) is required; set OTEL_EXPORTER_OTLP_PROTOCOL=http/json")
			return
		}
	}

	limited := http.MaxBytesReader(w, r.Body, p.cfg.MaxBodyBytes)
	raw, err := io.ReadAll(limited)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeProxyError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "telemetry payload exceeds maximum size")
			return
		}
		writeProxyError(w, http.StatusBadRequest, "invalid_request", "failed to read telemetry payload")
		return
	}

	if ce := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); ce != "" && ce != "identity" {
		if ce != "gzip" {
			writeProxyError(w, http.StatusUnsupportedMediaType, "unsupported_encoding", "unsupported Content-Encoding; expected gzip or identity")
			return
		}
		gz, gzErr := gzip.NewReader(bytes.NewReader(raw))
		if gzErr != nil {
			writeProxyError(w, http.StatusBadRequest, "invalid_gzip", "invalid gzip telemetry payload")
			return
		}
		decompressed, dErr := io.ReadAll(io.LimitReader(gz, p.cfg.MaxBodyBytes+1))
		_ = gz.Close()
		if dErr != nil {
			writeProxyError(w, http.StatusBadRequest, "invalid_gzip", "failed to decompress gzip telemetry payload")
			return
		}
		if int64(len(decompressed)) > p.cfg.MaxBodyBytes {
			writeProxyError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "decompressed telemetry payload exceeds maximum size")
			return
		}
		raw = decompressed
	}

	if len(bytes.TrimSpace(raw)) == 0 {
		writeProxyError(w, http.StatusBadRequest, "invalid_request", "telemetry payload must not be empty")
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil || payload == nil {
		writeProxyError(w, http.StatusBadRequest, "invalid_json", "telemetry payload must be a valid OTLP JSON object")
		return
	}

	injectDefaultResourceAttrs(payload, topKey, p.cfg.ExecutionMode, p.cfg.HostName)

	encoded, err := json.Marshal(payload)
	if err != nil {
		writeProxyError(w, http.StatusInternalServerError, "encode_error", "failed to encode telemetry payload")
		return
	}

	item := queuedTelemetryItem{
		signal:      signal,
		relayPath:   relayPath,
		body:        encoded,
		traceparent: strings.TrimSpace(r.Header.Get("traceparent")),
		tracestate:  strings.TrimSpace(r.Header.Get("tracestate")),
		enqueuedAt:  p.nowFn().UTC(),
	}

	syncMode := p.cfg.Sync || strings.EqualFold(strings.TrimSpace(r.Header.Get("X-AO-Sync")), "1") ||
		strings.EqualFold(strings.TrimSpace(r.Header.Get("X-AO-Sync")), "true")
	if syncMode {
		if err := p.forwardOnce(r.Context(), item); err != nil {
			p.recordFailure(err)
			writeProxyError(w, http.StatusBadGateway, "upstream_failed", err.Error())
			return
		}
		p.recordSuccess()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"partialSuccess":{}}`)
		return
	}

	select {
	case p.queue <- item:
	default:
		p.dropped.Add(1)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = io.WriteString(w, `{"partialSuccess":{}}`)
}

func (p *TelemetryProxy) drainQueue(ctx context.Context) {
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for {
		select {
		case item := <-p.queue:
			if err := p.forwardOnce(drainCtx, item); err != nil {
				p.recordFailure(err)
			} else {
				p.recordSuccess()
			}
		default:
			return
		}
	}
}

func (p *TelemetryProxy) forwardWithRetry(ctx context.Context, item queuedTelemetryItem) {
	var lastErr error
	for attempt := 0; attempt < p.cfg.MaxRetries; attempt++ {
		if err := p.forwardOnce(ctx, item); err == nil {
			p.recordSuccess()
			return
		} else {
			lastErr = err
		}
		if attempt+1 >= p.cfg.MaxRetries {
			break
		}
		wait := p.cfg.RetryInterval * time.Duration(1<<attempt)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			p.recordFailure(lastErr)
			return
		case <-timer.C:
		}
	}
	p.recordFailure(lastErr)
}

func (p *TelemetryProxy) forwardOnce(ctx context.Context, item queuedTelemetryItem) error {
	var auth resolvedClientAuth
	if p.cfg.ResolveAuth != nil {
		var err error
		auth, err = p.cfg.ResolveAuth(ctx)
		if err != nil {
			return fmt.Errorf("resolve credentials: %w", err)
		}
	}
	if auth.Token == "" && auth.Cookie == "" {
		return errors.New("not signed in to ao (run `ao login` first)")
	}

	target := p.upstreamBase + item.relayPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(item.body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	for k, v := range auth.Headers {
		req.Header.Set(k, v)
	}
	if auth.Token != "" {
		req.Header.Set("Authorization", "Bearer "+auth.Token)
	}
	if auth.Cookie != "" {
		req.Header.Add("Cookie", "workbench_session="+auth.Cookie)
	}
	if item.traceparent != "" {
		req.Header.Set("traceparent", item.traceparent)
	}
	if item.tracestate != "" {
		req.Header.Set("tracestate", item.tracestate)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("upstream %s unreachable: %s", item.signal, Redact(err.Error(), auth.Token, auth.Cookie))
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := Redact(strings.TrimSpace(string(respBody)), auth.Token, auth.Cookie)
		return fmt.Errorf("upstream %s HTTP %d: %s", item.signal, resp.StatusCode, msg)
	}
	return nil
}

func (p *TelemetryProxy) recordSuccess() {
	p.forwarded.Add(1)
	p.statMu.Lock()
	p.lastError = ""
	p.lastForwardedAt = p.nowFn().UTC()
	p.statMu.Unlock()
}

func (p *TelemetryProxy) recordFailure(err error) {
	p.failed.Add(1)
	if err == nil {
		return
	}
	p.statMu.Lock()
	p.lastError = err.Error()
	p.statMu.Unlock()
}

// injectDefaultResourceAttrs stamps default ao.execution_mode and host.name
// resource attributes ONLY when they are not already present on each OTLP
// resource container.
func injectDefaultResourceAttrs(payload map[string]any, topKey, execMode, hostName string) {
	items, ok := payload[topKey].([]any)
	if !ok {
		return
	}
	defaults := map[string]string{}
	if strings.TrimSpace(execMode) != "" {
		defaults["ao.execution_mode"] = strings.TrimSpace(execMode)
	}
	if strings.TrimSpace(hostName) != "" {
		defaults["host.name"] = strings.TrimSpace(hostName)
	}
	if len(defaults) == 0 {
		return
	}
	ordered := []string{"ao.execution_mode", "host.name"}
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
		attrs, _ := resMap["attributes"].([]any)
		present := make(map[string]bool, len(attrs))
		for _, ra := range attrs {
			am, ok := ra.(map[string]any)
			if !ok {
				continue
			}
			if k, ok := am["key"].(string); ok {
				present[strings.ToLower(strings.TrimSpace(k))] = true
			}
		}
		for _, key := range ordered {
			val, want := defaults[key]
			if !want || present[key] {
				continue
			}
			attrs = append(attrs, map[string]any{
				"key":   key,
				"value": map[string]any{"stringValue": val},
			})
		}
		resMap["attributes"] = attrs
	}
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func writeProxyError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": msg,
		},
	})
}

// ---------------------------------------------------------------------------
// ao telemetry-proxy CLI command
// ---------------------------------------------------------------------------

func runTelemetryProxyCmd(ctx context.Context, args []string, g *globalFlags, opts Options) int {
	fs := flag.NewFlagSet("ao telemetry-proxy", flag.ContinueOnError)
	fs.SetOutput(opts.Stderr)
	g.register(fs)

	var (
		listenAddr       string
		allowNonLoopback bool
		executionMode    string
		hostName         string
		queueSize        int
		syncMode         bool
		retryInterval    time.Duration
	)
	fs.StringVar(&listenAddr, "listen", "", "loopback listen address (default: config.yml telemetry.listen or 127.0.0.1:4318)")
	fs.BoolVar(&allowNonLoopback, "allow-non-loopback", false, "allow binding to non-loopback interfaces")
	fs.StringVar(&executionMode, "execution-mode", "", "default ao.execution_mode attribute stamped when absent (direct|delegated|sandbox)")
	fs.StringVar(&hostName, "host-name", "", "default host.name attribute stamped when absent (defaults to OS hostname)")
	fs.IntVar(&queueSize, "queue-size", defaultTelemetryQueueSize, "bounded in-memory retry queue capacity")
	fs.BoolVar(&syncMode, "sync", false, "forward each OTLP request synchronously instead of async buffering")
	fs.DurationVar(&retryInterval, "retry-interval", 2*time.Second, "base retry delay for transient upstream failures")

	if err := parseFlagsInterspersed(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.Usage()
			return ExitOK
		}
		return ExitUsage
	}

	cfg, _, _, rc := loadClientConfigOrReport(g, opts)
	if rc != ExitOK {
		return rc
	}
	listenAddr = firstNonEmpty(listenAddr, opts.Env("AO_TELEMETRY_LISTEN"), cfg.EffectiveTelemetryListen())
	executionMode = firstNonEmpty(executionMode, opts.Env("AO_EXECUTION_MODE"), cfg.EffectiveExecutionMode())
	hostName = firstNonEmpty(hostName, opts.Env("AO_TELEMETRY_HOST_NAME"), cfg.Telemetry.HostName)

	baseURL := resolveBaseURLWithConfig(g, opts.Env, cfg)
	if baseURL == "" {
		_, _ = fmt.Fprintln(opts.Stderr, "ao: control-plane URL is required (set control_plane_url in ~/.config/ao/config.yml, AO_URL, or --url)")
		return ExitUsage
	}

	// Copy flags so dynamic credential resolution on every forward is race-free.
	flagCopy := *g
	flagCopy.Headers = append([]string(nil), g.Headers...)

	var authMu sync.Mutex
	resolveAuth := func(rctx context.Context) (resolvedClientAuth, error) {
		authMu.Lock()
		defer authMu.Unlock()
		res, code := resolveClientAuth(rctx, &flagCopy, opts)
		if code != ExitOK {
			return resolvedClientAuth{}, errors.New("failed to resolve ao client auth")
		}
		out := resolvedClientAuth{
			Token:   res.Token,
			Cookie:  res.Cookie,
			Headers: make(map[string]string, len(res.Headers)),
		}
		maps.Copy(out.Headers, res.Headers)
		return out, nil
	}

	timeout := resolveTimeoutWithConfig(g, cfg)
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}

	proxy, err := NewTelemetryProxy(TelemetryProxyConfig{
		ListenAddr:       listenAddr,
		AllowNonLoopback: allowNonLoopback,
		UpstreamBaseURL:  baseURL,
		ExecutionMode:    executionMode,
		HostName:         hostName,
		QueueSize:        queueSize,
		Sync:             syncMode,
		RetryInterval:    retryInterval,
		HTTPClient:       hc,
		ResolveAuth:      resolveAuth,
		Now:              opts.Now,
		Stderr:           opts.Stderr,
	})
	if err != nil {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: %v\n", err)
		return ExitUsage
	}

	if err := proxy.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		_, _ = fmt.Fprintf(opts.Stderr, "ao: telemetry-proxy failed: %v\n", err)
		return ExitError
	}
	return ExitOK
}
