package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
)

const (
	maxACPLineBytes           = 10 << 20
	defaultSandboxWaitTimeout = 45 * time.Second
	childStopGrace            = 3 * time.Second

	fallbackInitID = "__relay_init"
	fallbackNewID  = "__relay_new"
)

type relayConfig struct {
	gatewayURL         string
	controlToken       string
	dispatchID         string
	jobID              string
	attempt            uint64
	workstreamID       string
	policy             string
	worker             string
	role               string
	harness            string
	purpose            string
	tlsConfig          *tls.Config
	sandboxWaitTimeout time.Duration
	childArgv          []string
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func runMain(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer) int {
	if getenv == nil {
		getenv = os.Getenv
	}
	syncErr := &syncWriter{w: stderr}
	cfg, err := parseRelayConfig(args, getenv, syncErr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		_, _ = fmt.Fprintln(syncErr, "acp-gateway-relay:", err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(syncErr, nil))
	if strings.EqualFold(cfg.purpose, "credential-check") {
		return runPassthrough(ctx, cfg.childArgv, stdin, stdout, syncErr)
	}
	return runRelay(ctx, cfg, stdin, stdout, syncErr, log)
}

func parseRelayConfig(args []string, getenv func(string) string, stderr io.Writer) (relayConfig, error) {
	fs := flag.NewFlagSet("acp-gateway-relay", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		gatewayURL   = fs.String("gateway", getenv("ACP_GATEWAY_URL"), "acp-gateway base URL")
		tokenFile    = fs.String("token-file", getenv("ACP_GATEWAY_TOKEN_FILE"), "path to bearer token file")
		tokenInline  = fs.String("token", getenv("ACP_GATEWAY_TOKEN"), "control bearer token (overrides -token-file)")
		dispatchID   = fs.String("dispatch-id", cmp.Or(getenv("SORTIE_DISPATCH_ID"), getenv("ORTUS_DISPATCH_ID")), "dispatch identifier")
		jobID        = fs.String("job-id", cmp.Or(getenv("ORTUS_JOB_ID"), getenv("SORTIE_ISSUE_IDENTIFIER"), getenv("SORTIE_ISSUE_ID")), "job or issue identifier")
		attemptFlag  = fs.Uint64("attempt", 0, "1-based attempt number")
		workstreamID = fs.String("workstream-id", cmp.Or(getenv("ORTUS_WORKSTREAM_ID"), getenv("SORTIE_WORKSTREAM_ID")), "workstream identifier")
		policy       = fs.String("policy", getenv("ACP_GATEWAY_POLICY"), "acp-gateway logical policy alias")
		worker       = fs.String("worker", getenv("ACP_GATEWAY_WORKER"), "worker identity hint")
		role         = fs.String("role", cmp.Or(getenv("ACP_GATEWAY_ROLE"), getenv("SORTIE_RULE")), "routing rule role hint")
		harness      = fs.String("harness", getenv("ACP_GATEWAY_HARNESS"), "routing rule harness hint")
		caFile       = fs.String("ca", getenv("ACP_GATEWAY_CA_FILE"), "CA certificate PEM for HTTPS gateway")
		certFile     = fs.String("cert", getenv("ACP_GATEWAY_CERT_FILE"), "client certificate PEM for HTTPS gateway")
		keyFile      = fs.String("key", getenv("ACP_GATEWAY_KEY_FILE"), "client key PEM for HTTPS gateway")
		serverName   = fs.String("server-name", getenv("ACP_GATEWAY_SERVER_NAME"), "TLS server name override for HTTPS gateway")
		waitTimeout  = fs.Duration("sandbox-wait-timeout", defaultSandboxWaitTimeout, "maximum wait for worker sandbox registration on 404")
	)

	if err := fs.Parse(args); err != nil {
		return relayConfig{}, err
	}
	childArgv := fs.Args()
	if len(childArgv) == 0 {
		return relayConfig{}, errors.New("missing child command after --")
	}

	purpose := strings.TrimSpace(getenv("SORTIE_SESSION_PURPOSE"))
	if strings.EqualFold(purpose, "credential-check") {
		return relayConfig{purpose: purpose, childArgv: childArgv}, nil
	}

	rawGW := strings.TrimSpace(*gatewayURL)
	if rawGW == "" {
		return relayConfig{}, errors.New("-gateway (or ACP_GATEWAY_URL) is required")
	}
	u, err := url.Parse(rawGW)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return relayConfig{}, fmt.Errorf("invalid -gateway URL %q", rawGW)
	}

	token := strings.TrimSpace(*tokenInline)
	if token == "" {
		tf := strings.TrimSpace(*tokenFile)
		if tf == "" {
			return relayConfig{}, errors.New("-token-file or -token is required")
		}
		token, err = acpgateway.ReadSecret(tf)
		if err != nil {
			return relayConfig{}, fmt.Errorf("read token file: %w", err)
		}
	}

	resolvedJob := strings.TrimSpace(*jobID)
	if resolvedJob == "" {
		return relayConfig{}, errors.New("-job-id (or SORTIE_ISSUE_IDENTIFIER / SORTIE_ISSUE_ID) is required")
	}

	resolvedAttempt := *attemptFlag
	if resolvedAttempt == 0 {
		if raw := strings.TrimSpace(getenv("ORTUS_ATTEMPT")); raw != "" {
			n, aerr := strconv.ParseUint(raw, 10, 64)
			if aerr != nil || n == 0 {
				return relayConfig{}, fmt.Errorf("invalid ORTUS_ATTEMPT %q", raw)
			}
			resolvedAttempt = n
		} else {
			var serr error
			resolvedAttempt, serr = parseSortieAttempt(getenv("SORTIE_ATTEMPT"))
			if serr != nil {
				return relayConfig{}, serr
			}
		}
	}

	resolvedDispatch := strings.TrimSpace(*dispatchID)
	if resolvedDispatch == "" {
		resolvedDispatch = fmt.Sprintf("%s-%d", resolvedJob, resolvedAttempt)
	}

	resolvedWorkstream := cmp.Or(strings.TrimSpace(*workstreamID), resolvedJob)
	if *waitTimeout < 0 {
		return relayConfig{}, errors.New("-sandbox-wait-timeout must be non-negative")
	}

	tlsCfg, err := buildTLSConfig(strings.TrimSpace(*caFile), strings.TrimSpace(*certFile), strings.TrimSpace(*keyFile), strings.TrimSpace(*serverName))
	if err != nil {
		return relayConfig{}, err
	}

	return relayConfig{
		gatewayURL:         rawGW,
		controlToken:       token,
		dispatchID:         resolvedDispatch,
		jobID:              resolvedJob,
		attempt:            resolvedAttempt,
		workstreamID:       resolvedWorkstream,
		policy:             strings.TrimSpace(*policy),
		worker:             strings.TrimSpace(*worker),
		role:               strings.TrimSpace(*role),
		harness:            strings.TrimSpace(*harness),
		purpose:            purpose,
		tlsConfig:          tlsCfg,
		sandboxWaitTimeout: *waitTimeout,
		childArgv:          childArgv,
	}, nil
}

// parseSortieAttempt converts Sortie's SORTIE_ATTEMPT session env var into
// the 1-based attempt number stored in worker Offers and acp-gateway leases:
// "" -> 1, "0" -> 1, "1" -> 2, matching sortie/internal/orchestrator/remote.go.
func parseSortieAttempt(raw string) (uint64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 1, nil
	}
	n, err := strconv.ParseUint(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid SORTIE_ATTEMPT %q: %w", raw, err)
	}
	return n + 1, nil
}

func buildTLSConfig(caFile, certFile, keyFile, serverName string) (*tls.Config, error) {
	if caFile == "" && certFile == "" && keyFile == "" && serverName == "" {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile) // #nosec G304 -- trusted operator CA path
		if err != nil {
			return nil, fmt.Errorf("read -ca %s: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse -ca %s: no valid PEM certificates", caFile)
		}
		cfg.RootCAs = pool
	}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, errors.New("-cert and -key must be provided together")
		}
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func runPassthrough(ctx context.Context, argv []string, stdin io.Reader, stdout, stderr io.Writer) int {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) // #nosec G204 -- explicit operator host_prefix child command
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
		return nil
	}
	cmd.WaitDelay = childStopGrace

	if err := cmd.Run(); err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return exitErr.ExitCode()
		}
		_, _ = fmt.Fprintln(stderr, "acp-gateway-relay:", err)
		return 1
	}
	return 0
}

type childProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	waitOnce sync.Once
	done     chan struct{}
	exitCode int
	waitErr  error
}

func startChild(ctx context.Context, argv []string, stderr io.Writer) (*childProcess, error) {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...) // #nosec G204 -- explicit operator host_prefix child command
	cmd.Stderr = stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
		return nil
	}
	cmd.WaitDelay = childStopGrace

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	cp := &childProcess{
		cmd:    cmd,
		stdin:  stdin,
		stdout: stdout,
		done:   make(chan struct{}),
	}
	go cp.reap()
	return cp, nil
}

func (c *childProcess) reap() {
	c.waitOnce.Do(func() {
		defer close(c.done)
		err := c.cmd.Wait()
		if err == nil {
			c.exitCode = 0
			return
		}
		c.waitErr = err
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			c.exitCode = exitErr.ExitCode()
			return
		}
		c.exitCode = 1
	})
}

func (c *childProcess) wait() int {
	<-c.done
	return c.exitCode
}

// stdinFeed buffers every line read from stdin monotonically so buffered lines
// past replayOffset can be replayed seamlessly onto the fallback agent even if
// fallback triggers while reading or after EOF.
type stdinFeed struct {
	mu      sync.Mutex
	cond    *sync.Cond
	buf     []byte
	eof     bool
	readErr error
}

func newStdinFeed(r io.Reader) *stdinFeed {
	f := &stdinFeed{}
	f.cond = sync.NewCond(&f.mu)
	go f.readLoop(r)
	return f
}

func (f *stdinFeed) readLoop(r io.Reader) {
	br := bufio.NewReader(r)
	for {
		line, err := readBoundedLine(br)
		f.mu.Lock()
		if len(line) > 0 {
			f.buf = append(f.buf, line...)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				f.eof = true
			} else {
				f.readErr = err
			}
			f.cond.Broadcast()
			f.mu.Unlock()
			return
		}
		f.cond.Broadcast()
		f.mu.Unlock()
	}
}

type bufferedLine struct {
	raw   []byte
	start int
	end   int
	err   error
}

func (f *stdinFeed) nextLine(ctx context.Context, pos *int) bufferedLine {
	stopWake := context.AfterFunc(ctx, func() {
		f.mu.Lock()
		f.cond.Broadcast()
		f.mu.Unlock()
	})
	defer stopWake()

	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		if ctx.Err() != nil {
			return bufferedLine{err: ctx.Err()}
		}
		if *pos < len(f.buf) {
			if idx := bytes.IndexByte(f.buf[*pos:], '\n'); idx >= 0 {
				start := *pos
				end := start + idx + 1
				raw := slices.Clone(f.buf[start:end])
				*pos = end
				return bufferedLine{raw: raw, start: start, end: end}
			}
			if f.eof || f.readErr != nil {
				start := *pos
				end := len(f.buf)
				raw := slices.Clone(f.buf[start:end])
				*pos = end
				return bufferedLine{raw: raw, start: start, end: end}
			}
		} else {
			if f.readErr != nil {
				return bufferedLine{err: f.readErr}
			}
			if f.eof {
				return bufferedLine{err: io.EOF}
			}
		}
		f.cond.Wait()
	}
}

func (f *stdinFeed) pumpFrom(ctx context.Context, offset int, writeChunk func([]byte) bool) bool {
	stopWake := context.AfterFunc(ctx, func() {
		f.mu.Lock()
		f.cond.Broadcast()
		f.mu.Unlock()
	})
	defer stopWake()

	pos := max(0, offset)
	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		if ctx.Err() != nil {
			return false
		}
		if pos < len(f.buf) {
			chunk := slices.Clone(f.buf[pos:])
			pos = len(f.buf)
			f.mu.Unlock()
			ok := writeChunk(chunk)
			f.mu.Lock()
			if !ok {
				return false
			}
			continue
		}
		if f.readErr != nil {
			return false
		}
		if f.eof {
			return true
		}
		f.cond.Wait()
	}
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcErrorObj    `json:"error,omitempty"`
}

type rpcErrorObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (m rpcEnvelope) canonicalID() (string, bool) {
	s := strings.TrimSpace(string(m.ID))
	if s == "" || s == "null" {
		return "", false
	}
	return s, true
}

type inflightRequest struct {
	idKey   string
	method  string
	params  json.RawMessage
	lineEnd int
	done    bool
}

type bridgeTracker struct {
	mu                sync.Mutex
	initSent          bool
	initParams        json.RawMessage
	sessionSent       bool
	upstreamSessionID string
	newSessionParams  json.RawMessage
	replayOffset      int
	inflight          []*inflightRequest
	byID              map[string]*inflightRequest
}

func newBridgeTracker() *bridgeTracker {
	return &bridgeTracker{byID: make(map[string]*inflightRequest)}
}

func (b *bridgeTracker) recordOutgoing(msg rpcEnvelope, lineEnd int) {
	idKey, ok := msg.canonicalID()
	if !ok {
		b.mu.Lock()
		if len(b.inflight) == 0 && msg.Method != "session/cancel" && lineEnd > b.replayOffset {
			b.replayOffset = lineEnd
		}
		b.mu.Unlock()
		return
	}
	req := &inflightRequest{
		idKey:   idKey,
		method:  msg.Method,
		params:  slices.Clone(msg.Params),
		lineEnd: lineEnd,
	}
	b.mu.Lock()
	b.inflight = append(b.inflight, req)
	b.byID[idKey] = req
	b.mu.Unlock()
}

func (b *bridgeTracker) recordResponse(msg rpcEnvelope) {
	idKey, ok := msg.canonicalID()
	if !ok {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	req, found := b.byID[idKey]
	if !found {
		return
	}
	delete(b.byID, idKey)
	req.done = true

	if msg.Error == nil {
		switch req.method {
		case "initialize":
			b.initSent = true
			b.initParams = req.params
		case "session/new":
			var res struct {
				SessionID string `json:"sessionId"`
			}
			if json.Unmarshal(msg.Result, &res) == nil && res.SessionID != "" {
				b.sessionSent = true
				b.upstreamSessionID = res.SessionID
				b.newSessionParams = req.params
			}
		case "session/close", "session/delete":
			b.sessionSent = false
			b.upstreamSessionID = ""
		}
	}

	// Advance replayOffset monotonically past any contiguous completed prefix.
	for len(b.inflight) > 0 && b.inflight[0].done {
		if b.inflight[0].lineEnd > b.replayOffset {
			b.replayOffset = b.inflight[0].lineEnd
		}
		b.inflight = b.inflight[1:]
	}
}

func (b *bridgeTracker) hasPending() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.byID) > 0
}

func (b *bridgeTracker) snapshot() bridgeSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bridgeSnapshot{
		initSent:          b.initSent,
		initParams:        slices.Clone(b.initParams),
		sessionSent:       b.sessionSent,
		upstreamSessionID: b.upstreamSessionID,
		newSessionParams:  slices.Clone(b.newSessionParams),
		replayOffset:      b.replayOffset,
	}
}

type bridgeSnapshot struct {
	initSent          bool
	initParams        json.RawMessage
	sessionSent       bool
	upstreamSessionID string
	newSessionParams  json.RawMessage
	replayOffset      int
}

func runRelay(ctx context.Context, cfg relayConfig, stdin io.Reader, stdout, stderr io.Writer, log *slog.Logger) int {
	childCtx, cancelChild := context.WithCancel(ctx)
	defer cancelChild()

	child, err := startChild(childCtx, cfg.childArgv, stderr)
	if err != nil {
		log.Error("acp-gateway-relay: start child failed", slog.String("error", err.Error()))
		return 1
	}

	feed := newStdinFeed(stdin)

	sc, fbStopCause, err := dialSessionWithRetry(ctx, cfg, child.done, log)
	if err != nil {
		cancelChild()
		_ = child.stdin.Close()
		_ = child.wait()
		log.Error("acp-gateway-relay: dial acp-gateway failed",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.String("job_id", cfg.jobID),
			slog.Uint64("attempt", cfg.attempt),
			slog.String("error", err.Error()),
		)
		return 1
	}
	if sc == nil {
		log.Warn("acp-gateway-relay: acp-gateway breaker open, activating sandbox fallback",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.String("job_id", cfg.jobID),
			slog.Uint64("attempt", cfg.attempt),
			slog.String("stop_cause", cmp.Or(fbStopCause, "breaker_open")),
		)
		return runFallback(ctx, cancelChild, child, feed, stdout, bridgeSnapshot{}, log)
	}

	tracker := newBridgeTracker()
	var writeOutMu sync.Mutex
	writeOut := func(line []byte) error {
		writeOutMu.Lock()
		defer writeOutMu.Unlock()
		_, werr := stdout.Write(line)
		return werr
	}

	// Copy stdin -> acp-gateway SessionConn.
	inCtx, stopIn := context.WithCancel(ctx)
	defer stopIn()
	stdinForwardErr := make(chan error, 1)
	go func() {
		stdinForwardErr <- forwardStdinToGateway(inCtx, feed, sc.Conn, tracker)
	}()

	// Read acp-gateway SessionConn -> stdout (intercepting fallback).
	type gwReadResult struct {
		fallback  bool
		stopCause string
		err       error
	}
	gwResCh := make(chan gwReadResult, 1)
	go func() {
		fb, cause, rerr := readGatewayToStdout(sc.Reader, tracker, writeOut)
		gwResCh <- gwReadResult{fallback: fb, stopCause: cause, err: rerr}
	}()

	var res gwReadResult
	var stdinErr error
	select {
	case res = <-gwResCh:
		stopIn()
		_ = sc.Close()
		stdinErr = <-stdinForwardErr
	case <-child.done:
		// Child (sortie stdio-bridge) exited unexpectedly before upstream finished.
		stopIn()
		_ = sc.Close()
		<-gwResCh
		if fErr := <-stdinForwardErr; fErr != nil && ctx.Err() == nil {
			log.Debug("acp-gateway-relay: stdin forward ended on child exit", slog.String("error", fErr.Error()))
		}
		code := child.wait()
		log.Warn("acp-gateway-relay: child exited while upstream session active",
			slog.Int("exit_code", code),
		)
		return cmp.Or(code, 1)
	case <-ctx.Done():
		stopIn()
		_ = sc.Close()
		cancelChild()
		_ = child.stdin.Close()
		<-gwResCh
		if fErr := <-stdinForwardErr; fErr != nil {
			log.Debug("acp-gateway-relay: stdin forward ended on cancel", slog.String("error", fErr.Error()))
		}
		_ = child.wait()
		return 1
	}

	if res.fallback {
		snap := tracker.snapshot()
		log.Warn("acp-gateway-relay: upstream fallback signaled, replaying onto sandbox child",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.String("job_id", cfg.jobID),
			slog.Uint64("attempt", cfg.attempt),
			slog.String("stop_cause", cmp.Or(res.stopCause, "fallback")),
			slog.Bool("init_sent", snap.initSent),
			slog.Bool("session_sent", snap.sessionSent),
			slog.Int("replay_offset", snap.replayOffset),
		)
		return runFallback(ctx, cancelChild, child, feed, stdout, snap, log)
	}

	if res.err != nil {
		cancelChild()
		_ = child.stdin.Close()
		_ = child.wait()
		log.Error("acp-gateway-relay: upstream gateway stream error",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.String("error", res.err.Error()),
		)
		return 1
	}

	if stdinErr != nil || tracker.hasPending() {
		cancelChild()
		_ = child.stdin.Close()
		_ = child.wait()
		log.Error("acp-gateway-relay: upstream gateway ended unexpectedly before session completion",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.Bool("pending_rpc", tracker.hasPending()),
		)
		return 1
	}

	// Normal clean completion: close child stdin (`FrameStdinClosed` / 'C') so
	// worker-daemon finishes snapshots + bundle upload and exits with status 0.
	if err := child.stdin.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		log.Warn("acp-gateway-relay: close child stdin", slog.String("error", err.Error()))
	}
	code := child.wait()
	if code != 0 {
		log.Warn("acp-gateway-relay: child exited non-zero", slog.Int("exit_code", code))
	}
	return code
}

func dialSessionWithRetry(ctx context.Context, cfg relayConfig, childDone <-chan struct{}, log *slog.Logger) (*acpgateway.SessionConn, string, error) {
	targetURL := buildSessionURL(cfg)
	hdr := http.Header{
		"Authorization":               {"Bearer " + cfg.controlToken},
		acpgateway.HeaderDispatchID:   {cfg.dispatchID},
		acpgateway.HeaderJobID:        {cfg.jobID},
		acpgateway.HeaderAttempt:      {strconv.FormatUint(cfg.attempt, 10)},
		acpgateway.HeaderWorkstreamID: {cfg.workstreamID},
	}
	if cfg.policy != "" {
		hdr.Set(acpgateway.HeaderPolicy, cfg.policy)
	}
	if cfg.worker != "" {
		hdr.Set(acpgateway.HeaderWorker, cfg.worker)
	}
	if cfg.role != "" {
		hdr.Set(acpgateway.HeaderRole, cfg.role)
	}
	if cfg.harness != "" {
		hdr.Set(acpgateway.HeaderHarness, cfg.harness)
	}

	deadline := time.Now().Add(cfg.sandboxWaitTimeout)
	backoff := 25 * time.Millisecond
	const maxBackoff = 250 * time.Millisecond

	for {
		attemptTimeout := 10 * time.Second
		if rem := time.Until(deadline); rem > 0 && rem < attemptTimeout {
			attemptTimeout = rem
		}
		dctx, cancel := context.WithTimeout(ctx, max(attemptTimeout, 100*time.Millisecond))
		sc, err := acpgateway.DialSession(dctx, targetURL, hdr, cfg.tlsConfig)
		cancel()
		if err == nil {
			return sc, "", nil
		}
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		if ref, ok := errors.AsType[*acpgateway.SessionRefusedError](err); ok {
			if ref.Status == http.StatusServiceUnavailable {
				cause := strings.TrimSpace(ref.Headers.Get(acpgateway.HeaderStopCause))
				if cause == "" {
					var payload struct {
						StopCause string `json:"stop_cause"`
					}
					if json.Unmarshal(ref.Body, &payload) == nil {
						cause = strings.TrimSpace(payload.StopCause)
					}
				}
				return nil, cmp.Or(cause, "breaker_open"), nil
			}
			if !retryableDialStatus(ref.Status) {
				return nil, "", err
			}
		}
		if !time.Now().Before(deadline) {
			return nil, "", err
		}

		log.Debug("acp-gateway-relay: waiting for sandbox registration",
			slog.String("dispatch_id", cfg.dispatchID),
			slog.String("job_id", cfg.jobID),
			slog.Uint64("attempt", cfg.attempt),
			slog.String("error", err.Error()),
		)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, "", ctx.Err()
		case <-childDone:
			timer.Stop()
			return nil, "", errors.New("child exited while waiting for sandbox")
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func retryableDialStatus(status int) bool {
	switch status {
	case http.StatusNotFound, http.StatusBadGateway, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func buildSessionURL(cfg relayConfig) string {
	u, err := url.Parse(cfg.gatewayURL)
	if err != nil {
		return cfg.gatewayURL
	}
	u.Path = strings.TrimRight(u.Path, "/") + acpgateway.PathACPSession
	u.RawPath = ""
	q := u.Query()
	q.Set("dispatch_id", cfg.dispatchID)
	q.Set("job_id", cfg.jobID)
	q.Set("attempt", strconv.FormatUint(cfg.attempt, 10))
	q.Set("workstream_id", cfg.workstreamID)
	if cfg.policy != "" {
		q.Set("policy", cfg.policy)
	}
	if cfg.worker != "" {
		q.Set("worker", cfg.worker)
	}
	if cfg.role != "" {
		q.Set("role", cfg.role)
	}
	if cfg.harness != "" {
		q.Set("harness", cfg.harness)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func forwardStdinToGateway(ctx context.Context, feed *stdinFeed, gwConn net.Conn, tracker *bridgeTracker) error {
	pos := 0
	for {
		line := feed.nextLine(ctx, &pos)
		if line.err != nil {
			if errors.Is(line.err, io.EOF) {
				closeWrite(gwConn)
				return nil
			}
			return line.err
		}
		if len(bytes.TrimSpace(line.raw)) == 0 {
			continue
		}
		var msg rpcEnvelope
		if json.Unmarshal(line.raw, &msg) == nil && msg.Method != "" {
			tracker.recordOutgoing(msg, line.end)
		} else {
			var dummy rpcEnvelope
			tracker.recordOutgoing(dummy, line.end)
		}
		out := ensureTrailingNewline(line.raw)
		if _, err := gwConn.Write(out); err != nil {
			return err
		}
	}
}

func readGatewayToStdout(br *bufio.Reader, tracker *bridgeTracker, writeOut func([]byte) error) (bool, string, error) {
	for {
		raw, err := readBoundedLine(br)
		if len(bytes.TrimSpace(raw)) > 0 {
			var msg rpcEnvelope
			if uerr := json.Unmarshal(bytes.TrimSpace(raw), &msg); uerr == nil {
				if msg.Method == "gateway/fallback" {
					var fb struct {
						StopCause string `json:"stop_cause"`
					}
					_ = json.Unmarshal(msg.Params, &fb)
					return true, strings.TrimSpace(fb.StopCause), nil
				}
				if msg.Error != nil && msg.Error.Code == -32000 && strings.HasPrefix(msg.Error.Message, "acp fallback required") {
					cause := strings.TrimSpace(strings.TrimPrefix(msg.Error.Message, "acp fallback required:"))
					return true, cause, nil
				}
				tracker.recordResponse(msg)
			}
			if werr := writeOut(ensureTrailingNewline(raw)); werr != nil {
				return false, "", werr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return false, "", nil
			}
			return false, "", err
		}
	}
}

// runFallback replays any already-completed ACP initialize/session/new turns
// onto the waiting child (`sortie stdio-bridge`), streams all unsettled lines
// from replayOffset onward plus live stdin, translates sessionId both ways, and
// waits for the child process's exit status.
func runFallback(
	ctx context.Context,
	cancelChild context.CancelFunc,
	child *childProcess,
	feed *stdinFeed,
	stdout io.Writer,
	snap bridgeSnapshot,
	log *slog.Logger,
) int {
	br := bufio.NewReader(child.stdout)

	waitChildRPC := func(wantID string) (json.RawMessage, error) {
		for {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			line, err := readBoundedLine(br)
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var resp rpcEnvelope
				if json.Unmarshal(trimmed, &resp) == nil {
					if id, ok := resp.canonicalID(); ok && (id == `"`+wantID+`"` || id == wantID) {
						if resp.Error != nil {
							return nil, fmt.Errorf("fallback %s failed: %s", wantID, trimmed)
						}
						return resp.Result, nil
					}
				}
			}
			if err != nil {
				return nil, fmt.Errorf("fallback exited before answering %s: %w", wantID, err)
			}
		}
	}

	var fallbackSessionID string
	if snap.initSent {
		initParams := snap.initParams
		if len(bytes.TrimSpace(initParams)) == 0 {
			initParams = json.RawMessage(`{}`)
		}
		if err := writeRPCLine(child.stdin, fallbackInitID, "initialize", initParams); err != nil {
			cancelChild()
			_ = child.stdin.Close()
			_ = child.wait()
			log.Error("acp-gateway-relay: fallback write initialize failed", slog.String("error", err.Error()))
			return 1
		}
		if _, err := waitChildRPC(fallbackInitID); err != nil {
			cancelChild()
			_ = child.stdin.Close()
			_ = child.wait()
			log.Error("acp-gateway-relay: fallback initialize failed", slog.String("error", err.Error()))
			return 1
		}
	}

	if snap.sessionSent {
		newParams := snap.newSessionParams
		if len(bytes.TrimSpace(newParams)) == 0 {
			newParams = json.RawMessage(`{}`)
		}
		if err := writeRPCLine(child.stdin, fallbackNewID, "session/new", newParams); err != nil {
			cancelChild()
			_ = child.stdin.Close()
			_ = child.wait()
			log.Error("acp-gateway-relay: fallback write session/new failed", slog.String("error", err.Error()))
			return 1
		}
		rawRes, err := waitChildRPC(fallbackNewID)
		if err != nil {
			cancelChild()
			_ = child.stdin.Close()
			_ = child.wait()
			log.Error("acp-gateway-relay: fallback session/new failed", slog.String("error", err.Error()))
			return 1
		}
		var sessRes struct {
			SessionID string `json:"sessionId"`
		}
		if uerr := json.Unmarshal(rawRes, &sessRes); uerr != nil || sessRes.SessionID == "" {
			cancelChild()
			_ = child.stdin.Close()
			_ = child.wait()
			log.Error("acp-gateway-relay: fallback session/new returned empty sessionId")
			return 1
		}
		fallbackSessionID = sessRes.SessionID
	}

	// Pump remaining buffered + live stdin lines from snap.replayOffset to child.
	pumpCtx, stopPump := context.WithCancel(ctx)
	defer stopPump()
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		var buf []byte
		emitLine := func(line []byte) bool {
			if snap.upstreamSessionID != "" && fallbackSessionID != "" {
				line = rewriteSessionIDLine(line, snap.upstreamSessionID, fallbackSessionID)
			}
			_, werr := child.stdin.Write(line)
			return werr == nil
		}
		ok := feed.pumpFrom(pumpCtx, snap.replayOffset, func(chunk []byte) bool {
			buf = append(buf, chunk...)
			for {
				idx := bytes.IndexByte(buf, '\n')
				if idx < 0 {
					return true
				}
				line := slices.Clone(buf[:idx+1])
				buf = buf[idx+1:]
				if !emitLine(line) {
					return false
				}
			}
		})
		if ok && len(buf) > 0 {
			_ = emitLine(buf)
		}
		_ = child.stdin.Close()
	}()

	// Forward child stdout -> Sortie stdout, mapping sessionId back to upstreamSessionID.
	outDone := make(chan struct{})
	go func() {
		defer close(outDone)
		for {
			line, rerr := readBoundedLine(br)
			if len(line) > 0 {
				out := ensureTrailingNewline(line)
				if snap.upstreamSessionID != "" && fallbackSessionID != "" {
					out = rewriteSessionIDLine(out, fallbackSessionID, snap.upstreamSessionID)
				}
				if _, werr := stdout.Write(out); werr != nil {
					cancelChild()
					return
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	<-outDone
	code := child.wait()
	stopPump()
	_ = child.stdin.Close()
	<-pumpDone
	return code
}

func writeRPCLine(w io.Writer, id, method string, params json.RawMessage) error {
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

// rewriteSessionIDLine replaces exact `params.sessionId == fromID` with toID
// while preserving numeric JSON tokens cleanly via UseNumber().
func rewriteSessionIDLine(line []byte, fromID, toID string) []byte {
	if fromID == "" || toID == "" || fromID == toID || !bytes.Contains(line, []byte(fromID)) {
		return line
	}
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(line)))
	dec.UseNumber()
	var obj map[string]any
	if dec.Decode(&obj) != nil {
		return line
	}
	params, ok := obj["params"].(map[string]any)
	if !ok {
		return line
	}
	sid, ok := params["sessionId"].(string)
	if !ok || sid != fromID {
		return line
	}
	params["sessionId"] = toID
	b, err := json.Marshal(obj)
	if err != nil {
		return line
	}
	return append(b, '\n')
}

func readBoundedLine(br *bufio.Reader) ([]byte, error) {
	var out []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(out)+len(frag) > maxACPLineBytes {
			return nil, errors.New("acp line exceeds maximum size")
		}
		out = append(out, frag...)
		if err == nil {
			return slices.Clone(out), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) && len(out) > 0 {
			return slices.Clone(out), nil
		}
		return nil, err
	}
}

func ensureTrailingNewline(b []byte) []byte {
	if len(b) > 0 && b[len(b)-1] == '\n' {
		return b
	}
	out := make([]byte, len(b)+1)
	copy(out, b)
	out[len(b)] = '\n'
	return out
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}
