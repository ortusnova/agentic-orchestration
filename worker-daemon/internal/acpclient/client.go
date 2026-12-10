// Package acpclient provides a Go-stdlib-only ACP (Agent Client Protocol)
// JSON-RPC 2.0 stdio client for isolated agy acp subprocesses.
//
// Every subprocess is placed in its own process group and torn down via
// group signals on Close or context cancellation so background child
// processes cannot survive as zombies or orphans.
//
// Security posture: the client advertises minimal clientCapabilities
// (no host fs or terminal capabilities), fails closed on every non-permission
// server-to-client RPC (fs/*, terminal/*, or any unexpected method), and denies
// session/request_permission fail-closed by default unless an explicit opt-in
// PermissionHandler returns PermissionAllowOnce (selecting allow_once only).
// Prompt text, completion text, raw tool input values, and authorization tokens
// or headers are never logged.
package acpclient

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxStderrTail   = 16 << 10
	eofCloseGrace   = 200 * time.Millisecond
	stdinCrashGrace = 200 * time.Millisecond
)

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcWireError   `json:"error,omitempty"`
}

func (m *rpcMessage) hasID() bool {
	s := strings.TrimSpace(string(m.ID))
	return s != "" && s != "null"
}

func (m *rpcMessage) idKey() string {
	return strings.TrimSpace(string(m.ID))
}

type rpcOutcome struct {
	resp rpcMessage
	seq  uint64
	err  error
}

type queuedUpdate struct {
	seq    uint64
	update SessionUpdate
}

type promptState struct {
	sessionID string
	handler   UpdateHandler
}

// Client manages one isolated agy acp --stdio subprocess and speaks ACP
// JSON-RPC 2.0 over its standard input and output.
type Client struct {
	opts           Options
	logger         *slog.Logger
	controlTimeout time.Duration
	promptTimeout  time.Duration
	stopGrace      time.Duration
	clientName     string
	clientVersion  string

	cmd        *exec.Cmd
	pid        int
	parentCtx  context.Context
	procCtx    context.Context
	procCancel context.CancelFunc

	writeMu     sync.Mutex
	stdin       io.WriteCloser
	stdinClosed bool

	procMu    sync.Mutex
	released  bool
	killTimer *time.Timer
	exitErr   error

	procDone    chan struct{}
	stderrDone  chan struct{}
	readerDone  chan struct{}
	updaterDone chan struct{}

	stderrMu   sync.Mutex
	stderrTail []byte

	nextID atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan rpcOutcome
	closedErr error

	updateMu     sync.Mutex
	updateCond   *sync.Cond
	updateQueue  []queuedUpdate
	updateClosed bool
	readSeq      uint64
	deliveredSeq uint64
	activePrompt *promptState

	promptMu sync.Mutex

	closing         atomic.Bool
	closeOnce       sync.Once
	deniedRequests  atomic.Int64
	allowedRequests atomic.Int64
}

// Start spawns an isolated agy acp subprocess using opts and starts its
// background reader, stderr collector, update dispatcher, and process
// reaper. Cancelling ctx terminates the subprocess group cleanly.
func Start(ctx context.Context, opts Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProcess, err)
	}
	bin := cmp.Or(opts.Binary, DefaultBinary)
	controlTimeout := opts.RequestTimeout
	if controlTimeout <= 0 {
		controlTimeout = DefaultRequestTimeout
	}
	promptTimeout := opts.PromptTimeout
	if promptTimeout <= 0 && opts.RequestTimeout > 0 {
		promptTimeout = opts.RequestTimeout
	}
	stopGrace := opts.StopGrace
	if stopGrace <= 0 {
		stopGrace = DefaultStopGrace
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	procCtx, procCancel := context.WithCancel(ctx)
	args := buildArgs(opts)
	cmd := exec.CommandContext(procCtx, bin, args...) //nolint:gosec // binary and flags are configured by the trusted daemon
	if opts.WorkDir != "" {
		cmd.Dir = opts.WorkDir
	}
	if opts.Env != nil {
		cmd.Env = slices.Clone(opts.Env)
	}
	newGroup(cmd)

	c := &Client{
		opts:           opts,
		logger:         logger,
		controlTimeout: controlTimeout,
		promptTimeout:  promptTimeout,
		stopGrace:      stopGrace,
		clientName:     cmp.Or(opts.ClientInfo.Name, DefaultClientName),
		clientVersion:  cmp.Or(opts.ClientInfo.Version, DefaultClientVersion),
		cmd:            cmd,
		parentCtx:      ctx,
		procCtx:        procCtx,
		procCancel:     procCancel,
		procDone:       make(chan struct{}),
		stderrDone:     make(chan struct{}),
		readerDone:     make(chan struct{}),
		updaterDone:    make(chan struct{}),
		pending:        make(map[string]chan rpcOutcome),
	}
	c.updateCond = sync.NewCond(&c.updateMu)

	cmd.Cancel = func() error {
		err := c.signal(false)
		c.scheduleKill()
		return err
	}
	cmd.WaitDelay = stopGrace + time.Second

	stdin, err := cmd.StdinPipe()
	if err != nil {
		procCancel()
		return nil, fmt.Errorf("%w: stdin pipe: %w", ErrProcess, err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		procCancel()
		return nil, fmt.Errorf("%w: stdout pipe: %w", ErrProcess, err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = stdin.Close()
		closeFiles(outR, outW)
		procCancel()
		return nil, fmt.Errorf("%w: stderr pipe: %w", ErrProcess, err)
	}
	cmd.Stdout = outW
	cmd.Stderr = errW

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		closeFiles(outR, outW, errR, errW)
		procCancel()
		return nil, fmt.Errorf("%w: start %s: %w", ErrProcess, bin, err)
	}
	closeFiles(outW, errW)

	c.stdin = stdin
	c.pid = cmd.Process.Pid

	logger.Debug("acpclient: started agy acp subprocess",
		slog.Int("pid", c.pid),
		slog.Bool("sandbox", opts.Sandbox),
	)

	go c.reap()
	go c.readStderr(errR)
	go c.dispatchUpdates()
	go c.readLoop(outR)

	return c, nil
}

// buildArgs returns the verified agy acp CLI flags for isolated
// single-session stdio execution.
func buildArgs(opts Options) []string {
	args := []string{
		"acp",
		"--stdio",
		"--process-per-session",
		"--include-default-customizations=false",
		"--disable-telemetry",
	}
	if opts.AppDataDir != "" {
		args = append(args, "--app-data-dir", opts.AppDataDir)
	}
	if opts.GeminiDir != "" {
		args = append(args, "--gemini-dir", opts.GeminiDir)
	}
	if opts.Sandbox {
		args = append(args, "--sandbox")
	}
	if len(opts.ExtraArgs) > 0 {
		args = append(args, opts.ExtraArgs...)
	}
	return args
}

// PID returns the OS process ID of the direct agy subprocess.
func (c *Client) PID() int {
	return c.pid
}

// DeniedRequests returns how many server-to-client RPCs were denied
// fail-closed by this client.
func (c *Client) DeniedRequests() int64 {
	return c.deniedRequests.Load()
}

// AllowedRequests returns how many session/request_permission RPCs were
// approved via PermissionAllowOnce by this client.
func (c *Client) AllowedRequests() int64 {
	return c.allowedRequests.Load()
}

// Done returns a channel closed once the subprocess has exited and its
// process group has been torn down.
func (c *Client) Done() <-chan struct{} {
	return c.procDone
}

// Initialize performs the ACP initialize handshake, advertising minimal
// client capabilities so the agent cannot request host filesystem or
// terminal operations.
func (c *Client) Initialize(ctx context.Context) (InitializeResult, error) {
	params := map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo": map[string]string{
			"name":    c.clientName,
			"version": c.clientVersion,
		},
	}
	out, err := c.call(ctx, methodInitialize, params, c.controlTimeout)
	if err != nil {
		return InitializeResult{}, err
	}
	var res InitializeResult
	if len(out.resp.Result) > 0 {
		if uerr := json.Unmarshal(out.resp.Result, &res); uerr != nil {
			return InitializeResult{}, fmt.Errorf("%w: decode initialize result: %w", ErrProcess, uerr)
		}
	}
	c.logger.Debug("acpclient: initialized",
		slog.Int("protocol_version", res.ProtocolVersion),
		slog.String("agent_name", res.AgentInfo.Name),
		slog.String("agent_version", res.AgentInfo.Version),
		slog.Bool("mcp_http", res.AgentCapabilities.MCPCapabilities.HTTP),
	)
	return res, nil
}

// NewSession calls session/new with cwd and HTTP mcpServers entries.
func (c *Client) NewSession(ctx context.Context, opts NewSessionOptions) (SessionInfo, error) {
	cwd := opts.CWD
	if cwd == "" {
		cwd = c.opts.WorkDir
	}
	if cwd == "" {
		var err error
		if cwd, err = os.Getwd(); err != nil {
			cwd = "."
		}
	}
	servers := make([]MCPServer, 0, len(opts.MCPServers))
	for _, s := range opts.MCPServers {
		headers := make([]HTTPHeader, len(s.Headers))
		copy(headers, s.Headers)
		servers = append(servers, MCPServer{
			Type:    cmp.Or(s.Type, "http"),
			Name:    s.Name,
			URL:     s.URL,
			Headers: headers,
		})
	}
	params := map[string]any{
		"cwd":        cwd,
		"mcpServers": servers,
	}
	if opts.SystemPromptAppend != "" {
		params["_meta"] = map[string]any{
			"antigravity": map[string]any{
				"systemPrompt": map[string]any{
					"append": opts.SystemPromptAppend,
				},
			},
		}
	}
	out, err := c.call(ctx, methodSessionNew, params, c.controlTimeout)
	if err != nil {
		return SessionInfo{}, err
	}
	var info SessionInfo
	if len(out.resp.Result) > 0 {
		if uerr := json.Unmarshal(out.resp.Result, &info); uerr != nil {
			return SessionInfo{}, fmt.Errorf("%w: decode session/new result: %w", ErrProcess, uerr)
		}
	}
	if info.SessionID == "" {
		return SessionInfo{}, fmt.Errorf("%w: missing sessionId in session/new result", ErrProcess)
	}
	c.logger.Debug("acpclient: created session",
		slog.String("session_id", info.SessionID),
		slog.Int("mcp_server_count", len(servers)),
	)
	return info, nil
}

// SetModel selects modelID on sessionID via session/set_model, falling
// back to session/set_config_option (configId: "model") if the server
// returns a JSON-RPC error (such as method-not-found).
func (c *Client) SetModel(ctx context.Context, sessionID, modelID string) error {
	if sessionID == "" {
		return errors.New("acpclient: sessionID is required")
	}
	if modelID == "" {
		return errors.New("acpclient: modelID is required")
	}
	_, err := c.call(ctx, methodSessionSetModel, map[string]any{
		"sessionId": sessionID,
		"modelId":   modelID,
	}, c.controlTimeout)
	if err == nil {
		c.logger.Debug("acpclient: selected model",
			slog.String("session_id", sessionID),
			slog.String("model_id", modelID),
			slog.String("method", methodSessionSetModel),
		)
		return nil
	}
	if errors.Is(err, ErrAuth) || errors.Is(err, ErrQuotaExceeded) || errors.Is(err, ErrProcess) {
		return err
	}

	c.logger.Debug("acpclient: falling back to set_config_option",
		slog.String("session_id", sessionID),
		slog.String("model_id", modelID),
	)
	if _, ferr := c.SetConfigOption(ctx, sessionID, "model", modelID); ferr != nil {
		if errors.Is(ferr, ErrAuth) || errors.Is(ferr, ErrQuotaExceeded) || errors.Is(ferr, ErrProcess) {
			return ferr
		}
		return fmt.Errorf("%w; fallback %s failed: %w", err, methodSessionSetConfig, ferr)
	}
	return nil
}

// SetConfigOption calls session/set_config_option for sessionID.
func (c *Client) SetConfigOption(ctx context.Context, sessionID, configID, value string) ([]ConfigOption, error) {
	if sessionID == "" {
		return nil, errors.New("acpclient: sessionID is required")
	}
	if configID == "" {
		return nil, errors.New("acpclient: configID is required")
	}
	out, err := c.call(ctx, methodSessionSetConfig, map[string]any{
		"sessionId": sessionID,
		"configId":  configID,
		"value":     value,
	}, c.controlTimeout)
	if err != nil {
		return nil, err
	}
	var res struct {
		ConfigOptions []ConfigOption `json:"configOptions"`
	}
	if len(out.resp.Result) > 0 {
		if uerr := json.Unmarshal(out.resp.Result, &res); uerr != nil {
			return nil, fmt.Errorf("%w: decode session/set_config_option result: %w", ErrProcess, uerr)
		}
	}
	c.logger.Debug("acpclient: set config option",
		slog.String("session_id", sessionID),
		slog.String("config_id", configID),
	)
	return res.ConfigOptions, nil
}

// PromptOutcome is the asynchronous result returned on the channel from [Client.StartPrompt].
type PromptOutcome struct {
	Result PromptResult
	Err    error
}

// StartPrompt sends one session/prompt request synchronously on stdin and
// returns a channel that delivers the final turn outcome once all preceding
// session/update notifications have been dispatched. Because the request is
// already written to stdin when StartPrompt returns, a subsequent [Client.Cancel]
// cannot race ahead of session/prompt.
func (c *Client) StartPrompt(ctx context.Context, req PromptRequest, onUpdate UpdateHandler) (<-chan PromptOutcome, error) {
	if req.SessionID == "" {
		return nil, errors.New("acpclient: sessionID is required")
	}
	blocks := slices.Clone(req.Prompt)
	if len(blocks) == 0 {
		if req.Text == "" {
			return nil, errors.New("acpclient: prompt text or blocks are required")
		}
		blocks = []ContentBlock{{Type: "text", Text: req.Text}}
	}

	if !c.promptMu.TryLock() {
		return nil, fmt.Errorf("%w: prompt already in progress", ErrProcess)
	}

	start := time.Now()
	c.updateMu.Lock()
	c.activePrompt = &promptState{sessionID: req.SessionID, handler: onUpdate}
	c.updateMu.Unlock()

	clearPrompt := func() {
		c.updateMu.Lock()
		c.activePrompt = nil
		c.updateMu.Unlock()
		c.promptMu.Unlock()
	}

	waitCall, err := c.startCall(ctx, methodSessionPrompt, req.SessionID, map[string]any{
		"sessionId": req.SessionID,
		"prompt":    blocks,
	}, c.promptTimeout)
	if err != nil {
		clearPrompt()
		c.logger.Warn("acpclient: prompt failed",
			slog.String("session_id", req.SessionID),
			slog.String("error_class", errorClass(err)),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
		return nil, err
	}

	done := make(chan PromptOutcome, 1)
	go func() {
		defer clearPrompt()
		res, perr := c.finishPrompt(ctx, req.SessionID, start, waitCall)
		done <- PromptOutcome{Result: res, Err: perr}
	}()
	return done, nil
}

// Prompt runs one session/prompt turn, streaming ordered session/update
// notifications to onUpdate until the turn completes or ctx is cancelled.
func (c *Client) Prompt(ctx context.Context, req PromptRequest, onUpdate UpdateHandler) (PromptResult, error) {
	done, err := c.StartPrompt(ctx, req, onUpdate)
	if err != nil {
		return PromptResult{}, err
	}
	out := <-done
	return out.Result, out.Err
}

func (c *Client) finishPrompt(ctx context.Context, sessionID string, start time.Time, waitCall func() (rpcOutcome, error)) (PromptResult, error) {
	out, err := waitCall()
	if err != nil {
		c.logger.Warn("acpclient: prompt failed",
			slog.String("session_id", sessionID),
			slog.String("error_class", errorClass(err)),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
		return PromptResult{}, err
	}

	if werr := c.waitUpdatesDelivered(ctx, out.seq); werr != nil {
		return PromptResult{}, werr
	}

	var raw struct {
		StopReason string `json:"stopReason"`
		Error      string `json:"error"`
	}
	if len(out.resp.Result) > 0 {
		if uerr := json.Unmarshal(out.resp.Result, &raw); uerr != nil {
			return PromptResult{}, fmt.Errorf("%w: decode session/prompt result: %w", ErrProcess, uerr)
		}
	}
	if raw.StopReason == "error" || raw.Error != "" {
		if k := classifyText(raw.Error); k != nil {
			return PromptResult{StopReason: raw.StopReason}, fmt.Errorf("%w: %s", k, redactSecrets(raw.Error))
		}
		if raw.Error != "" {
			return PromptResult{StopReason: raw.StopReason}, fmt.Errorf("%w: %s", ErrProcess, redactSecrets(raw.Error))
		}
	}

	c.logger.Debug("acpclient: prompt completed",
		slog.String("session_id", sessionID),
		slog.String("stop_reason", raw.StopReason),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
	)
	return PromptResult{StopReason: raw.StopReason}, nil
}

// Cancel sends a best-effort session/cancel notification for sessionID.
func (c *Client) Cancel(sessionID string) error {
	if sessionID == "" {
		return errors.New("acpclient: sessionID is required")
	}
	return c.writeJSON(rpcMessage{
		JSONRPC: "2.0",
		Method:  methodSessionCancel,
		Params:  mustMarshalJSON(map[string]string{"sessionId": sessionID}),
	})
}

// CloseSession sends session/close for sessionID.
func (c *Client) CloseSession(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return errors.New("acpclient: sessionID is required")
	}
	_, err := c.call(ctx, methodSessionClose, map[string]any{
		"sessionId": sessionID,
	}, c.controlTimeout)
	return err
}

// Close cleanly tears down the subprocess and its process group, waiting
// for all reader, dispatcher, and reaper goroutines to exit. Close is
// safe to call multiple times.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		c.closeStdin()

		grace := min(eofCloseGrace, c.stopGrace/4)
		if grace > 0 {
			timer := time.NewTimer(grace)
			select {
			case <-c.procDone:
				timer.Stop()
			case <-timer.C:
				c.procCancel()
			}
		} else {
			c.procCancel()
		}

		<-c.procDone
		<-c.stderrDone
		<-c.readerDone
		<-c.updaterDone
	})
	return nil
}

// Stop terminates the subprocess and its process group now, before the
// stop grace is up, and waits for it to go. It is how a runner ends agy
// when the agent has failed for good, such as on quota exhaustion, so no
// child survives and no further turn reaches the provider. Stop is safe
// to call after Close.
func (c *Client) Stop() error {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		c.closeStdin()
		_ = c.signal(true)
		c.procCancel()
		<-c.procDone
		<-c.stderrDone
		<-c.readerDone
		<-c.updaterDone
	})
	c.drainUpdates()
	return nil
}

// drainUpdates ends the update queue, and waits, for at most eofCloseGrace,
// for the handler already started to return, so a handler that writes the
// agent's stream (as a runner's does) has ended when Stop returns. Without
// it the subprocess's last update could race the caller's next write, such
// as the fallback harness's output, on the same stream.
func (c *Client) drainUpdates() {
	c.updateMu.Lock()
	if !c.updateClosed {
		c.updateClosed = true
		c.updateCond.Broadcast()
	}
	c.updateMu.Unlock()
	select {
	case <-c.updaterDone:
	case <-time.After(eofCloseGrace):
	}
}

func (c *Client) call(ctx context.Context, method string, params any, timeout time.Duration) (rpcOutcome, error) {
	waitCall, err := c.startCall(ctx, method, "", params, timeout)
	if err != nil {
		return rpcOutcome{}, err
	}
	return waitCall()
}

func (c *Client) startCall(ctx context.Context, method, promptSessionID string, params any, timeout time.Duration) (func() (rpcOutcome, error), error) {
	callCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, timeout)
	}

	if err := callCtx.Err(); err != nil {
		cancel()
		return nil, fmt.Errorf("%w: %w", ErrProcess, err)
	}

	id := c.nextID.Add(1)
	idKey := strconv.FormatInt(id, 10)
	ch := make(chan rpcOutcome, 1)

	c.pendingMu.Lock()
	if c.closedErr != nil {
		err := c.closedErr
		c.pendingMu.Unlock()
		cancel()
		return nil, err
	}
	c.pending[idKey] = ch
	c.pendingMu.Unlock()

	msg := rpcMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage(idKey),
		Method:  method,
		Params:  mustMarshalJSON(params),
	}
	if err := c.writeJSON(msg); err != nil {
		cancel()
		c.deletePending(idKey)
		if c.closing.Load() {
			return nil, fmt.Errorf("%w: client closed", ErrProcess)
		}
		// If the process exited just before stdin write, wait briefly for
		// readLoop to finish classifying stderr (e.g. ErrAuth / ErrQuotaExceeded).
		timer := time.NewTimer(stdinCrashGrace)
		select {
		case <-c.readerDone:
			timer.Stop()
			return nil, c.transportErr()
		case <-timer.C:
			return nil, fmt.Errorf("%w: write %s: %w", ErrProcess, method, err)
		}
	}

	return func() (rpcOutcome, error) {
		defer cancel()
		select {
		case out, ok := <-ch:
			if !ok {
				return rpcOutcome{}, c.transportErr()
			}
			if out.err != nil {
				return rpcOutcome{}, out.err
			}
			if out.resp.Error != nil {
				return rpcOutcome{}, newRPCError(out.resp.Error)
			}
			return out, nil
		case <-callCtx.Done():
			c.deletePending(idKey)
			if promptSessionID != "" {
				_ = c.Cancel(promptSessionID)
			}
			return rpcOutcome{}, fmt.Errorf("%w: %w", ErrProcess, callCtx.Err())
		}
	}, nil
}

func (c *Client) deletePending(idKey string) {
	c.pendingMu.Lock()
	delete(c.pending, idKey)
	c.pendingMu.Unlock()
}

func (c *Client) transportErr() error {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	if c.closedErr != nil {
		return c.closedErr
	}
	return fmt.Errorf("%w: transport closed", ErrProcess)
}

func (c *Client) writeJSON(msg rpcMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	data = append(data, '\n')

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.stdinClosed || c.stdin == nil {
		return io.ErrClosedPipe
	}
	_, err = c.stdin.Write(data)
	return err
}

func (c *Client) closeStdin() {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.stdinClosed || c.stdin == nil {
		return
	}
	c.stdinClosed = true
	_ = c.stdin.Close()
}

func (c *Client) readLoop(outR *os.File) {
	defer close(c.readerDone)
	defer func() { _ = outR.Close() }()

	br := bufio.NewReader(outR)
	var readErr error
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg rpcMessage
			if jerr := json.Unmarshal(trimmed, &msg); jerr != nil {
				readErr = fmt.Errorf("%w: invalid json-rpc frame from agent", ErrProcess)
				break
			}
			c.routeMessage(msg)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = fmt.Errorf("%w: read stdout: %w", ErrProcess, err)
			}
			break
		}
	}

	c.finishReader(readErr)
}

func (c *Client) routeMessage(msg rpcMessage) {
	switch {
	case msg.Method != "" && msg.hasID():
		c.handleServerRequest(msg)
	case msg.Method != "":
		c.handleNotification(msg)
	case msg.hasID():
		c.handleResponse(msg)
	}
}

// handleServerRequest enforces fail-closed security on every incoming
// server-to-client RPC so host-side agy can never access host files or
// execute host commands. Non-permission RPCs (fs/*, terminal/*, etc.) are
// always denied; session/request_permission is denied by default unless an
// explicit PermissionHandler approves a single allow_once call.
func (c *Client) handleServerRequest(msg rpcMessage) {
	if msg.Method == methodRequestPermission {
		outcome := c.evaluatePermissionRequest(msg)
		_ = c.writeJSON(rpcMessage{
			JSONRPC: "2.0",
			ID:      msg.ID,
			Result:  mustMarshalJSON(outcome),
		})
		return
	}

	c.deniedRequests.Add(1)
	c.logger.Warn("acpclient: denied server request",
		slog.String("method", redactSecrets(msg.Method)),
	)
	_ = c.writeJSON(rpcMessage{
		JSONRPC: "2.0",
		ID:      msg.ID,
		Error: &rpcWireError{
			Code:    codeMethodNotFound,
			Message: "host capability disabled: method not allowed",
		},
	})
}

func (c *Client) evaluatePermissionRequest(msg rpcMessage) map[string]any {
	var req PermissionRequest
	if len(msg.Params) == 0 || json.Unmarshal(msg.Params, &req) != nil {
		c.deniedRequests.Add(1)
		c.logger.Warn("acpclient: denied permission request",
			slog.String("method", methodRequestPermission),
			slog.String("reason", "invalid_params"),
		)
		return denyPermissionOutcome(msg.Params)
	}
	req.Raw = slices.Clone(msg.Params)

	denyReason := "no_permission_handler"
	if c.opts.PermissionHandler != nil {
		if c.opts.PermissionHandler(req) == PermissionAllowOnce {
			if optionID := selectAllowOnceOption(req.Options); optionID != "" {
				c.allowedRequests.Add(1)
				c.logger.Debug("acpclient: allowed permission request",
					slog.String("method", methodRequestPermission),
					slog.String("session_id", redactSecrets(req.SessionID)),
					slog.String("tool_call_id", redactSecrets(req.ToolCall.ToolCallID)),
					slog.String("tool_name", redactSecrets(req.ToolCall.Name)),
					slog.String("tool_kind", redactSecrets(req.ToolCall.Kind)),
					slog.String("tool_title", redactSecrets(req.ToolCall.Title)),
					slog.String("option_id", redactSecrets(optionID)),
				)
				return map[string]any{
					"outcome": map[string]any{
						"outcome":  "selected",
						"optionId": optionID,
					},
				}
			}
			denyReason = "missing_allow_once"
		} else {
			denyReason = "policy_denied"
		}
	}

	c.deniedRequests.Add(1)
	c.logger.Warn("acpclient: denied permission request",
		slog.String("method", methodRequestPermission),
		slog.String("reason", denyReason),
		slog.String("session_id", redactSecrets(req.SessionID)),
		slog.String("tool_call_id", redactSecrets(req.ToolCall.ToolCallID)),
		slog.String("tool_name", redactSecrets(req.ToolCall.Name)),
		slog.String("tool_kind", redactSecrets(req.ToolCall.Kind)),
		slog.String("tool_title", redactSecrets(req.ToolCall.Title)),
	)
	return denyPermissionOptions(req.Options)
}

func selectAllowOnceOption(options []PermissionOption) string {
	for _, opt := range options {
		if opt.Kind == "allow_once" && opt.OptionID != "" {
			return opt.OptionID
		}
	}
	return ""
}

func denyPermissionOutcome(raw json.RawMessage) map[string]any {
	var p struct {
		Options []PermissionOption `json:"options"`
	}
	if len(raw) > 0 && json.Unmarshal(raw, &p) == nil {
		return denyPermissionOptions(p.Options)
	}
	return cancelledPermissionOutcome()
}

func denyPermissionOptions(options []PermissionOption) map[string]any {
	var hasAllow bool
	var rejectOnce, rejectAlways string
	for _, opt := range options {
		switch opt.Kind {
		case "allow_once", "allow_always":
			hasAllow = true
		case "reject_once":
			if rejectOnce == "" && opt.OptionID != "" {
				rejectOnce = opt.OptionID
			}
		case "reject_always":
			if rejectAlways == "" && opt.OptionID != "" {
				rejectAlways = opt.OptionID
			}
		}
	}
	if chosen := cmp.Or(rejectOnce, rejectAlways); hasAllow && chosen != "" {
		return map[string]any{
			"outcome": map[string]any{
				"outcome":  "selected",
				"optionId": chosen,
			},
		}
	}
	return cancelledPermissionOutcome()
}

func cancelledPermissionOutcome() map[string]any {
	return map[string]any{
		"outcome": map[string]any{
			"outcome": "cancelled",
		},
	}
}

func (c *Client) handleNotification(msg rpcMessage) {
	if msg.Method != methodSessionUpdate {
		c.logger.Debug("acpclient: ignored server notification",
			slog.String("method", msg.Method),
		)
		return
	}
	var p struct {
		SessionID string          `json:"sessionId"`
		RawUpdate json.RawMessage `json:"update"`
	}
	if len(msg.Params) == 0 || json.Unmarshal(msg.Params, &p) != nil || len(p.RawUpdate) == 0 {
		return
	}
	var upd SessionUpdate
	if json.Unmarshal(p.RawUpdate, &upd) != nil {
		return
	}
	upd.SessionID = cmp.Or(upd.SessionID, p.SessionID)
	upd.Raw = slices.Clone(p.RawUpdate)

	c.updateMu.Lock()
	c.readSeq++
	c.updateQueue = append(c.updateQueue, queuedUpdate{seq: c.readSeq, update: upd})
	c.updateCond.Broadcast()
	c.updateMu.Unlock()
}

func (c *Client) handleResponse(msg rpcMessage) {
	c.updateMu.Lock()
	seq := c.readSeq
	c.updateMu.Unlock()

	key := msg.idKey()
	c.pendingMu.Lock()
	ch, ok := c.pending[key]
	if ok {
		delete(c.pending, key)
	}
	c.pendingMu.Unlock()

	if ok {
		ch <- rpcOutcome{resp: msg, seq: seq}
	}
}

func (c *Client) finishReader(readErr error) {
	if !c.closing.Load() {
		// Give the subprocess a brief moment to finish exiting if it closed
		// stdout right before exiting, then terminate the process group.
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-c.procDone:
			timer.Stop()
		case <-timer.C:
			c.procCancel()
		}
	}
	<-c.procDone
	<-c.stderrDone

	fatalErr := c.classifyShutdown(readErr)

	c.pendingMu.Lock()
	c.closedErr = fatalErr
	for k, ch := range c.pending {
		delete(c.pending, k)
		ch <- rpcOutcome{err: fatalErr}
	}
	c.pendingMu.Unlock()

	c.updateMu.Lock()
	c.updateClosed = true
	c.updateCond.Broadcast()
	c.updateMu.Unlock()
}

func (c *Client) classifyShutdown(readErr error) error {
	if c.closing.Load() {
		return fmt.Errorf("%w: client closed", ErrProcess)
	}
	if ctxErr := c.parentCtx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", ErrProcess, ctxErr)
	}
	c.procMu.Lock()
	exitErr := c.exitErr
	c.procMu.Unlock()

	c.stderrMu.Lock()
	stderrTail := string(c.stderrTail)
	c.stderrMu.Unlock()

	if readErr != nil && stderrTail == "" && exitErr == nil {
		return readErr
	}
	return classifyProcessFailure(exitErr, stderrTail)
}

func (c *Client) dispatchUpdates() {
	defer close(c.updaterDone)
	for {
		c.updateMu.Lock()
		for len(c.updateQueue) == 0 && !c.updateClosed {
			c.updateCond.Wait()
		}
		if len(c.updateQueue) == 0 && c.updateClosed {
			c.updateMu.Unlock()
			return
		}
		item := c.updateQueue[0]
		copy(c.updateQueue, c.updateQueue[1:])
		c.updateQueue[len(c.updateQueue)-1] = queuedUpdate{}
		c.updateQueue = c.updateQueue[:len(c.updateQueue)-1]
		if len(c.updateQueue) == 0 {
			c.updateQueue = nil
		}

		var handler UpdateHandler
		if c.activePrompt != nil && (item.update.SessionID == "" || item.update.SessionID == c.activePrompt.sessionID) {
			handler = c.activePrompt.handler
		}
		if handler == nil {
			handler = c.opts.OnUpdate
		}
		c.updateMu.Unlock()

		if handler != nil {
			handler(item.update)
		}

		c.updateMu.Lock()
		c.deliveredSeq = item.seq
		c.updateCond.Broadcast()
		c.updateMu.Unlock()
	}
}

func (c *Client) waitUpdatesDelivered(ctx context.Context, targetSeq uint64) error {
	if targetSeq == 0 {
		return nil
	}
	stopAfter := context.AfterFunc(ctx, func() {
		c.updateMu.Lock()
		c.updateCond.Broadcast()
		c.updateMu.Unlock()
	})
	defer stopAfter()

	c.updateMu.Lock()
	defer c.updateMu.Unlock()
	for c.deliveredSeq < targetSeq && !c.updateClosed {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%w: %w", ErrProcess, err)
		}
		c.updateCond.Wait()
	}
	if c.deliveredSeq < targetSeq {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%w: %w", ErrProcess, err)
		}
	}
	return nil
}

func (c *Client) reap() {
	err := c.cmd.Wait()
	_ = c.signal(true)

	c.procMu.Lock()
	if c.killTimer != nil {
		c.killTimer.Stop()
		c.killTimer = nil
	}
	c.exitErr = err
	c.released = true
	c.procMu.Unlock()

	close(c.procDone)
}

func (c *Client) signal(kill bool) error {
	c.procMu.Lock()
	defer c.procMu.Unlock()
	if c.released {
		return os.ErrProcessDone
	}
	return signalGroup(c.cmd.Process, kill)
}

func (c *Client) scheduleKill() {
	c.procMu.Lock()
	defer c.procMu.Unlock()
	if c.released || c.killTimer != nil {
		return
	}
	c.killTimer = time.AfterFunc(c.stopGrace, func() {
		_ = c.signal(true)
	})
}

func (c *Client) readStderr(errR *os.File) {
	defer close(c.stderrDone)
	defer func() { _ = errR.Close() }()

	buf := make([]byte, 4096)
	for {
		n, err := errR.Read(buf)
		if n > 0 {
			c.appendStderrTail(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

func (c *Client) appendStderrTail(chunk []byte) {
	c.stderrMu.Lock()
	defer c.stderrMu.Unlock()
	if len(chunk) >= maxStderrTail {
		c.stderrTail = slices.Clone(chunk[len(chunk)-maxStderrTail:])
		return
	}
	combined := append(c.stderrTail, chunk...)
	if len(combined) > maxStderrTail {
		combined = slices.Clone(combined[len(combined)-maxStderrTail:])
	}
	c.stderrTail = combined
}

func mustMarshalJSON(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		panic("acpclient: marshal json: " + err.Error())
	}
	return b
}

func errorClass(err error) string {
	switch {
	case errors.Is(err, ErrAuth):
		return "auth"
	case errors.Is(err, ErrQuotaExceeded):
		return "quota"
	case errors.Is(err, ErrProcess):
		return "process"
	default:
		return "rpc"
	}
}

func closeFiles(files ...*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}
