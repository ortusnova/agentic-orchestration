package daemon

// The opt-in agy-acp harness (acp-bridge-gateway, design D1). A job whose
// run names protocol.HarnessAgyACP runs `agy acp` on the worker host, where
// its Antigravity OAuth login lives, while every file and shell tool call
// runs in the job's ephemeral machine: a per-job loopback
// [sandboxmcp.Server] is given to agy as its only workspace tool server, and
// the server runs each call through [machine.Machine.Exec] in the machine's
// /workspace. The login never reaches the machine: the harness adds no
// mount or env value, and the machine's spec is identical to normal jobs.
//
// The default in-VM harness is untouched: a run that names no harness runs
// run.command in the machine as before. When agy cannot continue (its
// subscription quota is exhausted, or its login expired), the harness stops
// the subprocess immediately, closes the host sandbox tool server (whose
// bearer token never enters the microVM), records the stop cause, and runs
// the fallback run.command inside the ephemeral microVM.

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/sandboxmcp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

const (
	// SandboxMCPName is the MCP server name agy acp is given.
	SandboxMCPName = "sandbox"

	// acpInitTimeout bounds the initial handshake with host-side agy acp
	// (including cold startup of the Antigravity language server).
	acpInitTimeout = 60 * time.Second

	// maxACPBridgeLineBytes bounds one incoming ACP JSON-RPC line on stdio,
	// matching Sortie's 10 MiB clientProtocolMaxLineBytes bound.
	maxACPBridgeLineBytes = 10 << 20
)

// wantsAgyACP reports whether the job opted into the host-side harness
// explicitly (run.harness == "agy-acp") or via worker default
// (agy_acp.default == true when run.harness == "") while this daemon has
// agy_acp configured.
func (j *job) wantsAgyACP() bool {
	return j.d.cfg.AgyACP != nil &&
		(j.offer.Run.Harness == protocol.HarnessAgyACP ||
			(j.offer.Run.Harness == "" && j.d.cfg.AgyACP.Default))
}

// sandboxToken returns a fresh 256-bit bearer token for one job's tool
// server. It never leaves the host.
func sandboxToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("token: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// inheritedAgyEnv is the minimal host runtime environment inherited by
// host-side `agy acp`. Guest variables (`j.offer.Run.Env`) and guest egress
// forwarders are never passed into host `agy acp` so untrusted job offers
// cannot inject proxy overrides, API keys, or loader preloads into host
// execution.
var inheritedAgyEnv = []string{
	"PATH",
	"TMPDIR",
	"SSL_CERT_FILE",
	"SSL_CERT_DIR",
	"LANG",
	"LC_ALL",
	"TZ",
	"HTTPS_PROXY",
	"HTTP_PROXY",
	"https_proxy",
	"http_proxy",
}

// agyACPEnv constructs the host-side environment for `agy acp`: safe OS
// runtime variables from the worker host, HOME pointing to the Antigravity
// login directory, and NO_PROXY ensuring loopback addresses (including
// sandboxmcp) always bypass any host proxy.
func (j *job) agyACPEnv(cfg *config.AgyACP) []string {
	env := make([]string, 0, len(inheritedAgyEnv)+4)
	for _, k := range inheritedAgyEnv {
		if v := os.Getenv(k); v != "" {
			env = append(env, k+"="+v)
		}
	}
	if home := cfg.HomeDir; home != "" {
		env = append(env, "HOME="+home)
	} else if home := os.Getenv("HOME"); home != "" {
		env = append(env, "HOME="+home)
	}
	np := mergeNoProxy(os.Getenv("NO_PROXY"), os.Getenv("no_proxy"))
	return append(env, "NO_PROXY="+np, "no_proxy="+np)
}

func mergeNoProxy(existing ...string) string {
	seen := map[string]bool{}
	var out []string
	add := func(entry string) {
		entry = strings.TrimSpace(entry)
		if entry == "" || seen[entry] {
			return
		}
		seen[entry] = true
		out = append(out, entry)
	}
	add("127.0.0.1")
	add("localhost")
	add("::1")
	for _, list := range existing {
		for item := range strings.SplitSeq(list, ",") {
			add(item)
		}
	}
	return strings.Join(out, ",")
}

// fallback is why the opt-in harness stopped before the job's work was done
// and the attempt goes on with the gateway-backed harness.
type fallback struct {
	cause  string
	reason string
}

func (f *fallback) Error() string { return f.reason }

// fallbackOf classifies an agy failure: quota exhaustion and an expired
// login are fallback stop causes; anything else fails the job.
func fallbackOf(err error) *fallback {
	switch {
	case errors.Is(err, acpclient.ErrQuotaExceeded):
		return &fallback{cause: protocol.StopQuotaExceeded, reason: "agy acp: quota exhausted: " + err.Error()}
	case errors.Is(err, acpclient.ErrAuth):
		return &fallback{cause: protocol.StopAuthRequired, reason: "agy acp: authentication failed: " + err.Error()}
	}
	return nil
}

// startSandboxTools starts the job's loopback tool server over m, with a
// fresh token, and records the token with a backend that keeps host-side
// secrets apart from the guest (as fakemachine does), so tests can prove
// the machine never holds it.
func (j *job) startSandboxTools(ctx context.Context, m machine.Machine) (*sandboxmcp.Server, string, error) {
	token, err := sandboxToken()
	if err != nil {
		return nil, "", err
	}
	srv, err := sandboxmcp.Start(ctx, sandboxmcp.Options{
		Machine: m,
		Token:   token,
		Logf: func(format string, args ...any) {
			j.log.Warn("sandbox tool server: a tool call was refused", slog.String("detail", fmt.Sprintf(format, args...)), slog.String("agent", protocol.HarnessAgyACP))
		},
	})
	if err != nil {
		return nil, "", fmt.Errorf("sandbox tool server: %w", err)
	}
	if rec, ok := any(j.d.backend).(interface{ RecordSandboxToken(string, string) }); ok {
		rec.RecordSandboxToken(m.Name(), token)
	}
	return srv, token, nil
}

// agySession is one attempt's use of the host-side harness.
type agySession struct {
	j    *job
	m    machine.Machine
	conn *stdio.Conn
	srv  *sandboxmcp.Server
	tok  string
	cli  *acpclient.Client
	feed *stdioFeed

	workDir     string
	mcpRelay    *http.Server
	mcpRelayURL string

	stdoutMu sync.Mutex

	bridgeMu sync.Mutex
	bridge   acpBridgeState

	permMu            sync.RWMutex
	permSessionID     string
	allowedMCPServers map[string]struct{}
}

// startAgy starts agy acp on this host with `--sandbox`,
// `--include-default-customizations=false`, `--disable-telemetry`, and an
// isolated empty job workdir. Its client advertises no host filesystem or
// terminal capability, refuses every non-permission server RPC fail-closed,
// and permits session/request_permission (allow_once only) strictly for
// declared session MCP servers.
func (s *agySession) startAgy(ctx context.Context) error {
	cfg := s.j.d.cfg.AgyACP
	cli, err := acpclient.Start(ctx, acpclient.Options{
		Binary:            cfg.Binary,
		AppDataDir:        cfg.AppDataDir,
		GeminiDir:         cfg.GeminiDir,
		Sandbox:           true,
		WorkDir:           s.workDir,
		Env:               s.j.agyACPEnv(cfg),
		RequestTimeout:    acpInitTimeout,
		PromptTimeout:     time.Duration(cfg.PromptTimeout.Nanoseconds()),
		StopGrace:         time.Duration(cfg.StopGrace.Nanoseconds()),
		ClientInfo:        acpclient.ClientInfo{Name: "worker-daemon", Version: "1"},
		Logger:            s.j.log,
		OnUpdate:          s.updates,
		PermissionHandler: s.evaluatePermission,
	})
	if err != nil {
		return fmt.Errorf("agy acp: %w", err)
	}
	s.cli = cli
	s.j.log.Info("agy acp started", slog.String("agent", protocol.HarnessAgyACP), slog.Int("pid", cli.PID()),
		slog.String("tool_server", s.srv.URL()), slog.Bool("guest_has_login", false))
	return nil
}

func (s *agySession) stopAgy() {
	if s.cli != nil {
		_ = s.cli.Stop()
	}
}

func (s *agySession) closeMCP() {
	if s.mcpRelay != nil {
		_ = s.mcpRelay.Close()
		s.mcpRelay = nil
		s.mcpRelayURL = ""
	}
}

// run performs the host-side ACP handshake, sniffs whether stdio carries
// Sortie's ACP JSON-RPC protocol or plain-text turns, and drives the session.
func (s *agySession) run(ctx context.Context) error {
	init, err := s.cli.Initialize(ctx)
	if err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if !init.AgentCapabilities.MCPCapabilities.HTTP {
		return errors.New("agy acp: the agent does not support HTTP MCP servers, which the sandboxed tools need")
	}
	mode, err := s.feed.peekMode(ctx)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if mode == inputModeACP {
		return s.runACPBridge(ctx, init)
	}
	return s.runPlainText(ctx, init)
}

func (s *agySession) runPlainText(ctx context.Context, init acpclient.InitializeResult) error {
	mcpServers := []acpclient.MCPServer{{
		Type:    "http",
		Name:    SandboxMCPName,
		URL:     s.srv.URL(),
		Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer " + s.tok}},
	}}
	sessOpts := acpclient.NewSessionOptions{
		CWD:        machine.GuestWorkspace,
		MCPServers: mcpServers,
	}
	if init.SupportsSystemPromptAppend() {
		sessOpts.SystemPromptAppend = workspaceSystemPromptAppend(mcpServers)
	}
	sess, err := s.cli.NewSession(ctx, sessOpts)
	if err != nil {
		return fmt.Errorf("session: %w", err)
	}
	s.setPermissionScope(sess.SessionID, mcpServers)
	model := ""
	if sess.Models != nil {
		model = sess.Models.CurrentModelID
	}
	if want := s.j.d.cfg.AgyACP.Model; want != "" {
		if err := s.cli.SetModel(ctx, sess.SessionID, want); err != nil {
			return fmt.Errorf("model %q: %w", want, err)
		}
		model = want
	}
	s.j.log.Info("agy acp session open", slog.String("agent", protocol.HarnessAgyACP), slog.String("session_id", sess.SessionID),
		slog.String("model", model), slog.String("cwd", machine.GuestWorkspace))
	return s.turns(ctx, sess.SessionID)
}

func (s *agySession) setPermissionScope(sessionID string, servers []acpclient.MCPServer) {
	allowed := make(map[string]struct{}, len(servers))
	for _, srv := range servers {
		if srv.Name != "" {
			allowed[srv.Name] = struct{}{}
		}
	}
	s.permMu.Lock()
	s.permSessionID = sessionID
	s.allowedMCPServers = allowed
	s.permMu.Unlock()
}

// evaluatePermission enforces strict fail-closed allowlisting on incoming
// session/request_permission RPCs: only `call_mcp_tool` invocations targeting
// a declared MCP server of the active session (with an allow_once option) are
// permitted. Host built-in tools (run_command, read_file, write_file,
// edit_file, search_web, etc.), spoofed fields, and undeclared servers are
// always denied.
func (s *agySession) evaluatePermission(req acpclient.PermissionRequest) acpclient.PermissionDecision {
	if req.ToolCall.Name != "call_mcp_tool" ||
		req.ToolCall.Kind != "execute" ||
		len(req.ToolCall.Locations) != 0 {
		return acpclient.PermissionDeny
	}

	serverName, toolName, rawCanon, ok := parseMCPToolInput(req.ToolCall.RawInput)
	if !ok {
		return acpclient.PermissionDeny
	}
	if trimmedArgs := bytes.TrimSpace(req.ToolCall.Args); len(trimmedArgs) > 0 && !bytes.Equal(trimmedArgs, []byte("null")) {
		argServer, argTool, argCanon, argOK := parseMCPToolInput(trimmedArgs)
		if !argOK || argServer != serverName || argTool != toolName || argCanon != rawCanon {
			return acpclient.PermissionDeny
		}
	}

	s.permMu.RLock()
	activeSession := s.permSessionID
	_, serverAllowed := s.allowedMCPServers[serverName]
	s.permMu.RUnlock()

	if activeSession == "" || req.SessionID != activeSession || !serverAllowed {
		return acpclient.PermissionDeny
	}
	if serverName == SandboxMCPName && !sandboxmcp.IsKnownTool(toolName) {
		return acpclient.PermissionDeny
	}
	if !hasAllowOnceOption(req.Options) {
		return acpclient.PermissionDeny
	}
	return acpclient.PermissionAllowOnce
}

func parseMCPToolInput(raw json.RawMessage) (string, string, string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", "", "", false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || len(fields) == 0 {
		return "", "", "", false
	}
	for k := range fields {
		switch k {
		case "ServerName", "ToolName", "Arguments":
		default:
			return "", "", "", false
		}
	}
	rawServer, hasServer := fields["ServerName"]
	rawTool, hasTool := fields["ToolName"]
	if !hasServer || !hasTool {
		return "", "", "", false
	}
	var serverName, toolName string
	if json.Unmarshal(rawServer, &serverName) != nil || !validMCPIdentifier(serverName, false) {
		return "", "", "", false
	}
	if json.Unmarshal(rawTool, &toolName) != nil || !validMCPIdentifier(toolName, true) {
		return "", "", "", false
	}
	canonArgs, ok := canonicalMCPArguments(fields["Arguments"])
	if !ok {
		return "", "", "", false
	}
	return serverName, toolName, canonArgs, true
}

func validMCPIdentifier(s string, allowSlash bool) bool {
	if s == "" || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || r == '\\' {
			return false
		}
		if !allowSlash && r == '/' {
			return false
		}
	}
	return true
}

func canonicalMCPArguments(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "{}", true
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return "", false
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return "", false
	}
	canon, err := json.Marshal(obj)
	if err != nil {
		return "", false
	}
	return string(canon), true
}

func hasAllowOnceOption(options []acpclient.PermissionOption) bool {
	for _, opt := range options {
		if opt.Kind == "allow_once" && opt.OptionID != "" {
			return true
		}
	}
	return false
}

func workspaceSystemPromptAppend(servers []acpclient.MCPServer) string {
	var extra []string
	for _, srv := range servers {
		if srv.Name != "" && srv.Name != SandboxMCPName {
			extra = append(extra, srv.Name)
		}
	}
	msg := "WORKSPACE EXECUTION POLICY: The job workspace at " + machine.GuestWorkspace +
		" lives inside an isolated microVM, NOT on this host filesystem. " +
		"For ALL workspace file reads, writes, edits, directory listings, and shell commands, " +
		"you MUST call the `" + SandboxMCPName + "` MCP server via `call_mcp_tool` " +
		"(`ServerName: \"" + SandboxMCPName + "\"`, tools: `read_file`, `write_file`, `edit_file`, `list_files`, `run_command`). " +
		"NEVER use built-in `read_file`, `write_file`, `edit_file`, or `run_command` on repository paths or workspace commands — they target the host machine and are blocked."
	if len(extra) > 0 {
		msg += " For control-plane tools on declared MCP servers (" + strings.Join(extra, ", ") + "), also invoke them via `call_mcp_tool` with their exact `ServerName`."
	}
	return msg
}

// turns runs one ACP turn per plain-text input message until input closes
// cleanly, the stream breaks, or agy fails.
func (s *agySession) turns(ctx context.Context, sessionID string) error {
	for {
		text, err := s.feed.nextFrame(ctx)
		if errors.Is(err, io.EOF) {
			s.j.log.Info("agy acp: input closed", slog.String("agent", protocol.HarnessAgyACP))
			return nil
		}
		if err != nil {
			return fmt.Errorf("input: %w", err)
		}
		res, err := s.cli.Prompt(ctx, acpclient.PromptRequest{SessionID: sessionID, Text: text}, s.updates)
		if err != nil {
			return fmt.Errorf("turn: %w", err)
		}
		s.j.log.Info("agy acp: turn ended", slog.String("agent", protocol.HarnessAgyACP), slog.String("stop_reason", res.StopReason))
	}
}

// updates routes session updates according to the active stdio mode:
// plain text streams chunks/progress, while ACP bridge forwards raw
// JSON-RPC session/update notifications.
func (s *agySession) updates(u acpclient.SessionUpdate) {
	s.bridgeMu.Lock()
	active := s.bridge.active
	sessionSent := s.bridge.sessionSent
	sessionID := s.bridge.agySessionID
	s.bridgeMu.Unlock()

	if active {
		if !sessionSent || len(u.Raw) == 0 {
			return
		}
		sid := cmp.Or(u.SessionID, sessionID)
		_ = s.writeRPC(map[string]any{
			"jsonrpc": "2.0",
			"method":  "session/update",
			"params": map[string]any{
				"sessionId": sid,
				"update":    u.Raw,
			},
		})
		return
	}

	switch u.Kind {
	case "agent_message_chunk":
		if u.Content != nil && u.Content.Text != "" {
			_ = s.writeStdout([]byte(u.Content.Text))
		}
	case "agent_thought_chunk":
		if u.Content != nil && u.Content.Text != "" {
			s.writeStderr(progress("thought", u.Content.Text))
		}
	case "tool_call":
		s.writeStderr(progress("tool call", u.Title))
	case "tool_call_update":
		if u.Status != "" {
			s.writeStderr(progress("tool call", u.ToolCallID+" "+u.Status))
		}
	}
}

func (s *agySession) writeStdout(p []byte) error {
	s.stdoutMu.Lock()
	defer s.stdoutMu.Unlock()
	_, err := (stdio.Writer{C: s.conn, Type: stdio.Stdout}).Write(p)
	return err
}

func (s *agySession) writeStderr(p []byte) {
	_, _ = (stdio.Writer{C: s.conn, Type: stdio.Stderr}).Write(p)
}

func (s *agySession) writeRPC(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return s.writeStdout(b)
}

// progress renders one line of an agent's progress, without control
// characters and bounded.
func progress(kind, detail string) []byte {
	detail = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, detail)
	detail = strings.TrimSpace(detail)
	if len(detail) > 200 {
		detail = detail[:200] + "..."
	}
	if detail == "" {
		return []byte(kind + "\n")
	}
	return []byte(kind + ": " + detail + "\n")
}

// runAgyACPAgent is runAgentOnce's opt-in branch.
func (j *job) runAgyACPAgent(ctx context.Context, m machine.Machine, conn *stdio.Conn) (int, bool, error) {
	return j.runAgyACP(ctx, m, conn)
}

// runAgyACP runs the job with the host-side harness and handles cancellation,
// broken streams (for Sortie restart recovery), and quota/auth fallback.
func (j *job) runAgyACP(ctx context.Context, m machine.Machine, conn *stdio.Conn) (int, bool, error) {
	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)

	feed := newStdioFeed(runCtx, j, conn, m, func() { cancelRun(errStreamBroken) })
	// Wait for feed.read after closing conn so no reader outlives runAgyACP.
	defer feed.wait()
	defer func() { _ = conn.Close() }()

	workDir := filepath.Join(j.d.JobDir(j.id(), j.attempt()), "agy-work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		if ctx.Err() == nil {
			j.exit(conn, 1)
		}
		return 1, false, fmt.Errorf("agy acp workdir: %w", err)
	}

	srv, token, err := j.startSandboxTools(runCtx, m)
	if err != nil {
		if ctx.Err() == nil {
			j.exit(conn, 1)
		}
		return 1, false, err
	}
	defer func() { _ = srv.Close() }()

	s := &agySession{j: j, m: m, conn: conn, srv: srv, tok: token, feed: feed, workDir: workDir}
	defer s.closeMCP()
	defer s.stopAgy()

	err = s.startAgy(runCtx)
	if err == nil {
		err = s.run(runCtx)
	}
	// Stop host agy and auxiliary host listeners before touching anything else.
	s.stopAgy()
	s.closeMCP()

	if err == nil {
		if (feed.isBroken() || errors.Is(context.Cause(runCtx), errStreamBroken)) && ctx.Err() == nil {
			return -1, true, nil
		}
		if ctx.Err() == nil {
			j.exit(conn, 0)
		}
		return 0, false, nil
	}

	if errors.Is(err, errStreamBroken) || errors.Is(context.Cause(runCtx), errStreamBroken) || (feed.isBroken() && ctx.Err() == nil) {
		return -1, true, nil
	}
	if ctx.Err() != nil {
		return 1, false, fmt.Errorf("agy acp: %w", context.Cause(ctx))
	}

	fb := fallbackOf(err)
	if fb == nil {
		j.exit(conn, 1)
		return 1, false, err
	}

	// Preserve stopCause on every fallback outcome (even if run.Command == ""
	// or the fallback harness fails) and close sandboxmcp before guest exec
	// so the host tool server and bearer token never outlive host agy.
	j.stopCause = fb.cause
	_ = srv.Close()

	j.log.Warn("agy acp stopped: falling back to the gateway-backed harness",
		slog.String("agent", protocol.HarnessAgyACP), slog.String("stop_cause", fb.cause), slog.String("error", err.Error()))

	code, broken, ferr := s.runFallback(ctx)
	if broken {
		return -1, true, nil
	}
	if ctx.Err() != nil {
		return 1, false, fmt.Errorf("%w: %w", fb, context.Cause(ctx))
	}
	if ferr != nil {
		if code == 0 {
			code = 1
		}
		j.exit(conn, code)
		return code, false, fmt.Errorf("%w; the fallback failed: %w", fb, ferr)
	}
	j.exit(conn, 0)
	return 0, false, nil
}

// runFallback runs the gateway-backed harness strictly inside the job's
// ephemeral microVM with normal guest environment and NO sandboxmcp token.
func (s *agySession) runFallback(ctx context.Context) (int, bool, error) {
	run := s.j.offer.Run
	if run.Command == "" {
		return 1, false, errNoFallbackCommand
	}
	s.j.fallbackHarness = protocol.HarnessOpencode

	s.bridgeMu.Lock()
	bridge := s.bridge
	s.bridgeMu.Unlock()

	if bridge.active {
		return s.runACPFallback(ctx, bridge)
	}
	return s.runPlainFallback(ctx)
}

func (s *agySession) runPlainFallback(ctx context.Context) (int, bool, error) {
	run := s.j.offer.Run
	agentCtx, stopAgent := context.WithCancel(ctx)
	defer stopAgent()

	stdin, stdinW := io.Pipe()
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		broken := s.feed.pumpFallback(agentCtx, 0, func(chunk []byte) bool {
			_, werr := stdinW.Write(chunk)
			return werr == nil
		})
		if broken {
			stopAgent()
			_ = stdinW.CloseWithError(errStreamBroken)
			return
		}
		_ = stdinW.Close()
	}()

	var stderr bytes.Buffer
	code, err := s.m.Exec(agentCtx, machine.Exec{
		Argv:    append([]string{run.Command}, run.Args...),
		Env:     s.j.agentEnv(s.m),
		Workdir: machine.GuestWorkspace,
		Stdin:   stdin,
		Stdout:  stdio.Writer{C: s.conn, Type: stdio.Stdout},
		Stderr:  io.MultiWriter(&limited{w: &stderr, n: 64 << 10}, lenient{stdio.Writer{C: s.conn, Type: stdio.Stderr}}),
	})
	_ = stdin.Close()
	stopAgent()
	<-pumpDone

	if s.feed.isBroken() && ctx.Err() == nil {
		return -1, true, nil
	}
	if err != nil {
		return 1, false, err
	}
	if code != 0 {
		if stderr.Len() > 0 {
			s.j.log.Info("fallback agent standard error", slog.String("tail", tailString(stderr.String(), 2048)))
		}
		return code, false, fmt.Errorf("the fallback harness exited with status %d", code)
	}
	return 0, false, nil
}

// exit sends the exit status, the flow's last frame.
func (j *job) exit(c *stdio.Conn, code int) {
	if err := c.WriteFrame(stdio.Exit, stdio.ExitPayload(code)); err != nil {
		j.log.Warn("the exit did not reach the stdio flow", slog.String("error", err.Error()))
	}
}

var (
	errStreamBroken      = errors.New("stdio stream broke before input closed")
	errNoFallbackCommand = errors.New("the run names no command to fall back to")
)

type inputMode int

const (
	inputModePlain inputMode = iota + 1
	inputModeACP
)

type fedFrame struct {
	raw  []byte
	text string
}

// stdioFeed reads one ordered stream of the job's stdio flow, safely
// supporting both plain-text turn frames and newline-delimited ACP JSON-RPC
// 2.0 messages, coalescing 1 MiB frames, handling sortie-stdio/2 S/F requests,
// distinguishing explicit StdinClosed from broken connections, and cancelling
// cleanly with ctx.
type stdioFeed struct {
	j        *job
	m        machine.Machine
	conn     *stdio.Conn
	onBroken func()

	done    chan struct{}
	filesWG sync.WaitGroup

	mu            sync.Mutex
	changed       chan struct{}
	frames        []fedFrame
	pendingChunk  []byte
	all           []byte
	lineOffset    int
	closedCleanly bool
	err           error
}

func newStdioFeed(ctx context.Context, j *job, conn *stdio.Conn, m machine.Machine, onBroken func()) *stdioFeed {
	f := &stdioFeed{
		j:        j,
		m:        m,
		conn:     conn,
		onBroken: onBroken,
		done:     make(chan struct{}),
		changed:  make(chan struct{}),
	}
	go f.read(ctx)
	return f
}

func (f *stdioFeed) wait() {
	<-f.done
}

func (f *stdioFeed) notifyLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *stdioFeed) read(ctx context.Context) {
	readCtx, stopRead := context.WithCancel(ctx)
	defer func() {
		stopRead()
		f.filesWG.Wait()
		close(f.done)
	}()
	for {
		typ, payload, err := f.conn.ReadFrame()
		if err != nil {
			f.mu.Lock()
			f.flushPendingLocked()
			f.err = err
			f.notifyLocked()
			f.mu.Unlock()
			if f.onBroken != nil && readCtx.Err() == nil {
				f.onBroken()
			}
			return
		}
		switch typ {
		case stdio.SortieFilesRequest:
			if f.conn.Files() {
				f.filesWG.Go(func() {
					_ = f.conn.WriteFrame(stdio.SortieFiles, f.j.sortieFiles(readCtx, f.m))
				})
			}
		case stdio.Stdin:
			f.push(payload)
		case stdio.StdinClosed:
			f.mu.Lock()
			f.flushPendingLocked()
			f.closedCleanly = true
			f.notifyLocked()
			f.mu.Unlock()
			return
		default:
			f.mu.Lock()
			f.flushPendingLocked()
			f.closedCleanly = true
			f.err = fmt.Errorf("unexpected stdio frame type %q from the control plane", typ)
			f.notifyLocked()
			f.mu.Unlock()
			return
		}
	}
}

func (f *stdioFeed) push(payload []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.all = append(f.all, payload...)
	if len(payload) == stdio.MaxPayload {
		// stdio.Writer splits writes > 1 MiB across consecutive MaxPayload
		// frames; coalesce them before emitting one coherent message.
		f.pendingChunk = append(f.pendingChunk, payload...)
		f.notifyLocked()
		return
	}
	var combined []byte
	if len(f.pendingChunk) > 0 {
		combined = append(f.pendingChunk, payload...)
		f.pendingChunk = nil
	} else {
		combined = payload
	}
	f.frames = append(f.frames, fedFrame{raw: combined, text: stdinText(combined)})
	f.notifyLocked()
}

func (f *stdioFeed) flushPendingLocked() {
	if len(f.pendingChunk) == 0 {
		return
	}
	b := f.pendingChunk
	f.pendingChunk = nil
	f.frames = append(f.frames, fedFrame{raw: b, text: stdinText(b)})
}

func (f *stdioFeed) isBroken() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.closedCleanly && f.err != nil
}

// peekMode waits until enough input (or EOF) arrives to tell whether the
// caller speaks ACP JSON-RPC 2.0 (`initialize`) or plain-text prompts. It
// leaves all buffered bytes intact for whichever reader takes over.
func (f *stdioFeed) peekMode(ctx context.Context) (inputMode, error) {
	for {
		f.mu.Lock()
		ch := f.changed
		trimmed := bytes.TrimLeft(f.all, " \t\r\n")
		closedCleanly := f.closedCleanly
		readErr := f.err
		f.mu.Unlock()

		if len(trimmed) > 0 {
			if trimmed[0] != '{' {
				return inputModePlain, nil
			}
			if line, _, ok := bytes.Cut(trimmed, []byte{'\n'}); ok {
				if isACPInitializeLine(line) {
					return inputModeACP, nil
				}
				return inputModePlain, nil
			}
			if closedCleanly {
				if isACPInitializeLine(trimmed) {
					return inputModeACP, nil
				}
				return inputModePlain, nil
			}
		}

		if closedCleanly {
			if readErr != nil {
				return inputModePlain, readErr
			}
			return inputModePlain, io.EOF
		}
		if readErr != nil {
			return inputModePlain, errStreamBroken
		}

		select {
		case <-ch:
		case <-ctx.Done():
			return inputModePlain, context.Cause(ctx)
		}
	}
}

func isACPInitializeLine(line []byte) bool {
	var head struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
	}
	if json.Unmarshal(bytes.TrimSpace(line), &head) != nil {
		return false
	}
	id := strings.TrimSpace(string(head.ID))
	return head.JSONRPC == "2.0" && head.Method == "initialize" && id != "" && id != "null"
}

// nextFrame pops the next coherent plain-text message, respecting ctx.
func (f *stdioFeed) nextFrame(ctx context.Context) (string, error) {
	for {
		f.mu.Lock()
		if len(f.frames) > 0 {
			fr := f.frames[0]
			f.frames = f.frames[1:]
			f.mu.Unlock()
			if fr.text != "" {
				return fr.text, nil
			}
			continue
		}
		closedCleanly := f.closedCleanly
		readErr := f.err
		ch := f.changed
		f.mu.Unlock()

		if closedCleanly {
			if readErr != nil {
				return "", readErr
			}
			return "", io.EOF
		}
		if readErr != nil {
			return "", errStreamBroken
		}

		select {
		case <-ch:
		case <-ctx.Done():
			return "", context.Cause(ctx)
		}
	}
}

// nextJSONLine reads the next newline-delimited JSON-RPC line from f.all,
// returning the trimmed line plus its [startOffset, endOffset] span in f.all.
func (f *stdioFeed) nextJSONLine(ctx context.Context) ([]byte, int, int, error) {
	for {
		f.mu.Lock()
		ch := f.changed
		buf := f.all[f.lineOffset:]
		if nl := bytes.IndexByte(buf, '\n'); nl >= 0 {
			if nl > maxACPBridgeLineBytes {
				f.mu.Unlock()
				return nil, 0, 0, fmt.Errorf("acp line exceeds %d bytes", maxACPBridgeLineBytes)
			}
			start := f.lineOffset
			end := start + nl + 1
			line := slices.Clone(bytes.TrimSpace(buf[:nl]))
			f.lineOffset = end
			f.mu.Unlock()
			if len(line) == 0 {
				continue
			}
			return line, start, end, nil
		}
		if len(buf) > maxACPBridgeLineBytes {
			f.mu.Unlock()
			return nil, 0, 0, fmt.Errorf("acp line exceeds %d bytes", maxACPBridgeLineBytes)
		}
		closedCleanly := f.closedCleanly
		readErr := f.err
		if closedCleanly && len(bytes.TrimSpace(buf)) > 0 {
			start := f.lineOffset
			end := len(f.all)
			line := slices.Clone(bytes.TrimSpace(buf))
			f.lineOffset = end
			f.mu.Unlock()
			return line, start, end, nil
		}
		f.mu.Unlock()

		if closedCleanly {
			if readErr != nil {
				return nil, 0, 0, readErr
			}
			return nil, 0, 0, io.EOF
		}
		if readErr != nil {
			return nil, 0, 0, errStreamBroken
		}

		select {
		case <-ch:
		case <-ctx.Done():
			return nil, 0, 0, context.Cause(ctx)
		}
	}
}

// pumpFallback streams all incoming bytes from f.all[startOffset:] sequentially
// to emit, continuing live until explicit StdinClosed, stream break, or ctx.
// It returns true if the stdio stream broke before StdinClosed.
func (f *stdioFeed) pumpFallback(ctx context.Context, startOffset int, emit func([]byte) bool) bool {
	offset := startOffset
	for {
		f.mu.Lock()
		ch := f.changed
		var chunk []byte
		if offset < len(f.all) {
			chunk = slices.Clone(f.all[offset:])
			offset = len(f.all)
		}
		closedCleanly := f.closedCleanly
		readErr := f.err
		f.mu.Unlock()

		if len(chunk) > 0 {
			if !emit(chunk) {
				return false
			}
			continue
		}
		if closedCleanly {
			return false
		}
		if readErr != nil {
			return true
		}

		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
}

// stdinText is a stdin frame's text, or "" when it holds a NUL.
func stdinText(payload []byte) string {
	s := strings.ToValidUTF8(string(payload), "")
	if strings.ContainsRune(s, 0) {
		return ""
	}
	return s
}
