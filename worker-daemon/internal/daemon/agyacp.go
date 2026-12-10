package daemon

// The opt-in agy-acp harness (acp-bridge-gateway, design D1). A job whose
// run names protocol.HarnessAgyACP runs `agy acp` on the worker host, where
// its Antigravity OAuth login lives, while every file and shell tool call
// runs in the job's ephemeral machine: a per-job loopback
// [sandboxmcp.Server] is given to agy as its only MCP server, and the
// server runs each call through [machine.Machine.Exec] in the machine's
// /workspace. The login never reaches the machine: the harness adds no
// mount or env value, and the machine's spec is the one every job gets.
//
// The default in-VM harness is untouched: a run that names no harness runs
// run.command in the machine as before. When agy cannot go on (its
// subscription quota is exhausted, or its login expired), the harness stops
// the subprocess and reports a fallback stop cause, and the attempt goes on
// with the gateway-backed harness in the same machine and workspace over
// the job's sandbox tool server, so no isolation is lost.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/sandboxmcp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

const (
	// SandboxMCPForward is the forward that joins the job's loopback sandbox
	// tool server to the machine, for the fallback harness to call.
	SandboxMCPForward = "sandboxmcp"
	// SandboxMCPGuestPort is that forwarder's guest loopback port.
	SandboxMCPGuestPort = 47804
	// SandboxMCPURLEnv names the sandbox tool server's MCP endpoint in the
	// fallback harness's environment.
	SandboxMCPURLEnv = "WORKER_SANDBOX_MCP_URL"
	// SandboxMCPTokenEnv names its per-job bearer token there.
	SandboxMCPTokenEnv = "WORKER_SANDBOX_MCP_TOKEN"
	// SandboxMCPName is the MCP server name agy acp is given.
	SandboxMCPName = "sandbox"
)

// wantsAgyACP reports whether the job opted into the host-side harness and
// this daemon has it configured. A job that names it on a daemon without
// the block runs its command in the machine, unchanged.
func (j *job) wantsAgyACP() bool {
	return j.offer.Run.Harness == protocol.HarnessAgyACP && j.d.cfg.AgyACP != nil
}

// sandboxToken returns a fresh 256-bit bearer token for one job's tool
// server.
func sandboxToken() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("token: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// inheritedAgyEnv is what the host-side agy inherits of the daemon's
// environment: how to find its programs, its network's resolvers and trust
// store, and its locale. The login is its HOME, set separately, and the job's
// tokens are never here.
var inheritedAgyEnv = []string{"PATH", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR", "LANG", "LC_ALL", "TZ"}

// agyACPEnv is the environment the host-side agy gets: only what a program
// needs to run, PATH included, then the run's variables, the egress proxy for
// its model traffic so the job's egress policy still admits its models, and
// HOME at the login's directory. Nothing else of the daemon's environment
// leaks into it, and it never holds a job or sandbox token.
func (j *job) agyACPEnv(cfg *config.AgyACP) []string {
	run := j.offer.Run.Env
	env := make([]string, 0, len(inheritedAgyEnv)+len(run)+8)
	for _, k := range inheritedAgyEnv {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	keys := make([]string, 0, len(run))
	for k := range run {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		env = append(env, k+"="+run[k])
	}
	if home := cfg.HomeDir; home != "" {
		env = append(env, "HOME="+home)
	} else if home := os.Getenv("HOME"); home != "" {
		env = append(env, "HOME="+home)
	}
	for _, k := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
		env = append(env, k+"="+j.egress.ProxyURL())
	}
	np := strings.Join(append([]string{"127.0.0.1", "localhost"}, j.noProxy...), ",")
	return append(env, "NO_PROXY="+np, "no_proxy="+np)
}

// fallback is why the opt-in harness stopped before the job's work was done
// and the attempt goes on with the gateway-backed harness.
type fallback struct {
	// cause is the report's stop cause: protocol.StopQuotaExceeded or
	// protocol.StopAuthRequired.
	cause string
	// reason is the report's text: the failure, never a credential.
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
// secrets apart from the guest, as fakemachine does, so a test can prove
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
	// feed is the job's input: agy reads it a turn at a time, and the
	// fallback harness reads all of it, as the input agy had.
	feed *stdioFeed
	// fallbackName is the harness the fallback ran: the run's command, as
	// the gateway-backed opencode harness.
	fallbackName string
}

// startAgy starts agy acp on this host. Its client advertises no host
// filesystem or terminal capability and fails every server request closed,
// so its only tools are the sandbox tool server's.
func (s *agySession) startAgy(ctx context.Context) error {
	cfg := s.j.d.cfg.AgyACP
	cli, err := acpclient.Start(ctx, acpclient.Options{
		Binary:     cfg.Binary,
		AppDataDir: cfg.AppDataDir,
		GeminiDir:  cfg.GeminiDir,
		// The subprocess runs on this host, in the daemon's own working
		// directory: the job's workspace is the machine's /workspace, given
		// to the session as its cwd, and no host directory is its work
		// directory.
		Env:           s.j.agyACPEnv(cfg),
		PromptTimeout: time.Duration(cfg.PromptTimeout.Nanoseconds()),
		StopGrace:     time.Duration(cfg.StopGrace.Nanoseconds()),
		ClientInfo:    acpclient.ClientInfo{Name: "worker-daemon", Version: "1"},
		Logger:        s.j.log,
		OnUpdate:      s.updates,
	})
	if err != nil {
		return fmt.Errorf("agy acp: %w", err)
	}
	s.cli = cli
	s.j.log.Info("agy acp started", slog.String("agent", protocol.HarnessAgyACP), slog.Int("pid", cli.PID()),
		slog.String("tool_server", s.srv.URL()), slog.Bool("guest_has_login", false))
	return nil
}

// open performs the ACP handshake and opens the session: cwd is the
// machine's workspace, and the only MCP server is the sandbox tool server.
// It returns the errors that end the harness or the job.
func (s *agySession) open(ctx context.Context) error {
	init, err := s.cli.Initialize(ctx)
	if err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if !init.AgentCapabilities.MCPCapabilities.HTTP {
		return errors.New("agy acp: the agent does not support HTTP MCP servers, which the sandboxed tools need")
	}
	sess, err := s.cli.NewSession(ctx, acpclient.NewSessionOptions{
		CWD: machine.GuestWorkspace,
		MCPServers: []acpclient.MCPServer{{
			Type:    "http",
			Name:    SandboxMCPName,
			URL:     s.srv.URL(),
			Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer " + s.tok}},
		}},
	})
	if err != nil {
		return fmt.Errorf("session: %w", err)
	}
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

// turns runs one ACP turn per input message until the input closes, the
// stream breaks, or agy fails.
func (s *agySession) turns(ctx context.Context, sessionID string) error {
	for {
		text, err := s.feed.next()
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

// updates streams a turn's session updates to the job: a message as the
// agent's standard output, a thought and a tool call as progress on its
// standard error.
func (s *agySession) updates(u acpclient.SessionUpdate) {
	switch u.Kind {
	case "agent_message_chunk":
		if u.Content != nil && u.Content.Text != "" {
			_ = s.conn.WriteFrame(stdio.Stdout, []byte(u.Content.Text))
		}
	case "agent_thought_chunk":
		if u.Content != nil && u.Content.Text != "" {
			_ = s.conn.WriteFrame(stdio.Stderr, progress("thought", u.Content.Text))
		}
	case "tool_call":
		_ = s.conn.WriteFrame(stdio.Stderr, progress("tool call", u.Title))
	case "tool_call_update":
		if u.Status != "" {
			_ = s.conn.WriteFrame(stdio.Stderr, progress("tool call", u.ToolCallID+" "+u.Status))
		}
	}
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

// runAgyACPAgent is runAgentOnce's opt-in branch. It runs the job with the
// host-side agy-acp harness and, on a quota or auth failure, the
// gateway-backed harness in the same machine and workspace; the fallback
// stop cause goes to the report. It returns the exit status the flow's last
// X frame carried and whether the stream broke first.
func (j *job) runAgyACPAgent(ctx context.Context, m machine.Machine, conn *stdio.Conn) (int, bool, error) {
	return j.runAgyACP(ctx, m, conn)
}

// runAgyACP runs the job with the host-side harness. It returns the exit
// status the flow's last frame carried and the error that ends the attempt:
// nil when agy or its fallback carried the job, and any other error when the
// job failed.
func (j *job) runAgyACP(ctx context.Context, m machine.Machine, conn *stdio.Conn) (int, bool, error) {
	defer func() { _ = conn.Close() }()
	srv, token, err := j.startSandboxTools(ctx, m)
	if err != nil {
		j.exit(conn, 1)
		return 1, false, err
	}
	defer func() { _ = srv.Close() }()
	if j.sandbox != nil {
		if err := j.sandbox.set(srv.URL()); err != nil {
			j.exit(conn, 1)
			return 1, false, err
		}
	}
	s := &agySession{j: j, m: m, conn: conn, srv: srv, tok: token, feed: newStdioFeed(ctx, j, conn, m)}
	defer func() {
		if s.cli != nil {
			_ = s.cli.Stop()
		}
	}()

	err = s.startAgy(ctx)
	if err == nil {
		err = s.open(ctx)
	}
	if err == nil {
		j.exit(conn, 0)
		return 0, false, nil
	}
	// agy is stopped before anything else touches the workspace, so no
	// turn of its reaches the provider after the harness has ended.
	if s.cli != nil {
		_ = s.cli.Stop()
	}
	if ctx.Err() != nil {
		j.exit(conn, 1)
		return 1, false, fmt.Errorf("agy acp: %w", context.Cause(ctx))
	}
	fb := fallbackOf(err)
	if fb == nil {
		j.exit(conn, 1)
		return 1, false, err
	}
	j.log.Warn("agy acp stopped: falling back to the gateway-backed harness",
		slog.String("agent", protocol.HarnessAgyACP), slog.String("stop_cause", fb.cause), slog.String("error", err.Error()))
	if ferr := s.runFallback(ctx); ferr != nil {
		j.exit(conn, 1)
		return 1, false, fmt.Errorf("%w; the fallback failed: %w", fb, ferr)
	}
	// runFallback sent the fallback harness's exit; the job goes on to its
	// result and its report, with the fallback's stop cause in both.
	j.stopCause = fb.cause
	j.fallbackHarness = s.fallbackName
	return 0, false, nil
}

// runFallback runs the gateway-backed harness over the job's machine: the
// run's command, its environment and the sandbox tool server's endpoint,
// its input the whole of the job's, since the agent that falls back is not
// the one that read agy's turns, and its output the job's flow. Its
// tool calls reach the same sandboxed tool server the host-side agy used,
// through the forward the machine's spec carries, so the work stays in the
// ephemeral microVM.
func (s *agySession) runFallback(ctx context.Context) error {
	run := s.j.offer.Run
	if run.Command == "" {
		return errNoFallbackCommand
	}
	s.fallbackName = protocol.HarnessOpencode
	// The guest reaches the tool server on its loopback port, which the
	// machine's forward serves. The request's body comes from the input,
	// which the machine may read only as agy has gone, so the server is
	// still its address.
	env := []string{
		SandboxMCPURLEnv + "=" + "http://" + net.JoinHostPort("127.0.0.1", fmt.Sprint(SandboxMCPGuestPort)) + "/mcp",
		SandboxMCPTokenEnv + "=" + s.tok,
	}
	code, err := s.m.Exec(ctx, machine.Exec{
		Argv:    append([]string{run.Command}, run.Args...),
		Env:     append(s.j.agentEnv(s.m), env...),
		Workdir: machine.GuestWorkspace,
		Stdin:   s.feed.input(ctx),
		Stdout:  stdio.Writer{C: s.conn, Type: stdio.Stdout},
		Stderr:  io.MultiWriter(lenient{stdio.Writer{C: s.conn, Type: stdio.Stderr}}),
	})
	if err != nil {
		return err
	}
	s.j.exit(s.conn, code)
	if code != 0 {
		return fmt.Errorf("the fallback harness exited with status %d", code)
	}
	return nil
}

// sandboxForward is the forward that joins the job's loopback sandbox tool
// server to the machine. Its host socket is served before the machine is
// created, so the forward can be in the machine's spec; the loopback URL is
// set once the job starts its tool server over the running machine, and a
// request before then is answered 503, which no harness makes.
type sandboxForward struct{ upstream atomic.Pointer[url.URL] }

// set records the loopback tool server's URL.
func (f *sandboxForward) set(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	f.upstream.Store(u)
	return nil
}

// ServeHTTP forwards one request to the loopback tool server, keeping only
// its path and query: the machine's requests cannot name another host.
func (f *sandboxForward) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u := f.upstream.Load()
	if u == nil {
		http.Error(w, "the sandbox tool server is not running", http.StatusServiceUnavailable)
		return
	}
	rp := &httputil.ReverseProxy{Rewrite: func(pr *httputil.ProxyRequest) {
		pr.Out.URL.Scheme = u.Scheme
		pr.Out.URL.Host = u.Host
		pr.Out.URL.Path = u.Path
		pr.Out.Host = u.Host
	}}
	rp.ServeHTTP(w, r)
}

// exit sends the exit status, the flow's last frame.
func (j *job) exit(c *stdio.Conn, code int) {
	if err := c.WriteFrame(stdio.Exit, stdio.ExitPayload(code)); err != nil {
		j.log.Warn("the exit did not reach the stdio flow", slog.String("error", err.Error()))
	}
}

// stdioFeed is one ordered read of the job's stdio flow: it answers the
// control plane's files requests on the way, and hands on the stdin frames'
// payloads as the agent's input, in the order they came. The host-side
// harness reads it a message at a time; the fallback harness reads the rest
// as its standard input, so no frame is read twice.
type stdioFeed struct {
	j      *job
	m      machine.Machine
	conn   *stdio.Conn
	mu     sync.Mutex
	frames []fedFrame
	// eof is set when the control plane closed the input (C), or the
	// stream broke.
	eof bool
	err error
	// started is once the reader runs.
	started sync.Once
	// all is every stdin frame's bytes, in order, for the fallback harness
	// to read as its whole input.
	all []byte

	wake chan struct{}
}

// fedFrame is one element of the agent's input: a stdin frame's bytes, and
// its text, which is empty for a frame that is not text (such as a binary
// payload), and so starts no turn.
type fedFrame struct {
	raw  []byte
	text string
}

func newStdioFeed(ctx context.Context, j *job, conn *stdio.Conn, m machine.Machine) *stdioFeed {
	f := &stdioFeed{j: j, m: m, conn: conn, wake: make(chan struct{}, 1)}
	f.started.Do(func() { go f.read(ctx) })
	return f
}

// read reads the flow once, in order.
func (f *stdioFeed) read(ctx context.Context) {
	defer f.signal()
	for {
		typ, payload, err := f.conn.ReadFrame()
		if err != nil {
			f.finish(err)
			return
		}
		switch typ {
		case stdio.SortieFilesRequest:
			if f.conn.Files() {
				go func() { _ = f.conn.WriteFrame(stdio.SortieFiles, f.j.sortieFiles(ctx, f.m)) }()
			}
		case stdio.Stdin:
			f.push(fedFrame{raw: payload, text: stdinText(payload)})
		case stdio.StdinClosed:
			f.finish(nil)
			return
		}
	}
}

func (f *stdioFeed) push(fr fedFrame) {
	f.mu.Lock()
	f.frames = append(f.frames, fr)
	f.all = append(f.all, fr.raw...)
	f.mu.Unlock()
	f.signal()
}

// input returns the whole input, as one reader, in the bytes it came in.
// It waits for the input to close, as a fallback harness started from
// [job.runAgyACP] runs while the reader is still reading: the input that
// ends a turn is no turn's first line to the agent that replaced agy.
func (f *stdioFeed) input(ctx context.Context) io.Reader {
	for !f.finished() {
		select {
		case <-f.wake:
		case <-ctx.Done():
			f.mu.Lock()
			defer f.mu.Unlock()
			return bytes.NewReader(f.all)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.NewReader(f.all)
}

// finished reports whether the input closed, or the stream broke.
func (f *stdioFeed) finished() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.eof || f.err != nil
}

func (f *stdioFeed) finish(err error) {
	f.mu.Lock()
	f.eof = true
	if err != nil {
		f.err = err
	}
	f.mu.Unlock()
	f.signal()
}

func (f *stdioFeed) signal() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// next returns the next message's text: the next stdin frame that is text.
// It returns io.EOF at the close of the input and the end of the stream.
func (f *stdioFeed) next() (string, error) {
	for {
		f.mu.Lock()
		for len(f.frames) == 0 && !f.eof {
			f.mu.Unlock()
			<-f.wake
			f.mu.Lock()
		}
		if len(f.frames) > 0 {
			fr := f.frames[0]
			f.frames = f.frames[1:]
			f.mu.Unlock()
			if fr.text != "" {
				return fr.text, nil
			}
			continue
		}
		err := f.err
		f.mu.Unlock()
		if err != nil {
			return "", err
		}
		return "", io.EOF
	}
}

// stdinText is a stdin frame's text, or "" when it is not utf-8 text or
// holds a NUL.
func stdinText(payload []byte) string {
	s := strings.ToValidUTF8(string(payload), "")
	if strings.ContainsRune(s, 0) {
		return ""
	}
	return s
}

// errNoFallbackCommand is a job that opted into the harness but names no
// fallback command.
var errNoFallbackCommand = errors.New("the run names no command to fall back to")
