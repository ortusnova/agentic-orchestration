package daemon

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
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

const sortieToolGuestPort = "47800"

type acpBridgeState struct {
	active           bool
	initSent         bool
	initParams       json.RawMessage
	sessionSent      bool
	newSessionParams json.RawMessage
	agySessionID     string
	replayOffset     int
}

type fedLine struct {
	raw        []byte
	start, end int
	err        error
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func (m rpcEnvelope) hasID() bool {
	s := strings.TrimSpace(string(m.ID))
	return s != "" && s != "null"
}

// runACPBridge serves Sortie's ACP JSON-RPC 2.0 protocol (`agent.kind:
// agent-client-protocol` via `sortie stdio-bridge`) over stdio against the
// host-side `agy acp` process while confining every workspace/shell tool to
// `sandboxmcp` inside the ephemeral microVM.
func (s *agySession) runACPBridge(ctx context.Context, init acpclient.InitializeResult) error {
	s.bridgeMu.Lock()
	s.bridge.active = true
	s.bridgeMu.Unlock()

	readerCtx, stopReader := context.WithCancel(ctx)
	defer stopReader()
	linesCh := make(chan fedLine, 8)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer close(linesCh)
		for {
			raw, start, end, err := s.feed.nextJSONLine(readerCtx)
			fl := fedLine{raw: raw, start: start, end: end, err: err}
			select {
			case linesCh <- fl:
			case <-readerCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer func() {
		stopReader()
		<-readerDone
	}()

	var deferred []fedLine
	for {
		var fl fedLine
		var ok bool
		if len(deferred) > 0 {
			fl = deferred[0]
			deferred = deferred[1:]
		} else {
			select {
			case fl, ok = <-linesCh:
				if !ok {
					return nil
				}
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		if fl.err != nil {
			if errors.Is(fl.err, io.EOF) {
				s.j.log.Info("agy acp bridge: input closed", slog.String("agent", protocol.HarnessAgyACP))
				return nil
			}
			return fl.err
		}

		var msg rpcEnvelope
		if err := json.Unmarshal(fl.raw, &msg); err != nil || msg.Method == "" {
			if msg.hasID() {
				if werr := s.writeRPCError(msg.ID, -32700, "invalid json-rpc request"); werr != nil {
					return werr
				}
			}
			s.setReplayOffset(fl.end)
			continue
		}

		switch msg.Method {
		case "initialize":
			if err := s.handleBridgeInitialize(msg, init, fl.end); err != nil {
				return err
			}
		case "session/new":
			if err := s.handleBridgeNewSession(ctx, init, msg, fl.end); err != nil {
				return err
			}
		case "session/set_model":
			if err := s.handleBridgeSetModel(ctx, msg, fl.end); err != nil {
				return err
			}
		case "session/set_config_option":
			if err := s.handleBridgeSetConfigOption(ctx, msg, fl.end); err != nil {
				return err
			}
		case "session/prompt":
			if err := s.handleBridgePrompt(ctx, msg, fl.end, linesCh, &deferred); err != nil {
				return err
			}
		case "session/close", "session/delete":
			if err := s.handleBridgeCloseSession(ctx, msg, fl.end); err != nil {
				return err
			}
		default:
			if msg.hasID() {
				if err := s.writeRPCError(msg.ID, -32601, "method not found"); err != nil {
					return err
				}
			}
			s.setReplayOffset(fl.end)
		}
	}
}

func (s *agySession) setReplayOffset(offset int) {
	s.bridgeMu.Lock()
	s.bridge.replayOffset = offset
	s.bridgeMu.Unlock()
}

func (s *agySession) writeRPCError(id json.RawMessage, code int, msg string) error {
	return s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": code, "message": msg},
	})
}

func (s *agySession) handleBridgeInitialize(msg rpcEnvelope, init acpclient.InitializeResult, end int) error {
	res := map[string]any{
		"protocolVersion": init.ProtocolVersion,
		"agentCapabilities": map[string]any{
			"loadSession": false,
			"promptCapabilities": map[string]any{
				"image":           init.AgentCapabilities.PromptCapabilities.Image,
				"audio":           init.AgentCapabilities.PromptCapabilities.Audio,
				"embeddedContext": init.AgentCapabilities.PromptCapabilities.EmbeddedContext,
			},
			"mcpCapabilities": map[string]any{
				"http": init.AgentCapabilities.MCPCapabilities.HTTP,
				"sse":  init.AgentCapabilities.MCPCapabilities.SSE,
			},
		},
		"agentInfo":   init.AgentInfo,
		"authMethods": init.AuthMethods,
	}
	if err := s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": res}); err != nil {
		return err
	}
	s.bridgeMu.Lock()
	s.bridge.initSent = true
	s.bridge.initParams = slices.Clone(msg.Params)
	s.bridge.replayOffset = end
	s.bridgeMu.Unlock()
	return nil
}

func (s *agySession) handleBridgeNewSession(ctx context.Context, init acpclient.InitializeResult, msg rpcEnvelope, end int) error {
	var params struct {
		CWD        string            `json:"cwd"`
		MCPServers []json.RawMessage `json:"mcpServers"`
	}
	if len(msg.Params) > 0 {
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, "invalid session/new params")
			}
			return fmt.Errorf("bridge session/new params: %w", err)
		}
	}

	mcpServers, err := s.rewriteIncomingMCPServers(ctx, params.MCPServers)
	if err != nil {
		return err
	}

	sessOpts := acpclient.NewSessionOptions{
		CWD:        machine.GuestWorkspace,
		MCPServers: mcpServers,
	}
	if init.SupportsSystemPromptAppend() {
		sessOpts.SystemPromptAppend = workspaceSystemPromptAppend(mcpServers)
	}
	sess, err := s.cli.NewSession(ctx, sessOpts)
	if err != nil {
		if fallbackOf(err) == nil && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32603, "session/new failed")
		}
		return fmt.Errorf("session: %w", err)
	}
	s.setPermissionScope(sess.SessionID, mcpServers)

	model := ""
	if sess.Models != nil {
		model = sess.Models.CurrentModelID
	}
	if want := s.j.d.cfg.AgyACP.Model; want != "" {
		if err := s.cli.SetModel(ctx, sess.SessionID, want); err != nil {
			if fallbackOf(err) == nil && ctx.Err() == nil && msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, fmt.Sprintf("unknown or unavailable model %q", want))
			}
			return fmt.Errorf("model %q: %w", want, err)
		}
		model = want
		if sess.Models != nil {
			sess.Models.CurrentModelID = want
		}
		for i := range sess.ConfigOptions {
			if sess.ConfigOptions[i].ID == "model" || sess.ConfigOptions[i].Category == "model" {
				sess.ConfigOptions[i].CurrentValue = want
			}
		}
	}

	res := map[string]any{"sessionId": sess.SessionID}
	if sess.Models != nil {
		res["models"] = sess.Models
	}
	if sess.Modes != nil {
		res["modes"] = sess.Modes
	}
	if len(sess.ConfigOptions) > 0 {
		res["configOptions"] = sess.ConfigOptions
	}

	if err := s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": res}); err != nil {
		return err
	}
	s.bridgeMu.Lock()
	s.bridge.sessionSent = true
	s.bridge.agySessionID = sess.SessionID
	s.bridge.newSessionParams = slices.Clone(msg.Params)
	s.bridge.replayOffset = end
	s.bridgeMu.Unlock()

	s.j.log.Info("agy acp session open", slog.String("agent", protocol.HarnessAgyACP), slog.String("session_id", sess.SessionID),
		slog.String("model", model), slog.String("cwd", machine.GuestWorkspace))
	return nil
}

func (s *agySession) handleBridgeSetModel(ctx context.Context, msg rpcEnvelope, end int) error {
	var p struct {
		SessionID string `json:"sessionId"`
		ModelID   string `json:"modelId"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil || p.ModelID == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "invalid set_model params")
		}
		return errors.New("bridge: invalid session/set_model params")
	}
	sid := cmp.Or(s.activeSessionID(), p.SessionID)
	if err := s.cli.SetModel(ctx, sid, p.ModelID); err != nil {
		if fallbackOf(err) == nil && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "set_model failed")
		}
		return fmt.Errorf("model %q: %w", p.ModelID, err)
	}
	if err := s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}}); err != nil {
		return err
	}
	s.setReplayOffset(end)
	return nil
}

func (s *agySession) handleBridgeSetConfigOption(ctx context.Context, msg rpcEnvelope, end int) error {
	var p struct {
		SessionID string `json:"sessionId"`
		ConfigID  string `json:"configId"`
		Value     string `json:"value"`
	}
	if err := json.Unmarshal(msg.Params, &p); err != nil || p.ConfigID == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "invalid set_config_option params")
		}
		return errors.New("bridge: invalid session/set_config_option params")
	}
	sid := cmp.Or(s.activeSessionID(), p.SessionID)
	opts, err := s.cli.SetConfigOption(ctx, sid, p.ConfigID, p.Value)
	if err != nil {
		if fallbackOf(err) == nil && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32602, "set_config_option failed")
		}
		return fmt.Errorf("set_config_option %q: %w", p.ConfigID, err)
	}
	if err := s.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      msg.ID,
		"result":  map[string]any{"configOptions": opts},
	}); err != nil {
		return err
	}
	s.setReplayOffset(end)
	return nil
}

func (s *agySession) handleBridgeCloseSession(ctx context.Context, msg rpcEnvelope, end int) error {
	if sid := s.activeSessionID(); sid != "" {
		if err := s.cli.CloseSession(ctx, sid); err != nil {
			if fallbackOf(err) != nil {
				return err
			}
			// Fall through with empty result only if client already closed/process ending.
		}
	}
	if msg.hasID() {
		if err := s.writeRPC(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}}); err != nil {
			return err
		}
	}
	s.setReplayOffset(end)
	return nil
}

func (s *agySession) activeSessionID() string {
	s.bridgeMu.Lock()
	defer s.bridgeMu.Unlock()
	return s.bridge.agySessionID
}

func (s *agySession) handleBridgePrompt(ctx context.Context, msg rpcEnvelope, end int, linesCh <-chan fedLine, deferred *[]fedLine) error {
	sid := s.activeSessionID()
	if sid == "" {
		if msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32600, "no active session")
		}
		return errors.New("bridge: session/prompt before session/new")
	}
	var p struct {
		Prompt []acpclient.ContentBlock `json:"prompt"`
		Text   string                   `json:"text"`
	}
	if len(msg.Params) > 0 {
		if err := json.Unmarshal(msg.Params, &p); err != nil {
			if msg.hasID() {
				_ = s.writeRPCError(msg.ID, -32602, "invalid session/prompt params")
			}
			return fmt.Errorf("bridge session/prompt params: %w", err)
		}
	}
	req := acpclient.PromptRequest{SessionID: sid, Prompt: p.Prompt, Text: p.Text}

	done, err := s.cli.StartPrompt(ctx, req, s.updates)
	if err != nil {
		if fallbackOf(err) == nil && !s.feed.isBroken() && ctx.Err() == nil && msg.hasID() {
			_ = s.writeRPCError(msg.ID, -32603, "turn failed")
		}
		return fmt.Errorf("turn: %w", err)
	}

	latestEnd := end
	activeLines := linesCh
	for {
		select {
		case out := <-done:
			if out.Err != nil {
				if fallbackOf(out.Err) == nil && !s.feed.isBroken() && ctx.Err() == nil && msg.hasID() {
					_ = s.writeRPCError(msg.ID, -32603, "turn failed")
				}
				return fmt.Errorf("turn: %w", out.Err)
			}
			stopReason := cmp.Or(out.Result.StopReason, "end_turn")
			if err := s.writeRPC(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": stopReason},
			}); err != nil {
				return err
			}
			s.setReplayOffset(latestEnd)
			s.j.log.Info("agy acp: turn ended", slog.String("agent", protocol.HarnessAgyACP), slog.String("stop_reason", stopReason))
			return nil

		case fl, ok := <-activeLines:
			if !ok {
				activeLines = nil
				continue
			}
			if fl.err != nil {
				if errors.Is(fl.err, io.EOF) {
					// Input closed cleanly while waiting for Prompt's response; wait for it,
					// keeping EOF queued after any deferred pipelined requests.
					*deferred = append(*deferred, fl)
					activeLines = nil
					continue
				}
				_ = s.cli.Cancel(sid)
				return fl.err
			}
			var sub rpcEnvelope
			if json.Unmarshal(fl.raw, &sub) == nil && sub.Method == "session/cancel" {
				_ = s.cli.Cancel(sid)
				if len(*deferred) == 0 {
					latestEnd = fl.end
				}
				continue
			}
			// Queue pipelined requests/notifications in order until this turn settles.
			*deferred = append(*deferred, fl)

		case <-ctx.Done():
			_ = s.cli.Cancel(sid)
			return context.Cause(ctx)
		}
	}
}

// rewriteIncomingMCPServers always attaches our sandboxmcp server and translates
// any Sortie guest-loopback MCP endpoint (`127.0.0.1:47800` or `:47802`) to a
// temporary host loopback relay backed by `flows.MCP` so host-side `agy acp`
// reaches Sortie tools seamlessly.
func (s *agySession) rewriteIncomingMCPServers(ctx context.Context, raw []json.RawMessage) ([]acpclient.MCPServer, error) {
	out := []acpclient.MCPServer{{
		Type:    "http",
		Name:    SandboxMCPName,
		URL:     s.srv.URL(),
		Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer " + s.tok}},
	}}
	for _, entry := range raw {
		var srv acpclient.MCPServer
		if err := json.Unmarshal(entry, &srv); err != nil {
			continue
		}
		if srv.Type != "" && srv.Type != "http" {
			continue
		}
		if srv.Name == "" || srv.Name == SandboxMCPName || srv.URL == "" {
			continue
		}
		u, err := url.Parse(srv.URL)
		if err != nil {
			continue
		}
		if isGuestLoopbackMCP(u) {
			if s.j.flows == nil {
				continue
			}
			if _, ok := s.j.flows.Flows[protocol.FlowMCP]; !ok {
				continue
			}
			baseURL, err := s.ensureMCPRelay(ctx)
			if err != nil {
				return nil, fmt.Errorf("mcp relay: %w", err)
			}
			path := cmp.Or(u.Path, "/mcp")
			relayURL := baseURL + path
			if u.RawQuery != "" {
				relayURL += "?" + u.RawQuery
			}
			out = append(out, acpclient.MCPServer{
				Type: "http",
				Name: srv.Name,
				URL:  relayURL,
			})
			continue
		}
		if u.Scheme == "http" || u.Scheme == "https" {
			srv.Type = "http"
			out = append(out, srv)
		}
	}
	return out, nil
}

func isGuestLoopbackMCP(u *url.URL) bool {
	if u.Scheme != "http" {
		return false
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" {
		return false
	}
	port := u.Port()
	return port == sortieToolGuestPort || port == fmt.Sprint(MCPGuestPort)
}

func (s *agySession) ensureMCPRelay(ctx context.Context) (string, error) {
	if s.mcpRelayURL != "" {
		return s.mcpRelayURL, nil
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	srv := &http.Server{
		Handler:           &flows.MCP{Job: s.j.flows},
		ReadHeaderTimeout: 30 * time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	s.mcpRelay = srv
	s.mcpRelayURL = "http://" + ln.Addr().String()
	return s.mcpRelayURL, nil
}

// runACPFallback runs the gateway-backed in-VM harness (`run.Command`) speaking
// ACP JSON-RPC 2.0: if `initialize` and/or `session/new` already answered
// upstream while running host `agy acp`, it transparently replays them to the
// fallback agent without duplicating responses on Sortie's stdout, translates
// `sessionId` both ways, and streams subsequent turns and `session/update`s.
func (s *agySession) runACPFallback(ctx context.Context, bridge acpBridgeState) (int, bool, error) {
	run := s.j.offer.Run
	agentCtx, stopAgent := context.WithCancel(ctx)
	defer stopAgent()

	stdin, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()

	var stderr bytes.Buffer
	type execResult struct {
		code int
		err  error
	}
	execDone := make(chan execResult, 1)
	go func() {
		code, err := s.m.Exec(agentCtx, machine.Exec{
			Argv:    append([]string{run.Command}, run.Args...),
			Env:     s.j.agentEnv(s.m),
			Workdir: machine.GuestWorkspace,
			Stdin:   stdin,
			Stdout:  stdoutW,
			Stderr:  io.MultiWriter(&limited{w: &stderr, n: 64 << 10}, lenient{stdio.Writer{C: s.conn, Type: stdio.Stderr}}),
		})
		_ = stdoutW.Close()
		_ = stdin.Close()
		execDone <- execResult{code: code, err: err}
	}()

	br := bufio.NewReader(stdoutR)
	waitFallback := func(wantID string) (json.RawMessage, error) {
		for {
			line, rerr := br.ReadBytes('\n')
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				var resp struct {
					ID     json.RawMessage `json:"id"`
					Result json.RawMessage `json:"result"`
					Error  any             `json:"error"`
				}
				if json.Unmarshal(trimmed, &resp) == nil {
					if id := strings.TrimSpace(string(resp.ID)); id == `"`+wantID+`"` || id == wantID {
						if resp.Error != nil {
							return nil, fmt.Errorf("fallback %s failed: %s", wantID, trimmed)
						}
						return resp.Result, nil
					}
				}
			}
			if rerr != nil {
				return nil, fmt.Errorf("fallback exited before answering %s: %w", wantID, rerr)
			}
		}
	}

	watchCtx, stopWatch := context.WithCancel(agentCtx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-s.feed.done:
			if s.feed.isBroken() {
				stopAgent()
			}
		case <-watchCtx.Done():
		}
	}()

	var fallbackSessionID string
	var prepErr error
	if bridge.initSent {
		initParams := bridge.initParams
		if len(initParams) == 0 {
			initParams = json.RawMessage(`{}`)
		}
		if prepErr = writeRPCLine(stdinW, "__wd_init", "initialize", initParams); prepErr == nil {
			_, prepErr = waitFallback("__wd_init")
		}
	}
	if prepErr == nil && bridge.sessionSent {
		newParams := bridge.newSessionParams
		if len(newParams) == 0 {
			newParams = json.RawMessage(`{}`)
		}
		if prepErr = writeRPCLine(stdinW, "__wd_new", "session/new", newParams); prepErr == nil {
			var rawRes json.RawMessage
			rawRes, prepErr = waitFallback("__wd_new")
			if prepErr == nil {
				var sessRes struct {
					SessionID string `json:"sessionId"`
				}
				if uerr := json.Unmarshal(rawRes, &sessRes); uerr != nil || sessRes.SessionID == "" {
					prepErr = errors.New("fallback session/new returned no sessionId")
				} else {
					fallbackSessionID = sessRes.SessionID
				}
			}
		}
	}
	stopWatch()
	<-watchDone

	if prepErr != nil {
		stopAgent()
		_ = stdinW.Close()
		<-execDone
		_ = stdoutR.Close()
		if s.feed.isBroken() && ctx.Err() == nil {
			return -1, true, nil
		}
		return 1, false, prepErr
	}

	// Stream all buffered + live lines past replayOffset, translating sessionId.
	stdinDone := make(chan struct{})
	go func() {
		defer close(stdinDone)
		var buf []byte
		emitLine := func(line []byte) bool {
			if bridge.agySessionID != "" && fallbackSessionID != "" {
				line = rewriteSessionIDLine(line, bridge.agySessionID, fallbackSessionID)
			}
			_, werr := stdinW.Write(line)
			return werr == nil
		}
		broken := s.feed.pumpFallback(agentCtx, bridge.replayOffset, func(chunk []byte) bool {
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
		if !broken && len(buf) > 0 {
			_ = emitLine(buf)
		}
		if broken {
			stopAgent()
			_ = stdinW.CloseWithError(errStreamBroken)
			return
		}
		_ = stdinW.Close()
	}()

	stdoutDone := make(chan struct{})
	go func() {
		defer close(stdoutDone)
		for {
			line, rerr := br.ReadBytes('\n')
			if len(line) > 0 {
				out := line
				if bridge.agySessionID != "" && fallbackSessionID != "" {
					out = rewriteSessionIDLine(line, fallbackSessionID, bridge.agySessionID)
				}
				_ = s.writeStdout(out)
			}
			if rerr != nil {
				return
			}
		}
	}()

	res := <-execDone
	<-stdoutDone
	_ = stdoutR.Close()
	stopAgent()
	<-stdinDone

	if s.feed.isBroken() && ctx.Err() == nil {
		return -1, true, nil
	}
	if res.err != nil {
		return 1, false, res.err
	}
	if res.code != 0 {
		if stderr.Len() > 0 {
			s.j.log.Info("fallback agent standard error", slog.String("tail", tailString(stderr.String(), 2048)))
		}
		return res.code, false, fmt.Errorf("the fallback harness exited with status %d", res.code)
	}
	return 0, false, nil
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
	b = append(b, '\n')
	_, err = w.Write(b)
	return err
}

// rewriteSessionIDLine replaces exact `params.sessionId == fromID` with
// `toID` while preserving numeric JSON tokens cleanly via UseNumber().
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
