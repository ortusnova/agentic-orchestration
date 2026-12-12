package acpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const fakeAgyEnv = "ACPCLIENT_FAKE_AGY_MODE"

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeAgyEnv); mode != "" {
		os.Exit(runFakeAgy(mode))
	}
	os.Exit(m.Run())
}

func fakeAgyOptions(t *testing.T, mode string, extraEnv ...string) Options {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	env := append([]string{
		"PATH=" + os.Getenv("PATH"),
		fakeAgyEnv + "=" + mode,
	}, extraEnv...)
	return Options{
		Binary:         exe,
		WorkDir:        t.TempDir(),
		Env:            env,
		RequestTimeout: 5 * time.Second,
		PromptTimeout:  5 * time.Second,
		StopGrace:      500 * time.Millisecond,
	}
}

func runFakeAgy(mode string) int {
	// Verify mandatory isolation flags were passed.
	wantFlags := []string{
		"acp",
		"--stdio",
		"--process-per-session",
		"--include-default-customizations=false",
		"--disable-telemetry",
	}
	for _, f := range wantFlags {
		if !slices.Contains(os.Args[1:], f) {
			fmt.Fprintf(os.Stderr, "missing required flag %s in %v\n", f, os.Args[1:])
			return 2
		}
	}

	if mode == "crash_auth" {
		fmt.Fprintln(os.Stderr, "401 Unauthorized: Bearer ya29.super-secret-oauth-token expired")
		return 1
	}
	if mode == "crash_quota" {
		fmt.Fprintln(os.Stderr, "RESOURCE_EXHAUSTED: 429 quota exceeded for subscription")
		return 1
	}

	if pidFile := os.Getenv("FAKE_CHILD_PID_FILE"); pidFile != "" {
		cmd := exec.Command("sleep", "60")
		if err := cmd.Start(); err == nil {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
		}
	}

	var writeMu sync.Mutex
	send := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		writeMu.Lock()
		_, _ = os.Stdout.Write(b)
		writeMu.Unlock()
	}

	br := bufio.NewReader(os.Stdin)
	var serverReqID int64 = 1000
	pendingServer := map[string]chan rpcMessage{}
	var pendingMu sync.Mutex

	callClient := func(method string, params any) rpcMessage {
		serverReqID++
		id := strconv.FormatInt(serverReqID, 10)
		ch := make(chan rpcMessage, 1)
		pendingMu.Lock()
		pendingServer[id] = ch
		pendingMu.Unlock()
		send(map[string]any{
			"jsonrpc": "2.0",
			"id":      serverReqID,
			"method":  method,
			"params":  params,
		})
		return <-ch
	}

	handle := func(msg rpcMessage) {
		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "fake-agy", "version": "1.0"},
					"agentCapabilities": map[string]any{
						"loadSession":     false,
						"mcpCapabilities": map[string]any{"http": true, "sse": false},
						"_meta": map[string]any{
							"antigravity": map[string]any{
								"systemPrompt": map[string]any{"append": true},
							},
						},
					},
				},
			})
		case "session/new":
			var p map[string]any
			_ = json.Unmarshal(msg.Params, &p)
			if outFile := os.Getenv("FAKE_NEW_SESSION_FILE"); outFile != "" {
				_ = os.WriteFile(outFile, msg.Params, 0o600)
			}
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"sessionId": "sess-1",
					"models": map[string]any{
						"currentModelId": "default-model",
						"availableModels": []map[string]any{
							{"modelId": "default-model", "name": "Default"},
							{"modelId": "gemini-2.5-pro", "name": "Pro"},
						},
					},
				},
			})
		case "session/set_model":
			if mode == "fallback_config_option" {
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   map[string]any{"code": -32601, "message": "method not found"},
				})
				return
			}
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		case "session/set_config_option":
			var p struct {
				ConfigID string `json:"configId"`
				Value    string `json:"value"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"configOptions": []map[string]any{{
						"id":           p.ConfigID,
						"name":         "Model",
						"category":     "model",
						"type":         "select",
						"currentValue": p.Value,
					}},
				},
			})
		case "session/prompt":
			switch mode {
			case "rpc_quota":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   map[string]any{"code": 429, "message": "RESOURCE_EXHAUSTED: Bearer secret-tok-123"},
				})
				return
			case "rpc_auth":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   map[string]any{"code": 401, "message": "unauthenticated: access_token=ya29.secret"},
				})
				return
			case "host_rpc_and_perm":
				// First try forbidden host fs/read_text_file RPC.
				fsResp := callClient("fs/read_text_file", map[string]any{"path": "/etc/passwd"})
				termResp := callClient("terminal/create", map[string]any{"command": "id"})
				permAllowed := callClient("session/request_permission", map[string]any{
					"sessionId": "sess-1",
					"toolCall": map[string]any{
						"toolCallId": "tc-1",
						"name":       "call_mcp_tool",
						"kind":       "execute",
						"rawInput":   map[string]any{"ServerName": "sandbox", "ToolName": "read_file", "Arguments": map[string]any{"path": "README.md"}},
					},
					"options": []map[string]any{
						{"optionId": "allow-1", "kind": "allow_once"},
						{"optionId": "reject-1", "kind": "reject_once"},
					},
				})
				permDenied := callClient("session/request_permission", map[string]any{
					"sessionId": "sess-1",
					"toolCall": map[string]any{
						"toolCallId": "tc-2",
						"name":       "run_command",
						"kind":       "execute",
					},
					"options": []map[string]any{
						{"optionId": "allow-2", "kind": "allow_once"},
						{"optionId": "reject-2", "kind": "reject_once"},
					},
				})
				summary, _ := json.Marshal(map[string]any{
					"fs_error":     fsResp.Error != nil,
					"term_error":   termResp.Error != nil,
					"perm_allowed": permAllowed.Result,
					"perm_denied":  permDenied.Result,
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "sess-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": string(summary)},
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
				return
			}
			send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "hello "},
					},
				},
			})
			send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "world"},
					},
				},
			})
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": "end_turn"},
			})
		case "session/close":
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}

	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg rpcMessage
			if json.Unmarshal(trimmed, &msg) == nil {
				if msg.Method == "" && msg.hasID() {
					pendingMu.Lock()
					ch := pendingServer[msg.idKey()]
					delete(pendingServer, msg.idKey())
					pendingMu.Unlock()
					if ch != nil {
						ch <- msg
					}
				} else {
					go handle(msg)
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0
			}
			return 1
		}
	}
}

func TestClientLifecycleAndSetModelFallback(t *testing.T) {
	newSessFile := filepath.Join(t.TempDir(), "new_session.json")
	var logBuf bytes.Buffer
	opts := fakeAgyOptions(t, "fallback_config_option", "FAKE_NEW_SESSION_FILE="+newSessFile)
	opts.Logger = slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx := context.Background()
	cli, err := Start(ctx, opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = cli.Close() }()

	init, err := cli.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !init.AgentCapabilities.MCPCapabilities.HTTP || !init.SupportsSystemPromptAppend() {
		t.Fatalf("unexpected capabilities: %+v", init.AgentCapabilities)
	}

	sess, err := cli.NewSession(ctx, NewSessionOptions{
		CWD:                "/workspace",
		SystemPromptAppend: "USE SANDBOX ONLY",
		MCPServers:         []MCPServer{{Name: "sandbox", URL: "http://127.0.0.1:9999/mcp"}},
	})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	rawNew, err := os.ReadFile(newSessFile)
	if err != nil {
		t.Fatalf("read recorded session/new: %v", err)
	}
	if !strings.Contains(string(rawNew), "USE SANDBOX ONLY") {
		t.Fatalf("expected _meta.antigravity.systemPrompt.append in session/new, got %s", rawNew)
	}

	if err := cli.SetModel(ctx, sess.SessionID, "gemini-2.5-pro"); err != nil {
		t.Fatalf("SetModel fallback: %v", err)
	}

	var got strings.Builder
	res, err := cli.Prompt(ctx, PromptRequest{SessionID: sess.SessionID, Text: "SUPER_SECRET_PROMPT_TEXT"}, func(u SessionUpdate) {
		if u.Content != nil {
			got.WriteString(u.Content.Text)
		}
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" || got.String() != "hello world" {
		t.Fatalf("prompt result = %+v text = %q", res, got.String())
	}
	if strings.Contains(logBuf.String(), "SUPER_SECRET_PROMPT_TEXT") || strings.Contains(logBuf.String(), "hello world") {
		t.Fatalf("logs leaked prompt or completion text: %s", logBuf.String())
	}
	if err := cli.CloseSession(ctx, sess.SessionID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
}

func TestClientFailClosedServerRPCAndPermissions(t *testing.T) {
	opts := fakeAgyOptions(t, "host_rpc_and_perm")
	opts.PermissionHandler = func(req PermissionRequest) PermissionDecision {
		if req.ToolCall.Name == "call_mcp_tool" {
			return PermissionAllowOnce
		}
		return PermissionDeny
	}
	ctx := context.Background()
	cli, err := Start(ctx, opts)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = cli.Close() }()

	if _, err := cli.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	sess, err := cli.NewSession(ctx, NewSessionOptions{CWD: "/workspace"})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	var payload string
	if _, err := cli.Prompt(ctx, PromptRequest{SessionID: sess.SessionID, Text: "test"}, func(u SessionUpdate) {
		if u.Content != nil {
			payload += u.Content.Text
		}
	}); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	var got struct {
		FSError     bool `json:"fs_error"`
		TermError   bool `json:"term_error"`
		PermAllowed struct {
			Outcome struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		} `json:"perm_allowed"`
		PermDenied struct {
			Outcome struct {
				Outcome  string `json:"outcome"`
				OptionID string `json:"optionId"`
			} `json:"outcome"`
		} `json:"perm_denied"`
	}
	if err := json.Unmarshal([]byte(payload), &got); err != nil {
		t.Fatalf("unmarshal payload %q: %v", payload, err)
	}
	if !got.FSError || !got.TermError {
		t.Fatalf("expected fs/* and terminal/* to be denied, got %+v", got)
	}
	if got.PermAllowed.Outcome.OptionID != "allow-1" {
		t.Fatalf("expected allow-1, got %+v", got.PermAllowed)
	}
	if got.PermDenied.Outcome.OptionID != "reject-2" {
		t.Fatalf("expected reject-2, got %+v", got.PermDenied)
	}
	if cli.AllowedRequests() != 1 || cli.DeniedRequests() != 3 {
		t.Fatalf("allowed=%d denied=%d, want 1 and 3", cli.AllowedRequests(), cli.DeniedRequests())
	}
}

func TestClientErrorClassificationAndRedaction(t *testing.T) {
	tests := []struct {
		name    string
		mode    string
		wantErr error
		secret  string
		runTurn bool
	}{
		{name: "rpc_quota", mode: "rpc_quota", wantErr: ErrQuotaExceeded, secret: "secret-tok-123", runTurn: true},
		{name: "rpc_auth", mode: "rpc_auth", wantErr: ErrAuth, secret: "ya29.secret", runTurn: true},
		{name: "crash_auth", mode: "crash_auth", wantErr: ErrAuth, secret: "ya29.super-secret-oauth-token"},
		{name: "crash_quota", mode: "crash_quota", wantErr: ErrQuotaExceeded, secret: "never-present"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cli, err := Start(ctx, fakeAgyOptions(t, tc.mode))
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = cli.Stop() }()

			_, err = cli.Initialize(ctx)
			if tc.runTurn {
				if err != nil {
					t.Fatalf("Initialize: %v", err)
				}
				sess, serr := cli.NewSession(ctx, NewSessionOptions{CWD: "/workspace"})
				if serr != nil {
					t.Fatalf("NewSession: %v", serr)
				}
				_, err = cli.Prompt(ctx, PromptRequest{SessionID: sess.SessionID, Text: "go"}, nil)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if tc.secret != "" && strings.Contains(err.Error(), tc.secret) {
				t.Fatalf("error leaked secret %q: %s", tc.secret, err.Error())
			}
		})
	}
}

func TestBuildArgsMultiplexedAndCustomDriver(t *testing.T) {
	single := buildArgs(Options{AppDataDir: "/tmp/app"})
	if !slices.Contains(single, "--process-per-session") {
		t.Fatalf("single-session agy args missing --process-per-session: %v", single)
	}

	mux := buildArgs(Options{Multiplexed: true, AppDataDir: "/tmp/app"})
	if slices.Contains(mux, "--process-per-session") {
		t.Fatalf("multiplexed agy args must omit --process-per-session: %v", mux)
	}
	if !slices.Contains(mux, "--stdio") {
		t.Fatalf("multiplexed agy args missing --stdio: %v", mux)
	}

	custom := buildArgs(Options{Args: []string{"--stdio"}, ExtraArgs: []string{"--verbose"}})
	wantCustom := []string{"--stdio", "--verbose"}
	if !slices.Equal(custom, wantCustom) {
		t.Fatalf("custom driver args = %v, want %v", custom, wantCustom)
	}
}
