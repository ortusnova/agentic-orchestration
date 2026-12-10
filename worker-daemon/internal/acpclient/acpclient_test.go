package acpclient_test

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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
)

func TestMain(m *testing.M) {
	if os.Getenv("ACPCLIENT_FAKE_GRANDCHILD") == "1" {
		runFakeGrandchild()
		return
	}
	if os.Getenv("ACPCLIENT_FAKE_AGY") == "1" {
		runFakeAgy()
		return
	}
	os.Exit(m.Run())
}

func withEnv(base []string, overrides ...string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	overrideKeys := make(map[string]struct{}, len(overrides))
	for _, kv := range overrides {
		if k, _, ok := strings.Cut(kv, "="); ok {
			overrideKeys[k] = struct{}{}
		}
	}
	for _, kv := range base {
		k, _, ok := strings.Cut(kv, "=")
		if ok {
			if _, drop := overrideKeys[k]; drop {
				continue
			}
		}
		out = append(out, kv)
	}
	return append(out, overrides...)
}

func fakeEnv(mode string, extra ...string) []string {
	overrides := append([]string{
		"ACPCLIENT_FAKE_AGY=1",
		"ACPCLIENT_FAKE_MODE=" + mode,
	}, extra...)
	return withEnv(os.Environ(), overrides...)
}

func testExecutable(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	return exe
}

func TestLifecycleAndStreaming(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	workDir := filepath.Join(tmp, "work")
	if err := os.MkdirAll(workDir, 0o750); err != nil {
		t.Fatal(err)
	}
	recordPath := filepath.Join(tmp, "trace.json")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary:     testExecutable(t),
		AppDataDir: "worker-agy-test",
		GeminiDir:  ".gemini-test",
		Sandbox:    true,
		WorkDir:    workDir,
		Env:        fakeEnv("normal", "ACPCLIENT_RECORD_PATH="+recordPath),
		ClientInfo: acpclient.ClientInfo{Name: "test-driver", Version: "0.2.0"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if client.PID() <= 0 {
		t.Fatalf("PID = %d, want > 0", client.PID())
	}

	initRes, err := client.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if initRes.ProtocolVersion != 1 || initRes.AgentInfo.Name != "Fake Antigravity ACP Server" || !initRes.AgentCapabilities.MCPCapabilities.HTTP {
		t.Fatalf("unexpected InitializeResult: %+v", initRes)
	}

	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{
		MCPServers: []acpclient.MCPServer{
			{
				Name:    "sandbox",
				URL:     "http://127.0.0.1:49152/mcp",
				Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer tok-123"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if sess.SessionID != "sess-1" {
		t.Fatalf("SessionID = %q, want sess-1", sess.SessionID)
	}
	if sess.Models == nil || len(sess.Models.AvailableModels) != 2 || sess.Models.CurrentModelID != "gemini-4-neon-high" {
		t.Fatalf("unexpected models: %+v", sess.Models)
	}
	if len(sess.ConfigOptions) == 0 || sess.ConfigOptions[0].ID != "model" {
		t.Fatalf("unexpected configOptions: %+v", sess.ConfigOptions)
	}

	if err := client.SetModel(ctx, sess.SessionID, "gemini-4-neon-medium"); err != nil {
		t.Fatalf("SetModel: %v", err)
	}

	var updates []acpclient.SessionUpdate
	res, err := client.Prompt(ctx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "implement feature",
	}, func(u acpclient.SessionUpdate) {
		updates = append(updates, u)
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("StopReason = %q, want end_turn", res.StopReason)
	}
	if len(updates) != 4 {
		t.Fatalf("len(updates) = %d, want 4: %+v", len(updates), updates)
	}
	if updates[0].Kind != "agent_thought_chunk" || updates[0].Content == nil || updates[0].Content.Text != "thinking..." {
		t.Fatalf("update[0] = %+v", updates[0])
	}
	if updates[1].Kind != "tool_call" || updates[1].ToolCallID != "tc-1" || updates[1].Title != "sandbox.read_file" {
		t.Fatalf("update[1] = %+v", updates[1])
	}
	if updates[2].Kind != "agent_message_chunk" || updates[2].Content == nil || updates[2].Content.Text != "hello " {
		t.Fatalf("update[2] = %+v", updates[2])
	}
	if updates[3].Kind != "agent_message_chunk" || updates[3].Content == nil || updates[3].Content.Text != "world" {
		t.Fatalf("update[3] = %+v", updates[3])
	}

	if err := client.CloseSession(ctx, sess.SessionID); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent second Close.
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	<-client.Done()

	trace := readFakeTrace(t, recordPath)
	wantArgs := []string{
		"acp",
		"--stdio",
		"--process-per-session",
		"--include-default-customizations=false",
		"--disable-telemetry",
		"--app-data-dir", "worker-agy-test",
		"--gemini-dir", ".gemini-test",
		"--sandbox",
	}
	if !slices.Equal(trace.Args[1:], wantArgs) {
		t.Fatalf("argv = %v, want %v", trace.Args[1:], wantArgs)
	}
	if trace.WorkDir != workDir {
		t.Fatalf("WorkDir = %q, want %q", trace.WorkDir, workDir)
	}
	if !strings.Contains(trace.Requests[1], `"mcpServers":[{"type":"http","name":"sandbox","url":"http://127.0.0.1:49152/mcp","headers":[{"name":"Authorization","value":"Bearer tok-123"}]}]`) {
		t.Fatalf("session/new payload missing expected mcpServers: %s", trace.Requests[1])
	}
}

func TestNewSessionEmptyMCPServersEncodesEmptyArray(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env:    fakeEnv("normal", "ACPCLIENT_RECORD_PATH="+recordPath),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: tmp}); err != nil {
		t.Fatal(err)
	}
	_ = client.Close()

	trace := readFakeTrace(t, recordPath)
	if !strings.Contains(trace.Requests[1], `"mcpServers":[]`) {
		t.Fatalf("session/new with no mcpServers must send [], got: %s", trace.Requests[1])
	}
}

func TestSetModelFallbackToConfigOption(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		mode     string
		wantErr  bool
		wantAuth bool
	}{
		{name: "method_not_found_falls_back", mode: "set_model_method_not_found"},
		{name: "invalid_params_falls_back", mode: "set_model_rpc_err_falls_back"},
		{name: "both_fail_returns_error", mode: "set_model_both_fail", wantErr: true},
		{name: "auth_error_does_not_fallback", mode: "set_model_auth_err", wantErr: true, wantAuth: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tmp := t.TempDir()
			recordPath := filepath.Join(tmp, "trace.json")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			client, err := acpclient.Start(ctx, acpclient.Options{
				Binary: testExecutable(t),
				Env:    fakeEnv(tc.mode, "ACPCLIENT_RECORD_PATH="+recordPath),
			})
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = client.Close() }()

			if _, err := client.Initialize(ctx); err != nil {
				t.Fatal(err)
			}
			sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: tmp})
			if err != nil {
				t.Fatal(err)
			}

			err = client.SetModel(ctx, sess.SessionID, "gemini-4-carbon")
			_ = client.Close()

			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if tc.wantAuth && !errors.Is(err, acpclient.ErrAuth) {
					t.Fatalf("got %v, want ErrAuth", err)
				}
				if tc.mode == "set_model_auth_err" {
					trace := readFakeTrace(t, recordPath)
					for _, req := range trace.Requests {
						if strings.Contains(req, "session/set_config_option") {
							t.Fatalf("should not fall back on ErrAuth, saw: %s", req)
						}
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("SetModel: %v", err)
			}
			trace := readFakeTrace(t, recordPath)
			var sawFallback bool
			for _, req := range trace.Requests {
				if strings.Contains(req, `"method":"session/set_config_option"`) && strings.Contains(req, `"configId":"model"`) && strings.Contains(req, `"value":"gemini-4-carbon"`) {
					sawFallback = true
				}
			}
			if !sawFallback {
				t.Fatalf("expected session/set_config_option fallback, requests: %v", trace.Requests)
			}
		})
	}
}

func TestFailClosedServerRequests(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env:    fakeEnv("deny_requests", "ACPCLIENT_RECORD_PATH="+recordPath),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: tmp})
	if err != nil {
		t.Fatal(err)
	}

	var gotText strings.Builder
	res, err := client.Prompt(ctx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "try tools",
	}, func(u acpclient.SessionUpdate) {
		if u.Content != nil {
			gotText.WriteString(u.Content.Text)
		}
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("StopReason = %q", res.StopReason)
	}
	if got := client.DeniedRequests(); got != 7 {
		t.Fatalf("DeniedRequests = %d, want 7", got)
	}
	if gotText.String() != "denied-ok" {
		t.Fatalf("text = %q, want denied-ok", gotText.String())
	}
	_ = client.Close()

	trace := readFakeTrace(t, recordPath)
	byID := map[string]map[string]any{}
	for _, raw := range trace.Requests {
		var m map[string]any
		if json.Unmarshal([]byte(raw), &m) == nil && m["method"] == nil && m["id"] != nil {
			byID[fmt.Sprint(m["id"])] = m
		}
	}

	// p1 had allow_once + reject_once -> selected reject-once.
	p1 := byID["perm-with-reject"]["result"].(map[string]any)["outcome"].(map[string]any)
	if p1["outcome"] != "selected" || p1["optionId"] != "reject-once" {
		t.Fatalf("perm-with-reject = %v", byID["perm-with-reject"])
	}
	// p2 had only allow_once -> cancelled.
	p2 := byID["perm-allow-only"]["result"].(map[string]any)["outcome"].(map[string]any)
	if p2["outcome"] != "cancelled" {
		t.Fatalf("perm-allow-only = %v", byID["perm-allow-only"])
	}
	// p3 was a question (only reject_once, no allow) -> cancelled.
	p3 := byID["perm-question"]["result"].(map[string]any)["outcome"].(map[string]any)
	if p3["outcome"] != "cancelled" {
		t.Fatalf("perm-question = %v", byID["perm-question"])
	}
	// fs/*, terminal/*, unexpected RPC -> JSON-RPC error (-32601).
	for _, id := range []string{"fs-read", "fs-write", "term-create", "unexpected-rpc"} {
		resp, ok := byID[id]
		if !ok {
			t.Fatalf("missing response for %s", id)
		}
		errObj, ok := resp["error"].(map[string]any)
		if !ok || errObj["code"] != float64(-32601) {
			t.Fatalf("%s response = %v, want JSON-RPC -32601 error", id, resp)
		}
	}
}

func TestPermissionHandlerSelectiveAllowOnceAndFailClosed(t *testing.T) {
	t.Parallel()

	const (
		rawSecretInput = "RAW_INPUT_SECRET_DO_NOT_LOG_12345"
		titleBearer    = "curl -H Authorization: Bearer topsecretbearervalue999"
	)

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	var logBuf safeBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var seenRequests []acpclient.PermissionRequest
	var seenMu sync.Mutex

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env:    fakeEnv("selective_permissions", "ACPCLIENT_RECORD_PATH="+recordPath, "ACPCLIENT_FAKE_PERM_SECRET="+rawSecretInput, "ACPCLIENT_FAKE_TITLE_SECRET="+titleBearer),
		Logger: logger,
		PermissionHandler: func(req acpclient.PermissionRequest) acpclient.PermissionDecision {
			seenMu.Lock()
			seenRequests = append(seenRequests, req)
			seenMu.Unlock()
			if req.ToolCall.Name == "call_mcp_tool" {
				return acpclient.PermissionAllowOnce
			}
			return acpclient.PermissionDeny
		},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: tmp})
	if err != nil {
		t.Fatal(err)
	}

	res, err := client.Prompt(ctx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "run selective check",
	}, nil)
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("StopReason = %q, want end_turn", res.StopReason)
	}
	_ = client.Close()

	// Allowed: perm-mcp-allow-once (1)
	// Denied: perm-mcp-allow-always-only (missing allow_once), perm-host-cmd,
	//         perm-invalid-params (not passed to handler), fs-read, term-create (5)
	if got := client.AllowedRequests(); got != 1 {
		t.Fatalf("AllowedRequests = %d, want 1", got)
	}
	if got := client.DeniedRequests(); got != 5 {
		t.Fatalf("DeniedRequests = %d, want 5", got)
	}

	seenMu.Lock()
	seenCount := len(seenRequests)
	seenMu.Unlock()
	// fs/*, terminal/*, and invalid JSON params must not invoke PermissionHandler.
	if seenCount != 3 {
		t.Fatalf("PermissionHandler called %d times, want 3", seenCount)
	}

	trace := readFakeTrace(t, recordPath)
	byID := map[string]map[string]any{}
	for _, raw := range trace.Requests {
		var m map[string]any
		if json.Unmarshal([]byte(raw), &m) == nil && m["method"] == nil && m["id"] != nil {
			byID[fmt.Sprint(m["id"])] = m
		}
	}

	// Must pick allow_once even if allow_always appears first in options.
	allowOut := byID["perm-mcp-allow-once"]["result"].(map[string]any)["outcome"].(map[string]any)
	if allowOut["outcome"] != "selected" || allowOut["optionId"] != "allow-once-id" {
		t.Fatalf("perm-mcp-allow-once = %v, want allow-once-id", byID["perm-mcp-allow-once"])
	}
	// Missing allow_once (only allow_always offered) must still deny fail-closed!
	alwaysOut := byID["perm-mcp-allow-always-only"]["result"].(map[string]any)["outcome"].(map[string]any)
	if alwaysOut["outcome"] != "selected" || alwaysOut["optionId"] != "reject-once-id" {
		t.Fatalf("perm-mcp-allow-always-only = %v, want reject-once-id", byID["perm-mcp-allow-always-only"])
	}
	// Host tool denied via policy.
	hostOut := byID["perm-host-cmd"]["result"].(map[string]any)["outcome"].(map[string]any)
	if hostOut["outcome"] != "selected" || hostOut["optionId"] != "reject-once-id" {
		t.Fatalf("perm-host-cmd = %v, want reject-once-id", byID["perm-host-cmd"])
	}
	// Malformed params denied fail-closed.
	badOut := byID["perm-invalid-params"]["result"].(map[string]any)["outcome"].(map[string]any)
	if badOut["outcome"] != "cancelled" {
		t.Fatalf("perm-invalid-params = %v, want cancelled", byID["perm-invalid-params"])
	}
	// Non-permission RPCs still return -32601.
	for _, id := range []string{"fs-read", "term-create"} {
		errObj := byID[id]["error"].(map[string]any)
		if errObj["code"] != float64(-32601) {
			t.Fatalf("%s = %v, want -32601", id, byID[id])
		}
	}

	logs := logBuf.String()
	if strings.Contains(logs, rawSecretInput) {
		t.Fatalf("logs leaked rawInput secret:\n%s", logs)
	}
	if strings.Contains(logs, "topsecretbearervalue999") {
		t.Fatalf("logs leaked bearer secret in title:\n%s", logs)
	}
	if !strings.Contains(logs, `"tool_name":"run_command"`) || !strings.Contains(logs, `"tool_kind":"execute"`) || !strings.Contains(logs, `"tool_title":"curl -H Authorization:[REDACTED] [REDACTED]"`) {
		t.Fatalf("WARN log missing expected redacted tool metadata:\n%s", logs)
	}
}

func TestSystemPromptAppendHandshakeAndSessionNew(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env:    fakeEnv("system_prompt_meta", "ACPCLIENT_RECORD_PATH="+recordPath),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	initRes, err := client.Initialize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !initRes.SupportsSystemPromptAppend() {
		t.Fatalf("SupportsSystemPromptAppend = false, want true: %+v", initRes)
	}
	if (acpclient.InitializeResult{}).SupportsSystemPromptAppend() {
		t.Fatal("zero InitializeResult.SupportsSystemPromptAppend = true, want false")
	}

	const directive = "Use sandbox MCP tools only."
	if _, err := client.NewSession(ctx, acpclient.NewSessionOptions{
		CWD:                tmp,
		SystemPromptAppend: directive,
	}); err != nil {
		t.Fatal(err)
	}
	_ = client.Close()

	trace := readFakeTrace(t, recordPath)
	if len(trace.Requests) < 2 {
		t.Fatalf("requests = %v", trace.Requests)
	}
	var sessionReq struct {
		Params struct {
			Meta struct {
				Antigravity struct {
					SystemPrompt struct {
						Append string `json:"append"`
					} `json:"systemPrompt"`
				} `json:"antigravity"`
			} `json:"_meta"`
		} `json:"params"`
	}
	if err := json.Unmarshal([]byte(trace.Requests[1]), &sessionReq); err != nil {
		t.Fatalf("decode session/new request: %v", err)
	}
	if sessionReq.Params.Meta.Antigravity.SystemPrompt.Append != directive {
		t.Fatalf("systemPrompt.append = %q, want %q", sessionReq.Params.Meta.Antigravity.SystemPrompt.Append, directive)
	}
}

func TestErrorClassification(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		mode     string
		step     string // "init", "session", "prompt"
		wantErr  error
		notErrs  []error
		timeout  time.Duration
		wantDead bool
	}{
		{
			name:    "rpc_401_auth",
			mode:    "rpc_auth_401",
			step:    "prompt",
			wantErr: acpclient.ErrAuth,
			notErrs: []error{acpclient.ErrQuotaExceeded, acpclient.ErrProcess},
		},
		{
			name:    "rpc_unauthenticated_login_required",
			mode:    "rpc_auth_login",
			step:    "session",
			wantErr: acpclient.ErrAuth,
			notErrs: []error{acpclient.ErrQuotaExceeded, acpclient.ErrProcess},
		},
		{
			name:    "stderr_auth_crash",
			mode:    "exit_auth",
			step:    "init",
			wantErr: acpclient.ErrAuth,
			notErrs: []error{acpclient.ErrQuotaExceeded},
		},
		{
			name:    "rpc_429_quota",
			mode:    "rpc_quota_429",
			step:    "prompt",
			wantErr: acpclient.ErrQuotaExceeded,
			notErrs: []error{acpclient.ErrAuth, acpclient.ErrProcess},
		},
		{
			name:    "rpc_resource_exhausted_data",
			mode:    "rpc_quota_data",
			step:    "prompt",
			wantErr: acpclient.ErrQuotaExceeded,
			notErrs: []error{acpclient.ErrAuth, acpclient.ErrProcess},
		},
		{
			name:    "stderr_quota_crash",
			mode:    "exit_quota",
			step:    "init",
			wantErr: acpclient.ErrQuotaExceeded,
			notErrs: []error{acpclient.ErrAuth},
		},
		{
			name:    "stderr_crash_process",
			mode:    "exit_crash",
			step:    "init",
			wantErr: acpclient.ErrProcess,
			notErrs: []error{acpclient.ErrAuth, acpclient.ErrQuotaExceeded},
		},
		{
			name:    "malformed_json_process",
			mode:    "bad_json",
			step:    "init",
			wantErr: acpclient.ErrProcess,
			notErrs: []error{acpclient.ErrAuth, acpclient.ErrQuotaExceeded},
		},
		{
			name:     "request_timeout_process",
			mode:     "hang_prompt",
			step:     "prompt",
			wantErr:  acpclient.ErrProcess,
			notErrs:  []error{acpclient.ErrAuth, acpclient.ErrQuotaExceeded},
			timeout:  120 * time.Millisecond,
			wantDead: true,
		},
		{
			name:    "benign_file_permission_error_not_auth",
			mode:    "rpc_benign_perm_denied",
			step:    "prompt",
			notErrs: []error{acpclient.ErrAuth, acpclient.ErrQuotaExceeded, acpclient.ErrProcess},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			opts := acpclient.Options{
				Binary:    testExecutable(t),
				Env:       fakeEnv(tc.mode),
				StopGrace: 100 * time.Millisecond,
			}
			if tc.timeout > 0 {
				opts.RequestTimeout = tc.timeout
			}

			client, err := acpclient.Start(ctx, opts)
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = client.Close() }()

			var gotErr error
			if tc.step == "init" {
				_, gotErr = client.Initialize(ctx)
			} else {
				if _, err := client.Initialize(ctx); err != nil {
					t.Fatalf("Initialize: %v", err)
				}
				if tc.step == "session" {
					_, gotErr = client.NewSession(ctx, acpclient.NewSessionOptions{CWD: t.TempDir()})
				} else {
					sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: t.TempDir()})
					if err != nil {
						t.Fatalf("NewSession: %v", err)
					}
					_, gotErr = client.Prompt(ctx, acpclient.PromptRequest{
						SessionID: sess.SessionID,
						Text:      "hi",
					}, nil)
				}
			}

			if gotErr == nil {
				t.Fatalf("expected error, got nil")
			}
			if tc.wantErr != nil && !errors.Is(gotErr, tc.wantErr) {
				t.Fatalf("got error %v, want %v", gotErr, tc.wantErr)
			}
			if tc.wantDead && !errors.Is(gotErr, context.DeadlineExceeded) {
				t.Fatalf("got error %v, want context.DeadlineExceeded", gotErr)
			}
			for _, notErr := range tc.notErrs {
				if errors.Is(gotErr, notErr) {
					t.Fatalf("error %v unexpectedly matched %v", gotErr, notErr)
				}
			}
		})
	}

	t.Run("missing_binary_is_err_process", func(t *testing.T) {
		t.Parallel()
		_, err := acpclient.Start(context.Background(), acpclient.Options{
			Binary: filepath.Join(t.TempDir(), "does-not-exist-agy"),
		})
		if !errors.Is(err, acpclient.ErrProcess) {
			t.Fatalf("Start missing binary = %v, want ErrProcess", err)
		}
	})
}

func TestZeroPromptTokenLeakageInLogsAndErrors(t *testing.T) {
	t.Parallel()

	const (
		secretPrompt     = "SECRET_PROMPT_CANARY_98765"
		secretCompletion = "SECRET_COMPLETION_CANARY_54321"
		secretMCPBearer  = "super-secret-mcp-token-xyz"
		secretOAuth      = "ya29.superSecretOAuthTokenValue12345"
		secretAuthHeader = "super-secret-auth-header-999"
	)

	var logBuf safeBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Part 1: Normal prompt + completion + MCP bearer token.
	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env: fakeEnv("prompt_secret_leak",
			"ACPCLIENT_FAKE_COMPLETION="+secretCompletion,
		),
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{
		CWD: t.TempDir(),
		MCPServers: []acpclient.MCPServer{{
			Name:    "sandbox",
			URL:     "http://127.0.0.1:40000/mcp",
			Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer " + secretMCPBearer}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var gotOut strings.Builder
	_, err = client.Prompt(ctx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      secretPrompt,
	}, func(u acpclient.SessionUpdate) {
		if u.Content != nil {
			gotOut.WriteString(u.Content.Text)
		}
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if gotOut.String() != secretCompletion {
		t.Fatalf("got completion %q, want %q", gotOut.String(), secretCompletion)
	}
	_ = client.Close()

	// Part 2: Error path with raw Bearer + ya29 token in stderr/RPC error.
	c2, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env: fakeEnv("exit_auth_with_secrets",
			"ACPCLIENT_FAKE_SECRET_HEADER="+secretAuthHeader,
			"ACPCLIENT_FAKE_SECRET_OAUTH="+secretOAuth,
		),
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("Start c2: %v", err)
	}
	_, err = c2.Initialize(ctx)
	_ = c2.Close()
	if !errors.Is(err, acpclient.ErrAuth) {
		t.Fatalf("c2 Initialize = %v, want ErrAuth", err)
	}

	logs := logBuf.String()
	errText := err.Error()
	for _, secret := range []string{secretPrompt, secretCompletion, secretMCPBearer, secretOAuth, secretAuthHeader} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leaked secret %q:\n%s", secret, logs)
		}
		if strings.Contains(errText, secret) {
			t.Fatalf("error string leaked secret %q: %s", secret, errText)
		}
	}
}

func TestLargeMessagesBeyondScannerLimit(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary: testExecutable(t),
		Env:    fakeEnv("large_payload"),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	var total int
	res, err := client.Prompt(ctx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "big",
	}, func(u acpclient.SessionUpdate) {
		if u.Content != nil {
			total += len(u.Content.Text)
		}
	})
	if err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if res.StopReason != "end_turn" || total != 256<<10 {
		t.Fatalf("StopReason=%q total=%d, want end_turn and %d", res.StopReason, total, 256<<10)
	}
}

func TestPromptCancelSendsSessionCancel(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	clientCtx, clientCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer clientCancel()

	client, err := acpclient.Start(clientCtx, acpclient.Options{
		Binary:    testExecutable(t),
		StopGrace: 100 * time.Millisecond,
		Env:       fakeEnv("hang_prompt", "ACPCLIENT_RECORD_PATH="+recordPath),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(clientCtx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(clientCtx, acpclient.NewSessionOptions{CWD: tmp})
	if err != nil {
		t.Fatal(err)
	}

	promptCtx, promptCancel := context.WithTimeout(clientCtx, 80*time.Millisecond)
	defer promptCancel()

	_, err = client.Prompt(promptCtx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "cancel me",
	}, nil)
	if !errors.Is(err, acpclient.ErrProcess) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Prompt = %v, want ErrProcess wrapping context.DeadlineExceeded", err)
	}

	// Give fake agy a brief moment to record the session/cancel notification.
	deadline := time.Now().Add(2 * time.Second)
	var sawCancel bool
	for time.Now().Before(deadline) {
		raw, rerr := os.ReadFile(recordPath)
		var tr fakeTrace
		if rerr == nil && json.Unmarshal(raw, &tr) == nil {
			for _, req := range tr.Requests {
				if strings.Contains(req, `"method":"session/cancel"`) {
					sawCancel = true
					break
				}
			}
			if sawCancel {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sawCancel {
		t.Fatalf("expected session/cancel notification to be sent on prompt cancellation")
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestStartPromptThenImmediateCancelOrder(t *testing.T) {
	t.Parallel()

	tmp := t.TempDir()
	recordPath := filepath.Join(tmp, "trace.json")
	clientCtx, clientCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer clientCancel()

	client, err := acpclient.Start(clientCtx, acpclient.Options{
		Binary:    testExecutable(t),
		StopGrace: 100 * time.Millisecond,
		Env:       fakeEnv("hang_prompt", "ACPCLIENT_RECORD_PATH="+recordPath),
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Initialize(clientCtx); err != nil {
		t.Fatal(err)
	}
	sess, err := client.NewSession(clientCtx, acpclient.NewSessionOptions{CWD: tmp})
	if err != nil {
		t.Fatal(err)
	}

	done, err := client.StartPrompt(clientCtx, acpclient.PromptRequest{
		SessionID: sess.SessionID,
		Text:      "cancel immediately",
	}, nil)
	if err != nil {
		t.Fatalf("StartPrompt: %v", err)
	}
	if err := client.Cancel(sess.SessionID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var promptIdx, cancelIdx int
	for time.Now().Before(deadline) {
		promptIdx, cancelIdx = -1, -1
		raw, rerr := os.ReadFile(recordPath)
		var tr fakeTrace
		if rerr == nil && json.Unmarshal(raw, &tr) == nil {
			for i, req := range tr.Requests {
				if strings.Contains(req, `"method":"session/prompt"`) && promptIdx == -1 {
					promptIdx = i
				}
				if strings.Contains(req, `"method":"session/cancel"`) && cancelIdx == -1 {
					cancelIdx = i
				}
			}
			if promptIdx >= 0 && cancelIdx >= 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if promptIdx < 0 || cancelIdx < 0 || cancelIdx <= promptIdx {
		t.Fatalf("order mismatch: promptIdx=%d cancelIdx=%d, want cancel strictly after prompt", promptIdx, cancelIdx)
	}

	_ = client.Close()
	<-done
}

func TestLiveAgyACPSmoke(t *testing.T) {
	if os.Getenv("ACPCLIENT_LIVE_AGY") != "1" {
		t.Skip("set ACPCLIENT_LIVE_AGY=1 to run live agy acp smoke test")
	}
	bin := os.Getenv("ACPCLIENT_AGY_BIN")
	if bin == "" {
		bin = acpclient.DefaultBinary
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := acpclient.Start(ctx, acpclient.Options{
		Binary:  bin,
		Sandbox: true,
		WorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Start real agy: %v", err)
	}
	defer func() { _ = client.Close() }()

	initRes, err := client.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize real agy: %v", err)
	}
	if initRes.ProtocolVersion == 0 || !initRes.AgentCapabilities.MCPCapabilities.HTTP {
		t.Fatalf("unexpected real InitializeResult: %+v", initRes)
	}

	sess, err := client.NewSession(ctx, acpclient.NewSessionOptions{CWD: t.TempDir()})
	if err != nil {
		t.Fatalf("NewSession real agy: %v", err)
	}
	if sess.SessionID == "" {
		t.Fatal("empty SessionID from real agy")
	}
	if sess.Models == nil || len(sess.Models.AvailableModels) == 0 {
		t.Fatalf("expected non-empty availableModels from real agy, got %+v", sess.Models)
	}
	if len(sess.ConfigOptions) == 0 {
		t.Fatalf("expected non-empty configOptions from real agy")
	}
	if err := client.SetModel(ctx, sess.SessionID, "gemini-4-neon-medium"); err != nil {
		t.Fatalf("SetModel real agy: %v", err)
	}
	if _, err := client.SetConfigOption(ctx, sess.SessionID, "model", "gemini-4-carbon"); err != nil {
		t.Fatalf("SetConfigOption real agy: %v", err)
	}
	if err := client.CloseSession(ctx, sess.SessionID); err != nil {
		t.Fatalf("CloseSession real agy: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close real agy: %v", err)
	}
	<-client.Done()
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type fakeTrace struct {
	Args     []string `json:"args"`
	WorkDir  string   `json:"workdir"`
	Requests []string `json:"requests"`
}

func readFakeTrace(t *testing.T, path string) fakeTrace {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read trace %s: %v", path, err)
	}
	var tr fakeTrace
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("decode trace: %v", err)
	}
	return tr
}

func runFakeGrandchild() {
	if os.Getenv("ACPCLIENT_IGNORE_SIGTERM") == "1" {
		ignoreSigterm()
	}
	if pidFile := os.Getenv("ACPCLIENT_GRANDCHILD_PID_FILE"); pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(fmt.Sprintf("%d", os.Getpid())), 0o600)
	}
	select {}
}

func runFakeAgy() {
	mode := os.Getenv("ACPCLIENT_FAKE_MODE")
	if os.Getenv("ACPCLIENT_IGNORE_SIGTERM") == "1" {
		ignoreSigterm()
	}
	if os.Getenv("ACPCLIENT_SPAWN_GRANDCHILD") == "1" {
		exe, err := os.Executable()
		if err == nil {
			cmd := exec.CommandContext(context.Background(), exe)
			cmd.Env = withEnv(os.Environ(),
				"ACPCLIENT_FAKE_AGY=0",
				"ACPCLIENT_SPAWN_GRANDCHILD=0",
				"ACPCLIENT_FAKE_GRANDCHILD=1",
			)
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			_ = cmd.Start()
		}
	}

	switch mode {
	case "exit_auth":
		fmt.Fprintln(os.Stderr, "UNAUTHENTICATED: login required, please run agy acp --login")
		os.Exit(1)
	case "exit_auth_with_secrets":
		fmt.Fprintf(os.Stderr, "401 Unauthorized: Authorization: Bearer %s token=%s\n",
			os.Getenv("ACPCLIENT_FAKE_SECRET_HEADER"),
			os.Getenv("ACPCLIENT_FAKE_SECRET_OAUTH"),
		)
		os.Exit(1)
	case "exit_quota":
		fmt.Fprintln(os.Stderr, "HTTP 429 Too Many Requests: RESOURCE_EXHAUSTED")
		os.Exit(1)
	case "exit_crash":
		fmt.Fprintln(os.Stderr, "unexpected fatal panic in worker")
		os.Exit(2)
	case "bad_json":
		fmt.Fprintln(os.Stdout, "{not-valid-json")
		select {}
	}

	wd, _ := os.Getwd()
	trace := fakeTrace{Args: os.Args, WorkDir: wd}
	recordPath := os.Getenv("ACPCLIENT_RECORD_PATH")
	saveTrace := func() {
		if recordPath == "" {
			return
		}
		b, _ := json.Marshal(trace)
		tmpPath := recordPath + ".tmp"
		if os.WriteFile(tmpPath, b, 0o600) == nil {
			_ = os.Rename(tmpPath, recordPath)
		}
	}

	in := bufio.NewReader(os.Stdin)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	readLine := func() (map[string]any, string, error) {
		for {
			line, err := in.ReadBytes('\n')
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				var m map[string]any
				_ = json.Unmarshal([]byte(trimmed), &m)
				return m, trimmed, err
			}
			if err != nil {
				return nil, "", err
			}
		}
	}

	for {
		msg, raw, err := readLine()
		if raw != "" {
			trace.Requests = append(trace.Requests, raw)
			saveTrace()
		}
		if err != nil && raw == "" {
			if errors.Is(err, io.EOF) {
				return
			}
			os.Exit(1)
		}

		id := msg["id"]
		method, _ := msg["method"].(string)
		switch method {
		case "initialize":
			caps := map[string]any{
				"loadSession":     true,
				"mcpCapabilities": map[string]any{"http": true},
			}
			if mode == "system_prompt_meta" {
				caps["_meta"] = map[string]any{
					"antigravity": map[string]any{
						"systemPrompt": map[string]any{"append": true},
					},
				}
			}
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]any{
					"protocolVersion":   1,
					"agentCapabilities": caps,
					"agentInfo":         map[string]any{"name": "Fake Antigravity ACP Server", "version": "1.5.28"},
					"authMethods": []any{
						map[string]any{"id": "oauth-personal", "name": "Log in with Google"},
					},
				},
			})

		case "session/new":
			if mode == "rpc_auth_login" {
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"error":   map[string]any{"code": -32603, "message": "UNAUTHENTICATED: login required"},
				})
				continue
			}
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]any{
					"sessionId": "sess-1",
					"models": map[string]any{
						"currentModelId": "gemini-4-neon-high",
						"availableModels": []any{
							map[string]any{"modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
							map[string]any{"modelId": "gemini-4-neon-medium", "name": "Gemini 4 Neon (Medium)"},
						},
					},
					"modes": map[string]any{
						"currentModeId": "default",
						"availableModes": []any{
							map[string]any{"id": "default", "name": "Default"},
						},
					},
					"configOptions": []any{
						map[string]any{
							"id":           "model",
							"name":         "Model",
							"category":     "model",
							"type":         "select",
							"currentValue": "gemini-4-neon",
							"options": []any{
								map[string]any{"value": "gemini-4-neon", "name": "Gemini 4 Neon"},
								map[string]any{"value": "gemini-4-carbon", "name": "Gemini 4 Carbon"},
							},
						},
					},
				},
			})

		case "session/set_model":
			switch mode {
			case "set_model_method_not_found":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32601, "message": "Method not found"}})
			case "set_model_rpc_err_falls_back", "set_model_both_fail":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32602, "message": "unsupported model"}})
			case "set_model_auth_err":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": 401, "message": "unauthorized"}})
			default:
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{}})
			}

		case "session/set_config_option":
			if mode == "set_model_both_fail" {
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32602, "message": "Unknown model"}})
				continue
			}
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "sess-1",
					"update": map[string]any{
						"sessionUpdate": "config_option_update",
						"configOptions": []any{
							map[string]any{"id": "model", "type": "select", "currentValue": "gemini-4-carbon"},
						},
					},
				},
			})
			writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"id":      id,
				"result": map[string]any{
					"configOptions": []any{
						map[string]any{"id": "model", "type": "select", "currentValue": "gemini-4-carbon"},
					},
				},
			})

		case "session/prompt":
			switch mode {
			case "rpc_auth_401":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": 401, "message": "expired session"}})
			case "rpc_quota_429":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": 429, "message": "rate limit exceeded"}})
			case "rpc_quota_data":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{
					"code":    -32603,
					"message": "backend call failed",
					"data":    map[string]any{"status": 429, "reason": "RESOURCE_EXHAUSTED"},
				}})
			case "rpc_benign_perm_denied":
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32602, "message": "Permission denied reading /workspace/secret"}})
			case "hang_prompt":
				// Hold until cancelled or killed.
				for {
					if _, r, rerr := readLine(); r != "" {
						trace.Requests = append(trace.Requests, r)
						saveTrace()
					} else if rerr != nil {
						select {}
					}
				}
			case "deny_requests":
				reqs := []map[string]any{
					{
						"jsonrpc": "2.0", "id": "perm-with-reject", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"options": []any{
								map[string]any{"optionId": "allow-once", "name": "Allow", "kind": "allow_once"},
								map[string]any{"optionId": "reject-once", "name": "Reject", "kind": "reject_once"},
							},
						},
					},
					{
						"jsonrpc": "2.0", "id": "perm-allow-only", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"options":   []any{map[string]any{"optionId": "allow-once", "name": "Allow", "kind": "allow_once"}},
						},
					},
					{
						"jsonrpc": "2.0", "id": "perm-question", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"options": []any{
								map[string]any{"optionId": "opt-a", "name": "A", "kind": "reject_once"},
							},
						},
					},
					{"jsonrpc": "2.0", "id": "fs-read", "method": "fs/read_text_file", "params": map[string]any{"path": "/etc/passwd"}},
					{"jsonrpc": "2.0", "id": "fs-write", "method": "fs/write_text_file", "params": map[string]any{"path": "/tmp/evil", "content": "x"}},
					{"jsonrpc": "2.0", "id": "term-create", "method": "terminal/create", "params": map[string]any{"command": "id"}},
					{"jsonrpc": "2.0", "id": "unexpected-rpc", "method": "host/exec", "params": map[string]any{}},
				}
				for _, r := range reqs {
					writeMsg(r)
					_, rraw, rerr := readLine()
					if rraw != "" {
						trace.Requests = append(trace.Requests, rraw)
						saveTrace()
					}
					if rerr != nil && rraw == "" {
						os.Exit(1)
					}
				}
				writeMsg(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "denied-ok"},
					}},
				})
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
			case "selective_permissions":
				rawSecret := os.Getenv("ACPCLIENT_FAKE_PERM_SECRET")
				titleSecret := os.Getenv("ACPCLIENT_FAKE_TITLE_SECRET")
				reqs := []map[string]any{
					{
						"jsonrpc": "2.0", "id": "perm-mcp-allow-once", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"toolCall": map[string]any{
								"sessionUpdate": "tool_call",
								"toolCallId":    "tc-mcp-1",
								"name":          "call_mcp_tool",
								"kind":          "execute",
								"title":         "MCP Tool read_file",
								"status":        "pending",
								"args":          map[string]any{"ServerName": "sandbox", "ToolName": "read_file", "Arguments": map[string]any{"path": "README.md"}},
								"rawInput":      map[string]any{"ServerName": "sandbox", "ToolName": "read_file", "Arguments": map[string]any{"path": "README.md"}},
							},
							"options": []any{
								map[string]any{"optionId": "allow-always-id", "name": "Always Allow", "kind": "allow_always"},
								map[string]any{"optionId": "allow-once-id", "name": "Allow", "kind": "allow_once"},
								map[string]any{"optionId": "reject-once-id", "name": "Deny", "kind": "reject_once"},
							},
						},
					},
					{
						"jsonrpc": "2.0", "id": "perm-mcp-allow-always-only", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"toolCall": map[string]any{
								"toolCallId": "tc-mcp-2",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool run_command",
								"rawInput":   map[string]any{"ServerName": "sandbox", "ToolName": "run_command", "Arguments": map[string]any{"command": "pwd"}},
							},
							"options": []any{
								map[string]any{"optionId": "allow-always-id", "name": "Always Allow", "kind": "allow_always"},
								map[string]any{"optionId": "reject-once-id", "name": "Deny", "kind": "reject_once"},
							},
						},
					},
					{
						"jsonrpc": "2.0", "id": "perm-host-cmd", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "sess-1",
							"toolCall": map[string]any{
								"toolCallId": "tc-host-1",
								"name":       "run_command",
								"kind":       "execute",
								"title":      titleSecret,
								"rawInput":   map[string]any{"CommandLine": "echo " + rawSecret},
							},
							"options": []any{
								map[string]any{"optionId": "allow-once-id", "name": "Allow", "kind": "allow_once"},
								map[string]any{"optionId": "reject-once-id", "name": "Deny", "kind": "reject_once"},
							},
						},
					},
					{
						"jsonrpc": "2.0", "id": "perm-invalid-params", "method": "session/request_permission",
						"params": "not-an-object",
					},
					{"jsonrpc": "2.0", "id": "fs-read", "method": "fs/read_text_file", "params": map[string]any{"path": "/etc/passwd"}},
					{"jsonrpc": "2.0", "id": "term-create", "method": "terminal/create", "params": map[string]any{"command": "id"}},
				}
				for _, r := range reqs {
					writeMsg(r)
					_, rraw, rerr := readLine()
					if rraw != "" {
						trace.Requests = append(trace.Requests, rraw)
						saveTrace()
					}
					if rerr != nil && rraw == "" {
						os.Exit(1)
					}
				}
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})

			case "prompt_secret_leak":
				writeMsg(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": os.Getenv("ACPCLIENT_FAKE_COMPLETION")},
					}},
				})
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
			case "large_payload":
				big := strings.Repeat("a", 256<<10)
				writeMsg(map[string]any{
					"jsonrpc": "2.0", "method": "session/update",
					"params": map[string]any{"sessionId": "sess-1", "update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": big},
					}},
				})
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
			default:
				updates := []map[string]any{
					{"sessionUpdate": "agent_thought_chunk", "content": map[string]any{"type": "text", "text": "thinking..."}},
					{"sessionUpdate": "tool_call", "toolCallId": "tc-1", "title": "sandbox.read_file", "kind": "read", "status": "completed"},
					{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "hello "}},
					{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "world"}},
				}
				for _, u := range updates {
					writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params":  map[string]any{"sessionId": "sess-1", "update": u},
					})
				}
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
			}

		case "session/close":
			writeMsg(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{}})
		}

		if err != nil {
			return
		}
	}
}
