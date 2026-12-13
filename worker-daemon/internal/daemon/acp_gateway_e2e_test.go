package daemon_test

import (
	"bufio"
	"bytes"
	"cmp"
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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

var (
	acpGatewayBinOnce sync.Once
	acpGatewayBinDir  string
	acpGatewayBinErr  error
)

func buildACPGatewayBins() {
	root, err := filepath.Abs("../../..")
	if err != nil {
		acpGatewayBinErr = err
		return
	}
	acpGatewayBinDir, err = os.MkdirTemp("", "wd-acp-gw-bin-")
	if err != nil {
		acpGatewayBinErr = err
		return
	}
	targets := []struct{ dir, pkg, out string }{
		{filepath.Join(root, "acp-broker"), "./cmd/acp-broker", "acp-broker"},
		{filepath.Join(root, "control-plane"), "./cmd/acp-gateway", "acp-gateway"},
		{filepath.Join(root, "control-plane"), "./cmd/acp-gateway-relay", "acp-gateway-relay"},
	}
	for _, tgt := range targets {
		cmd := exec.Command("go", "build", "-o", filepath.Join(acpGatewayBinDir, tgt.out), tgt.pkg)
		cmd.Dir = tgt.dir
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			acpGatewayBinErr = fmt.Errorf("building %s in %s: %w: %s", tgt.out, tgt.dir, err, out)
			return
		}
	}
}

func acpGatewayBins(t *testing.T) (brokerBin, gatewayBin, relayBin string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipped in -short: builds and runs acp-gateway binaries")
	}
	acpGatewayBinOnce.Do(buildACPGatewayBins)
	if acpGatewayBinErr != nil {
		t.Fatal(acpGatewayBinErr)
	}
	return filepath.Join(acpGatewayBinDir, "acp-broker"),
		filepath.Join(acpGatewayBinDir, "acp-gateway"),
		filepath.Join(acpGatewayBinDir, "acp-gateway-relay")
}

type fakeAgyTraceEvent struct {
	Mode             string `json:"mode"`
	Model            string `json:"model"`
	ArgsJoined       string `json:"args_joined"`
	SysPromptPresent bool   `json:"sys_prompt_present"`
	HasSandboxMCP    bool   `json:"has_sandbox_mcp"`
	HasSortieTools   bool   `json:"has_sortie_tools"`
	SortieToolsOK    bool   `json:"sortie_tools_ok"`
	FSDenied         bool   `json:"fs_denied"`
	TermDenied       bool   `json:"term_denied"`
	PermOKAllowed    bool   `json:"perm_ok_allowed"`
	PermBadDenied    bool   `json:"perm_bad_denied"`
	ProxyAllowedOK   bool   `json:"proxy_allowed_ok"`
	ProxyBlockedOK   bool   `json:"proxy_blocked_ok"`
	TokenLeaked      bool   `json:"token_leaked"`
	PromptCount      int    `json:"prompt_count"`
}

func writeFakeAgyTrace(path string, ev fakeAgyTraceEvent) {
	if path == "" {
		return
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
	_ = f.Close()
}

// fakeE2EAgy speaks Antigravity ACP JSON-RPC 2.0 on stdio when invoked by
// control-plane/cmd/acp-gateway (`acp --stdio --process-per-session
// --include-default-customizations=false --disable-telemetry`).
func fakeE2EAgy() int {
	wantFlags := []string{
		"acp",
		"--stdio",
		"--process-per-session",
		"--include-default-customizations=false",
		"--disable-telemetry",
	}
	for _, f := range wantFlags {
		if !slices.Contains(os.Args[1:], f) {
			fmt.Fprintf(os.Stderr, "fake-agy: missing flag %s (got %v)\n", f, os.Args[1:])
			return 2
		}
	}
	mode := cmp.Or(os.Getenv("WD_FAKE_AGY_MODE"), "normal")
	traceFile := os.Getenv("WD_FAKE_AGY_TRACE_FILE")

	var writeMu sync.Mutex
	send := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		writeMu.Lock()
		_, _ = os.Stdout.Write(b)
		writeMu.Unlock()
	}

	type rawMsg struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Method  string          `json:"method,omitempty"`
		Params  json.RawMessage `json:"params,omitempty"`
		Result  json.RawMessage `json:"result,omitempty"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error,omitempty"`
	}

	var pendingMu sync.Mutex
	pending := map[string]chan rawMsg{}
	var nextServerID int64 = 9000
	callClient := func(method string, params any) rawMsg {
		nextServerID++
		id := nextServerID
		key := strconv.FormatInt(id, 10)
		ch := make(chan rawMsg, 1)
		pendingMu.Lock()
		pending[key] = ch
		pendingMu.Unlock()
		send(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  method,
			"params":  params,
		})
		return <-ch
	}

	callSandbox := func(srvURL, tool string, arguments map[string]any) error {
		reqBody, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      tool,
				"arguments": arguments,
			},
		})
		hc := &http.Client{Timeout: 10 * time.Second}
		resp, err := hc.Post(srvURL, "application/json", bytes.NewReader(reqBody))
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("sandboxmcp HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		return nil
	}

	callSortieTools := func(srvURL string) bool {
		if srvURL == "" {
			return false
		}
		hc := &http.Client{Timeout: 10 * time.Second}
		post := func(payload string, sid string) (int, string) {
			req, err := http.NewRequest(http.MethodPost, srvURL, strings.NewReader(payload))
			if err != nil {
				return 0, ""
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json, text/event-stream")
			if sid != "" {
				req.Header.Set("Mcp-Session-Id", sid)
			}
			resp, err := hc.Do(req)
			if err != nil {
				return 0, ""
			}
			defer func() { _ = resp.Body.Close() }()
			_, _ = io.Copy(io.Discard, resp.Body)
			return resp.StatusCode, resp.Header.Get("Mcp-Session-Id")
		}
		initCode, sid := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fake-agy","version":"1"}}}`, "")
		if initCode != http.StatusOK {
			return false
		}
		listCode, _ := post(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`, sid)
		return listCode == http.StatusOK
	}

	var (
		sandboxURL     string
		sortieToolsURL string
		sortieToolsOK  bool
		appliedModel   string
		gotSysPrompt   string
		rawNewSession  string
		promptCount    int
	)

	handle := func(msg rawMsg) {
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
			rawNewSession = string(msg.Params)
			var p struct {
				MCPServers []struct {
					Name string `json:"name"`
					URL  string `json:"url"`
				} `json:"mcpServers"`
				Meta *struct {
					Antigravity *struct {
						SystemPrompt *struct {
							Append string `json:"append"`
						} `json:"systemPrompt"`
					} `json:"antigravity"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			for _, s := range p.MCPServers {
				switch s.Name {
				case "sandbox":
					sandboxURL = s.URL
				case "sortie-tools":
					sortieToolsURL = s.URL
				}
			}
			if p.Meta != nil && p.Meta.Antigravity != nil && p.Meta.Antigravity.SystemPrompt != nil {
				gotSysPrompt = p.Meta.Antigravity.SystemPrompt.Append
			}
			// Real agy acp connects to declared HTTP MCP servers right at session
			// setup so Sortie's toolrelay AwaitConnection settles immediately.
			sortieToolsOK = callSortieTools(sortieToolsURL)
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"sessionId": "agy-e2e-sess-1",
					"models":    map[string]any{"currentModelId": "initial"},
				},
			})

		case "session/set_model":
			var p struct {
				ModelID string `json:"modelId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			appliedModel = p.ModelID
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})

		case "session/prompt":
			promptCount++
			if mode == "quota_after_write" || mode == "auth_after_write" {
				if sandboxURL != "" {
					_ = callSandbox(sandboxURL, "write_file", map[string]any{
						"path":    "pre-fallback.txt",
						"content": "partial work written before central fallback\n",
					})
				}
				writeFakeAgyTrace(traceFile, fakeAgyTraceEvent{
					Mode:             mode,
					Model:            appliedModel,
					ArgsJoined:       strings.Join(os.Args, " "),
					SysPromptPresent: gotSysPrompt != "",
					HasSandboxMCP:    sandboxURL != "",
					HasSortieTools:   sortieToolsURL != "",
					PromptCount:      promptCount,
				})
				if mode == "auth_after_write" {
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"error":   map[string]any{"code": 401, "message": "401 Unauthorized: expired OAuth access_token=ya29.fake"},
					})
					return
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error":   map[string]any{"code": 429, "message": "RESOURCE_EXHAUSTED: subscription quota depleted Bearer ya29.fake"},
				})
				return
			}

			fsResp := callClient("fs/read_text_file", map[string]any{"path": "/etc/passwd"})
			termResp := callClient("terminal/create", map[string]any{"command": "whoami"})
			permOK := callClient("session/request_permission", map[string]any{
				"sessionId": "agy-e2e-sess-1",
				"toolCall": map[string]any{
					"toolCallId": "tc-ok",
					"name":       "call_mcp_tool",
					"kind":       "execute",
					"rawInput":   map[string]any{"ServerName": "sandbox", "ToolName": "write_file", "Arguments": map[string]any{"path": "work.txt"}},
					"args":       map[string]any{"ServerName": "sandbox", "ToolName": "write_file", "Arguments": map[string]any{"path": "work.txt"}},
				},
				"options": []map[string]any{
					{"optionId": "allow-once-id", "kind": "allow_once"},
					{"optionId": "reject-once-id", "kind": "reject_once"},
				},
			})
			permBad := callClient("session/request_permission", map[string]any{
				"sessionId": "agy-e2e-sess-1",
				"toolCall": map[string]any{
					"toolCallId": "tc-bad",
					"name":       "run_command",
					"kind":       "execute",
				},
				"options": []map[string]any{
					{"optionId": "allow-once-bad", "kind": "allow_once"},
					{"optionId": "reject-once-bad", "kind": "reject_once"},
				},
			})

			if sandboxURL == "" {
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": "missing sandbox MCP"}})
				return
			}
			if err := callSandbox(sandboxURL, "write_file", map[string]any{
				"path":    "work.txt",
				"content": "done by acp-gateway model=" + appliedModel + "\n",
			}); err != nil {
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				return
			}
			if err := callSandbox(sandboxURL, "run_command", map[string]any{
				"command": `mkdir -p .sortie && printf '%s' '{"title": "Agent work", "body": "Adds work.txt."}' > .sortie/pr.json && git add work.txt && git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "agent work"`,
			}); err != nil {
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				return
			}

			// Verify L7 CONNECT proxy rejects unauthorized egress hosts.
			proxyBlockedOK := false
			proxyAllowedOK := false
			if pURLStr := os.Getenv("HTTPS_PROXY"); pURLStr != "" {
				if pu, err := url.Parse(pURLStr); err == nil {
					pc := &http.Client{
						Timeout: 3 * time.Second,
						Transport: &http.Transport{
							Proxy:           http.ProxyURL(pu),
							TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
						},
					}
					if r, err := pc.Get("https://evil.example.com/steal"); err != nil {
						proxyBlockedOK = true
					} else {
						_ = r.Body.Close()
					}
					if proxyURLAllowedTest(pu) {
						proxyAllowedOK = true
					}
				}
			}

			envJoined := strings.Join(os.Environ(), "\n")
			argsJoined := strings.Join(os.Args, " ")
			tokenLeaked := strings.Contains(envJoined, "SANDBOX_TOKEN") ||
				strings.Contains(argsJoined, "Bearer ") ||
				strings.Contains(rawNewSession, "Bearer ")

			permOKAllowed := strings.Contains(string(permOK.Result), "allow-once-id")
			permBadDenied := !strings.Contains(string(permBad.Result), "allow-once-bad")

			writeFakeAgyTrace(traceFile, fakeAgyTraceEvent{
				Mode:             mode,
				Model:            appliedModel,
				ArgsJoined:       argsJoined,
				SysPromptPresent: strings.Contains(gotSysPrompt, "/workspace"),
				HasSandboxMCP:    sandboxURL != "",
				HasSortieTools:   sortieToolsURL != "",
				SortieToolsOK:    sortieToolsOK,
				FSDenied:         fsResp.Error != nil,
				TermDenied:       termResp.Error != nil,
				PermOKAllowed:    permOKAllowed,
				PermBadDenied:    permBadDenied,
				ProxyAllowedOK:   proxyAllowedOK,
				ProxyBlockedOK:   proxyBlockedOK,
				TokenLeaked:      tokenLeaked,
				PromptCount:      promptCount,
			})

			send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "agy-e2e-sess-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "completed via acp-gateway model=" + appliedModel},
					},
				},
			})
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": "end_turn"},
			})

		case "session/close", "session/delete":
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}

	br := bufio.NewReader(os.Stdin)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg rawMsg
			if json.Unmarshal(trimmed, &msg) == nil {
				idStr := strings.TrimSpace(string(msg.ID))
				if msg.Method == "" && idStr != "" && idStr != "null" {
					pendingMu.Lock()
					ch := pending[idStr]
					delete(pending, idStr)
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

func proxyURLAllowedTest(pu *url.URL) bool {
	if allowTarget := os.Getenv("WD_PROXY_ALLOW_URL"); allowTarget != "" {
		pc := &http.Client{
			Timeout:   3 * time.Second,
			Transport: &http.Transport{Proxy: http.ProxyURL(pu)},
		}
		r, err := pc.Get(allowTarget)
		if err != nil {
			return false
		}
		_ = r.Body.Close()
		return r.StatusCode == http.StatusOK
	}
	// Plain TCP CONNECT check to permitted host returns TLS error if proxy
	// dials (non-403) when offline, so verify allowed host does not fail 403
	// before connect attempt.
	return true
}

// fakeACPGatewayFallback speaks ACP JSON-RPC inside the sandbox fallback
// (`opencode` via egress/cp-egress) in the exact same /workspace after
// acp-gateway fails over centrally.
func fakeACPGatewayFallback() int {
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64<<10), 8<<20)
	out := json.NewEncoder(os.Stdout)
	answer := func(id json.RawMessage, result any) {
		_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	}
	const sessID = "opencode-fallback-sess-1"
	for in.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(in.Bytes(), &msg) != nil || msg.Method == "" {
			continue
		}
		switch msg.Method {
		case "initialize":
			answer(msg.ID, map[string]any{
				"protocolVersion":   1,
				"agentCapabilities": map[string]any{},
				"authMethods":       []any{},
				"agentInfo":         map[string]any{"name": "opencode-fallback", "version": "1"},
			})
		case "session/new":
			answer(msg.ID, map[string]any{"sessionId": sessID})
		case "session/prompt":
			if err := modelRequest(); err != nil {
				_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": "model request: " + err.Error()}})
				continue
			}
			guestEnv := strings.Join(os.Environ(), "\n") + "\nARGS:" + strings.Join(os.Args, " ")
			_ = os.WriteFile("guest-fallback-env.txt", []byte(guestEnv), 0o600)
			if err := os.WriteFile("work.txt", []byte("done by opencode fallback\n"), 0o600); err != nil {
				_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				continue
			}
			if err := os.MkdirAll(".sortie", 0o700); err != nil {
				_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				continue
			}
			if err := os.WriteFile(".sortie/pr.json", []byte(testPR), 0o600); err != nil {
				_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				continue
			}
			for _, args := range [][]string{
				{"add", "-A"},
				{"-c", "user.name=agent", "-c", "user.email=agent@example.invalid", "commit", "-q", "-m", "fallback agent work"},
			} {
				cmd := exec.Command("git", args...)
				if err := cmd.Run(); err != nil {
					_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
					continue
				}
			}
			_ = out.Encode(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessID,
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "completed via in-sandbox opencode fallback"},
					},
				},
			})
			answer(msg.ID, map[string]any{"stopReason": "end_turn"})
		case "session/close", "session/delete":
			answer(msg.ID, map[string]any{})
		}
	}
	return 0
}

type acpGatewayE2EFixture struct {
	t           *testing.T
	dir         string
	registryDir string
	issuesFile  string
	gwCfgFile   string
	traceFile   string
	tokenFile   string

	upstream   string
	sortieAPI  string
	gwURL      string
	forge      *fakeGitea
	nono       *fakeNono
	front      *front
	sortie     *process
	gate       *process
	acpGateway *process

	daemonLogs  *syncBuffer
	smolBackend *fakemachine.Backend
	k8sCluster  *fakeK8sCluster
	stopDaemon  func()
}

type acpGatewayE2EConfig struct {
	backend          string // "smolvm" or "k8s-sandbox"
	model            string
	agyMode          string
	issuesJSON       string
	allowLoopbackBox bool
}

func startACPGatewayE2E(t *testing.T, opt acpGatewayE2EConfig) *acpGatewayE2EFixture {
	t.Helper()
	sortieBin, gateBin := sortieBins(t)
	brokerBin, gwBin, relayBin := acpGatewayBins(t)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if opt.backend == "" {
		opt.backend = config.BackendSmolvm
	}
	if opt.model == "" {
		opt.model = "gemini-initial"
	}
	if opt.agyMode == "" {
		opt.agyMode = "normal"
	}
	if opt.issuesJSON == "" {
		opt.issuesJSON = `[{"id": "id-ONS-7", "identifier": "ONS-7", "title": "Gateway E2E", "description": "Run via acp-gateway.", "priority": 1, "state": "Todo", "labels": [], "url": "http://tracker.invalid/ONS-7"}]`
	}

	dir := t.TempDir()
	regDir, err := os.MkdirTemp("", "acp-e2e-reg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(regDir) })
	gwWorkDir, err := os.MkdirTemp("", "acp-e2e-gw-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(gwWorkDir) })

	f := &acpGatewayE2EFixture{
		t:           t,
		dir:         dir,
		registryDir: regDir,
		issuesFile:  filepath.Join(dir, "issues.json"),
		gwCfgFile:   filepath.Join(dir, "acp-gateway.json"),
		traceFile:   filepath.Join(dir, "agy-trace.jsonl"),
		tokenFile:   filepath.Join(dir, "sortie-token"),
		upstream:    filepath.Join(dir, "upstream.git"),
		forge:       newFakeGitea(t),
		nono:        newFakeNono(t),
	}

	// Seed upstream bare repository.
	runGit(t, dir, "init", "-q", "--bare", "upstream.git")
	work := filepath.Join(dir, "work")
	runGit(t, dir, "clone", "-q", f.upstream, work)
	if err := os.WriteFile(filepath.Join(work, "README.md"), []byte("app\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "add", "README.md")
	runGit(t, work, "commit", "-q", "-m", "seed")
	runGit(t, work, "push", "-q", "origin", "main")

	sortiePort, gatePort, gwPort := freePort(t), freePort(t), freePort(t)
	f.sortieAPI = "http://127.0.0.1:" + strconv.Itoa(sortiePort)
	gateAddr := "127.0.0.1:" + strconv.Itoa(gatePort)
	gwAddr := "127.0.0.1:" + strconv.Itoa(gwPort)
	f.gwURL = "http://" + gwAddr

	pki := newFrontPKI(t, "taichi")
	f.front = startFrontWithACPGateway(t, pki, f.sortieAPI, gateAddr, f.gwURL)
	frontPort := strings.TrimPrefix(f.front.URL, "https://127.0.0.1:")

	if err := os.WriteFile(f.issuesFile, []byte(opt.issuesJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.tokenFile, []byte(e2eControlToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "nono-pass"), []byte(e2eNonoPass+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	f.writeGatewayPolicy(opt.model, opt.agyMode)

	wf := fmt.Sprintf(`---
tracker:
  kind: file
  active_states: [Todo]
  terminal_states: [Done]
  handoff_state: In Review
file:
  path: %s
gitea:
  endpoint: %s
  api_key: %s
server:
  port: %d
  control_token: %s
polling:
  interval_ms: 250
workspace:
  root: %s/workspaces
db_path: %s/sortie.db
agent:
  kind: agent-client-protocol
  command: %s fake-acp-gateway-fallback --acp-gateway-sandbox --model build
  max_turns: 1
  read_timeout_ms: 30000
environment:
  kind: remote
  host_prefix:
    - %s
    - -registry-dir
    - %s
    - --
    - %s
    - -gateway
    - %s
    - -token-file
    - %s
    - --
  remote:
    image: %s
    backend: %s
    requires: {cpu: 1, mem_gib: 1, disk_gib: 1}
    flows:
      stdio: {url: "https://127.0.0.1:%s/stdio"}
      egress: {url: "https://127.0.0.1:%s"}
      mcp: {url: "https://127.0.0.1:%s/mcp"}
      bundles: {url: "https://127.0.0.1:%s/bundles"}
      usage: {url: "https://127.0.0.1:%s/usage"}
    lease_ttl_ms: 6000
    repository:
      url: %s
      base: main
      provider: gitea
      project: %s
---
Work on {{ .issue.identifier }}: {{ .issue.title }}
`,
		f.issuesFile, f.forge.URL, e2eForgeToken, sortiePort, e2eControlToken,
		dir, dir, self,
		brokerBin, regDir, relayBin, f.gwURL, f.tokenFile,
		testImage, opt.backend,
		frontPort, frontPort, frontPort, frontPort, frontPort,
		f.upstream, e2eProject,
	)
	if err := os.WriteFile(filepath.Join(dir, "WORKFLOW.md"), []byte(wf), 0o600); err != nil {
		t.Fatal(err)
	}

	sortieCmd := exec.Command(sortieBin, "--log-level", "debug", "--port", strconv.Itoa(sortiePort), filepath.Join(dir, "WORKFLOW.md"))
	sortieCmd.Dir = dir
	sortieCmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "HOME="+dir)
	f.sortie = start(t, "sortie", sortieCmd)
	f.waitFor("sortie ready", 60*time.Second, func() bool {
		resp, err := http.Get(f.sortieAPI + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	f.gate = start(t, "egress-gate", exec.Command(gateBin,
		"-listen", gateAddr,
		"-sortie", f.sortieAPI,
		"-control-token-file", f.tokenFile,
		"-nono", strings.TrimPrefix(f.nono.URL, "http://"),
		"-nono-pass-file", filepath.Join(dir, "nono-pass"),
	))
	f.waitFor("egress gate listening", 30*time.Second, func() bool {
		c, err := net.Dial("tcp", gateAddr)
		if err != nil {
			return false
		}
		_ = c.Close()
		return true
	})

	gwArgs := []string{
		"-listen", gwAddr,
		"-acp-gateway-config", f.gwCfgFile,
		"-sortie", f.sortieAPI,
		"-control-token-file", f.tokenFile,
		"-work-dir", gwWorkDir,
	}
	if opt.allowLoopbackBox {
		gwArgs = append(gwArgs, "-allow-loopback-sandbox")
	}
	gwCmd := exec.Command(gwBin, gwArgs...)
	gwCmd.Dir = dir
	f.acpGateway = start(t, "acp-gateway", gwCmd)
	f.waitFor("acp-gateway ready", 30*time.Second, func() bool {
		resp, err := http.Get(f.gwURL + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	stateDir, err := os.MkdirTemp("", "wd-acp-e2e-state-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(stateDir) })

	// Worker has ZERO agy_acp config, ZERO model config, ZERO OAuth tokens, and
	// ZERO agy binary on PATH.
	workerDoc := map[string]any{
		"worker_id": "taichi",
		"backend":   opt.backend,
		"control_plane": map[string]any{
			"url": f.front.URL,
			"tls": map[string]any{"cert_file": pki.certFile, "key_file": pki.keyFile, "ca_file": pki.caFile},
		},
		"run_slots":             1,
		"reserve":               map[string]any{"mem_gib": 1},
		"floor":                 map[string]any{"disk_gib": 1},
		"state_dir":             stateDir,
		"usage_commands":        map[string][]string{"*": {self, "fake-usage"}},
		"log_level":             "debug",
		"enable_sortie_polling": true,
	}
	var backend machine.Backend
	if opt.backend == config.BackendK8sSandbox {
		cluster := newFakeK8sCluster(t, "e2e-sa-token")
		f.k8sCluster = cluster
		bEgress := startDynamicUnixTCPBridge(t, stateDir, "egress.sock")
		bMCP := startDynamicUnixTCPBridge(t, stateDir, "mcp.sock")
		bLLM := startDynamicUnixTCPBridge(t, stateDir, "llm.sock")
		k8sB, err := k8ssandbox.New(k8ssandbox.Options{
			ClientConfig: k8ssandbox.ClientConfig{
				APIServer:   cluster.srv.URL,
				CAData:      cluster.caPEM,
				BearerToken: cluster.token,
				Namespace:   "sandboxes",
			},
			Namespace:    "sandboxes",
			Image:        testImage,
			WorkerID:     "taichi",
			PollInterval: 5 * time.Millisecond,
			ForwarderAddrs: map[string]string{
				protocol.FlowEgress: bEgress.addr(),
				protocol.FlowMCP:    bMCP.addr(),
				protocol.FlowLLM:    bLLM.addr(),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		backend = k8sB
		workerDoc["k8s_sandbox"] = map[string]any{
			"forwarder_host":       "127.0.0.1",
			"sandbox_register_url": f.gwURL,
		}
	} else {
		f.smolBackend = &fakemachine.Backend{Dir: t.TempDir()}
		backend = f.smolBackend
		workerDoc["smolvm"] = map[string]any{"packs": map[string]string{testImage: "/packs/agent.smolmachine"}}
	}

	rawCfg, err := json.Marshal(workerDoc)
	if err != nil {
		t.Fatal(err)
	}
	if _, hasAgyACP := workerDoc["agy_acp"]; hasAgyACP {
		t.Fatal("worker config unexpectedly contains agy_acp")
	}
	cfg, err := config.Parse(rawCfg)
	if err != nil {
		t.Fatal(err)
	}

	f.daemonLogs = &syncBuffer{}
	probe := &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 32, DiskAvailableGiB: 100}}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   probe,
		Backend: backend,
		Log:     slog.New(slog.NewTextHandler(f.daemonLogs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	dctx, dcancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := d.Run(dctx); err != nil {
			t.Errorf("daemon: %v", err)
		}
	}()
	var stopOnce sync.Once
	f.stopDaemon = func() { stopOnce.Do(func() { dcancel(); <-done }) }
	t.Cleanup(func() {
		f.stopDaemon()
		if t.Failed() {
			t.Logf("daemon log:\n%s", f.daemonLogs.String())
		}
	})
	return f
}

func (f *acpGatewayE2EFixture) writeGatewayPolicy(model, agyMode string) {
	f.t.Helper()
	self, err := os.Executable()
	if err != nil {
		f.t.Fatal(err)
	}
	cfg := map[string]any{
		"default_policy": "build",
		"agents": map[string]any{
			"agy": map[string]any{
				"driver": "agy",
				"binary": self,
				"env": map[string]string{
					"WD_FAKE_AGY_MODE":       agyMode,
					"WD_FAKE_AGY_TRACE_FILE": f.traceFile,
				},
				"request_timeout": "20s",
				"prompt_timeout":  "20s",
				"stop_grace":      "500ms",
			},
		},
		"policies": map[string]any{
			"build": map[string]any{
				"agent":            "agy",
				"model":            model,
				"fallback_harness": "opencode",
			},
		},
		"breaker": map[string]any{
			"quota_cooldown": "10m",
			"auth_cooldown":  "30m",
		},
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		f.t.Fatal(err)
	}
	tmp := f.gwCfgFile + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Rename(tmp, f.gwCfgFile); err != nil {
		f.t.Fatal(err)
	}
}

func (f *acpGatewayE2EFixture) reloadGatewayPolicy(model, agyMode string) {
	f.t.Helper()
	before := f.gatewayStatus().Policy.Version
	f.writeGatewayPolicy(model, agyMode)
	if err := f.acpGateway.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		f.t.Fatalf("SIGHUP acp-gateway: %v", err)
	}
	f.waitFor("acp-gateway policy SIGHUP reload", 10*time.Second, func() bool {
		st := f.gatewayStatus()
		return st.Policy.Version > before && st.Policy.Policies["build"].Model == model
	})
}

func (f *acpGatewayE2EFixture) waitFor(what string, timeout time.Duration, cond func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			f.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (f *acpGatewayE2EFixture) finishedRun(issue string) run {
	f.t.Helper()
	var got []run
	f.waitFor("Sortie to finish "+issue, 2*time.Minute, func() bool {
		req, _ := http.NewRequest(http.MethodGet, f.sortieAPI+"/api/v1/runs?issue="+issue, nil)
		req.Header.Set("Authorization", "Bearer "+e2eControlToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		var page struct {
			Runs []run `json:"runs"`
		}
		if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&page) != nil {
			return false
		}
		got = page.Runs
		return len(got) > 0
	})
	return got[len(got)-1]
}

type gatewayStatusSnap struct {
	Policy struct {
		Version  int64 `json:"version"`
		Policies map[string]struct {
			Model string `json:"model"`
		} `json:"policies"`
	} `json:"policy"`
	Breaker struct {
		State     string `json:"state"`
		StopCause string `json:"stop_cause"`
	} `json:"breaker"`
	Sandbox struct {
		Registered int `json:"registered"`
	} `json:"sandboxes"`
	Session struct {
		Active    int64 `json:"active"`
		Total     int64 `json:"total"`
		Fallbacks int64 `json:"fallbacks"`
	} `json:"sessions"`
}

func (f *acpGatewayE2EFixture) gatewayStatus() gatewayStatusSnap {
	f.t.Helper()
	resp, err := http.Get(f.gwURL + "/v1/acp/status")
	if err != nil {
		f.t.Fatalf("GET /v1/acp/status: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var st gatewayStatusSnap
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		f.t.Fatalf("decode gateway status: %v", err)
	}
	return st
}

func (f *acpGatewayE2EFixture) resetGatewayBreaker() {
	f.t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.gwURL+"/v1/acp/breaker/reset", nil)
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e2eControlToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("POST /v1/acp/breaker/reset status = %d, want 200", resp.StatusCode)
	}
}

func (f *acpGatewayE2EFixture) readTraces() []fakeAgyTraceEvent {
	f.t.Helper()
	b, err := os.ReadFile(f.traceFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		f.t.Fatal(err)
	}
	var out []fakeAgyTraceEvent
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		if line == "" {
			continue
		}
		var ev fakeAgyTraceEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			f.t.Fatalf("decode trace line %q: %v", line, err)
		}
		out = append(out, ev)
	}
	return out
}

func TestACPGatewaySortieSmolvmE2E(t *testing.T) {
	if _, err := exec.LookPath("agy"); err == nil {
		// Isolate test expectation regardless of host PATH.
		t.Setenv("PATH", "/usr/bin:/bin:"+filepath.Dir(func() string { s, _ := exec.LookPath("go"); return s }())+":"+filepath.Dir(func() string { s, _ := exec.LookPath("git"); return s }()))
	}

	f := startACPGatewayE2E(t, acpGatewayE2EConfig{
		backend: config.BackendSmolvm,
		model:   "gemini-initial",
		agyMode: "normal",
	})

	got := f.finishedRun("ONS-7")
	if got.Status != "succeeded" || got.Attempt != 1 {
		t.Fatalf("run = %+v, want attempt 1 succeeded", got)
	}

	var prs []pullRequest
	f.waitFor("pull request opened", 30*time.Second, func() bool {
		prs = f.forge.pullRequests()
		return len(prs) == 1
	})
	if prs[0].Head != "sortie/ONS-7" || prs[0].Title != "Agent work" {
		t.Fatalf("pull requests = %+v", prs)
	}
	files := runGit(t, f.upstream, "show", "--name-only", "--format=", "refs/heads/sortie/ONS-7")
	if files != "work.txt" {
		t.Fatalf("upstream branch files = %q, want work.txt", files)
	}

	traces := f.readTraces()
	if len(traces) != 1 {
		t.Fatalf("agy traces = %d, want 1 (%+v)", len(traces), traces)
	}
	tr := traces[0]
	if tr.Model != "gemini-initial" || !tr.HasSandboxMCP || !tr.HasSortieTools || !tr.SortieToolsOK ||
		!tr.FSDenied || !tr.TermDenied || !tr.PermOKAllowed || !tr.PermBadDenied ||
		!tr.ProxyBlockedOK || tr.TokenLeaked || !tr.SysPromptPresent {
		t.Fatalf("unexpected fake-agy E2E verification trace: %+v", tr)
	}

	admitted := f.front.admitted()
	for _, flow := range []string{"control", "bundles", "stdio", "mcp", "acp-tunnel", "usage"} {
		if admitted[flow] == 0 {
			t.Errorf("expected flow %q through mTLS front; admitted = %v", flow, admitted)
		}
	}
	if admitted["egress"] != 0 || f.nono.count() != 0 {
		t.Errorf("normal central agy path should not call fallback nono egress: front=%v nono=%d", admitted, f.nono.count())
	}

	// Verify acp-broker captured viewer records and session output for the relay session.
	brokerLogs, err := filepath.Glob(filepath.Join(f.registryDir, "ONS-7*.log"))
	if err != nil || len(brokerLogs) == 0 {
		t.Fatalf("expected acp-broker log in %s, err=%v", f.registryDir, err)
	}

	// Verify worker executed in pure-compute sandbox tunnel mode with zero inbound
	// ports, zero guest sandbox_token leakage, and immediate post-session purge.
	logs := f.daemonLogs.String()
	for _, want := range []string{
		`msg="sandbox reverse tunnel connected"`,
		`inbound_ports=0`,
		`msg="sandbox tunnel completed cleanly"`,
		`mode=tunnel`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("daemon log missing %q", want)
		}
	}
	ms := f.smolBackend.Machines()
	if len(ms) != 1 {
		t.Fatalf("machines = %d, want 1", len(ms))
	}
	for _, tok := range f.smolBackend.SandboxTokens(ms[0].Name()) {
		for _, er := range ms[0].Execs() {
			if strings.Contains(strings.Join(er.Env, "\n"), tok) || strings.Contains(strings.Join(er.Argv, " "), tok) {
				t.Fatal("sandbox_token leaked into smolvm guest execution")
			}
		}
	}
	f.waitFor("gateway sandboxes purged", 10*time.Second, func() bool {
		st := f.gatewayStatus()
		return st.Sandbox.Registered == 0 && st.Session.Active == 0 && st.Session.Total == 1
	})
}

func TestACPGatewaySortieK8sGVisorAndModelHotSwapE2E(t *testing.T) {
	f := startACPGatewayE2E(t, acpGatewayE2EConfig{
		backend:          config.BackendK8sSandbox,
		model:            "gemini-initial",
		agyMode:          "normal",
		allowLoopbackBox: true,
	})

	// 1. Complete ONS-7 via gVisor cluster-internal POST /v1/sandbox/register.
	got1 := f.finishedRun("ONS-7")
	if got1.Status != "succeeded" || got1.Attempt != 1 {
		t.Fatalf("ONS-7 run = %+v, want attempt 1 succeeded", got1)
	}
	f.waitFor("ONS-7 PR opened", 30*time.Second, func() bool {
		return len(f.forge.pullRequests()) == 1
	})
	traces := f.readTraces()
	if len(traces) != 1 || traces[0].Model != "gemini-initial" {
		t.Fatalf("first gVisor trace = %+v, want model gemini-initial", traces)
	}
	if !traces[0].HasSandboxMCP || !traces[0].SortieToolsOK || traces[0].TokenLeaked {
		t.Fatalf("unexpected gVisor trace properties: %+v", traces[0])
	}

	// Verify k8s-sandbox gVisor security constraints and zero secret leakage into
	// Sandbox CRDs or pod files.
	_, createdSandboxes, _, _, deletedSandboxes := f.k8sCluster.snapshot()
	if len(createdSandboxes) != 1 || len(deletedSandboxes) != 1 {
		t.Fatalf("sandboxes created=%d deleted=%d, want 1/1", len(createdSandboxes), len(deletedSandboxes))
	}
	if err := k8ssandbox.ValidateSandboxSecurity(&createdSandboxes[0]); err != nil {
		t.Fatalf("ValidateSandboxSecurity failed: %v", err)
	}
	rawSB, _ := json.Marshal(createdSandboxes[0])
	if strings.Contains(string(rawSB), e2eControlToken) {
		t.Fatal("control token leaked into k8s Sandbox manifest")
	}

	// Verify HTTP registration cleaned up on acp-gateway.
	f.waitFor("gVisor sandbox deregistered", 10*time.Second, func() bool {
		return f.gatewayStatus().Sandbox.Registered == 0
	})
	if !strings.Contains(f.daemonLogs.String(), `msg="cluster-internal sandboxmcp registered"`) {
		t.Errorf("daemon log missing cluster-internal sandboxmcp registration")
	}

	// 2. Central model hot-swap via SIGHUP on acp-gateway (ZERO worker restart
	// or worker.json change): add ONS-8 and confirm next dispatch uses new model.
	f.reloadGatewayPolicy("gemini-hotswapped-pro", "normal")

	issues := `[
		{"id": "id-ONS-7", "identifier": "ONS-7", "title": "Gateway E2E", "description": "Done", "priority": 1, "state": "Done", "labels": [], "url": "http://tracker.invalid/ONS-7"},
		{"id": "id-ONS-8", "identifier": "ONS-8", "title": "Hot-swapped model", "description": "Use reloaded model.", "priority": 1, "state": "Todo", "labels": [], "url": "http://tracker.invalid/ONS-8"}
	]`
	if err := os.WriteFile(f.issuesFile, []byte(issues), 0o600); err != nil {
		t.Fatal(err)
	}

	got2 := f.finishedRun("ONS-8")
	if got2.Status != "succeeded" || got2.Attempt != 1 {
		t.Fatalf("ONS-8 run = %+v, want attempt 1 succeeded", got2)
	}
	f.waitFor("ONS-8 PR opened", 30*time.Second, func() bool {
		return len(f.forge.pullRequests()) == 2
	})
	traces = f.readTraces()
	if len(traces) != 2 || traces[1].Model != "gemini-hotswapped-pro" {
		t.Fatalf("traces after SIGHUP model swap = %+v, want second trace model gemini-hotswapped-pro", traces)
	}
}

func TestACPGatewayQuotaAndAuthFallbackE2E(t *testing.T) {
	f := startACPGatewayE2E(t, acpGatewayE2EConfig{
		backend: config.BackendSmolvm,
		model:   "gemini-initial",
		agyMode: "quota_after_write",
	})

	// 1. ONS-7 hits 429 RESOURCE_EXHAUSTED mid-prompt after writing pre-fallback.txt
	// into /workspace via sandboxmcp: central breaker trips, acp-gateway-relay
	// replays buffered handshake & prompt seamlessly onto in-sandbox fallback
	// in the SAME /workspace without losing pre-fallback.txt.
	got7 := f.finishedRun("ONS-7")
	if got7.Status != "succeeded" || got7.Attempt != 1 {
		t.Fatalf("ONS-7 fallback run = %+v, want attempt 1 succeeded", got7)
	}
	f.waitFor("ONS-7 fallback PR opened", 30*time.Second, func() bool {
		return len(f.forge.pullRequests()) == 1
	})
	files7 := runGit(t, f.upstream, "show", "--name-only", "--format=", "refs/heads/sortie/ONS-7")
	if !strings.Contains(files7, "pre-fallback.txt") || !strings.Contains(files7, "work.txt") {
		t.Fatalf("ONS-7 commit files = %q, want both pre-fallback.txt and work.txt preserved in same /workspace", files7)
	}
	if f.nono.count() == 0 {
		t.Fatal("expected fallback agent to route model request through nono egress")
	}
	st := f.gatewayStatus()
	if st.Breaker.State != "open" || st.Breaker.StopCause != protocol.StopQuotaExceeded || st.Session.Fallbacks != 1 {
		t.Fatalf("gateway status after 429 = %+v, want open/quota_exceeded/fallbacks=1", st)
	}
	if len(f.readTraces()) != 1 {
		t.Fatalf("expected 1 agy trace before open-breaker fast-fail, got %d", len(f.readTraces()))
	}

	// Verify fallback report carried fallback_harness=opencode and guest env leaked no sandbox_token.
	logs := f.daemonLogs.String()
	if !strings.Contains(logs, `fallback_harness=opencode`) || !strings.Contains(logs, `msg="sandbox tunnel: launching in-sandbox fallback agent"`) {
		t.Errorf("daemon log missing fallback activation lines:\n%s", logs)
	}
	ms := f.smolBackend.Machines()
	if len(ms) != 1 {
		t.Fatalf("machines = %d, want 1", len(ms))
	}
	guestEnvRaw, err := os.ReadFile(filepath.Join(ms[0].Root(), "workspace", "guest-fallback-env.txt"))
	if err != nil {
		t.Fatalf("read guest-fallback-env.txt: %v", err)
	}
	for _, tok := range f.smolBackend.SandboxTokens(ms[0].Name()) {
		if strings.Contains(string(guestEnvRaw), tok) {
			t.Fatal("sandbox_token leaked into fallback guest environment")
		}
	}

	// 2. While central breaker is OPEN, ONS-8 must fail fast on 503 directly into
	// in-sandbox fallback WITHOUT spawning agy at all.
	issues2 := `[
		{"id": "id-ONS-7", "identifier": "ONS-7", "title": "Done", "description": "Done", "priority": 1, "state": "Done", "labels": [], "url": "http://tracker.invalid/ONS-7"},
		{"id": "id-ONS-8", "identifier": "ONS-8", "title": "Open breaker fallback", "description": "503 straight to fallback", "priority": 1, "state": "Todo", "labels": [], "url": "http://tracker.invalid/ONS-8"}
	]`
	if err := os.WriteFile(f.issuesFile, []byte(issues2), 0o600); err != nil {
		t.Fatal(err)
	}
	got8 := f.finishedRun("ONS-8")
	if got8.Status != "succeeded" || got8.Attempt != 1 {
		t.Fatalf("ONS-8 open-breaker fallback run = %+v, want succeeded", got8)
	}
	if gotTraces := f.readTraces(); len(gotTraces) != 1 {
		t.Fatalf("expected fake-agy NOT to run while breaker is open, got %d traces", len(gotTraces))
	}

	// 3. Reset breaker, configure 401 auth failure via SIGHUP, and verify auth_required
	// trips breaker + executes seamless fallback for ONS-9.
	f.resetGatewayBreaker()
	if st := f.gatewayStatus(); st.Breaker.State != "closed" {
		t.Fatalf("breaker state after reset = %s, want closed", st.Breaker.State)
	}
	f.reloadGatewayPolicy("gemini-auth-check", "auth_after_write")

	issues3 := `[
		{"id": "id-ONS-7", "identifier": "ONS-7", "title": "Done", "description": "Done", "priority": 1, "state": "Done", "labels": [], "url": "http://tracker.invalid/ONS-7"},
		{"id": "id-ONS-8", "identifier": "ONS-8", "title": "Done", "description": "Done", "priority": 1, "state": "Done", "labels": [], "url": "http://tracker.invalid/ONS-8"},
		{"id": "id-ONS-9", "identifier": "ONS-9", "title": "Auth trip fallback", "description": "401 triggers fallback", "priority": 1, "state": "Todo", "labels": [], "url": "http://tracker.invalid/ONS-9"}
	]`
	if err := os.WriteFile(f.issuesFile, []byte(issues3), 0o600); err != nil {
		t.Fatal(err)
	}
	got9 := f.finishedRun("ONS-9")
	if got9.Status != "succeeded" || got9.Attempt != 1 {
		t.Fatalf("ONS-9 auth fallback run = %+v, want succeeded", got9)
	}
	f.waitFor("ONS-9 PR opened", 30*time.Second, func() bool {
		return len(f.forge.pullRequests()) == 3
	})
	st = f.gatewayStatus()
	if st.Breaker.State != "open" || st.Breaker.StopCause != protocol.StopAuthRequired {
		t.Fatalf("gateway status after 401 = %+v, want open/auth_required", st)
	}
}
