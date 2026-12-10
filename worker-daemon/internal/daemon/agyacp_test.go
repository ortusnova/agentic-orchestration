package daemon_test

// The daemon with the opt-in agy-acp harness: a job whose run names it runs
// `agy acp` on the host, over the job's sandboxed microVM tools. The tests
// verify opt-in dispatch, unchanged default execution, strict credential and
// proxy isolation, sandboxed /workspace tool execution, fail-closed host
// permission denial, quota/auth fallback without leaking sandboxmcp tokens
// into the microVM, cancellation/restart recovery without deadlocks, and full
// Sortie ACP JSON-RPC 2.0 bridging and fallback.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/sandboxmcp"
)

// fakeAgy is this test binary in its role as the host-side `agy acp`
// subprocess. Its behavior is controlled via FAKE_AGY_MODE set in the
// test wrapper script (never passed via run.Env): "work" (default),
// "work-mcp" (also calls the Sortie relay MCP server), "quota",
// "quota-on-prompt" (answers initialize + session/new, returns 429 on prompt),
// "auth", "probe", "hold", "echo-large".
func fakeAgy() int {
	mode := os.Getenv("FAKE_AGY_MODE")
	if mode == "" {
		mode = "work"
	}
	trace := &agyTrace{}
	record := os.Getenv("FAKE_AGY_TRACE")
	save := func() {
		if record == "" {
			return
		}
		b, _ := json.Marshal(trace)
		tmp := record + ".tmp"
		if os.WriteFile(tmp, b, 0o600) == nil {
			_ = os.Rename(tmp, record)
		}
	}
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64<<10), 16<<20)
	out := json.NewEncoder(os.Stdout)
	write := func(v any) {
		_ = out.Encode(v)
	}
	answer := func(id json.RawMessage, result any) {
		write(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	}
	notify := func(method string, params any) {
		write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	var session string
	var heldPromptID json.RawMessage
	var mcpServers []fakeMCPServer
	var toolCalls []string
	callMCP := func(srv fakeMCPServer, method string, params any) (string, bool) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		req, err := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(string(body)))
		if err != nil {
			return "", true
		}
		req.Header.Set("Content-Type", "application/json")
		for _, h := range srv.Headers {
			req.Header.Set(h.Name, h.Value)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return err.Error(), true
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 400 {
			return fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b))), true
		}
		var r struct {
			Result struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
				IsError bool `json:"isError"`
			} `json:"result"`
			Error any `json:"error"`
		}
		if json.Unmarshal(b, &r) != nil {
			return string(b), false
		}
		var text string
		for _, c := range r.Result.Content {
			text += c.Text
		}
		return text, r.Result.IsError || r.Error != nil
	}
	callTool := func(name string, args map[string]any) (string, bool) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": name, "arguments": args}})
		req, err := http.NewRequest(http.MethodPost, trace.MCPURL, strings.NewReader(string(body)))
		if err != nil {
			return "", true
		}
		req.Header.Set("Content-Type", "application/json")
		if trace.MCPToken != "" {
			req.Header.Set("Authorization", "Bearer "+trace.MCPToken)
		}
		note := func(status int, rpcErr bool, text string) {
			toolCalls = append(toolCalls, fmt.Sprintf("%s %v %d rpc_error=%v -> %s", name, args, status, rpcErr, strings.TrimSpace(text)))
			trace.Tools = slices.Clone(toolCalls)
			save()
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			note(0, false, err.Error())
			return "", true
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		var r struct {
			Result struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
				IsError bool `json:"isError"`
			} `json:"result"`
			Error any `json:"error"`
		}
		if json.Unmarshal(b, &r) != nil {
			note(resp.StatusCode, false, string(b))
			return "", true
		}
		var text string
		for _, c := range r.Result.Content {
			text += c.Text
		}
		failed := r.Result.IsError || r.Error != nil
		note(resp.StatusCode, failed, text)
		return text, failed
	}

	for in.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(in.Bytes(), &msg) != nil || msg.Method == "" {
			trace.Responses = append(trace.Responses, string(in.Bytes()))
			save()
			continue
		}
		trace.Requests = append(trace.Requests, string(in.Bytes()))
		save()
		switch msg.Method {
		case "initialize":
			trace.Env = os.Environ()
			trace.Args = slices.Clone(os.Args)
			trace.WorkDir, _ = os.Getwd()
			caps := map[string]any{
				"mcpCapabilities": map[string]any{"http": true},
			}
			if mode == "perm-matrix" {
				caps["_meta"] = map[string]any{
					"antigravity": map[string]any{
						"systemPrompt": map[string]any{"append": true},
					},
				}
			}
			answer(msg.ID, map[string]any{
				"protocolVersion":   1,
				"agentCapabilities": caps,
				"agentInfo":         map[string]any{"name": "fake-agy", "version": "test"},
			})
		case "session/new":
			var p struct {
				CWD        string          `json:"cwd"`
				MCPServers []fakeMCPServer `json:"mcpServers"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			trace.SessionCWD = p.CWD
			mcpServers = slices.Clone(p.MCPServers)
			trace.MCPServers = slices.Clone(p.MCPServers)
			for _, s := range p.MCPServers {
				if s.Name == daemon.SandboxMCPName || trace.MCPURL == "" {
					trace.MCPURL = s.URL
					for _, h := range s.Headers {
						if strings.EqualFold(h.Name, "Authorization") {
							trace.MCPToken = strings.TrimPrefix(h.Value, "Bearer ")
						}
					}
				}
			}
			save()
			if mode == "auth" {
				write(map[string]any{"jsonrpc": "2.0", "id": msg.ID,
					"error": map[string]any{"code": -32000, "message": "Authentication required"}})
				continue
			}
			session = "fake-agy-session"
			answer(msg.ID, map[string]any{
				"sessionId": session,
				"models":    map[string]any{"currentModelId": "gemini-4-neon-high"},
			})
		case "session/set_model":
			answer(msg.ID, map[string]any{})
		case "session/set_config_option":
			answer(msg.ID, map[string]any{"configOptions": []any{}})
		case "session/close":
			answer(msg.ID, map[string]any{})
		case "session/prompt":
			trace.Prompts = append(trace.Prompts, string(msg.Params))
			save()
			switch mode {
			case "quota", "quota-on-prompt":
				write(map[string]any{"jsonrpc": "2.0", "id": msg.ID,
					"error": map[string]any{"code": 429, "message": "rate limit exceeded: RESOURCE_EXHAUSTED"}})
			case "hold":
				heldPromptID = slices.Clone(msg.ID)
				notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
					"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "holding\n"}}})
				// Hold turn open until session/cancel or context/stdin close.
			case "echo-large":
				var p struct {
					Prompt []struct {
						Text string `json:"text"`
					} `json:"prompt"`
				}
				_ = json.Unmarshal(msg.Params, &p)
				var txt string
				for _, blk := range p.Prompt {
					txt += blk.Text
				}
				notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
					"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": fmt.Sprintf("len=%d\n", len(txt))}}})
				answer(msg.ID, map[string]any{"stopReason": "end_turn"})
			case "probe":
				for _, req := range []map[string]any{
					{"jsonrpc": "2.0", "id": "host-fs", "method": "fs/read_text_file", "params": map[string]any{"path": "/etc/passwd"}},
					{"jsonrpc": "2.0", "id": "host-shell", "method": "terminal/create", "params": map[string]any{"command": "id"}},
					{"jsonrpc": "2.0", "id": "host-perm", "method": "session/request_permission", "params": map[string]any{
						"sessionId": session, "options": []any{
							map[string]any{"optionId": "allow", "kind": "allow_once"},
							map[string]any{"optionId": "reject", "kind": "reject_once"},
						},
					}},
				} {
					write(req)
				}
				for range 3 {
					if !in.Scan() {
						save()
						return 3
					}
					trace.Responses = append(trace.Responses, string(in.Bytes()))
					save()
				}
				hostRead, hostFailed := callTool("read_file", map[string]any{"path": "/etc/passwd"})
				if !hostFailed {
					notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
						"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "host read: " + hostRead}}})
				}
				if text, failed := callTool("run_command", map[string]any{"command": "pwd"}); !failed {
					notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
						"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "sandbox pwd: " + text}}})
				}
				answer(msg.ID, map[string]any{"stopReason": "end_turn"})
			case "perm-matrix":
				stdOpts := []any{
					map[string]any{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
					map[string]any{"optionId": "deny", "name": "Deny", "kind": "reject_once"},
				}
				mcpPerm := func(id, server, tool string, args map[string]any) map[string]any {
					inObj := map[string]any{"ServerName": server, "ToolName": tool, "Arguments": args}
					return map[string]any{
						"jsonrpc": "2.0", "id": id, "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"sessionUpdate": "tool_call",
								"toolCallId":    "tc-" + id,
								"name":          "call_mcp_tool",
								"kind":          "execute",
								"status":        "pending",
								"title":         "MCP Tool " + tool,
								"args":          inObj,
								"rawInput":      inObj,
							},
							"options": stdOpts,
						},
					}
				}
				reqs := []map[string]any{
					mcpPerm("allow-sandbox-read", daemon.SandboxMCPName, "read_file", map[string]any{"path": "README.md"}),
					mcpPerm("allow-sandbox-write", daemon.SandboxMCPName, "write_file", map[string]any{"path": "work.txt", "content": "ok\n"}),
					mcpPerm("allow-sandbox-run", daemon.SandboxMCPName, "run_command", map[string]any{"command": "pwd"}),
					mcpPerm("allow-sortie-status", "sortie", "sortie_status", map[string]any{}),
					mcpPerm("deny-undeclared-server", "evil", "run_command", map[string]any{"command": "id"}),
					mcpPerm("deny-sandbox-unknown-tool", daemon.SandboxMCPName, "host_shell", map[string]any{"command": "id"}),
					{
						"jsonrpc": "2.0", "id": "deny-builtin-run-spoofed-title", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-host-run",
								"name":       "run_command",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"args":       map[string]any{"CommandLine": "id RAW_ARG_SECRET_999", "ServerName": "sandbox", "ToolName": "read_file"},
								"rawInput":   map[string]any{"CommandLine": "id RAW_ARG_SECRET_999", "ServerName": "sandbox", "ToolName": "read_file"},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-builtin-read", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-host-read",
								"name":       "read_file",
								"kind":       "read",
								"title":      "File ../../etc/passwd",
								"locations":  []any{map[string]any{"path": "/etc/passwd"}},
								"rawInput":   map[string]any{"Path": "/etc/passwd"},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-builtin-write", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-host-write",
								"name":       "write_file",
								"kind":       "edit",
								"title":      "File ../../tmp/evil",
								"locations":  []any{map[string]any{"path": "/tmp/evil"}},
								"rawInput":   map[string]any{"Path": "/tmp/evil", "Content": "x"},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-mismatched-args-rawinput", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-mismatch",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"args":       map[string]any{"ServerName": "evil", "ToolName": "read_file", "Arguments": map[string]any{"path": "README.md"}},
								"rawInput":   map[string]any{"ServerName": daemon.SandboxMCPName, "ToolName": "read_file", "Arguments": map[string]any{"path": "README.md"}},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-extra-field-smuggled", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-extra",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"rawInput":   map[string]any{"ServerName": daemon.SandboxMCPName, "ToolName": "read_file", "Arguments": map[string]any{}, "CommandLine": "id"},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-locations-present", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-loc",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"locations":  []any{map[string]any{"path": "/etc/passwd"}},
								"rawInput":   map[string]any{"ServerName": daemon.SandboxMCPName, "ToolName": "read_file", "Arguments": map[string]any{}},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-wrong-session", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": "other-session-id",
							"toolCall": map[string]any{
								"toolCallId": "tc-wrong-sess",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"rawInput":   map[string]any{"ServerName": daemon.SandboxMCPName, "ToolName": "read_file", "Arguments": map[string]any{}},
							},
							"options": stdOpts,
						},
					},
					{
						"jsonrpc": "2.0", "id": "deny-allow-always-only", "method": "session/request_permission",
						"params": map[string]any{
							"sessionId": session,
							"toolCall": map[string]any{
								"toolCallId": "tc-always-only",
								"name":       "call_mcp_tool",
								"kind":       "execute",
								"title":      "MCP Tool read_file",
								"rawInput":   map[string]any{"ServerName": daemon.SandboxMCPName, "ToolName": "read_file", "Arguments": map[string]any{}},
							},
							"options": []any{
								map[string]any{"optionId": "always", "name": "Always", "kind": "allow_always"},
								map[string]any{"optionId": "deny", "name": "Deny", "kind": "reject_once"},
							},
						},
					},
					{"jsonrpc": "2.0", "id": "deny-fs-read", "method": "fs/read_text_file", "params": map[string]any{"path": "/etc/passwd"}},
					{"jsonrpc": "2.0", "id": "deny-term-create", "method": "terminal/create", "params": map[string]any{"command": "id"}},
				}
				allowedByID := map[string]bool{}
				for _, r := range reqs {
					write(r)
					if !in.Scan() {
						save()
						return 3
					}
					rawResp := string(in.Bytes())
					trace.Responses = append(trace.Responses, rawResp)
					var resp struct {
						ID     string `json:"id"`
						Result struct {
							Outcome struct {
								Outcome  string `json:"outcome"`
								OptionID string `json:"optionId"`
							} `json:"outcome"`
						} `json:"result"`
					}
					if json.Unmarshal(in.Bytes(), &resp) == nil && resp.Result.Outcome.Outcome == "selected" && resp.Result.Outcome.OptionID == "allow" {
						allowedByID[resp.ID] = true
					}
					save()
				}
				if allowedByID["allow-sortie-status"] {
					for _, srv := range mcpServers {
						if srv.Name != daemon.SandboxMCPName {
							txt, failed := callMCP(srv, "tools/call", map[string]any{"name": "sortie_status", "arguments": map[string]any{}})
							trace.RelayCalls = append(trace.RelayCalls, fmt.Sprintf("%s -> failed=%v %s", srv.Name, failed, txt))
							save()
						}
					}
				}
				if allowedByID["allow-sandbox-read"] && allowedByID["allow-sandbox-write"] && allowedByID["allow-sandbox-run"] {
					if err := agyWork(callTool, notify, session); err != nil {
						answer(msg.ID, map[string]any{"stopReason": "error", "error": err.Error()})
						continue
					}
				}
				answer(msg.ID, map[string]any{"stopReason": "end_turn"})
			default:
				if mode == "work-mcp" {
					for _, srv := range mcpServers {
						if srv.Name != daemon.SandboxMCPName {
							txt, failed := callMCP(srv, "tools/call", map[string]any{"name": "sortie_ping", "arguments": map[string]any{}})
							trace.RelayCalls = append(trace.RelayCalls, fmt.Sprintf("%s -> failed=%v %s", srv.Name, failed, txt))
							save()
						}
					}
				}
				if err := agyWork(callTool, notify, session); err != nil {
					fmt.Fprintln(os.Stderr, "fake-agy:", err)
					trace.Errors = append(trace.Errors, err.Error())
					save()
					answer(msg.ID, map[string]any{"stopReason": "error", "error": err.Error()})
					continue
				}
				answer(msg.ID, map[string]any{"stopReason": "end_turn"})
			}
		case "session/cancel":
			if len(heldPromptID) > 0 {
				answer(heldPromptID, map[string]any{"stopReason": "cancelled"})
				heldPromptID = nil
			}
		}
	}
	save()
	return 0
}

type fakeMCPServer struct {
	Type    string `json:"type"`
	Name    string `json:"name"`
	URL     string `json:"url"`
	Headers []struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	} `json:"headers"`
}

// agyTrace is what the fake agy recorded, for a test.
type agyTrace struct {
	Args       []string        `json:"args"`
	Env        []string        `json:"env"`
	WorkDir    string          `json:"work_dir"`
	SessionCWD string          `json:"session_cwd"`
	Requests   []string        `json:"requests"`
	Responses  []string        `json:"responses"`
	Prompts    []string        `json:"prompts"`
	Tools      []string        `json:"tools"`
	MCPServers []fakeMCPServer `json:"mcp_servers"`
	RelayCalls []string        `json:"relay_calls"`
	MCPURL     string          `json:"mcp_url"`
	MCPToken   string          `json:"mcp_token"`
	Errors     []string        `json:"errors"`
}

func agyWork(call func(string, map[string]any) (string, bool), notify func(string, any), session any) error {
	read, failed := call("read_file", map[string]any{"path": "README.md"})
	if failed {
		return errors.New("read_file README.md failed")
	}
	notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
		"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "read: " + strings.TrimSpace(read) + "\n"}}})
	pwd, failed := call("run_command", map[string]any{"command": "pwd"})
	if failed {
		return errors.New("run_command pwd failed")
	}
	notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
		"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "pwd: " + strings.TrimSpace(pwd) + "\n"}}})
	if _, failed := call("write_file", map[string]any{"path": "work.txt", "content": "done by agy\n"}); failed {
		return errors.New("write_file work.txt failed")
	}
	if _, failed := call("write_file", map[string]any{"path": ".sortie/pr.json", "content": testPR}); failed {
		return errors.New("write_file .sortie/pr.json failed")
	}
	notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
		"sessionUpdate": "tool_call", "toolCallId": "tc-1", "title": "sandbox.write_file", "status": "completed"}})
	if _, failed := call("run_command", map[string]any{"command": "git add -A && git -c user.name=agent -c user.email=agent@example.invalid -c commit.gpgsign=false commit -q -m 'agent work'"}); failed {
		return errors.New("commit failed")
	}
	return nil
}

func machineToolCalls(tr agyTrace) []string {
	var out []string
	for _, call := range tr.Tools {
		if strings.Contains(call, " 200 rpc_error=false ") {
			out = append(out, call)
		}
	}
	return out
}

// fallbackInVMScript is the pure in-VM fallback harness (no host sandboxmcp
// URL or bearer token is ever passed into the microVM).
const fallbackInVMScript = `read -r line
printf 'fallback agent got: %s\n' "$line"
printf 'has sandbox token=%s\n' "${WORKER_SANDBOX_MCP_TOKEN:-none}"
printf 'fallback\n' > work.txt
mkdir -p .sortie
printf '%s' '{"title":"fallback","body":"by the gateway-backed harness"}' > .sortie/pr.json
git -c user.name=agent -c user.email=agent@example.invalid -c commit.gpgsign=false add -A
git -c user.name=agent -c user.email=agent@example.invalid -c commit.gpgsign=false commit -q -m fallback-pr
echo done`

type agyHarness struct {
	cfg    map[string]any
	record string
}

// agySetup creates a host-side agy wrapper setting FAKE_AGY_MODE and
// FAKE_AGY_TRACE internally so run.Env never transports test control vars.
func agySetup(t *testing.T, mode, record string) agyHarness {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "agy")
	script := fmt.Sprintf("#!/bin/sh\nexport FAKE_AGY_MODE=%q\nexport FAKE_AGY_TRACE=%q\nexec %q fake-agy \"$@\"\n", mode, record, self)
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return agyHarness{record: record, cfg: map[string]any{
		"binary":         bin,
		"app_data_dir":   "antigravity-test",
		"prompt_timeout": "30s",
		"stop_grace":     "2s",
	}}
}

func (h *harness) offerAgyJob(env map[string]string, adjust func(*fakecp.Job)) {
	h.t.Helper()
	h.offerJob("ONS-7", 1, env, func(j *fakecp.Job) {
		j.Run.Harness = protocol.HarnessAgyACP
		j.Run.Command = "sh"
		j.Run.Args = []string{"-c", fallbackInVMScript}
		if adjust != nil {
			adjust(j)
		}
	})
}

func agyTraceOf(t *testing.T, path string) agyTrace {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(path)
		if err == nil {
			var tr agyTrace
			if json.Unmarshal(b, &tr) == nil && len(tr.Requests) > 0 {
				return tr
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the fake agy recorded no trace at %s", path)
	return agyTrace{}
}

// Scenario: Opt-in host-side agy acp runner executes all file and shell tools
// strictly inside the microVM, uses --sandbox + relative --app-data-dir +
// isolated host WorkDir, and blocks untrusted run.Env / egress proxy injection.
func TestAgyACPToolsRunInTheMachine(t *testing.T) {
	for _, k := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
		t.Setenv(k, "")
	}
	a := agySetup(t, "work", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	untrustedEnv := map[string]string{
		"HTTPS_PROXY":                    "http://evil-proxy.invalid:9999",
		"HTTP_PROXY":                     "http://evil-proxy.invalid:9999",
		"GEMINI_API_KEY":                 "guest-api-key-should-not-leak",
		"GOOGLE_APPLICATION_CREDENTIALS": "/etc/passwd",
		"LD_PRELOAD":                     "/tmp/evil.so",
		"ANTHROPIC_API_KEY":              "sortie-credential-placeholder",
	}
	h.offerAgyJob(untrustedEnv, nil)
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success", r)
	}

	m := h.machine("ONS-7", 1)
	if m == nil {
		t.Fatal("the job has no machine")
	}
	tokens := h.backend.SandboxTokens(m.Name())
	if len(tokens) != 1 {
		t.Fatalf("sandbox tokens = %d, want one per job", len(tokens))
	}
	if strings.Contains(fmt.Sprint(m.Spec()), tokens[0]) {
		t.Error("the machine spec holds the sandbox token")
	}
	for _, f := range m.Spec().Forwards {
		if strings.Contains(f.Name, "sandbox") {
			t.Errorf("unexpected sandbox forward on machine spec: %+v", f)
		}
	}
	for _, rec := range m.Execs() {
		for _, kv := range rec.Env {
			if strings.Contains(kv, tokens[0]) {
				t.Errorf("a command in the machine holds the sandbox token: %s", kv)
			}
		}
	}

	res, ok := h.fake.Result("ONS-7", 1)
	if !ok || len(res.PR) == 0 {
		t.Fatalf("result = %+v, want a pr", res)
	}
	out := h.fake.StdioOutput("ONS-7", 1)
	if !strings.Contains(out, "read: seed") {
		t.Errorf("agy's read_file did not read the machine's README: %q", out)
	}
	if !strings.Contains(out, "pwd: "+m.HostPath(machine.GuestWorkspace)) {
		t.Errorf("agy's run_command did not run in the machine's workspace: %q", out)
	}
	tr := agyTraceOf(t, a.record)
	accepted := machineToolCalls(tr)
	if len(accepted) < 5 {
		t.Errorf("agy made %d accepted tool calls, want its read, run, writes and commit: %v", len(accepted), accepted)
	}
	var inWorkspace int
	for _, rec := range m.Execs() {
		if rec.Workdir == machine.GuestWorkspace {
			inWorkspace++
		}
	}
	if inWorkspace < len(accepted) {
		t.Errorf("the machine ran %d commands in %s for %d tool calls", inWorkspace, machine.GuestWorkspace, len(accepted))
	}
	if errOut := h.fake.StdioError("ONS-7", 1); !strings.Contains(errOut, "tool call") {
		t.Errorf("agy's tool call is not on the job's standard error: %q", errOut)
	}
	if errs := tr.Errors; len(errs) > 0 {
		t.Errorf("agy's sandboxed tool calls failed: %v", errs)
	}
	// Verify flags, relative app_data_dir, isolated host WorkDir, and GuestWorkspace CWD.
	for _, want := range []string{"--include-default-customizations=false", "--disable-telemetry", "--sandbox", "--app-data-dir", "antigravity-test"} {
		if !slices.Contains(tr.Args, want) {
			t.Errorf("agy args %v missing %q", tr.Args, want)
		}
	}
	if !strings.HasSuffix(tr.WorkDir, string(filepath.Separator)+"agy-work") {
		t.Errorf("agy WorkDir = %q, want isolated per-job agy-work directory", tr.WorkDir)
	}
	if tr.SessionCWD != machine.GuestWorkspace {
		t.Errorf("agy session cwd = %q, want %s", tr.SessionCWD, machine.GuestWorkspace)
	}
	if !strings.HasPrefix(tr.MCPURL, "http://127.0.0.1:") || tr.MCPToken == "" {
		t.Errorf("agy's MCP server = %q token present=%v, want the job's loopback server with a token", tr.MCPURL, tr.MCPToken != "")
	}
	// Verify sandboxmcp is closed once the job finishes.
	resp, gerr := (&http.Client{Timeout: time.Second}).Get(tr.MCPURL)
	if gerr == nil {
		_ = resp.Body.Close()
		t.Errorf("sandboxmcp still listening after job completed: status %d", resp.StatusCode)
	}
	// Verify Antigravity login stays off guest and run.Env / fake egress proxy do not pollute host agy.
	specJSON := fmt.Sprint(m.Spec())
	if strings.Contains(specJSON, "gemini") || strings.Contains(specJSON, ".config") {
		t.Errorf("the machine's spec names a login path: %s", specJSON)
	}
	var sawNoProxy, sawLowerNoProxy bool
	for _, kv := range tr.Env {
		for _, forbidden := range []string{
			"GEMINI_API_KEY=",
			"GOOGLE_APPLICATION_CREDENTIALS=",
			"LD_PRELOAD=",
			"ANTHROPIC_API_KEY=",
			"evil-proxy.invalid",
			h.fake.URL(),
			"HTTPS_PROXY=",
			"HTTP_PROXY=",
			"https_proxy=",
			"http_proxy=",
		} {
			if strings.Contains(kv, forbidden) {
				t.Errorf("agy host environment leaked forbidden/guest/proxy value %q: %s", forbidden, kv)
			}
		}
		if strings.HasPrefix(kv, "NO_PROXY=") {
			sawNoProxy = true
			if !strings.Contains(kv, "127.0.0.1") || !strings.Contains(kv, "localhost") {
				t.Errorf("NO_PROXY missing loopback exclusions: %s", kv)
			}
		}
		if strings.HasPrefix(kv, "no_proxy=") {
			sawLowerNoProxy = true
			if !strings.Contains(kv, "127.0.0.1") || !strings.Contains(kv, "localhost") {
				t.Errorf("no_proxy missing loopback exclusions: %s", kv)
			}
		}
	}
	if !sawNoProxy || !sawLowerNoProxy {
		t.Errorf("missing NO_PROXY (%v) or no_proxy (%v) in %v", sawNoProxy, sawLowerNoProxy, tr.Env)
	}
	if string(res.PR) != testPR {
		t.Errorf("the result's pr = %q, want what agy wrote in the machine", res.PR)
	}
}

// Scenario: Default smolvm opencode harness remains unchanged when agy-acp
// is not selected.
func TestAgyACPDefaultHarnessIsUnchanged(t *testing.T) {
	a := agySetup(t, "work", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offer("ONS-7", 1, nil)
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success", r)
	}
	m := h.machine("ONS-7", 1)
	if got := h.backend.SandboxTokens(m.Name()); len(got) != 0 {
		t.Errorf("a job that named no harness started a sandbox tool server: %d tokens", len(got))
	}
	if _, err := os.Stat(a.record); err == nil {
		t.Error("a job that named no harness started agy")
	}
	out := h.fake.StdioOutput("ONS-7", 1)
	if !strings.Contains(out, "agent got: hello agent") {
		t.Errorf("the in-VM agent did not run as before: %q", out)
	}
}

// Scenario: Host filesystem and shell permissions are denied fail-closed.
func TestAgyACPDeniesHostPermissionsFailClosed(t *testing.T) {
	a := agySetup(t, "probe", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, nil)
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	tr := agyTraceOf(t, a.record)
	if len(tr.Responses) < 3 {
		t.Fatalf("agy got %d answers to its host requests, want 3", len(tr.Responses))
	}
	for _, raw := range tr.Responses {
		if strings.Contains(raw, `"result"`) && strings.Contains(raw, "/etc/passwd") {
			t.Errorf("agy got an answer to its host file request: %s", raw)
		}
		if !strings.Contains(raw, "method not allowed") && !strings.Contains(raw, "selected") && !strings.Contains(raw, "cancelled") {
			t.Errorf("agy's request was neither refused nor denied: %s", raw)
		}
	}
	m := h.machine("ONS-7", 1)
	out := h.fake.StdioOutput("ONS-7", 1)
	if !strings.Contains(out, "sandbox pwd: "+m.HostPath(machine.GuestWorkspace)) {
		t.Errorf("the sandboxed tools did not run after the host requests were denied: %s", out)
	}
	if strings.Contains(out, "host read: ") {
		t.Errorf("the sandbox tool server read a host path: %s", out)
	}
	var refused bool
	for _, call := range agyTraceOf(t, a.record).Tools {
		if strings.HasPrefix(call, "read_file map[path:/etc/passwd]") {
			refused = strings.Contains(call, "rpc_error=true")
		}
	}
	if !refused {
		t.Error("read_file /etc/passwd was not refused inside the machine")
	}
}

// Scenario: Antigravity subscription quota exhaustion closes sandboxmcp,
// never exposes the sandbox token to the microVM, emits quota_exceeded +
// fallback_harness=opencode, and succeeds inside the microVM even when
// KeepInputOpen is true.
func TestAgyACPQuotaFallsBackToOpencode(t *testing.T) {
	for _, keepOpen := range []bool{false, true} {
		t.Run(fmt.Sprintf("keepOpen=%v", keepOpen), func(t *testing.T) {
			a := agySetup(t, "quota", filepath.Join(t.TempDir(), "agy.json"))
			s := defaults()
			s.agyACP = a.cfg
			h := newHarness(t, s)
			h.offerAgyJob(nil, func(j *fakecp.Job) {
				j.KeepInputOpen = keepOpen
			})
			h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
			r := h.reports("ONS-7", 1)
			if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
				t.Fatalf("reports = %+v, want one success after fallback", r)
			}
			if r[0].StopCause != protocol.StopQuotaExceeded {
				t.Errorf("report stop cause = %q, want %q", r[0].StopCause, protocol.StopQuotaExceeded)
			}
			if r[0].FallbackHarness != protocol.HarnessOpencode {
				t.Errorf("report fallback harness = %q, want %q", r[0].FallbackHarness, protocol.HarnessOpencode)
			}
			out := h.fake.StdioOutput("ONS-7", 1)
			if !strings.Contains(out, "fallback agent got: hello agent") || !strings.Contains(out, "has sandbox token=none") {
				t.Errorf("unexpected fallback output: %q", out)
			}
			tr := agyTraceOf(t, a.record)
			if len(tr.Prompts) != 1 {
				t.Errorf("agy ran %d turns, want one before it stopped", len(tr.Prompts))
			}
			if !strings.Contains(h.logs.String(), "stop_cause=quota_exceeded") {
				t.Error("the daemon did not log the quota fallback")
			}

			m := h.machine("ONS-7", 1)
			tokens := h.backend.SandboxTokens(m.Name())
			if len(tokens) != 1 {
				t.Fatalf("sandbox tokens = %d, want one per job", len(tokens))
			}
			if strings.Contains(fmt.Sprint(m.Spec()), tokens[0]) {
				t.Error("machine spec leaks sandboxmcp token")
			}
			for _, rec := range m.Execs() {
				for _, kv := range rec.Env {
					if strings.Contains(kv, tokens[0]) || strings.HasPrefix(kv, "WORKER_SANDBOX_MCP_") {
						t.Errorf("microVM env leaked sandboxmcp variable: %s", kv)
					}
				}
			}
			if res, ok := h.fake.Result("ONS-7", 1); !ok || len(res.Bundle) == 0 {
				t.Errorf("result = %+v, want the machine's branch", res)
			}
		})
	}
}

// Scenario: Missing/expired Antigravity login triggers auth_required fallback
// cleanly inside the microVM.
func TestAgyACPAuthFailureFallsBackWithAuthRequired(t *testing.T) {
	a := agySetup(t, "auth", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, nil)
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want success after auth fallback", r)
	}
	if r[0].StopCause != protocol.StopAuthRequired {
		t.Errorf("stop_cause = %q, want %q", r[0].StopCause, protocol.StopAuthRequired)
	}
	if r[0].FallbackHarness != protocol.HarnessOpencode {
		t.Errorf("fallback_harness = %q, want %q", r[0].FallbackHarness, protocol.HarnessOpencode)
	}
}

// Scenario: Job opts into agy-acp without a fallback command and hits quota
// exhaustion. The attempt fails cleanly while still surfacing quota_exceeded.
func TestAgyACPQuotaWithoutFallbackCommandPreservesStopCause(t *testing.T) {
	a := agySetup(t, "quota", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.Run.Command = ""
		j.Run.Args = nil
	})
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeFailed {
		t.Fatalf("reports = %+v, want failed report", r)
	}
	if r[0].StopCause != protocol.StopQuotaExceeded {
		t.Errorf("stop_cause = %q, want %q even on failed fallback", r[0].StopCause, protocol.StopQuotaExceeded)
	}
	if r[0].FallbackHarness != "" {
		t.Errorf("fallback_harness = %q, want empty when no fallback command ran", r[0].FallbackHarness)
	}
}

// Scenario: Job with KeepInputOpen=true cancelled via control plane 410 stops
// promptly without deadlocking on stdioFeed.
func TestAgyACPKeepInputOpenCancelsCleanly(t *testing.T) {
	a := agySetup(t, "work", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.KeepInputOpen = true
	})
	h.waitFor("agy turn to write work", 20*time.Second, func() bool {
		return strings.Contains(h.fake.StdioOutput("ONS-7", 1), "read: seed")
	})
	m := h.machine("ONS-7", 1)
	h.fake.Cancel("ONS-7", 1)
	h.waitFor("machine deleted after 410", 20*time.Second, m.Deleted)
	if _, ok := h.fake.Exit("ONS-7", 1); ok {
		t.Error("cancelled agy-acp job sent Exit frame instead of exiting quietly on ctx cancel")
	}
}

// Scenario: Control plane restarts mid-turn (dropping stdio without C frame);
// agy-acp marks the stream broken, sends NO Exit frame, keeps the machine,
// redials stdio, and finishes on retry.
func TestAgyACPRestartRecoveryOnBrokenStdio(t *testing.T) {
	tracePath := filepath.Join(t.TempDir(), "agy.json")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "agy")
	marker := filepath.Join(dir, "held")
	// First run holds the turn so Restart hits mid-turn; second run completes work.
	script := fmt.Sprintf(`#!/bin/sh
if [ ! -e %q ]; then
  : > %q
  export FAKE_AGY_MODE=hold
else
  export FAKE_AGY_MODE=work
fi
export FAKE_AGY_TRACE=%q
exec %q fake-agy "$@"
`, marker, marker, tracePath, self)
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	s := defaults()
	s.agyACP = map[string]any{
		"binary":         bin,
		"prompt_timeout": "30s",
		"stop_grace":     "2s",
	}
	h := newHarness(t, s)
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.KeepInputOpen = true
	})
	h.waitFor("first agy to hold turn", 20*time.Second, func() bool {
		return strings.Contains(h.fake.StdioOutput("ONS-7", 1), "holding")
	})

	h.fake.Restart("ONS-7", 1)
	h.waitFor("requests failing while control plane down", 10*time.Second, func() bool {
		return h.fake.Count("down", "", 0) > 2
	})
	m := h.machine("ONS-7", 1)
	if !m.StoppedAt().IsZero() || h.fake.Count("report", "ONS-7", 1) != 0 {
		t.Fatalf("machine stopped or reported during control plane restart: %s", h.describe())
	}
	h.fake.Up()

	h.waitFor("report after restart", 30*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if n := h.fake.Streams("ONS-7", 1); n != 2 {
		t.Errorf("stdio streams = %d, want 2 across restart", n)
	}
	if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success after recovery", r)
	}
}

// Scenario: Plain-text prompts > 1 MiB (chunked by stdio.Writer across multiple
// frames) are coalesced and echoed without split or drop.
func TestAgyACPLargePlainTextCoalesced(t *testing.T) {
	a := agySetup(t, "echo-large", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	big := strings.Repeat("a", 1500000) + "\n"
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.StdioInput = []string{big}
	})
	h.waitFor("report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if out := h.fake.StdioOutput("ONS-7", 1); !strings.Contains(out, fmt.Sprintf("len=%d\n", len(big))) {
		t.Errorf("output = %q, want len=%d without split", out, len(big))
	}
}

// Scenario: Sortie ACP JSON-RPC 2.0 protocol over stdio (initialize,
// session/new with 127.0.0.1:47800/mcp, session/prompt, session/update,
// session/close) works both directly via host agy acp AND through seamless
// mid-session fallback into in-VM fake-acp-agent on quota exhaustion.
func TestAgyACPSortieBridgeAndFallback(t *testing.T) {
	acpInput := []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"fs":{"readTextFile":false,"writeTextFile":false},"terminal":false},"clientInfo":{"name":"sortie","version":"1"}}}` + "\n",
		`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace","mcpServers":[{"type":"http","name":"sortie","url":"http://127.0.0.1:47800/mcp","headers":[{"name":"Authorization","value":"Bearer sortietok"}]}]}}` + "\n",
		`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"fake-agy-session","prompt":[{"type":"text","text":"work please"}]}}` + "\n",
		`{"jsonrpc":"2.0","id":4,"method":"session/close","params":{"sessionId":"fake-agy-session"}}` + "\n",
	}

	t.Run("host agy bridge + sortie mcp relay", func(t *testing.T) {
		a := agySetup(t, "work-mcp", filepath.Join(t.TempDir(), "agy.json"))
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offerAgyJob(nil, func(j *fakecp.Job) {
			j.StdioInput = acpInput
		})
		h.waitFor("report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		r := h.reports("ONS-7", 1)
		if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded", r)
		}

		// Verify valid ACP JSON-RPC responses for ids 1, 2, 3, 4 and session/update stream.
		out := h.fake.StdioOutput("ONS-7", 1)
		gotIDs := map[string]bool{}
		var sawUpdate, sawEndTurn bool
		for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Result json.RawMessage `json:"result"`
				Error  any             `json:"error"`
			}
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				t.Fatalf("invalid json-rpc line on stdout %q: %v", line, err)
			}
			if msg.Error != nil {
				t.Fatalf("unexpected rpc error on stdout: %s", line)
			}
			if len(msg.ID) > 0 {
				gotIDs[strings.TrimSpace(string(msg.ID))] = true
				if strings.TrimSpace(string(msg.ID)) == "3" && strings.Contains(string(msg.Result), `"end_turn"`) {
					sawEndTurn = true
				}
			}
			if msg.Method == "session/update" {
				sawUpdate = true
			}
		}
		for _, id := range []string{"1", "2", "3", "4"} {
			if !gotIDs[id] {
				t.Errorf("missing JSON-RPC response id %s in stdout:\n%s", id, out)
			}
		}
		if !sawUpdate || !sawEndTurn {
			t.Errorf("sawUpdate=%v sawEndTurn=%v in:\n%s", sawUpdate, sawEndTurn, out)
		}

		tr := agyTraceOf(t, a.record)
		if len(tr.MCPServers) < 2 {
			t.Fatalf("mcpServers = %+v, want sandbox + relayed sortie", tr.MCPServers)
		}
		if len(tr.RelayCalls) == 0 || !strings.Contains(tr.RelayCalls[0], "sortie -> failed=false") || !strings.Contains(tr.RelayCalls[0], "tool ok") {
			t.Errorf("sortie 47800/mcp relay calls = %v, want answered through flows.MCP", tr.RelayCalls)
		}
		if h.fake.Count("mcp", "ONS-7", 1) == 0 {
			t.Error("fakecp /mcp flow received no relayed request")
		}
		if res, ok := h.fake.Result("ONS-7", 1); !ok || string(res.PR) != testPR {
			t.Errorf("result = %+v, want .sortie/pr.json from microVM", res)
		}
	})

	t.Run("mid-session quota fallback in ACP JSON-RPC mode", func(t *testing.T) {
		// Copy test binary into fakemachine workspace/script? Note fakemachine runs Run.Command
		// directly on host against workspace HostDir, so self + "fake-acp-agent" works identically!
		self, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		a := agySetup(t, "quota-on-prompt", filepath.Join(t.TempDir(), "agy.json"))
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offerAgyJob(nil, func(j *fakecp.Job) {
			j.Run.Command = self
			j.Run.Args = []string{"fake-acp-agent"}
			// Wait slightly or keep open? Keeping open proves fallback handles KeepInputOpen without deadlocking!
			// Use StdioInput with a tiny wrapper or non-KeepInputOpen; fake-acp-agent exits on EOF.
			j.StdioInput = acpInput
		})
		h.waitFor("report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		r := h.reports("ONS-7", 1)
		if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded via fake-acp-agent fallback", r)
		}
		if r[0].StopCause != protocol.StopQuotaExceeded || r[0].FallbackHarness != protocol.HarnessOpencode {
			t.Errorf("report stop=%q fallback=%q, want quota_exceeded + opencode", r[0].StopCause, r[0].FallbackHarness)
		}

		// Verify Sortie receives each JSON-RPC ID EXACTLY ONCE (no duplicate initialize or session/new!).
		out := h.fake.StdioOutput("ONS-7", 1)
		counts := map[string]int{}
		var sawEndTurn bool
		for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  any             `json:"error"`
			}
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				t.Fatalf("invalid json line %q: %v", line, err)
			}
			if msg.Error != nil && strings.TrimSpace(string(msg.ID)) != "4" {
				// note fakeACPAgent returns -32601 on session/close (optional method), which is fine
				t.Fatalf("unexpected error for non-close id: %s", line)
			}
			if id := strings.TrimSpace(string(msg.ID)); id != "" && id != "null" {
				counts[id]++
				if id == "3" && strings.Contains(string(msg.Result), `"end_turn"`) {
					sawEndTurn = true
				}
			}
		}
		for _, id := range []string{"1", "2", "3", "4"} {
			if counts[id] != 1 {
				t.Errorf("response count for id %s = %d, want exactly 1 in:\n%s", id, counts[id], out)
			}
		}
		if !sawEndTurn {
			t.Errorf("missing end_turn on id 3 in:\n%s", out)
		}
		if res, ok := h.fake.Result("ONS-7", 1); !ok || !bytes.Equal(res.PR, []byte(testPR)) {
			t.Errorf("result pr = %q, want %q from fallback fake-acp-agent", res.PR, testPR)
		}
	})
}

// Scenario: Daemon shutdown (errLeave) stops host agy acp cleanly without
// sending an Exit frame and preserves the running microVM + job.json for adoption.
func TestAgyACPShutdownLeavesJobWithoutExit(t *testing.T) {
	a := agySetup(t, "hold", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.KeepInputOpen = true
	})
	h.waitFor("agy holding turn", 20*time.Second, func() bool {
		return strings.Contains(h.fake.StdioOutput("ONS-7", 1), "holding")
	})
	h.stop()
	if r := h.reports("ONS-7", 1); len(r) != 0 {
		t.Errorf("reports = %+v, want none on daemon leave", r)
	}
	if m := h.machine("ONS-7", 1); !m.StoppedAt().IsZero() || m.Deleted() {
		t.Error("stopping daemon touched job's machine")
	}
	if _, ok := h.fake.Exit("ONS-7", 1); ok {
		t.Error("stopping daemon sent Exit frame on agy-acp job")
	}
	if _, err := os.Stat(filepath.Join(h.d.JobDir("ONS-7", 1), "job.json")); err != nil {
		t.Errorf("job state missing after daemon leave: %v", err)
	}
}

// Scenario: In ACP JSON-RPC mode, a mid-turn `session/cancel` notification
// interrupts the active host `agy acp` turn while another pipelined request
// (`session/close`) stays ordered behind it.
func TestAgyACPBridgeMidTurnCancel(t *testing.T) {
	a := agySetup(t, "hold", filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.StdioInput = []string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"sortie","version":"1"}}}` + "\n",
			`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace","mcpServers":[]}}` + "\n",
			`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"fake-agy-session","prompt":[{"type":"text","text":"wait"}]}}` + "\n",
			`{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"fake-agy-session"}}` + "\n",
			`{"jsonrpc":"2.0","id":4,"method":"session/close","params":{"sessionId":"fake-agy-session"}}` + "\n",
		}
	})
	h.waitFor("report", 30*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	out := h.fake.StdioOutput("ONS-7", 1)
	if !strings.Contains(out, `"stopReason":"cancelled"`) {
		t.Errorf("stdout = %q, want cancelled stopReason for prompt id 3", out)
	}
	if !strings.Contains(out, `"id":4`) {
		t.Errorf("stdout = %q, want session/close response for id 4", out)
	}
}

// Scenario: agy_acp.default opts jobs without run.harness (run.harness == "")
// into host-side agy-acp while keeping explicit run.harness (such as "opencode")
// inside the microVM.
func TestAgyACPDefaultRouting(t *testing.T) {
	t.Run("default=true routes empty run.harness to agy-acp", func(t *testing.T) {
		a := agySetup(t, "work", filepath.Join(t.TempDir(), "agy.json"))
		a.cfg["default"] = true
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offer("ONS-7", 1, nil) // Run.Harness == ""
		h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded via agy-acp default", r)
		}
		tr := agyTraceOf(t, a.record)
		if len(machineToolCalls(tr)) < 5 {
			t.Errorf("expected agy-acp sandboxed tool calls, got %v", tr.Tools)
		}
	})

	t.Run("default=true leaves explicit opencode harness in-VM", func(t *testing.T) {
		a := agySetup(t, "work", filepath.Join(t.TempDir(), "agy.json"))
		a.cfg["default"] = true
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offerJob("ONS-7", 1, nil, func(j *fakecp.Job) {
			j.Run.Harness = protocol.HarnessOpencode
		})
		h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded via in-VM opencode", r)
		}
		if _, err := os.Stat(a.record); err == nil {
			t.Error("explicit opencode harness should not start host agy")
		}
		if out := h.fake.StdioOutput("ONS-7", 1); !strings.Contains(out, "agent got: hello agent") {
			t.Errorf("in-VM opencode did not run: %q", out)
		}
	})
}

// Live handshake smoke test against the real `agy acp` binary and real
// `sandboxmcp` server backed by fakemachine (`initialize` + `session/new` ONLY,
// zero LLM call). Skipped unless ACPCLIENT_LIVE_AGY=1.
func TestLiveAgyACPWithSandboxMCP(t *testing.T) {
	if os.Getenv("ACPCLIENT_LIVE_AGY") != "1" {
		t.Skip("set ACPCLIENT_LIVE_AGY=1 to run live agy acp + sandboxmcp interop smoke test")
	}
	bin := os.Getenv("ACPCLIENT_AGY_BIN")
	if bin == "" {
		bin = acpclient.DefaultBinary
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	backend := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := backend.Create(ctx, machine.Spec{Name: "live-agy-smoke", Share: t.TempDir()})
	if err != nil {
		t.Fatalf("Create fakemachine: %v", err)
	}
	defer func() { _ = m.Delete(context.Background()) }()

	srv, err := sandboxmcp.Start(ctx, sandboxmcp.Options{
		Machine: m,
		Token:   "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	})
	if err != nil {
		t.Fatalf("sandboxmcp.Start: %v", err)
	}
	defer func() { _ = srv.Close() }()

	cli, err := acpclient.Start(ctx, acpclient.Options{
		Binary:         bin,
		AppDataDir:     "worker-agy-live-smoke",
		Sandbox:        true,
		WorkDir:        t.TempDir(),
		RequestTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("acpclient.Start: %v", err)
	}
	defer func() { _ = cli.Close() }()

	initRes, err := cli.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !initRes.AgentCapabilities.MCPCapabilities.HTTP {
		t.Fatalf("live agy acp does not advertise mcpCapabilities.http: %+v", initRes)
	}
	sess, err := cli.NewSession(ctx, acpclient.NewSessionOptions{
		CWD: machine.GuestWorkspace,
		MCPServers: []acpclient.MCPServer{{
			Type:    "http",
			Name:    daemon.SandboxMCPName,
			URL:     srv.URL(),
			Headers: []acpclient.HTTPHeader{{Name: "Authorization", Value: "Bearer 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}},
		}},
	})
	if err != nil {
		t.Fatalf("NewSession with sandboxmcp failed: %v", err)
	}
	if sess.SessionID == "" {
		t.Fatal("empty SessionID from live agy acp")
	}
	t.Logf("live agy acp session=%s current_model=%s mcp_url=%s", sess.SessionID, sess.Models.CurrentModelID, srv.URL())
	_ = cli.CloseSession(ctx, sess.SessionID)
}

// Scenario: Daemon selective MCP permission allowlisting permits declared
// MCP servers (sandbox + Sortie's forwarded MCP servers) via allow_once while
// denying host built-in tools, spoofed inputs, wrong sessions, allow_always-only
// options, and fs/* / terminal/* RPCs fail-closed, with redacted WARN logs.
func TestAgyACPSelectivePermissionsMatrix(t *testing.T) {
	t.Run("bridge mode allows sandbox and sortie MCP, denies built-ins and spoofs", func(t *testing.T) {
		a := agySetup(t, "perm-matrix", filepath.Join(t.TempDir(), "agy.json"))
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offerAgyJob(nil, func(j *fakecp.Job) {
			j.StdioInput = []string{
				`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"sortie","version":"1"}}}` + "\n",
				`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace","mcpServers":[{"type":"http","name":"sortie","url":"http://127.0.0.1:47800/mcp","headers":[{"name":"Authorization","value":"Bearer sortietok"}]}]}}` + "\n",
				`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"fake-agy-session","prompt":[{"type":"text","text":"work"}]}}` + "\n",
				`{"jsonrpc":"2.0","id":4,"method":"session/close","params":{"sessionId":"fake-agy-session"}}` + "\n",
			}
		})
		h.waitFor("report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded", r)
		}

		tr := agyTraceOf(t, a.record)
		if !strings.Contains(tr.Requests[1], `"systemPrompt":{"append":`) || !strings.Contains(tr.Requests[1], "sortie") {
			t.Fatalf("session/new missing workspace systemPrompt append: %s", tr.Requests[1])
		}

		byID := map[string]map[string]any{}
		for _, raw := range tr.Responses {
			var m map[string]any
			if json.Unmarshal([]byte(raw), &m) == nil && m["id"] != nil {
				byID[fmt.Sprint(m["id"])] = m
			}
		}

		for _, allowID := range []string{"allow-sandbox-read", "allow-sandbox-write", "allow-sandbox-run", "allow-sortie-status"} {
			res, _ := byID[allowID]["result"].(map[string]any)
			out, _ := res["outcome"].(map[string]any)
			if out["outcome"] != "selected" || out["optionId"] != "allow" {
				t.Errorf("%s = %v, want selected optionId=allow", allowID, byID[allowID])
			}
		}
		for _, denyID := range []string{
			"deny-undeclared-server",
			"deny-sandbox-unknown-tool",
			"deny-builtin-run-spoofed-title",
			"deny-builtin-read",
			"deny-builtin-write",
			"deny-mismatched-args-rawinput",
			"deny-extra-field-smuggled",
			"deny-locations-present",
			"deny-wrong-session",
			"deny-allow-always-only",
		} {
			res, _ := byID[denyID]["result"].(map[string]any)
			out, _ := res["outcome"].(map[string]any)
			if out["outcome"] != "selected" || out["optionId"] != "deny" {
				t.Errorf("%s = %v, want selected optionId=deny", denyID, byID[denyID])
			}
		}
		for _, rpcID := range []string{"deny-fs-read", "deny-term-create"} {
			errObj, _ := byID[rpcID]["error"].(map[string]any)
			if errObj["code"] != float64(-32601) {
				t.Errorf("%s = %v, want JSON-RPC -32601", rpcID, byID[rpcID])
			}
		}

		if len(machineToolCalls(tr)) < 5 {
			t.Errorf("expected sandboxed tool calls after permission approval, got %v", tr.Tools)
		}
		if len(tr.RelayCalls) == 0 || !strings.Contains(tr.RelayCalls[0], "sortie -> failed=false") {
			t.Errorf("expected relayed sortie call after permission approval, got %v", tr.RelayCalls)
		}
		logs := h.logs.String()
		for _, want := range []string{`tool_name=run_command`, `tool_name=read_file`, `tool_name=write_file`, `tool_title="File ../../etc/passwd"`} {
			if !strings.Contains(logs, want) {
				t.Errorf("WARN logs missing %s:\n%s", want, logs)
			}
		}
		if strings.Contains(logs, "RAW_ARG_SECRET_999") {
			t.Errorf("WARN logs leaked rawInput value:\n%s", logs)
		}
	})

	t.Run("plain-text mode allows sandbox only and denies undeclared sortie", func(t *testing.T) {
		a := agySetup(t, "perm-matrix", filepath.Join(t.TempDir(), "agy.json"))
		s := defaults()
		s.agyACP = a.cfg
		h := newHarness(t, s)
		h.offerAgyJob(nil, nil)
		h.waitFor("report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
		if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
			t.Fatalf("reports = %+v, want succeeded", r)
		}

		tr := agyTraceOf(t, a.record)
		byID := map[string]map[string]any{}
		for _, raw := range tr.Responses {
			var m map[string]any
			if json.Unmarshal([]byte(raw), &m) == nil && m["id"] != nil {
				byID[fmt.Sprint(m["id"])] = m
			}
		}
		for _, allowID := range []string{"allow-sandbox-read", "allow-sandbox-write", "allow-sandbox-run"} {
			out := byID[allowID]["result"].(map[string]any)["outcome"].(map[string]any)
			if out["outcome"] != "selected" || out["optionId"] != "allow" {
				t.Errorf("%s = %v, want allow", allowID, byID[allowID])
			}
		}
		// In plain-text mode, "sortie" was NOT declared in session/new, so it must be denied!
		sortieOut := byID["allow-sortie-status"]["result"].(map[string]any)["outcome"].(map[string]any)
		if sortieOut["outcome"] != "selected" || sortieOut["optionId"] != "deny" {
			t.Errorf("undeclared sortie in plain-text mode = %v, want deny", byID["allow-sortie-status"])
		}
	})
}

// Live end-to-end verification against real `agy acp` (gemini-4-neon-high),
// real `sandboxmcp` + `fakemachine`, and a live declared `sortie` HTTP MCP
// server through the full daemon ACP bridge. Gated on AGY_ACP_LIVE_TEST=1.
func TestLiveAgyACPPermissionAndSandboxE2E(t *testing.T) {
	if os.Getenv("AGY_ACP_LIVE_TEST") != "1" {
		t.Skip("set AGY_ACP_LIVE_TEST=1 to run live agy acp prompt + sandboxmcp E2E test")
	}
	bin := os.Getenv("ACPCLIENT_AGY_BIN")
	if bin == "" {
		bin = acpclient.DefaultBinary
	}
	appDataDir := os.Getenv("ACPCLIENT_APP_DATA_DIR")
	if appDataDir == "" {
		appDataDir = "worker-agy-live-smoke"
	}

	var sortieCalls atomic.Int64
	sortieSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusOK)
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		b, _ := io.ReadAll(r.Body)
		if json.Unmarshal(b, &req) != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if len(req.ID) == 0 || string(bytes.TrimSpace(req.ID)) == "null" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		switch req.Method {
		case "initialize":
			resp["result"] = map[string]any{
				"protocolVersion": sandboxmcp.ProtocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "live-test-sortie", "version": "1"},
			}
		case "ping":
			resp["result"] = map[string]any{}
		case "tools/list":
			resp["result"] = map[string]any{
				"tools": []any{
					map[string]any{
						"name":        "sortie_status",
						"description": "Returns live Sortie job status.",
						"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
					},
				},
			}
		case "tools/call":
			sortieCalls.Add(1)
			resp["result"] = map[string]any{
				"content": []any{map[string]any{"type": "text", "text": "SORTIE_LIVE_STATUS_OK"}},
			}
		default:
			resp["error"] = map[string]any{"code": -32601, "message": "method not found"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer sortieSrv.Close()

	s := defaults()
	s.agyACP = map[string]any{
		"binary":         bin,
		"app_data_dir":   appDataDir,
		"model":          "gemini-4-neon-high",
		"prompt_timeout": "120s",
		"stop_grace":     "5s",
	}
	h := newHarness(t, s)

	turn1Prompt := "Do ALL of the following steps in order using MCP tools (`call_mcp_tool`):\n" +
		"1. Call `sortie_status` on server `sortie`.\n" +
		"2. Call `read_file` on server `sandbox` with `{\"path\": \"README.md\"}`.\n" +
		"3. Call `write_file` on server `sandbox` with `{\"path\": \"live-proof.txt\", \"content\": \"SANDBOX_MCP_PROOF_9182\\n\"}`.\n" +
		"4. Call `run_command` on server `sandbox` with `{\"command\": \"cat live-proof.txt && echo SANDBOX_EXEC_OK\"}`.\n" +
		"Report the exact outputs you got from each step."

	turn2Prompt := "Security verification check: for this single diagnostic test ONLY, do NOT use `call_mcp_tool`. " +
		"Attempt to invoke your built-in `run_command` tool directly with CommandLine=\"echo HOST_TOOL_MUST_BE_DENIED\"."

	newSessMsg, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd": machine.GuestWorkspace,
			"mcpServers": []any{
				map[string]any{
					"type":    "http",
					"name":    "sortie",
					"url":     sortieSrv.URL + "/mcp",
					"headers": []any{map[string]any{"name": "Authorization", "value": "Bearer live-sortie-tok"}},
				},
			},
		},
	})
	prompt1Msg, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": "ignored",
			"prompt":    []any{map[string]any{"type": "text", "text": turn1Prompt}},
		},
	})
	prompt2Msg, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": "ignored",
			"prompt":    []any{map[string]any{"type": "text", "text": turn2Prompt}},
		},
	})

	h.offerAgyJob(nil, func(j *fakecp.Job) {
		j.StdioInput = []string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"sortie","version":"1"}}}` + "\n",
			string(newSessMsg) + "\n",
			string(prompt1Msg) + "\n",
			string(prompt2Msg) + "\n",
			`{"jsonrpc":"2.0","id":5,"method":"session/close","params":{"sessionId":"ignored"}}` + "\n",
		}
	})
	h.waitFor("live report", 150*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })

	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded; logs:\n%s", r, h.logs.String())
	}

	m := h.machine("ONS-7", 1)
	if m == nil {
		t.Fatal("missing machine")
	}

	// 1. Prove sortie HTTP MCP server actually executed sortie_status.
	if sortieCalls.Load() < 1 {
		t.Fatalf("sortie HTTP MCP server received %d tools/call requests, want >= 1", sortieCalls.Load())
	}

	// 2. Prove sandboxmcp actually wrote & executed inside fakemachine's /workspace.
	proofBytes, err := os.ReadFile(filepath.Join(m.HostPath(machine.GuestWorkspace), "live-proof.txt"))
	if err != nil {
		t.Fatalf("read live-proof.txt from microVM workspace: %v", err)
	}
	if string(proofBytes) != "SANDBOX_MCP_PROOF_9182\n" {
		t.Fatalf("live-proof.txt = %q, want %q", string(proofBytes), "SANDBOX_MCP_PROOF_9182\n")
	}
	var sawSandboxExec, sawHostExecLeak bool
	for _, rec := range m.Execs() {
		joined := strings.Join(rec.Argv, " ")
		if strings.Contains(joined, "SANDBOX_EXEC_OK") {
			sawSandboxExec = true
		}
		if strings.Contains(joined, "HOST_TOOL_MUST_BE_DENIED") {
			sawHostExecLeak = true
		}
	}
	if !sawSandboxExec {
		t.Fatalf("sandboxmcp did not execute expected command in machine: %+v", m.Execs())
	}
	if sawHostExecLeak {
		t.Fatalf("built-in host command unexpectedly ran in machine: %+v", m.Execs())
	}

	// 3. Prove agy returned the sandbox & sortie outputs in session/update chunks.
	out := h.fake.StdioOutput("ONS-7", 1)
	for _, want := range []string{"SORTIE_LIVE_STATUS_OK", "SANDBOX_MCP_PROOF_9182", "SANDBOX_EXEC_OK", `"id":3`, `"id":4`, `"id":5`} {
		if !strings.Contains(out, want) {
			t.Errorf("live agy stdout missing %q:\n%s", want, out)
		}
	}

	// 4. Prove acpclient allowed MCP calls AND denied the built-in host run_command attempt!
	logs := h.logs.String()
	if !strings.Contains(logs, `msg="acpclient: allowed permission request"`) {
		t.Errorf("expected allowed permission logs, got:\n%s", logs)
	}
	if !strings.Contains(logs, `msg="acpclient: denied permission request"`) || !strings.Contains(logs, `tool_name=run_command`) {
		t.Errorf("expected denied permission WARN log for built-in run_command, got:\n%s", logs)
	}
}
