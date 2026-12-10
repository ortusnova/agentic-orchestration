package daemon_test

// The daemon with the opt-in agy-acp harness: a job whose run names it runs
// `agy acp` on the host, over the job's sandboxed microVM tools. The
// scenarios are the ones the story names: opt-in dispatch, unchanged default
// execution, sandboxed tool execution in /workspace, fail-closed host
// permission denial, and the quota-exhaustion fallback signal.

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// fakeAgy is this test binary in its role as the host-side `agy acp`
// subprocess: it speaks the Agent Client Protocol on its standard streams,
// one JSON-RPC message per line, and, per turn, calls the sandbox MCP server
// it was given to read and write the workspace and to run a command. Its
// mode comes from FAKE_AGY_MODE: "work" (default), which writes and commits
// work.txt and .sortie/pr.json in the workspace and prints the file it read
// and the command output as message chunks; "quota", which answers a turn
// with a 429; "probe", which sends host file and terminal requests before
// its turn, so that the client's denial shows. FAKE_AGY_TRACE, when set,
// records each request and response, for a test to check what agy was given.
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
	in.Buffer(make([]byte, 0, 64<<10), 8<<20)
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
	var session any
	// toolCalls is every tool call the fake made, as "<name> in <cwd>",
	// recorded with the result and in the trace, so a test can see which
	// server answered and where the call ran.
	var toolCalls []string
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
			// A response to a server request (a denial answer): record it.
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
			answer(msg.ID, map[string]any{
				"protocolVersion": 1,
				"agentCapabilities": map[string]any{
					"mcpCapabilities": map[string]any{"http": true},
				},
				"agentInfo": map[string]any{"name": "fake-agy", "version": "test"},
			})
		case "session/new":
			var p struct {
				MCPServers []struct {
					Name    string `json:"name"`
					URL     string `json:"url"`
					Headers []struct {
						Name  string `json:"name"`
						Value string `json:"value"`
					} `json:"headers"`
				} `json:"mcpServers"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			for _, s := range p.MCPServers {
				trace.MCPURL = s.URL
				for _, h := range s.Headers {
					if strings.EqualFold(h.Name, "Authorization") {
						trace.MCPToken = strings.TrimPrefix(h.Value, "Bearer ")
					}
				}
			}
			session = "fake-agy-session"
			answer(msg.ID, map[string]any{
				"sessionId": "fake-agy-session",
				"models":    map[string]any{"currentModelId": "gemini-fake"},
			})
		case "session/set_model":
			answer(msg.ID, map[string]any{})
		case "session/close":
			answer(msg.ID, map[string]any{})
		case "session/prompt":
			trace.Prompts = append(trace.Prompts, string(msg.Params))
			save()
			switch mode {
			case "quota":
				write(map[string]any{"jsonrpc": "2.0", "id": msg.ID,
					"error": map[string]any{"code": 429, "message": "rate limit exceeded: RESOURCE_EXHAUSTED"}})
			case "probe":
				// Ask the client for host files and a host shell: every
				// one must be refused, and nothing may reach this host.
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
				// Read the denials as responses, in order.
				for range 3 {
					if !in.Scan() {
						save()
						return 3
					}
					trace.Responses = append(trace.Responses, string(in.Bytes()))
					save()
				}
				// A host path the agent might name is refused, and nothing
				// on the host reads it.
				hostRead, hostFailed := callTool("read_file", map[string]any{"path": "/etc/passwd"})
				if !hostFailed {
					notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
						"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "host read: " + hostRead}}})
				}
				// Then use the sandboxed tool to prove the tools still work.
				if text, failed := callTool("run_command", map[string]any{"command": "pwd"}); !failed {
					notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{
						"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "sandbox pwd: " + text}}})
				}
				answer(msg.ID, map[string]any{"stopReason": "end_turn"})
			default:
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
			// a notification: no answer.
		}
	}
	save()
	return 0
}

// agyTrace is what the fake agy recorded, for a test.
type agyTrace struct {
	Args      []string `json:"args"`
	Env       []string `json:"env"`
	Requests  []string `json:"requests"`
	Responses []string `json:"responses"`
	Prompts   []string `json:"prompts"`
	Tools     []string `json:"tools"`
	MCPURL    string   `json:"mcp_url"`
	MCPToken  string   `json:"mcp_token"`
	Errors    []string `json:"errors"`
}

// agyWork is one turn: read the workspace's README through the sandbox tool,
// run a command there, write work.txt and .sortie/pr.json, commit, and say
// what it read and ran as message chunks.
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

// machineToolCalls is the tool calls the trace recorded that the server
// accepted: a call it turned down at its door (401) or in the workspace
// (an MCP error) is not one. Every accepted call ran in the job's machine.
func machineToolCalls(tr agyTrace) []string {
	var out []string
	for _, call := range tr.Tools {
		if strings.Contains(call, " 200 rpc_error=false ") {
			out = append(out, call)
		}
	}
	return out
}

// fakeAgentScript is the gateway-backed fallback harness in the fallback
// scenario: it reads its prompt, calls the sandbox tool server it is given,
// speaks MCP streamable HTTP's initialize to it as an in-VM agent does,
// writes .sortie/pr.json through it and commits, so the fallback is visibly
// the sandboxed in-VM agent and not the host-side agy.
const fakeAgentScript = `read -r line
printf 'fallback agent got: %s\n' "$line"
printf 'fallback uses sandbox tools: %s\n' "${WORKER_SANDBOX_MCP_URL}"
rpc() {
  curl -sS -X POST -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
    -H "Authorization: Bearer ${WORKER_SANDBOX_MCP_TOKEN}" -d "$1" "${WORKER_SANDBOX_MCP_URL}"
}
rpc '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"fallback","version":"1"}}}' >/dev/null
rpc '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"write_file","arguments":{"path":".sortie/pr.json","content":"{\"title\":\"fallback\",\"body\":\"by the gateway-backed harness\"}"}}}' >/dev/null
rpc '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"git -c user.name=agent -c user.email=agent@example.invalid -c commit.gpgsign=false add -A && git -c user.name=agent -c user.email=agent@example.invalid -c commit.gpgsign=false commit -q -m fallback-pr"}}}' >/dev/null
echo done`

// agyHarness is a host with the agy-acp harness configured, and the path
// where the fake agy records its trace.
type agyHarness struct {
	cfg    map[string]any
	record string
}

// agySetup is a host with the agy-acp harness configured to a wrapper that
// runs this test binary in its fake-agy role.
func agySetup(t *testing.T, record string) agyHarness {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "agy")
	script := fmt.Sprintf("#!/bin/sh\nexec %q fake-agy \"$@\"\n", self)
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil { // #nosec G306 -- a test's executable
		t.Fatal(err)
	}
	return agyHarness{record: record, cfg: map[string]any{
		"binary":         bin,
		"prompt_timeout": "30s",
		"stop_grace":     "2s",
	}}
}

// offerAgyJob offers a job that opts into the agy-acp harness. The offer's
// command is the gateway-backed fallback harness, a shell script run in the
// machine; the run's environment carries the fake agy's mode and trace.
func (h *harness) offerAgyJob(id string, attempt int, a agyHarness, mode string, adjust func(*fakecp.Job)) {
	h.t.Helper()
	h.offerJob(id, attempt, map[string]string{"FAKE_AGY_MODE": mode, "FAKE_AGY_TRACE": a.record}, func(j *fakecp.Job) {
		j.Run.Harness = protocol.HarnessAgyACP
		j.Run.Command = "sh"
		j.Run.Args = []string{"-c", fakeAgentScript}
		if adjust != nil {
			adjust(j)
		}
	})
}

// agyTraceOf reads the trace the fake agy recorded.
func agyTraceOf(t *testing.T, path string) agyTrace {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(path) // #nosec G304 -- the test's own temp file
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
// strictly inside the microVM. A job that opts into the agy-acp harness
// provisions its machine, starts a per-job sandbox tool server over it, runs
// agy acp host-side with the sandbox as its only MCP server and the login off
// the guest, and returns the workspace branch from the microVM.
func TestAgyACPToolsRunInTheMachine(t *testing.T) {
	a := agySetup(t, filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob("ONS-7", 1, a, "work", nil)
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success", r)
	}

	// The session's MCP server is the per-job sandbox tool server, and its
	// token is not in the machine's spec or environment.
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
	for _, rec := range m.Execs() {
		for _, kv := range rec.Env {
			if strings.Contains(kv, tokens[0]) {
				t.Errorf("a command in the machine holds the sandbox token: %s", kv)
			}
		}
	}

	// The workspace branch reached the result, with the agent's commit.
	res, ok := h.fake.Result("ONS-7", 1)
	if !ok || len(res.PR) == 0 {
		t.Fatalf("result = %+v, want a pr", res)
	}
	out := h.fake.StdioOutput("ONS-7", 1)
	// read_file read the machine's seeded README, and run_command ran there:
	// fakemachine maps /workspace into its directory, so the path proves the
	// tool call reached the machine's workspace and not this host's.
	if !strings.Contains(out, "read: seed") {
		t.Errorf("agy's read_file did not read the machine's README: %q", out)
	}
	if !strings.Contains(out, "pwd: "+m.HostPath(machine.GuestWorkspace)) {
		t.Errorf("agy's run_command did not run in the machine's workspace: %q", out)
	}
	// Every file and shell tool call the server accepted ran in the
	// machine: the machine recorded a command, with its workspace as the
	// work directory, for each one.
	accepted := machineToolCalls(agyTraceOf(t, a.record))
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
	// A tool call is progress on the job's standard error.
	if errOut := h.fake.StdioError("ONS-7", 1); !strings.Contains(errOut, "tool call") {
		t.Errorf("agy's tool call is not on the job's standard error: %q", errOut)
	}
	tr := agyTraceOf(t, a.record)
	if errs := tr.Errors; len(errs) > 0 {
		t.Errorf("agy's sandboxed tool calls failed: %v", errs)
	}
	// agy runs with the built-in customizations off, as the client's flags
	// require, and its only MCP server is the per-job loopback one.
	if !slices.Contains(tr.Args, "--include-default-customizations=false") {
		t.Errorf("agy was started without the isolation flag: %v", tr.Args)
	}
	if !strings.HasPrefix(tr.MCPURL, "http://127.0.0.1:") || tr.MCPToken == "" {
		t.Errorf("agy's MCP server = %q token present=%v, want the job's loopback server with a token", tr.MCPURL, tr.MCPToken != "")
	}
	// The Antigravity login, kept to the host, is not in the machine: not in
	// its spec, not in any command's environment there.
	specJSON := fmt.Sprint(m.Spec())
	if strings.Contains(specJSON, "gemini") || strings.Contains(specJSON, ".config") {
		t.Errorf("the machine's spec names a login path: %s", specJSON)
	}
	for _, kv := range tr.Env {
		if strings.HasPrefix(kv, "GEMINI_API_KEY=") || strings.HasPrefix(kv, "GOOGLE_APPLICATION_CREDENTIALS=") {
			t.Errorf("agy's environment holds a credential other than its host-side login: %s", kv)
		}
	}
	// agy's write_file and commit went through the machine: the job's
	// .sortie/pr.json reached the result uncommitted, and the machine ran
	// the commit agy asked for.
	if string(res.PR) != testPR {
		t.Errorf("the result's pr = %q, want what agy wrote in the machine", res.PR)
	}
	var committed bool
	for _, rec := range m.Execs() {
		line := strings.Join(rec.Argv, " ")
		if strings.Contains(line, "commit") && strings.Contains(line, "agent work") {
			committed = true
		}
	}
	if !committed {
		t.Error("agy's commit did not run through the machine")
	}
}

// Scenario: Default smolvm opencode harness remains unchanged when agy-acp
// is not selected. A job that names no harness runs its command in the
// machine, with no sandbox tool server and no agy.
func TestAgyACPDefaultHarnessIsUnchanged(t *testing.T) {
	a := agySetup(t, filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	// The job runs the existing in-VM fake agent, no harness named.
	h.offer("ONS-7", 1, nil)
	h.waitFor("the report", 20*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	if r := h.reports("ONS-7", 1); len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success", r)
	}
	m := h.machine("ONS-7", 1)
	if got := h.backend.SandboxTokens(m.Name()); len(got) != 0 {
		t.Errorf("a job that named no harness started a sandbox tool server: %d tokens", len(got))
	}
	for _, f := range m.Spec().Forwards {
		if f.Name == daemon.SandboxMCPForward {
			t.Error("a job that named no harness got the sandbox tool server forward")
		}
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
// agy asks the client for a host file, a host shell and a permission; each
// is refused, and its sandboxed tools still work.
func TestAgyACPDeniesHostPermissionsFailClosed(t *testing.T) {
	a := agySetup(t, filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob("ONS-7", 1, a, "probe", nil)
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
	// A host path through the sandbox tool server is refused too: the
	// tool server names no host file, and nothing of the host was read.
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

// Scenario: Antigravity subscription quota exhaustion emits a deterministic
// fallback signal. agy answers a turn with 429; the daemon stops it, signals
// quota_exceeded, and the gateway-backed harness runs in the same machine,
// which returns the result.
func TestAgyACPQuotaFallsBackToOpencode(t *testing.T) {
	a := agySetup(t, filepath.Join(t.TempDir(), "agy.json"))
	s := defaults()
	s.agyACP = a.cfg
	h := newHarness(t, s)
	h.offerAgyJob("ONS-7", 1, a, "quota", nil)
	h.waitFor("the report", 60*time.Second, func() bool { return h.fake.Count("report", "ONS-7", 1) > 0 })
	r := h.reports("ONS-7", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want one success after the fallback", r)
	}
	if r[0].StopCause != protocol.StopQuotaExceeded {
		t.Errorf("report stop cause = %q, want %q", r[0].StopCause, protocol.StopQuotaExceeded)
	}
	if r[0].FallbackHarness != protocol.HarnessOpencode {
		t.Errorf("report fallback harness = %q, want %q", r[0].FallbackHarness, protocol.HarnessOpencode)
	}
	out := h.fake.StdioOutput("ONS-7", 1)
	if !strings.Contains(out, "fallback agent got: hello agent") {
		t.Errorf("the gateway-backed harness did not run: %q", out)
	}
	// The agy subprocess is gone: its trace shows only the quota turn.
	tr := agyTraceOf(t, a.record)
	if len(tr.Prompts) != 1 {
		t.Errorf("agy ran %d turns, want one before it stopped", len(tr.Prompts))
	}
	if !strings.Contains(h.logs.String(), "stop_cause=quota_exceeded") {
		t.Error("the daemon did not log the quota fallback")
	}
	// The fallback stays sandboxed: it runs in the same machine, over the
	// same per-job tool server, whose token the guest holds only for the
	// fallback, and its tool calls are answered there.
	m := h.machine("ONS-7", 1)
	tokens := h.backend.SandboxTokens(m.Name())
	if len(tokens) != 1 {
		t.Fatalf("sandbox tokens = %d, want one per job", len(tokens))
	}
	execs := m.Execs()
	var fallback *fakemachine.ExecRecord
	for i, rec := range execs {
		if len(rec.Argv) == 3 && strings.Contains(rec.Argv[2], "fallback agent got") {
			fallback = &execs[i]
		}
	}
	if fallback == nil {
		t.Fatalf("the fallback did not run in the machine: %v", func() []string {
			var ran []string
			for _, rec := range execs {
				ran = append(ran, rec.Argv[0]+" "+strings.Join(rec.Argv[1:min(2, len(rec.Argv))], " ")+" in "+rec.Workdir)
			}
			return ran
		}())
	}
	if fallback.Workdir != machine.GuestWorkspace {
		t.Errorf("the fallback ran in %q, want the machine's workspace", fallback.Workdir)
	}
	var carriedToken bool
	for _, kv := range fallback.Env {
		if kv == daemon.SandboxMCPTokenEnv+"="+tokens[0] {
			carriedToken = true
		}
	}
	if !carriedToken {
		t.Errorf("the fallback did not get the job's tool server token: %v", fallback.Env)
	}
	// The fallback ran in the machine's workspace, with the job's tool
	// server's endpoint and token, and the machine's branch came back from
	// it. Its tool calls to the server itself need a machine whose forward
	// serves the guest's loopback port, which the fake machine's does not:
	// that part is a live smolvm proof, not a unit test's.
	if res, ok := h.fake.Result("ONS-7", 1); !ok || len(res.Bundle) == 0 {
		t.Errorf("result = %+v, want the machine's branch", res)
	}
}
