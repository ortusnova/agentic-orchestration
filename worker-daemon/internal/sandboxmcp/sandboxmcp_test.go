package sandboxmcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
)

const testToken = "s3cret-job-token"

// harness is a server over a fake machine, ready to serve.
type harness struct {
	t      *testing.T
	srv    *Server
	fake   *fakemachine.Machine
	cancel context.CancelFunc
}

// newHarness creates the fake machine, seeds it, and starts the server
// with opts overrides applied.
func newHarness(t *testing.T, opts Options) *harness {
	t.Helper()
	b := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := b.Create(context.Background(), machine.Spec{Name: "wd-TS-1-1"})
	if err != nil {
		t.Fatal(err)
	}
	fake := b.Machine("wd-TS-1-1")
	if err := os.WriteFile(filepath.Join(fake.Root(), "workspace", "hello.txt"), []byte("hello world\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(fake.Root(), "workspace", "dir"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fake.Root(), "workspace", "dir", "nested.txt"), []byte("nested\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(fake.Root(), "home"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fake.Root(), "home", "secret"), []byte("host secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fake.Root(), "home", "outside.txt"), []byte("outside\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	opts.Machine = m
	opts.Token = secret.New(testToken)
	srv, err := Start(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return &harness{t: t, srv: srv, fake: fake, cancel: cancel}
}

// rpc sends one JSON-RPC request and returns the HTTP status and the
// decoded body.
func (h *harness) rpc(token, body string) (int, map[string]any) {
	h.t.Helper()
	return h.post(h.srv.URL(), token, body)
}

func (h *harness) post(url, token, body string) (int, map[string]any) {
	h.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

// call runs tools/call and returns the tool result object.
func (h *harness) call(name string, args map[string]any) (map[string]any, bool) {
	h.t.Helper()
	params, err := json.Marshal(map[string]any{"name": name, "arguments": args})
	if err != nil {
		h.t.Fatal(err)
	}
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":%s}`, params)
	status, resp := h.rpc(testToken, body)
	if status != http.StatusOK {
		h.t.Fatalf("tools/call %s: status %d", name, status)
	}
	if e, ok := resp["error"]; ok {
		h.t.Fatalf("tools/call %s: rpc error %v", name, e)
	}
	result, ok := resp["result"].(map[string]any)
	if !ok {
		h.t.Fatalf("tools/call %s: no result in %v", name, resp)
	}
	text := resultText(result)
	isErr, _ := result["isError"].(bool)
	return map[string]any{"text": text}, isErr
}

func resultText(result map[string]any) string {
	content, _ := result["content"].([]any)
	var b strings.Builder
	for _, c := range content {
		m, _ := c.(map[string]any)
		s, _ := m["text"].(string)
		b.WriteString(s)
	}
	return b.String()
}

func (h *harness) mustCall(name string, args map[string]any) string {
	h.t.Helper()
	res, isErr := h.call(name, args)
	if isErr {
		h.t.Fatalf("tool %s unexpectedly failed: %v", name, res["text"])
	}
	return res["text"].(string)
}

func (h *harness) mustRefuse(name string, args map[string]any) string {
	h.t.Helper()
	res, isErr := h.call(name, args)
	if !isErr {
		h.t.Fatalf("tool %s was not refused: %v", name, res["text"])
	}
	return res["text"].(string)
}

// seed finds the seeded host file, so a test proves a host path was not
// touched.
func (h *harness) hostFile(name string) string {
	return filepath.Join(h.fake.Root(), "home", name)
}

func TestBearerTokenIsRequired(t *testing.T) {
	h := newHarness(t, Options{})
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"missing", ""},
		{"wrong", "not-the-token"},
		{"prefix", testToken[:len(testToken)-1]},
		{"suffixed", testToken + "x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, _ := h.rpc(tc.token, body)
			if status != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", status)
			}
		})
	}
	// The token is compared only after "Bearer ", case-insensitively.
	status, _ := h.post(h.srv.URL(), "not-the-token", body)
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", status)
	}
	if status, _ := h.rpc(testToken, body); status != http.StatusOK {
		t.Fatalf("right token: status = %d, want 200", status)
	}
	// Bearer alone, without the space and the token, is not a token.
	if status, _ := h.post(h.srv.URL(), "", body); status != http.StatusUnauthorized {
		t.Fatalf("no token: status = %d, want 401", status)
	}
}

func TestOnlyTheMCPPathIsServed(t *testing.T) {
	h := newHarness(t, Options{})
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+h.srv.Addr()+"/", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
}

func TestListenIsLoopback(t *testing.T) {
	h := newHarness(t, Options{})
	host, _, err := net.SplitHostPort(h.srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if host != "127.0.0.1" {
		t.Fatalf("listens on %q, want 127.0.0.1", host)
	}
	if want := "http://127.0.0.1:"; !strings.HasPrefix(h.srv.URL(), want) || !strings.HasSuffix(h.srv.URL(), "/mcp") {
		t.Fatalf("URL = %q", h.srv.URL())
	}
}

func TestHandshake(t *testing.T) {
	h := newHarness(t, Options{})
	status, resp := h.rpc(testToken, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"agy","version":"1"}}}`)
	if status != http.StatusOK {
		t.Fatalf("initialize: status %d", status)
	}
	if resp["jsonrpc"] != "2.0" || resp["id"] == nil {
		t.Fatalf("initialize: bad envelope %v", resp)
	}
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("initialize: no result in %v", resp)
	}
	if result["protocolVersion"] != ProtocolVersion {
		t.Errorf("protocolVersion = %v", result["protocolVersion"])
	}
	caps, _ := result["capabilities"].(map[string]any)
	if _, ok := caps["tools"]; !ok {
		t.Errorf("capabilities has no tools: %v", caps)
	}
	info, _ := result["serverInfo"].(map[string]any)
	if info["name"] != serverName {
		t.Errorf("serverInfo = %v", info)
	}
	if instr, _ := result["instructions"].(string); !strings.Contains(instr, machine.GuestWorkspace) {
		t.Errorf("instructions = %q, want mention of %s", instr, machine.GuestWorkspace)
	}
	for _, known := range []string{ToolReadFile, ToolWriteFile, ToolEditFile, ToolListFiles, ToolRunCommand} {
		if !IsKnownTool(known) {
			t.Errorf("IsKnownTool(%q) = false, want true", known)
		}
	}
	for _, unknown := range []string{"", "delete_file", "bash", "sandbox.read_file"} {
		if IsKnownTool(unknown) {
			t.Errorf("IsKnownTool(%q) = true, want false", unknown)
		}
	}

	// A notification is answered with 202 and no body.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.srv.URL(), strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	nresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = nresp.Body.Close() }()
	nbody, _ := io.ReadAll(nresp.Body)
	if nresp.StatusCode != http.StatusAccepted || len(nbody) != 0 {
		t.Fatalf("notification: status %d, body %q", nresp.StatusCode, nbody)
	}

	status, resp = h.rpc(testToken, `{"jsonrpc":"2.0","id":2,"method":"ping"}`)
	if status != http.StatusOK || resp["result"] == nil {
		t.Fatalf("ping: %d %v", status, resp)
	}
	status, resp = h.rpc(testToken, `{"jsonrpc":"2.0","id":3,"method":"nope"}`)
	errObj, _ := resp["error"].(map[string]any)
	if status != http.StatusOK || errObj["code"] != float64(codeMethodNotFound) {
		t.Fatalf("unknown method: %d %v", status, resp)
	}
}

func TestToolsList(t *testing.T) {
	h := newHarness(t, Options{})
	status, resp := h.rpc(testToken, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if status != http.StatusOK {
		t.Fatalf("status %d", status)
	}
	result, _ := resp["result"].(map[string]any)
	tools, _ := result["tools"].([]any)
	got := map[string]bool{}
	for _, tl := range tools {
		tool, _ := tl.(map[string]any)
		name, _ := tool["name"].(string)
		got[name] = true
		schema, _ := tool["inputSchema"].(map[string]any)
		if schema["type"] != "object" {
			t.Errorf("tool %s: inputSchema %v", name, schema)
		}
		if d, _ := tool["description"].(string); d == "" {
			t.Errorf("tool %s: no description", name)
		}
	}
	for _, want := range []string{ToolReadFile, ToolWriteFile, ToolEditFile, ToolListFiles, ToolRunCommand} {
		if !got[want] {
			t.Errorf("tools/list has no %s: %v", want, got)
		}
	}
}

func TestReadWriteEditList(t *testing.T) {
	h := newHarness(t, Options{})
	if got := h.mustCall(ToolReadFile, map[string]any{"path": "hello.txt"}); got != "hello world\n" {
		t.Fatalf("read_file = %q", got)
	}
	h.mustCall(ToolWriteFile, map[string]any{"path": "new/sub/file.txt", "content": "written\n"})
	b, err := os.ReadFile(filepath.Join(h.fake.Root(), "workspace", "new", "sub", "file.txt"))
	if err != nil || string(b) != "written\n" {
		t.Fatalf("written file: %q, %v", b, err)
	}
	h.mustCall(ToolEditFile, map[string]any{"path": "hello.txt", "old_string": "world", "new_string": "sandbox"})
	b, err = os.ReadFile(filepath.Join(h.fake.Root(), "workspace", "hello.txt"))
	if err != nil || string(b) != "hello sandbox\n" {
		t.Fatalf("edited file: %q, %v", b, err)
	}
	// old_string that is absent, or is there twice, is refused.
	if got := h.mustRefuse(ToolEditFile, map[string]any{"path": "hello.txt", "old_string": "absent", "new_string": "x"}); !strings.Contains(got, "not found") {
		t.Fatalf("edit of an absent string: %q", got)
	}
	h.mustCall(ToolWriteFile, map[string]any{"path": "twice.txt", "content": "aa\n"})
	if got := h.mustRefuse(ToolEditFile, map[string]any{"path": "twice.txt", "old_string": "a", "new_string": "b"}); !strings.Contains(got, "more than once") {
		t.Fatalf("edit of a doubled string: %q", got)
	}
	listing := h.mustCall(ToolListFiles, map[string]any{})
	for _, want := range []string{"workspace/hello.txt", "workspace/dir", "workspace/new"} {
		if !strings.Contains(listing, want) {
			t.Errorf("list_files %q has no %q", listing, want)
		}
	}
	listing = h.mustCall(ToolListFiles, map[string]any{"path": "/workspace/dir"})
	if !strings.Contains(listing, "workspace/dir/nested.txt") {
		t.Errorf("list_files dir = %q", listing)
	}
}

func TestRunCommand(t *testing.T) {
	h := newHarness(t, Options{})
	if got := h.mustCall(ToolRunCommand, map[string]any{"command": "cat hello.txt && basename \"$PWD\""}); got != "hello world\nworkspace\n" {
		t.Fatalf("run_command = %q", got)
	} // A command's exit status is a tool error, with its output.
	res, isErr := h.call(ToolRunCommand, map[string]any{"command": "echo out; echo err >&2; exit 3"})
	text := res["text"].(string)
	if !isErr || !strings.Contains(text, "out") || !strings.Contains(text, "err") || !strings.Contains(text, "exit status 3") {
		t.Fatalf("failing command: %v %q", isErr, text)
	}
	// cwd is confined as any other path.
	h.mustRefuse(ToolRunCommand, map[string]any{"command": "pwd", "cwd": "/etc"})
	if got := h.mustCall(ToolRunCommand, map[string]any{"command": "cat nested.txt", "cwd": "dir"}); got != "nested\n" {
		t.Fatalf("run_command in dir = %q", got)
	}
}

func TestPathConfinement(t *testing.T) {
	h := newHarness(t, Options{})
	for _, tc := range []struct {
		name, tool string
		args       map[string]any
	}{
		{"absolute host path", ToolReadFile, map[string]any{"path": "/etc/passwd"}},
		{"absolute host path in home", ToolReadFile, map[string]any{"path": "/root/secret"}},
		{"dotdot", ToolReadFile, map[string]any{"path": "../home/secret"}},
		{"dotdot inside", ToolReadFile, map[string]any{"path": "dir/../../home/secret"}},
		{"dotdot absolute", ToolReadFile, map[string]any{"path": "/workspace/../home/secret"}},
		{"sibling prefix", ToolReadFile, map[string]any{"path": "/workspace-evil/x"}},
		{"write dotdot", ToolWriteFile, map[string]any{"path": "../home/pwned", "content": "x"}},
		{"write absolute", ToolWriteFile, map[string]any{"path": "/tmp/pwned", "content": "x"}},
		{"edit dotdot", ToolEditFile, map[string]any{"path": "../home/secret", "old_string": "host", "new_string": "x"}},
		{"list dotdot", ToolListFiles, map[string]any{"path": ".."}},
		{"list absolute", ToolListFiles, map[string]any{"path": "/"}},
		{"command cwd dotdot", ToolRunCommand, map[string]any{"command": "pwd", "cwd": "../home"}},
		{"NUL", ToolReadFile, map[string]any{"path": "hello.txt\x00/etc/passwd"}},
		{"empty", ToolReadFile, map[string]any{"path": ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := h.mustRefuse(tc.tool, tc.args)
			if !strings.Contains(got, "outside the workspace") && !strings.Contains(got, "invalid arguments") {
				t.Fatalf("refusal says %q", got)
			}
		})
	}
	// Nothing outside the workspace was written.
	for _, p := range []string{filepath.Join(h.fake.Root(), "home", "pwned"), filepath.Join(h.fake.Root(), "pwned")} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s was written", p)
		}
	}
}

func TestSymlinkEscapeIsRefused(t *testing.T) {
	h := newHarness(t, Options{})
	ws := filepath.Join(h.fake.Root(), "workspace")
	if err := os.Symlink(h.fake.Root(), filepath.Join(ws, "escape")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(h.hostFile("outside.txt"), filepath.Join(ws, "outside-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(h.hostFile("secret"), filepath.Join(ws, "secret-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc", filepath.Join(ws, "etc")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "dir"), filepath.Join(ws, "inside-link")); err != nil {
		t.Fatal(err)
	}
	if got := h.mustRefuse(ToolReadFile, map[string]any{"path": "secret-link"}); !strings.Contains(got, "outside") {
		t.Fatalf("read through secret-link: %q", got)
	}

	// Writing through a symlink that leaves the workspace is refused —
	// both parent-directory symlinks and direct file/dangling symlinks.
	if got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "escape/pwned", "content": "x"}); !strings.Contains(got, "outside") {
		t.Fatalf("write through escape: %q", got)
	}
	if got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "etc/pwned", "content": "x"}); !strings.Contains(got, "outside") {
		t.Fatalf("write through /etc: %q", got)
	}
	if got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "outside-link", "content": "pwned"}); !strings.Contains(got, "outside") {
		t.Fatalf("write through leaf outside-link: %q", got)
	}
	danglingTarget := filepath.Join(h.fake.Root(), "home", "dangling-new.txt")
	if err := os.Symlink(danglingTarget, filepath.Join(ws, "dangling-link")); err != nil {
		t.Fatal(err)
	}
	danglingDeepTarget := filepath.Join(h.fake.Root(), "home", "missing-dir", "pwned.txt")
	if err := os.Symlink(danglingDeepTarget, filepath.Join(ws, "dangling-deep")); err != nil {
		t.Fatal(err)
	}
	if got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "dangling-link", "content": "pwned"}); !strings.Contains(got, "outside") {
		t.Fatalf("write through dangling leaf symlink: %q", got)
	}
	if got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "dangling-deep/sub/pwned", "content": "pwned"}); !strings.Contains(got, "outside") {
		t.Fatalf("write through dangling dir symlink: %q", got)
	}
	if got := h.mustRefuse(ToolReadFile, map[string]any{"path": "dangling-link"}); !strings.Contains(got, "outside") {
		t.Fatalf("read through dangling symlink: %q", got)
	}
	if got := h.mustRefuse(ToolEditFile, map[string]any{"path": "dangling-link", "old_string": "a", "new_string": "b"}); !strings.Contains(got, "outside") {
		t.Fatalf("edit through dangling symlink: %q", got)
	}
	if got := h.mustRefuse(ToolListFiles, map[string]any{"path": "escape"}); !strings.Contains(got, "outside") {
		t.Fatalf("list_files on escape: %q", got)
	}
	if got := h.mustRefuse(ToolListFiles, map[string]any{"path": "escape/"}); !strings.Contains(got, "outside") {
		t.Fatalf("list_files on escape/: %q", got)
	}
	if got := h.mustRefuse(ToolListFiles, map[string]any{"path": "escape/home"}); !strings.Contains(got, "outside") {
		t.Fatalf("list_files on escape/home: %q", got)
	}
	if got := h.mustRefuse(ToolListFiles, map[string]any{"path": "dangling-link"}); !strings.Contains(got, "outside") {
		t.Fatalf("list_files on dangling symlink: %q", got)
	}
	if got := h.mustRefuse(ToolRunCommand, map[string]any{"command": "pwd", "cwd": "escape"}); !strings.Contains(got, "outside") {
		t.Fatalf("command in escape: %q", got)
	}
	// Editing through a symlink to a host file is refused, and the host
	// file is untouched.
	if got := h.mustRefuse(ToolEditFile, map[string]any{"path": "outside-link", "old_string": "outside", "new_string": "pwned"}); !strings.Contains(got, "outside") {
		t.Fatalf("edit through link: %q", got)
	}
	b, err := os.ReadFile(h.hostFile("outside.txt"))
	if err != nil || string(b) != "outside\n" {
		t.Fatalf("host file after a refused edit: %q, %v", b, err)
	}
	for _, p := range []string{filepath.Join(h.fake.Root(), "pwned"), danglingTarget, danglingDeepTarget} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s was created outside the workspace", p)
		}
	}
	// A symlink that stays inside is followed: the workspace is the
	// boundary, not the link.
	if got := h.mustCall(ToolReadFile, map[string]any{"path": "inside-link/nested.txt"}); got != "nested\n" {
		t.Fatalf("read through an inside link: %q", got)
	}
	if got := h.mustCall(ToolListFiles, map[string]any{"path": "inside-link"}); !strings.Contains(got, "workspace/dir/nested.txt") {
		t.Fatalf("list through an inside link: %q", got)
	}
	// A file symlink inside the workspace reads its target.
	if err := os.Symlink("hello.txt", filepath.Join(ws, "hello-link")); err != nil {
		t.Fatal(err)
	}
	if got := h.mustCall(ToolReadFile, map[string]any{"path": "hello-link"}); got != "hello world\n" {
		t.Fatalf("read of a link: %q", got)
	}
}

func TestEditEdgeCases(t *testing.T) {
	h := newHarness(t, Options{})
	ws := filepath.Join(h.fake.Root(), "workspace")

	// Multiline old_string / new_string.
	multi := "func alpha() int {\n\treturn 1\n}\n\nfunc beta() int {\n\treturn 2\n}\n"
	h.mustCall(ToolWriteFile, map[string]any{"path": "multi.go", "content": multi})
	h.mustCall(ToolEditFile, map[string]any{
		"path":       "multi.go",
		"old_string": "func alpha() int {\n\treturn 1\n}",
		"new_string": "func alpha() int {\n\treturn 42\n}",
	})
	if got := h.mustCall(ToolReadFile, map[string]any{"path": "multi.go"}); !strings.Contains(got, "return 42") || !strings.Contains(got, "return 2") {
		t.Fatalf("multiline edit result = %q", got)
	}

	// Shell glob metacharacters, quotes, $, and SOH (\x01) bytes.
	tricky := "val=\x01*[?]$USER'\"\\end\n"
	h.mustCall(ToolWriteFile, map[string]any{"path": "tricky.txt", "content": tricky})
	h.mustCall(ToolEditFile, map[string]any{
		"path":       "tricky.txt",
		"old_string": "*[?]$USER'\"\\",
		"new_string": "SAFE\x01OK",
	})
	if got := h.mustCall(ToolReadFile, map[string]any{"path": "tricky.txt"}); got != "val=\x01SAFE\x01OKend\n" {
		t.Fatalf("tricky edit result = %q", got)
	}

	// Large (>128 KiB MAX_ARG_STRLEN) and >1 MiB file edits honor MaxWriteFile.
	bigPrefix := strings.Repeat("a", 150<<10)
	bigFile := bigPrefix + "\nMARKER\n" + strings.Repeat("b", 1<<20)
	h.mustCall(ToolWriteFile, map[string]any{"path": "large.txt", "content": bigFile})
	h.mustCall(ToolEditFile, map[string]any{
		"path":       "large.txt",
		"old_string": bigPrefix + "\nMARKER\n",
		"new_string": bigPrefix + "\nUPDATED\n",
	})
	b, err := os.ReadFile(filepath.Join(ws, "large.txt"))
	if err != nil || !strings.Contains(string(b), "\nUPDATED\n") {
		t.Fatalf("large edit failed: %v", err)
	}

	// Executable bit is preserved across write_file and edit_file, and a
	// pre-existing .tmp symlink cannot be hijacked.
	scriptPath := filepath.Join(ws, "run.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\necho one\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(h.hostFile("outside.txt"), filepath.Join(ws, "run.sh.tmp")); err != nil {
		t.Fatal(err)
	}
	h.mustCall(ToolEditFile, map[string]any{"path": "run.sh", "old_string": "echo one", "new_string": "echo two"})
	info, err := os.Stat(scriptPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("executable bit lost on edit: %v", info.Mode())
	}
	outsideBytes, err := os.ReadFile(h.hostFile("outside.txt"))
	if err != nil || string(outsideBytes) != "outside\n" {
		t.Fatalf(".tmp symlink was overwritten: %q, %v", outsideBytes, err)
	}
}

func TestMissingAndWrongTypeAreToolErrors(t *testing.T) {
	h := newHarness(t, Options{})
	ws := filepath.Join(h.fake.Root(), "workspace")

	// Missing nested files/dirs must return MCP isError:true, not JSON-RPC -32603.
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{ToolReadFile, map[string]any{"path": "no-such-dir/file.txt"}},
		{ToolReadFile, map[string]any{"path": "dir"}},
		{ToolReadFile, map[string]any{"path": "/workspace"}},
		{ToolReadFile, map[string]any{"path": "dir/"}},
		{ToolWriteFile, map[string]any{"path": "/workspace", "content": "x"}},
		{ToolWriteFile, map[string]any{"path": "/workspace/", "content": "x"}},
		{ToolWriteFile, map[string]any{"path": "newdir/", "content": "x"}},
		{ToolWriteFile, map[string]any{"path": ".", "content": "x"}},
		{ToolWriteFile, map[string]any{"path": "dir", "content": "x"}},
		{ToolEditFile, map[string]any{"path": "no-such-dir/file.txt", "old_string": "a", "new_string": "b"}},
		{ToolEditFile, map[string]any{"path": "dir", "old_string": "a", "new_string": "b"}},
		{ToolListFiles, map[string]any{"path": "no-such-dir"}},
		{ToolListFiles, map[string]any{"path": "hello.txt"}},
		{ToolRunCommand, map[string]any{"command": "pwd", "cwd": "no-such-dir"}},
		{ToolRunCommand, map[string]any{"command": "pwd", "cwd": "hello.txt"}},
		{ToolRunCommand, map[string]any{"command": "echo\x00bad"}},
	} {
		h.mustRefuse(tc.tool, tc.args)
	}

	// FIFOs must be refused cleanly without hanging.
	fifo := filepath.Join(ws, "pipe")
	if err := exec.CommandContext(context.Background(), "mkfifo", fifo).Run(); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	h.mustRefuse(ToolReadFile, map[string]any{"path": "pipe"})
	h.mustRefuse(ToolWriteFile, map[string]any{"path": "pipe", "content": "x"})
	h.mustRefuse(ToolEditFile, map[string]any{"path": "pipe", "old_string": "a", "new_string": "b"})

	// A user command exiting with 4 is not confused with errNotConfined.
	res, isErr := h.call(ToolRunCommand, map[string]any{"command": "exit 4"})
	if !isErr || !strings.Contains(res["text"].(string), "exit status 4") {
		t.Fatalf("command exit 4 = %v %q", isErr, res["text"])
	}
}

func TestEveryCallRunsInTheMachine(t *testing.T) {
	h := newHarness(t, Options{})
	h.mustCall(ToolReadFile, map[string]any{"path": "hello.txt"})
	h.mustCall(ToolWriteFile, map[string]any{"path": "w.txt", "content": "x"})
	h.mustCall(ToolEditFile, map[string]any{"path": "w.txt", "old_string": "x", "new_string": "y"})
	h.mustCall(ToolListFiles, map[string]any{})
	h.mustCall(ToolRunCommand, map[string]any{"command": "true"})
	execs := h.fake.Execs()
	if len(execs) < 5 {
		t.Fatalf("only %d commands ran in the machine", len(execs))
	}
	for _, e := range execs {
		if e.Workdir != machine.GuestWorkspace {
			t.Errorf("command %v runs in %q, not the workspace", e.Argv, e.Workdir)
		}
		// Every command is sh with a fixed script; the client's string
		// is an argument, never part of the code.
		if len(e.Argv) < 2 || e.Argv[0] != "sh" || e.Argv[1] != "-c" {
			t.Errorf("command %v is not sh -c", e.Argv)
		}
	}
	// The client's command is the script's argument, not its text.
	var ran bool
	for _, e := range execs {
		if len(e.Argv) == 7 && e.Argv[2] == commandCmd && e.Argv[4] == "true" {
			ran = true
		}
		if len(e.Argv) > 2 && e.Argv[2] == "true" {
			t.Errorf("the client's command is the script: %v", e.Argv)
		}
	}
	if !ran {
		t.Errorf("no exec ran the command as a value: %v", execs)
	}
}

func TestReadIsBounded(t *testing.T) {
	h := newHarness(t, Options{MaxReadFile: 16})
	big := strings.Repeat("x", 1000)
	if err := os.WriteFile(filepath.Join(h.fake.Root(), "workspace", "big.txt"), []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	got := h.mustCall(ToolReadFile, map[string]any{"path": "big.txt"})
	if !strings.HasPrefix(got, strings.Repeat("x", 16)) || !strings.Contains(got, "read truncated at 16 bytes") {
		t.Fatalf("read_file of a big file: %q", got)
	}
	if len(got) > 16+64 {
		t.Fatalf("read_file returned %d bytes", len(got))
	}
}

func TestCommandOutputIsBounded(t *testing.T) {
	h := newHarness(t, Options{MaxOutput: 64})
	got := h.mustCall(ToolRunCommand, map[string]any{"command": "yes | head -c 100000"})
	if len(got) > 64+64 {
		t.Fatalf("run_command returned %d bytes", len(got))
	}
	if !strings.Contains(got, "output truncated at 32 bytes") {
		t.Fatalf("run_command output: %q", got)
	}
}

func TestListIsBounded(t *testing.T) {
	h := newHarness(t, Options{MaxListFiles: 3})
	dir := filepath.Join(h.fake.Root(), "workspace", "many")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%02d", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got := h.mustCall(ToolListFiles, map[string]any{"path": "many"})
	if !strings.Contains(got, "list truncated at 3 entries") {
		t.Fatalf("list_files of many: %q", got)
	}
	if n := strings.Count(got, "\n"); n > 4 {
		t.Fatalf("list_files returned %d lines", n)
	}
}

func TestWriteIsBounded(t *testing.T) {
	h := newHarness(t, Options{MaxWriteFile: 8})
	got := h.mustRefuse(ToolWriteFile, map[string]any{"path": "big.txt", "content": strings.Repeat("x", 9)})
	if !strings.Contains(got, "over 8") {
		t.Fatalf("over-large write: %q", got)
	}
	if _, err := os.Stat(filepath.Join(h.fake.Root(), "workspace", "big.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an over-large write was made")
	}
}

func TestCommandTimeout(t *testing.T) {
	h := newHarness(t, Options{CommandTimeout: 150 * time.Millisecond})
	start := time.Now()
	res, isErr := h.call(ToolRunCommand, map[string]any{"command": "sleep 30"})
	if !isErr || !strings.Contains(res["text"].(string), "timed out") {
		t.Fatalf("a slow command: %v %q", isErr, res["text"])
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("a timed-out command took %s", elapsed)
	}
}

func TestUnknownToolAndBadParams(t *testing.T) {
	h := newHarness(t, Options{})
	status, resp := h.rpc(testToken, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope","arguments":{}}}`)
	errObj, _ := resp["error"].(map[string]any)
	if status != http.StatusOK || errObj["code"] != float64(codeInvalidParams) || !strings.Contains(fmt.Sprint(errObj["message"]), "unknown tool") {
		t.Fatalf("unknown tool: %d %v", status, resp)
	}
	status, resp = h.rpc(testToken, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_file","arguments":{}}}`)
	if status != http.StatusOK {
		t.Fatalf("missing path: %d", status)
	}
	result, _ := resp["result"].(map[string]any)
	if isErr, _ := result["isError"].(bool); !isErr {
		t.Fatalf("a missing path is not a tool error: %v", resp)
	}
	status, resp = h.rpc(testToken, `not json`)
	errObj, _ = resp["error"].(map[string]any)
	if status != http.StatusOK || errObj["code"] != float64(codeParse) {
		t.Fatalf("parse error: %d %v", status, resp)
	}
}

func TestShutdownOnCancel(t *testing.T) {
	b := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := b.Create(context.Background(), machine.Spec{Name: "wd-TS-2-1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv, err := Start(ctx, Options{Machine: m, Token: secret.New(testToken)})
	if err != nil {
		t.Fatal(err)
	}
	addr := srv.Addr()
	// It serves before the cancel.
	if status, _ := (&harness{t: t, srv: srv}).rpc(testToken, `{"jsonrpc":"2.0","id":1,"method":"ping"}`); status != http.StatusOK {
		t.Fatalf("before cancel: %d", status)
	}
	cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Wait after cancel: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the server did not shut down on cancel")
	}
	// The port is closed: nothing answers.
	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err == nil {
		_ = conn.Close()
		t.Fatal("the server still listens after cancel")
	}
}

func TestShutdownEndsAnInFlightCommand(t *testing.T) {
	b := &fakemachine.Backend{Dir: t.TempDir()}
	if _, err := b.Create(context.Background(), machine.Spec{Name: "wd-TS-3-1"}); err != nil {
		t.Fatal(err)
	}
	m := b.Machine("wd-TS-3-1")
	ctx, cancel := context.WithCancel(context.Background())
	srv, err := Start(ctx, Options{Machine: m, Token: secret.New(testToken), CommandTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run_command","arguments":{"command":"exec sleep 60"}}}`
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL(), bytes.NewBufferString(body))
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	})
	// The command is running in the machine before the cancel.
	waitFor(t, func() bool { return len(m.Execs()) > 0 })
	start := time.Now()
	cancel()
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the in-flight command outlived the shutdown")
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("shutdown stalled for %s", elapsed)
	}
	if err := srv.Wait(); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

func TestCloseWithoutCancel(t *testing.T) {
	b := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := b.Create(context.Background(), machine.Spec{Name: "wd-TS-4-1"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := Start(context.Background(), Options{Machine: m, Token: secret.New(testToken)})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestHTTPHardening(t *testing.T) {
	h := newHarness(t, Options{})
	body := `{"jsonrpc":"2.0","id":1,"method":"ping"}`

	// Foreign Origin is rejected with 403; loopback Origins are permitted.
	for _, tc := range []struct {
		origin string
		want   int
	}{
		{"https://evil.example", http.StatusForbidden},
		{"null", http.StatusForbidden},
		{"http://127.0.0.1:8080", http.StatusOK},
		{"http://localhost:3000", http.StatusOK},
		{"http://[::1]:5173", http.StatusOK},
	} {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.srv.URL(), strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Origin", tc.origin)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("Origin %q status = %d, want %d", tc.origin, resp.StatusCode, tc.want)
		}
	}

	// Multiple Authorization headers are refused with 401.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.srv.URL(), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Add("Authorization", "Bearer "+testToken)
	req.Header.Add("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("duplicate Authorization status = %d, want 401", resp.StatusCode)
	}

	// GET returns 405 with Allow: POST, DELETE; DELETE returns 200.
	getReq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, h.srv.URL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	getReq.Header.Set("Authorization", "Bearer "+testToken)
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed || getResp.Header.Get("Allow") != "POST, DELETE" {
		t.Fatalf("GET = %d Allow=%q", getResp.StatusCode, getResp.Header.Get("Allow"))
	}
	delReq, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, h.srv.URL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	delReq.Header.Set("Authorization", "Bearer "+testToken)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE = %d, want 200", delResp.StatusCode)
	}

	// Oversized request returns 413.
	bigBody := `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":"` + strings.Repeat("a", MaxRequest) + `"}}`
	status, _ := h.rpc(testToken, bigBody)
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d, want 413", status)
	}

	// Batch requests and invalid JSON-RPC IDs return -32600 Invalid Request.
	for _, bad := range []string{
		`[{"jsonrpc":"2.0","id":1,"method":"ping"}]`,
		`{"jsonrpc":"2.0","id":true,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":{},"method":"ping"}`,
	} {
		status, rpcResp := h.rpc(testToken, bad)
		errObj, _ := rpcResp["error"].(map[string]any)
		if status != http.StatusOK || errObj["code"] != float64(codeInvalidRequest) {
			t.Fatalf("bad request %s: %d %v", bad, status, rpcResp)
		}
	}
}

func TestAttemptedHostEscapeIsHeldInsideTheMachine(t *testing.T) {
	h := newHarness(t, Options{})
	// A command names a path outside the workspace. Nothing in the
	// machine's /workspace answers to it: the machine's filesystem, not
	// this host's, is what a command sees.
	got := h.mustCall(ToolRunCommand, map[string]any{"command": "cat /does/not/exist/../escape 2>&1 || echo refused"})
	if !strings.Contains(got, "refused") {
		t.Fatalf("a command read something outside the workspace: %q", got)
	}
	for _, e := range h.fake.Execs() {
		for i, a := range e.Argv {
			if strings.HasPrefix(a, "/") && a != machine.GuestWorkspace && !strings.HasPrefix(a, "/does/not/exist") {
				t.Fatalf("argv[%d] of %v holds a host path", i, e.Argv)
			}
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConfine(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{"hello.txt", "/workspace/hello.txt", true},
		{"/workspace/hello.txt", "/workspace/hello.txt", true},
		{"/workspace", "/workspace", true},
		{"dir/../hello.txt", "", false},
		{"../etc/passwd", "", false},
		{"/etc/passwd", "", false},
		{"/workspace2/x", "", false},
		{"", "", false},
		{"a\x00b", "", false},
		{"a\nb", "", false},
		{"a\rb", "", false},
		{"a//b", "/workspace/a//b", true},
	} {
		got, err := Confine(tc.in)
		if tc.ok {
			if err != nil || got != tc.want {
				t.Errorf("Confine(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
			}
			continue
		}
		if err == nil {
			t.Errorf("Confine(%q) = %q, want an error", tc.in, got)
		}
	}
}

func TestLimitedWriter(t *testing.T) {
	var b strings.Builder
	lw := &limitedWriter{w: &b, max: 5}
	n, err := lw.Write([]byte("abcdefgh"))
	if err != nil || n != 8 {
		t.Fatalf("Write = %d, %v", n, err)
	}
	if b.String() != "abcde" || !lw.truncated {
		t.Fatalf("bounded write = %q, truncated %v", b.String(), lw.truncated)
	}
	b.Reset()
	lw = &limitedWriter{w: &b, max: 100, maxLines: 2}
	_, _ = lw.Write([]byte("a\nb\nc\nd\n"))
	if b.String() != "a\nb\n" || !lw.truncated {
		t.Fatalf("bounded lines = %q, truncated %v", b.String(), lw.truncated)
	}
	b.Reset()
	lw = &limitedWriter{w: &b, max: 100, maxLines: 2}
	_, _ = lw.Write([]byte("a\nb\nc"))
	if b.String() != "a\nb\n" || !lw.truncated {
		t.Fatalf("trailing partial line = %q, truncated %v", b.String(), lw.truncated)
	}
	b.Reset()
	lw = &limitedWriter{w: &b, max: 100}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, _ = lw.Write([]byte("0123456789abcdef"))
		})
	}
	wg.Wait()
	if !lw.truncated || len(b.String()) != 100 {
		t.Fatalf("concurrent limitedWriter = len %d, truncated %v", len(b.String()), lw.truncated)
	}
}

func TestNewAndPurgeTokenFailsClosed(t *testing.T) {
	b := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := b.Create(context.Background(), machine.Spec{Name: "purge-1"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Options{Machine: m, Token: secret.New(testToken)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if srv.Addr() != "" {
		t.Fatalf("New unexpectedly bound listener %q", srv.Addr())
	}
	if !srv.opts.Token.IsEmpty() {
		t.Fatal("New retained plaintext token in opts")
	}

	makeReq := func() *http.Request {
		req, _ := http.NewRequest(http.MethodPost, "http://sandboxmcp.tunnel/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Authorization", "Bearer "+testToken)
		return req
	}
	if !srv.Authorized(makeReq()) {
		t.Fatal("expected valid bearer token to be authorized before purge")
	}

	srv.PurgeToken()
	if srv.Authorized(makeReq()) {
		t.Fatal("expected purged token to be rejected")
	}
	for i, v := range srv.tokenDigest {
		if v != 0 {
			t.Fatalf("tokenDigest[%d] = %d, want 0 after PurgeToken", i, v)
		}
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close after New: %v", err)
	}
}

type pipeListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }

func TestStartOnCustomListenerZeroPorts(t *testing.T) {
	b := &fakemachine.Backend{Dir: t.TempDir()}
	m, err := b.Create(context.Background(), machine.Spec{Name: "custom-ln-1"})
	if err != nil {
		t.Fatal(err)
	}
	ln := &pipeListener{ch: make(chan net.Conn, 4), closed: make(chan struct{})}
	srv, err := StartOn(t.Context(), ln, Options{Machine: m, Token: secret.New(testToken)})
	if err != nil {
		t.Fatalf("StartOn: %v", err)
	}
	defer func() { _ = srv.Close() }()

	cli := &http.Client{
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				c1, c2 := net.Pipe()
				ln.ch <- c2
				return c1, nil
			},
		},
	}
	req, _ := http.NewRequest(http.MethodPost, "http://sandboxmcp.tunnel/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp over pipe listener: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if srv.Authorized(req) {
		t.Fatal("token remained authorized after Close")
	}
}
