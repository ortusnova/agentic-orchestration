// Package sandboxmcp is a job's model-tool server: a loopback HTTP
// server, on 127.0.0.1 and a port the kernel picks, speaking MCP's
// JSON-RPC 2.0 over streamable HTTP, that a host-side agent (agy acp)
// calls to read, write, edit and list the workspace and to run a shell
// command.
//
// Every tool call runs in the job's machine through [machine.Machine.Exec]:
// the server never reads or writes this host's filesystem, and never
// starts a host process, so a tool call touches only the machine's
// ephemeral /workspace. Every path it is given is confined to
// [machine.GuestWorkspace]: absolute host paths, ".." traversal and a
// symlink that leaves the workspace are refused. Commands run with sh -c
// inside the machine, under their own timeout, with their output bounded.
//
// Each server serves one job and takes one bearer token; a request
// without it, or with another, is refused with 401.
package sandboxmcp

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Default caps. Every one of them is a bound on what a host-side agent
// can make the server, and the machine, do for one call.
const (
	// DefaultMaxOutput bounds the bytes one tool result carries.
	DefaultMaxOutput = 256 << 10
	// DefaultCommandTimeout bounds one run_command.
	DefaultCommandTimeout = 2 * time.Minute
	// DefaultMaxReadFile bounds the bytes read_file returns as text.
	DefaultMaxReadFile = 256 << 10
	// DefaultMaxWriteFile bounds the bytes write_file and edit_file
	// write.
	DefaultMaxWriteFile = 4 << 20
	// DefaultMaxListFiles bounds the entries list_files returns; the
	// result says when it cut them.
	DefaultMaxListFiles = 5000
	// MaxRequest bounds one request body.
	MaxRequest = 8 << 20
)

// ProtocolVersion is the MCP revision the server answers with.
const ProtocolVersion = "2025-06-18"

// serverName is the name the server gives itself in initialize.
const serverName = "worker-daemon-sandboxmcp"

// Tool names.
const (
	ToolReadFile   = "read_file"
	ToolWriteFile  = "write_file"
	ToolEditFile   = "edit_file"
	ToolListFiles  = "list_files"
	ToolRunCommand = "run_command"
)

// errNotConfined is returned for a path outside the workspace.
var errNotConfined = errors.New("path is outside the workspace")

// Options configures a [Server].
type Options struct {
	// Machine runs every tool call. It is required.
	Machine machine.Machine
	// Token is the job's bearer token. It is required.
	Token string
	// MaxOutput, MaxReadFile, MaxWriteFile, MaxListFiles and
	// CommandTimeout override the defaults when positive.
	MaxOutput      int
	MaxReadFile    int
	MaxWriteFile   int
	MaxListFiles   int
	CommandTimeout time.Duration
	// Logf, when not nil, receives one line per refused tool call.
	Logf func(format string, args ...any)
}

// Server is one job's MCP server.
type Server struct {
	opts     Options
	http     *http.Server
	token    []byte
	addr     string
	done     chan struct{}
	closeErr error
}

// Start listens on 127.0.0.1 and a port the kernel picks, and serves
// until ctx is cancelled. It returns once the listener is up, so
// [Server.URL] and [Server.Addr] are ready. The server shuts down, and
// [Server.Wait] returns, when ctx is cancelled.
func Start(ctx context.Context, opts Options) (*Server, error) {
	if opts.Machine == nil {
		return nil, errors.New("sandboxmcp: no machine")
	}
	if opts.Token == "" {
		return nil, errors.New("sandboxmcp: no token")
	}
	s := newServer(opts)
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("sandboxmcp: listen: %w", err)
	}
	s.addr = ln.Addr().String()
	s.http = &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		err := s.http.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		s.closeErr = err
		close(s.done)
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = s.http.Shutdown(shutdownCtx)
		_ = s.http.Close()
	}()
	return s, nil
}

func newServer(opts Options) *Server {
	if opts.MaxOutput <= 0 {
		opts.MaxOutput = DefaultMaxOutput
	}
	if opts.MaxReadFile <= 0 {
		opts.MaxReadFile = DefaultMaxReadFile
	}
	if opts.MaxWriteFile <= 0 {
		opts.MaxWriteFile = DefaultMaxWriteFile
	}
	if opts.MaxListFiles <= 0 {
		opts.MaxListFiles = DefaultMaxListFiles
	}
	if opts.CommandTimeout <= 0 {
		opts.CommandTimeout = DefaultCommandTimeout
	}
	return &Server{opts: opts, token: []byte(opts.Token), done: make(chan struct{})}
}

// Addr is the server's host:port.
func (s *Server) Addr() string {
	return s.addr
}

// URL is the server's MCP endpoint, as a client such as agy acp is given
// it.
func (s *Server) URL() string { return "http://" + s.addr + "/mcp" }

// Wait waits for the server to shut down and returns the error serving
// it ended with, if any.
func (s *Server) Wait() error {
	<-s.done
	return s.closeErr
}

// Close shuts the server down and waits for it.
func (s *Server) Close() error {
	if s.http == nil {
		return nil
	}
	_ = s.http.Close()
	<-s.done
	return s.closeErr
}

// Handler is the server's HTTP handler: the MCP endpoint at /mcp, and a
// 404 elsewhere.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/mcp" {
		http.NotFound(w, r)
		return
	}
	if !s.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="sandboxmcp"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.post(w, r)
	case http.MethodGet, http.MethodDelete:
		// Streamable HTTP lets a client open a server-to-client stream
		// with GET and end a session with DELETE. The server sends no
		// unsolicited messages and keeps no session, so both are held
		// to nothing.
		if r.Method == http.MethodGet {
			w.Header().Set("Allow", "POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
	default:
		w.Header().Set("Allow", "POST, GET, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// authorized compares the bearer token in constant time.
func (s *Server) authorized(r *http.Request) bool {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return false
	}
	// Compare as bytes of equal length: ConstantTimeCompare returns 0
	// at once when the lengths differ, which a caller could time.
	got := []byte(h[len(prefix):])
	return subtle.ConstantTimeCompare(got, s.token) == 1
}

// rpcRequest is one JSON-RPC 2.0 request. Notifications carry no id.
type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

// rpcError is a JSON-RPC error.
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// JSON-RPC error codes.
const (
	codeParse          = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternal       = -32603
)

// rpcResponse is one JSON-RPC response.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (s *Server) post(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxRequest+1))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if len(body) > MaxRequest {
		writeRPC(w, http.StatusRequestEntityTooLarge, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: codeInvalidRequest, Message: "request too large"}})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeRPC(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: codeParse, Message: "parse error"}})
		return
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		writeRPC(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: codeInvalidRequest, Message: "invalid request"}})
		return
	}
	resp, ok := s.handle(r.Context(), req)
	if !ok {
		// A notification: accepted, and answered with nothing.
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeRPC(w, http.StatusOK, resp)
}

func writeRPC(w http.ResponseWriter, status int, resp rpcResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// handle answers one request. It returns false for a notification.
func (s *Server) handle(ctx context.Context, req rpcRequest) (rpcResponse, bool) {
	notification := len(req.ID) == 0
	resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}
	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{
			"protocolVersion": ProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": serverName, "version": "1"},
		}
	case "notifications/initialized", "notifications/cancelled":
		return rpcResponse{}, false
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{"tools": toolDescriptors()}
	case "tools/call":
		// callTool is a tool result, or a JSON-RPC error when the
		// tool could not be run at all.
		switch v := s.callTool(ctx, req.Params).(type) {
		case rpcError:
			resp.Error = &v
		default:
			resp.Result = v
		}
	default:
		if notification {
			return rpcResponse{}, false
		}
		resp.Error = &rpcError{Code: codeMethodNotFound, Message: "method not found"}
	}
	if notification {
		return rpcResponse{}, false
	}
	return resp, true
}

// toolCallParams is the params of tools/call.
type toolCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// content is one piece of a tool result.
type content struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// toolResult is the MCP tools/call result. IsError says the tool failed
// in the machine, as a refused path or an exit status is a failure the
// agent should see and may correct.
type toolResult struct {
	Content []content `json:"content"`
	IsError bool      `json:"isError,omitempty"`
}

func errResult(format string, args ...any) toolResult {
	return toolResult{Content: []content{{Type: "text", Text: fmt.Sprintf(format, args...)}}, IsError: true}
}

func textResult(text string) toolResult {
	return toolResult{Content: []content{{Type: "text", Text: text}}}
}

func (s *Server) callTool(ctx context.Context, raw json.RawMessage) any {
	var p toolCallParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return rpcError{Code: codeInvalidParams, Message: "invalid params: " + err.Error()}
		}
	}
	res, err := s.dispatch(ctx, p.Name, p.Arguments)
	if err != nil {
		if errors.Is(err, errUnknownTool) {
			return rpcError{Code: codeInvalidParams, Message: err.Error()}
		}
		s.logf("tool %s refused: %v", p.Name, err)
		if errors.Is(err, errNotConfined) || errors.Is(err, errBadArgs) || errors.Is(err, errTooLarge) {
			// A refusal the agent can correct is a tool error; a
			// machine that fails is the server's own.
			return errResult("%v", err)
		}
		return rpcError{Code: codeInternal, Message: fmt.Sprintf("tool %s failed: %v", p.Name, err)}
	}
	return res
}

// dispatch runs the named tool.
func (s *Server) dispatch(ctx context.Context, name string, args map[string]any) (toolResult, error) {
	switch name {
	case ToolReadFile:
		return s.readFile(ctx, args)
	case ToolWriteFile:
		return s.writeFile(ctx, args)
	case ToolEditFile:
		return s.editFile(ctx, args)
	case ToolListFiles:
		return s.listFiles(ctx, args)
	case ToolRunCommand:
		return s.runCommand(ctx, args)
	default:
		// It has no result, so it is not a tool error: the request
		// names no tool the server has.
		return toolResult{}, fmt.Errorf("%w %q", errUnknownTool, name)
	}
}

func (s *Server) logf(format string, args ...any) {
	if s.opts.Logf != nil {
		s.opts.Logf(format, args...)
	}
}

// argString reads a required string argument.
func argString(args map[string]any, key string) (string, error) {
	v, ok := args[key]
	if !ok {
		return "", fmt.Errorf("%w: missing %q", errBadArgs, key)
	}
	str, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%w: %q is not a string", errBadArgs, key)
	}
	return str, nil
}

// optionalString reads an optional string argument.
func optionalString(args map[string]any, key string) (string, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return "", nil
	}
	str, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%w: %q is not a string", errBadArgs, key)
	}
	return str, nil
}

var (
	errBadArgs     = errors.New("invalid arguments")
	errTooLarge    = errors.New("too large")
	errNoMachine   = errors.New("machine is gone")
	errUnknownTool = errors.New("unknown tool")
)

// guestWorkspace is the workspace every path is confined to, with a
// trailing slash, so a prefix test cannot match a sibling such as
// "/workspace-evil".
var guestWorkspaceRoot = machine.GuestWorkspace + "/"

// Confine turns a client path into an absolute guest path inside
// [machine.GuestWorkspace]. It refuses an empty path, a path with an
// element "..", and an absolute path outside the workspace; a relative
// path is taken from the workspace root. The result is never a symlink
// resolved here: resolution happens inside the machine, and the
// commands that write check it again there ([resolveCmd]).
func Confine(p string) (string, error) {
	if p == "" {
		return "", fmt.Errorf("%w: empty path", errBadArgs)
	}
	if strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("%w: path holds a NUL", errBadArgs)
	}
	if strings.HasPrefix(p, "/") {
		// An absolute host path, such as /etc/passwd or /usr/bin/sh,
		// would name the guest's file of that name; only /workspace is
		// the job's.
		if !strings.HasPrefix(p, guestWorkspaceRoot) && p != machine.GuestWorkspace {
			return "", fmt.Errorf("%w: %q", errNotConfined, p)
		}
	} else {
		p = guestWorkspaceRoot + p
	}
	elems := strings.SplitSeq(p, "/")
	for e := range elems {
		if e == ".." {
			return "", fmt.Errorf("%w: %q has \"..\"", errNotConfined, p)
		}
	}
	return p, nil
}

// Commands run in the machine. Each is sh with a fixed script and the
// client's strings as positional arguments, so a path or a command is
// data to the shell and never code: it is quoted with shQuote.
const (
	// resolveCmd prints a path with every symlink resolved, or fails
	// when the path, or one of its parents, resolves outside the
	// workspace. Its second argument is the workspace as the machine
	// sees it, so a test backend that maps the guest into a host
	// directory resolves and checks against its own workspace.
	resolveCmd = `p=$1 ws=$2; r=$(readlink -f -- "$p") || exit 3; ` +
		`case "$r" in "$ws"|"$ws"/*) ;; *) exit 4;; esac; printf '%s' "$r"`
	// resolveForWriteCmd is resolveCmd for a path a write makes: a
	// prefix of its parent that does not exist yet is resolved up to
	// where it does, and the tail the write would make is refused when
	// it holds "..".
	resolveForWriteCmd = `p=$1 ws=$2; rest=; q=$p; ` +
		`while [ ! -e "$q" ]; do rest=/$(basename -- "$q")$rest; q=$(dirname -- "$q"); done; ` +
		`r=$(readlink -f -- "$q") || exit 3; ` +
		`case "$r" in "$ws"|"$ws"/*) ;; *) exit 4;; esac; ` +
		`case "$rest" in *"/../"*) exit 4;; esac; printf '%s' "$r$rest"`
	// readCmd reads one file.
	readCmd = `exec cat -- "$1"`
	// commandCmd runs the client's command, given as a value and not as
	// the script: the server's argv holds no client text but arguments.
	commandCmd = `exec sh -c "$1" sh`
	// listCmd lists a directory's entries, its hidden ones too. find
	// prints the path it was given, so entries read as the client's
	// paths, not the machine's real ones.
	listCmd = `exec find "$1" -mindepth 1 -maxdepth 1 -print`
	// writeCmd creates the file's directory and writes its stdin.
	writeCmd = `exec sh -c 'mkdir -p -- "$1" && cat > "$2"' sh "$1" "$2"`
	// editCmd replaces one exact string in a file that holds it once,
	// whether a line is the string or only holds it. The file is read
	// as one line with tr, and replaced in place through a temporary
	// file next to it.
	editCmd = `f=$1 old=$2 new=$3; ` +
		`[ -f "$f" ] || exit 3; ` +
		`c=$(grep -c -F -- "$old" "$f") || :; ` +
		`case "$c" in 0) exit 4;; 1) ;; *) exit 5;; esac; ` +
		`t=$(wc -c < "$f") || exit 6; ` +
		`case $t in ""|*[!0-9]*) exit 6;; esac; ` +
		`[ "$t" -le 1048576 ] || exit 7; ` +
		`a=$(tr '\n' '\001' < "$f"; printf x) || exit 6; ` +
		`b=$(printf '%s' "$old" | tr '\n' '\001') || exit 6; ` +
		`w=$(printf '%s' "$new" | tr '\n' '\001') || exit 6; ` +
		`h=${a%%"$b"*}; r=${a#*"$b"}; ` +
		`[ "$h" = "$a" ] && exit 4; ` +
		`p=${r%%"$b"*}; [ "${#p}" -lt $((${#r} - 1)) ] && exit 5; ` +
		`{ printf '%s' "$h"; printf '%s' "$w"; printf '%s' "${r%x}"; } | tr '\001' '\n' > "$f.tmp" && mv -f -- "$f.tmp" "$f"`
)

func (s *Server) readFile(ctx context.Context, args map[string]any) (toolResult, error) {
	p, err := argString(args, "path")
	if err != nil {
		return toolResult{}, err
	}
	gp, err := Confine(p)
	if err != nil {
		return toolResult{}, err
	}
	// The file's target is resolved: a symlink may leave the workspace.
	rp, err := s.resolve(ctx, gp)
	if err != nil {
		return toolResult{}, err
	}
	var out strings.Builder
	lw := &limitedWriter{w: &out, max: s.opts.MaxReadFile}
	code, err := s.exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", readCmd, "sh", rp},
		Workdir: machine.GuestWorkspace,
		Stdout:  lw,
	})
	if err != nil {
		return toolResult{}, err
	}
	if code != 0 {
		return errResult("read_file %s: exit status %d", gp, code), nil
	}
	written := out.String()
	if lw.truncated {
		written += fmt.Sprintf("\n[read truncated at %d bytes]", s.opts.MaxReadFile)
	}
	return textResult(written), nil
}

func (s *Server) writeFile(ctx context.Context, args map[string]any) (toolResult, error) {
	p, err := argString(args, "path")
	if err != nil {
		return toolResult{}, err
	}
	data, err := argString(args, "content")
	if err != nil {
		return toolResult{}, err
	}
	if len(data) > s.opts.MaxWriteFile {
		return toolResult{}, fmt.Errorf("%w: content is %d bytes, over %d", errTooLarge, len(data), s.opts.MaxWriteFile)
	}
	gp, err := Confine(p)
	if err != nil {
		return toolResult{}, err
	}
	dir := gp[:strings.LastIndex(gp, "/")]
	if dir == "" {
		dir = machine.GuestWorkspace
	}
	// Resolve the directory inside the machine: a symlink there may
	// point out of the workspace, which the client path cannot tell.
	rdir, err := s.resolveForWrite(ctx, dir)
	if err != nil {
		return toolResult{}, err
	}
	code, err := s.exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", writeCmd, "sh", rdir, rdir + gp[len(dir):]},
		Workdir: machine.GuestWorkspace,
		Stdin:   strings.NewReader(data),
		Stderr:  &limitedWriter{w: io.Discard, max: 8 << 10},
	})
	if err != nil {
		return toolResult{}, err
	}
	if code != 0 {
		return errResult("write_file %s: exit status %d", gp, code), nil
	}
	return textResult(fmt.Sprintf("wrote %d bytes to %s", len(data), gp)), nil
}

func (s *Server) editFile(ctx context.Context, args map[string]any) (toolResult, error) {
	p, err := argString(args, "path")
	if err != nil {
		return toolResult{}, err
	}
	old, err := argString(args, "old_string")
	if err != nil {
		return toolResult{}, err
	}
	repl, err := argString(args, "new_string")
	if err != nil {
		return toolResult{}, err
	}
	if old == "" {
		return toolResult{}, fmt.Errorf("%w: old_string is empty", errBadArgs)
	}
	if len(repl) > s.opts.MaxWriteFile {
		return toolResult{}, fmt.Errorf("%w: new_string is %d bytes, over %d", errTooLarge, len(repl), s.opts.MaxWriteFile)
	}
	gp, err := Confine(p)
	if err != nil {
		return toolResult{}, err
	}
	rgp, err := s.resolve(ctx, gp)
	if err != nil {
		return toolResult{}, err
	}
	code, err := s.exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", editCmd, "sh", rgp, old, repl},
		Workdir: machine.GuestWorkspace,
		Stderr:  &limitedWriter{w: io.Discard, max: 8 << 10},
	})
	if err != nil {
		return toolResult{}, err
	}
	switch code {
	case 0:
		return textResult(fmt.Sprintf("edited %s", gp)), nil
	case 3:
		return errResult("edit_file %s: no such file", gp), nil
	case 4:
		return errResult("edit_file %s: old_string not found", gp), nil
	case 5:
		return errResult("edit_file %s: old_string appears more than once", gp), nil
	case 7:
		return errResult("edit_file %s: file is over 1 MiB; write_file replaces it whole", gp), nil
	default:
		return errResult("edit_file %s: exit status %d", gp, code), nil
	}
}

func (s *Server) listFiles(ctx context.Context, args map[string]any) (toolResult, error) {
	p, err := optionalString(args, "path")
	if err != nil {
		return toolResult{}, err
	}
	if p == "" {
		p = machine.GuestWorkspace
	}
	gp, err := Confine(p)
	if err != nil {
		return toolResult{}, err
	}
	var out strings.Builder
	lw := &limitedWriter{w: &out, max: s.opts.MaxOutput, maxLines: s.opts.MaxListFiles}
	code, err := s.exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", listCmd, "sh", gp},
		Workdir: machine.GuestWorkspace,
		Stdout:  lw,
	})
	if err != nil {
		return toolResult{}, err
	}
	if code != 0 {
		return errResult("list_files %s: exit status %d", gp, code), nil
	}
	text := out.String()
	if lw.truncated {
		text += fmt.Sprintf("\n[list truncated at %d entries]", s.opts.MaxListFiles)
	}
	return textResult(text), nil
}

func (s *Server) runCommand(ctx context.Context, args map[string]any) (toolResult, error) {
	cmd, err := argString(args, "command")
	if err != nil {
		return toolResult{}, err
	}
	if strings.TrimSpace(cmd) == "" {
		return toolResult{}, fmt.Errorf("%w: command is empty", errBadArgs)
	}
	cwd, err := optionalString(args, "cwd")
	if err != nil {
		return toolResult{}, err
	}
	if cwd == "" {
		cwd = machine.GuestWorkspace
	}
	gcwd, err := Confine(cwd)
	if err != nil {
		return toolResult{}, err
	}
	rcwd, err := s.resolve(ctx, gcwd)
	if err != nil {
		return toolResult{}, err
	}
	cctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	var out strings.Builder
	size := s.opts.MaxOutput / 2
	w := &limitedWriter{w: &out, max: size}
	code, err := s.exec(cctx, machine.Exec{
		Argv:    []string{"sh", "-c", commandCmd, "sh", cmd},
		Workdir: rcwd,
		Stdout:  w,
		Stderr:  w,
	})
	if err != nil {
		if cctx.Err() != nil {
			return errResult("run_command timed out after %s", s.opts.CommandTimeout), nil
		}
		return toolResult{}, err
	}
	text := out.String()
	if w.truncated {
		text += fmt.Sprintf("\n[output truncated at %d bytes]", size)
	}
	if code != 0 {
		return toolResult{Content: []content{{Type: "text", Text: text + fmt.Sprintf("\n[exit status %d]", code)}}, IsError: true}, nil
	}
	return textResult(text), nil
}

// resolve asks the machine for the real path of gp, with symlinks
// followed, and refuses one that leaves the workspace.
func (s *Server) resolve(ctx context.Context, gp string) (string, error) {
	return s.resolveWith(ctx, resolveCmd, gp)
}

// resolveForWrite resolves a path a write would create, up to the
// deepest parent that exists.
func (s *Server) resolveForWrite(ctx context.Context, gp string) (string, error) {
	return s.resolveWith(ctx, resolveForWriteCmd, gp)
}

// resolveWith runs script, which prints a path with every symlink
// followed or fails when the path, or one of its parents, resolves
// outside the workspace. It answers the guest path: only the machine,
// not this host, may name a path outside its own filesystem, so the
// real path is checked inside the machine and replaced by the path the
// caller gave, which is as the guest sees it.
func (s *Server) resolveWith(ctx context.Context, script, gp string) (string, error) {
	var out strings.Builder
	code, err := s.exec(ctx, machine.Exec{
		Argv:    []string{"sh", "-c", script, "sh", gp, machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdout:  &limitedWriter{w: &out, max: 8 << 10},
	})
	if err != nil {
		return "", err
	}
	switch code {
	case 0:
	case 4:
		return "", fmt.Errorf("%w: %q resolves outside %s", errNotConfined, gp, machine.GuestWorkspace)
	default:
		return "", fmt.Errorf("resolve %q: exit status %d", gp, code)
	}
	return gp, nil
}

// exec runs e in the machine, under ctx. A nil machine is a machine that
// has gone, which no tool call may paper over.
func (s *Server) exec(ctx context.Context, e machine.Exec) (int, error) {
	if s.opts.Machine == nil {
		return -1, errNoMachine
	}
	return s.opts.Machine.Exec(ctx, e)
}

// limitedWriter bounds what a command's output may put into a result:
// max bytes, and, when maxLines is positive, that many lines. What it
// refuses is dropped, and truncated says so.
type limitedWriter struct {
	w         io.Writer
	max       int
	maxLines  int
	n         int
	lines     int
	truncated bool
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	n := len(p)
	if l.truncated {
		return n, nil
	}
	if l.maxLines > 0 {
		p = l.cutLines(p)
	}
	if l.n+len(p) > l.max {
		p = p[:max(0, l.max-l.n)]
		l.truncated = true
	}
	if _, err := l.w.Write(p); err != nil {
		return n, err
	}
	l.n += len(p)
	// A writer is handed every byte and told so, even when it keeps a
	// prefix: what it drops is the bound, not a failure.
	return n, nil
}

// cutLines keeps at most maxLines complete lines of p, and reports
// whether it dropped any: what follows the last newline kept goes with
// the partial line it starts.
func (l *limitedWriter) cutLines(p []byte) []byte {
	remaining := l.maxLines - l.lines
	if remaining <= 0 {
		l.truncated = true
		return nil
	}
	cut := 0
	seen := 0
	for i, b := range p {
		if b != '\n' {
			continue
		}
		seen++
		if seen <= remaining {
			cut = i + 1
		}
	}
	if seen <= remaining {
		l.lines += seen
		return p
	}
	l.lines += remaining
	l.truncated = true
	return p[:cut]
}

// toolDescriptors is what tools/list answers.
func toolDescriptors() []map[string]any {
	str := func(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }
	tool := func(name, desc string, props map[string]any, required ...string) map[string]any {
		t := map[string]any{
			"name":        name,
			"description": desc,
			"inputSchema": map[string]any{"type": "object", "properties": props},
		}
		if len(required) > 0 {
			t["inputSchema"].(map[string]any)["required"] = required
		}
		return t
	}
	return []map[string]any{
		tool(ToolReadFile, "Read a UTF-8 file in the job's workspace ("+machine.GuestWorkspace+").",
			map[string]any{"path": str("Path in " + machine.GuestWorkspace + ", relative or absolute.")}, "path"),
		tool(ToolWriteFile, "Write a file in the job's workspace, creating its directory.",
			map[string]any{"path": str("Path in " + machine.GuestWorkspace + "."), "content": str("The full file content.")}, "path", "content"),
		tool(ToolEditFile, "Replace one exact string in a workspace file. It must appear exactly once.",
			map[string]any{"path": str("Path in " + machine.GuestWorkspace + "."), "old_string": str("The text to replace."), "new_string": str("The replacement.")}, "path", "old_string", "new_string"),
		tool(ToolListFiles, "List the entries of a workspace directory.",
			map[string]any{"path": str("Directory in " + machine.GuestWorkspace + "; default its root.")}),
		tool(ToolRunCommand, "Run a shell command in the job's microVM, with "+machine.GuestWorkspace+" as its working directory.",
			map[string]any{"command": str("The command, run with sh -c."), "cwd": str("Working directory in " + machine.GuestWorkspace + "; default its root.")}, "command"),
	}
}
