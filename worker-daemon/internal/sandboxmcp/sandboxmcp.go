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
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Default caps. Every one of them is a bound on what a host-side agent
// can make the server, and the machine, do for one call.
const (
	// DefaultMaxOutput bounds the bytes one tool result carries.
	DefaultMaxOutput = 256 << 10
	// DefaultCommandTimeout bounds one tool execution.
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

// IsKnownTool reports whether name is one of the tools served by this package.
func IsKnownTool(name string) bool {
	switch name {
	case ToolReadFile, ToolWriteFile, ToolEditFile, ToolListFiles, ToolRunCommand:
		return true
	default:
		return false
	}
}

// errNotConfined is returned for a path outside the workspace.
var errNotConfined = errors.New("path is outside the workspace")

// Options configures a [Server].
type Options struct {
	// Machine runs every tool call. It is required.
	Machine machine.Machine
	// Token is the job's bearer token. It is required.
	Token secret.Secret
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
	opts        Options
	http        *http.Server
	authMu      sync.RWMutex
	tokenDigest [sha256.Size]byte
	tokenPurged bool
	addr        string
	cancel      context.CancelFunc
	doneOnce    sync.Once
	done        chan struct{}
	closeErr    error
}

// New builds a [Server] HTTP handler without binding a network listener, for
// example when serving sandboxmcp over a reverse-tunnel [net.Listener].
// Calling [Server.PurgeToken] or [Server.Close] zeroes the token digest and
// rejects all further requests.
func New(opts Options) (*Server, error) {
	if opts.Machine == nil {
		return nil, errors.New("sandboxmcp: no machine")
	}
	if opts.Token.IsEmpty() {
		return nil, errors.New("sandboxmcp: no token")
	}
	return newServer(opts), nil
}

// Start listens on 127.0.0.1 and a port the kernel picks, and serves
// until ctx is cancelled. It returns once the listener is up, so
// [Server.URL] and [Server.Addr] are ready. The server shuts down, and
// [Server.Wait] returns, when ctx is cancelled.
func Start(ctx context.Context, opts Options) (*Server, error) {
	return StartListen(ctx, "tcp", "127.0.0.1:0", opts)
}

// StartListen listens on network and addr (such as "tcp", "127.0.0.1:0" or a
// cluster-internal pod address) and serves until ctx is cancelled.
func StartListen(ctx context.Context, network, addr string, opts Options) (*Server, error) {
	if opts.Machine == nil {
		return nil, errors.New("sandboxmcp: no machine")
	}
	if opts.Token.IsEmpty() {
		return nil, errors.New("sandboxmcp: no token")
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, network, addr)
	if err != nil {
		return nil, fmt.Errorf("sandboxmcp: listen: %w", err)
	}
	srv, err := StartOn(ctx, ln, opts)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	return srv, nil
}

// StartOn serves sandboxmcp on ln until ctx is cancelled or ln closes.
// Closing the server purges its single-use bearer token digest immediately.
func StartOn(ctx context.Context, ln net.Listener, opts Options) (*Server, error) {
	if ln == nil {
		return nil, errors.New("sandboxmcp: no listener")
	}
	s, err := New(opts)
	if err != nil {
		return nil, err
	}
	srvCtx, srvCancel := context.WithCancel(ctx)
	s.cancel = srvCancel
	s.addr = ln.Addr().String()
	s.http = &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
		BaseContext:       func(net.Listener) context.Context { return srvCtx },
	}
	go func() {
		err := s.http.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed) {
			err = nil
		}
		s.closeErr = err
		s.PurgeToken()
		srvCancel()
		s.markDone()
	}()
	go func() {
		select {
		case <-ctx.Done():
			s.PurgeToken()
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = s.http.Shutdown(shutdownCtx)
			_ = s.http.Close()
		case <-s.done:
		}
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
	digest := sha256.Sum256([]byte(opts.Token.Expose()))
	// Never retain the plaintext bearer token in memory after hashing.
	opts.Token = secret.Secret{}
	return &Server{
		opts:        opts,
		tokenDigest: digest,
		done:        make(chan struct{}),
	}
}

func (s *Server) markDone() {
	s.doneOnce.Do(func() {
		close(s.done)
	})
}

// PurgeToken zeroes the in-memory bearer token digest and causes all further
// requests to fail with 401 Unauthorized.
func (s *Server) PurgeToken() {
	s.authMu.Lock()
	clear(s.tokenDigest[:])
	s.tokenPurged = true
	s.authMu.Unlock()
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

// Close purges the bearer token, shuts the server down, and waits for it.
func (s *Server) Close() error {
	s.PurgeToken()
	if s.cancel != nil {
		s.cancel()
	}
	if s.http == nil {
		s.markDone()
		return nil
	}
	_ = s.http.Close()
	<-s.done
	return s.closeErr
}

// ServeHTTP is the server's HTTP handler: the MCP endpoint at /mcp, and a
// 404 elsewhere.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/mcp" {
		http.NotFound(w, r)
		return
	}
	if !originAllowed(r.Header.Values("Origin")) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}
	if !s.Authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="sandboxmcp"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.post(w, r)
	case http.MethodDelete:
		// Streamable HTTP lets a client end a session with DELETE. The server
		// keeps no session, so DELETE succeeds immediately.
		w.WriteHeader(http.StatusOK)
	default:
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// originAllowed permits requests with no Origin header (non-browser clients)
// and otherwise restricts Origin to loopback hosts to block DNS rebinding.
func originAllowed(origins []string) bool {
	return !slices.ContainsFunc(origins, func(origin string) bool {
		return !loopbackOrigin(origin)
	})
}

func loopbackOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return false
	}
	switch strings.ToLower(u.Hostname()) {
	case "127.0.0.1", "localhost", "::1":
		return true
	default:
		return false
	}
}

// Authorized compares the SHA-256 digest of the bearer token in constant time
// so neither token bytes nor token length leaks through timing. Once
// [Server.PurgeToken] or [Server.Close] has run, Authorized always returns
// false.
func (s *Server) Authorized(r *http.Request) bool {
	vals := r.Header.Values("Authorization")
	if len(vals) != 1 {
		return false
	}
	h := vals[0]
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return false
	}
	gotDigest := sha256.Sum256([]byte(h[len(prefix):]))
	s.authMu.RLock()
	purged := s.tokenPurged
	wantDigest := s.tokenDigest
	s.authMu.RUnlock()
	if purged {
		return false
	}
	return subtle.ConstantTimeCompare(gotDigest[:], wantDigest[:]) == 1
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
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequest)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeRPC(w, http.StatusRequestEntityTooLarge, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: codeInvalidRequest, Message: "request too large"}})
			return
		}
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		writeRPC(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: codeInvalidRequest, Message: "batch requests are not supported"}})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		writeRPC(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: codeParse, Message: "parse error"}})
		return
	}
	idValid := validRPCID(req.ID)
	if req.JSONRPC != "2.0" || req.Method == "" || !idValid {
		id := req.ID
		if !idValid {
			id = nil
		}
		writeRPC(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: codeInvalidRequest, Message: "invalid request"}})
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

func validRPCID(id json.RawMessage) bool {
	if len(id) == 0 {
		return true
	}
	var v any
	if err := json.Unmarshal(id, &v); err != nil {
		return false
	}
	switch v.(type) {
	case nil, string, float64:
		return true
	default:
		return false
	}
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
			"instructions":    "All tools execute strictly inside the isolated job microVM workspace (" + machine.GuestWorkspace + "). Use these tools instead of any host filesystem or shell tools.",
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

// guestWorkspaceRoot is the workspace every path is confined to, with a
// trailing slash, so a prefix test cannot match a sibling such as
// "/workspace-evil".
var guestWorkspaceRoot = machine.GuestWorkspace + "/"

// Confine turns a client path into an absolute guest path inside
// [machine.GuestWorkspace]. It refuses an empty path, control characters
// (NUL/CR/LF that could truncate or alias in shell command substitutions),
// a path with an element "..", and an absolute path outside the workspace; a
// relative path is taken from the workspace root. Symlink resolution happens
// atomically inside the machine for every tool call.
func Confine(p string) (string, error) {
	if p == "" {
		return "", fmt.Errorf("%w: empty path", errBadArgs)
	}
	if strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("%w: path holds a NUL", errBadArgs)
	}
	if strings.ContainsAny(p, "\r\n") {
		return "", fmt.Errorf("%w: path holds a newline", errBadArgs)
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

func rejectDirTarget(raw, gp string) error {
	if gp == machine.GuestWorkspace || strings.HasSuffix(gp, "/") || gp == guestWorkspaceRoot+"." || strings.HasSuffix(gp, "/.") {
		return fmt.Errorf("%w: %q names a directory", errBadArgs, raw)
	}
	return nil
}

// Guest shell scripts run through [machine.Machine.Exec] (`sh -c`). Every
// client string is passed as a positional argument (`$1`, `$2`, ...), never
// interpolated into code. Symlink resolution and confinement checks run inside
// the same invocation as the filesystem operation to avoid inter-exec TOCTOU.
const (
	// confinedPrelude resolves $1 against workspace $2, refusing dangling
	// symlinks (exit 4), missing targets (exit 9), resolution failures (exit 3),
	// and symlinks resolving outside $ws (exit 4).
	confinedPrelude = `p=$1 ws=$(readlink -f -- "$2") || exit 3; ` +
		`if [ -L "$p" ] && [ ! -e "$p" ]; then exit 4; fi; ` +
		`[ -e "$p" ] || exit 9; ` +
		`r=$(readlink -f -- "$p") || exit 3; ` +
		`case "$r" in "$ws"|"$ws"/*) ;; *) exit 4;; esac`

	// readCappedCmd verifies confinement and regular file type, then emits
	// at most $3 bytes via head -c so multi-GB files cannot stream unboundedly.
	readCappedCmd = confinedPrelude + `; [ -f "$r" ] || exit 8; exec head -c "$3" -- "$r"`

	// atomicWriteTail atomically writes stdin to $r inside $ws while preserving
	// an existing file's executable bit and avoiding .tmp symlink attacks.
	atomicWriteTail = `dir=$(dirname -- "$r"); ` +
		`t=$(mktemp -- "$dir/.sandboxmcp.XXXXXX") || exit 6; ` +
		`if cat > "$t"; then ` +
		`if [ -x "$r" ]; then chmod +x -- "$t" 2>/dev/null || true; fi; ` +
		`if mv -f -- "$t" "$r"; then exit 0; fi; ` +
		`fi; ` +
		`rm -f -- "$t"; exit 6`

	// writeCmd walks non-existent, non-symlink parent segments, stops at any
	// symlink (including dangling symlinks -> exit 4), verifies confinement of
	// the deepest existing ancestor or target, refuses non-regular targets
	// (exit 8), and atomically writes stdin via mktemp + mv.
	writeCmd = `p=$1 ws=$(readlink -f -- "$2") || exit 3; ` +
		`rest=; q=$p; ` +
		`while [ ! -e "$q" ] && [ ! -L "$q" ]; do ` +
		`[ "$q" = "/" ] && exit 3; ` +
		`rest=/$(basename -- "$q")$rest; q=$(dirname -- "$q"); ` +
		`done; ` +
		`if [ -L "$q" ] && [ ! -e "$q" ]; then exit 4; fi; ` +
		`r=$(readlink -f -- "$q") || exit 3; ` +
		`case "$r" in "$ws"|"$ws"/*) ;; *) exit 4;; esac; ` +
		`r=$r$rest; ` +
		`if [ -e "$r" ] && [ ! -f "$r" ]; then exit 8; fi; ` +
		`mkdir -p -- "$(dirname -- "$r")" || exit 6; ` +
		atomicWriteTail

	// editWriteCmd re-verifies confinement of an existing regular file and
	// atomically replaces its contents from stdin while preserving +x.
	editWriteCmd = confinedPrelude + `; [ -f "$r" ] || exit 8; ` + atomicWriteTail

	// listCmd verifies confinement and directory type, then lists entries.
	listCmd = confinedPrelude + `; [ -d "$r" ] || exit 8; exec find "$r" -mindepth 1 -maxdepth 1 -print`

	// resolveDirCmd verifies directory confinement for run_command's cwd.
	resolveDirCmd = confinedPrelude + `; [ -d "$r" ] || exit 8`

	// commandCmd re-verifies cwd confinement inside the same invocation right
	// before cd and executing the client's command as positional data.
	commandCmd = `ws=$(readlink -f -- "$3") || exit 126; ` +
		`if [ -L "$2" ] && [ ! -e "$2" ]; then exit 126; fi; ` +
		`[ -e "$2" ] || exit 126; ` +
		`r=$(readlink -f -- "$2") || exit 126; ` +
		`case "$r" in "$ws"|"$ws"/*) ;; *) exit 126;; esac; ` +
		`[ -d "$r" ] || exit 126; ` +
		`cd -- "$r" || exit 126; ` +
		`exec sh -c "$1" sh`
)

const (
	exitResolveErr = 3
	exitUnconfined = 4
	exitBadType    = 8
	exitNotFound   = 9
)

func (s *Server) mapExecStatus(tool, gp string, code int, isDir bool) (toolResult, error) {
	switch code {
	case exitUnconfined:
		return toolResult{}, fmt.Errorf("%w: %q resolves outside %s", errNotConfined, gp, machine.GuestWorkspace)
	case exitNotFound:
		kind := "file"
		if isDir {
			kind = "directory"
		}
		return errResult("%s %s: no such %s", tool, gp, kind), nil
	case exitBadType:
		if isDir {
			return errResult("%s %s: not a directory", tool, gp), nil
		}
		return errResult("%s %s: not a regular file", tool, gp), nil
	case exitResolveErr:
		return errResult("%s %s: cannot resolve path", tool, gp), nil
	default:
		return errResult("%s %s: exit status %d", tool, gp, code), nil
	}
}

func (s *Server) execTimeoutErr(ctx, tctx context.Context, tool, partial string, err error) (toolResult, error) {
	if errors.Is(tctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		msg := fmt.Sprintf("%s timed out after %s", tool, s.opts.CommandTimeout)
		if partial != "" {
			msg = partial + "\n[" + msg + "]"
		}
		return errResult("%s", msg), nil
	}
	return toolResult{}, err
}

func cappedReadLimit(limit int) string {
	if limit < math.MaxInt {
		limit++
	}
	return strconv.Itoa(limit)
}

func (s *Server) readFile(ctx context.Context, args map[string]any) (toolResult, error) {
	p, err := argString(args, "path")
	if err != nil {
		return toolResult{}, err
	}
	gp, err := Confine(p)
	if err != nil {
		return toolResult{}, err
	}
	if err := rejectDirTarget(p, gp); err != nil {
		return toolResult{}, err
	}
	tctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	var out strings.Builder
	lw := &limitedWriter{w: &out, max: s.opts.MaxReadFile}
	code, err := s.exec(tctx, machine.Exec{
		Argv:    []string{"sh", "-c", readCappedCmd, "sh", gp, machine.GuestWorkspace, cappedReadLimit(s.opts.MaxReadFile)},
		Workdir: machine.GuestWorkspace,
		Stdout:  lw,
	})
	if err != nil {
		return s.execTimeoutErr(ctx, tctx, ToolReadFile, "", err)
	}
	if code != 0 {
		return s.mapExecStatus(ToolReadFile, gp, code, false)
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
	if err := rejectDirTarget(p, gp); err != nil {
		return toolResult{}, err
	}
	tctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	code, err := s.exec(tctx, machine.Exec{
		Argv:    []string{"sh", "-c", writeCmd, "sh", gp, machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdin:   strings.NewReader(data),
		Stderr:  &limitedWriter{w: io.Discard, max: 8 << 10},
	})
	if err != nil {
		return s.execTimeoutErr(ctx, tctx, ToolWriteFile, "", err)
	}
	if code != 0 {
		return s.mapExecStatus(ToolWriteFile, gp, code, false)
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
	if err := rejectDirTarget(p, gp); err != nil {
		return toolResult{}, err
	}
	tctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	var out strings.Builder
	lw := &limitedWriter{w: &out, max: s.opts.MaxWriteFile}
	code, err := s.exec(tctx, machine.Exec{
		Argv:    []string{"sh", "-c", readCappedCmd, "sh", gp, machine.GuestWorkspace, cappedReadLimit(s.opts.MaxWriteFile)},
		Workdir: machine.GuestWorkspace,
		Stdout:  lw,
		Stderr:  &limitedWriter{w: io.Discard, max: 8 << 10},
	})
	if err != nil {
		return s.execTimeoutErr(ctx, tctx, ToolEditFile, "", err)
	}
	if code != 0 {
		return s.mapExecStatus(ToolEditFile, gp, code, false)
	}
	if lw.truncated {
		return errResult("edit_file %s: file is over %d bytes; write_file replaces it whole", gp, s.opts.MaxWriteFile), nil
	}
	content := out.String()
	switch count := strings.Count(content, old); {
	case count == 0:
		return errResult("edit_file %s: old_string not found", gp), nil
	case count > 1:
		return errResult("edit_file %s: old_string appears more than once", gp), nil
	}
	updated := strings.Replace(content, old, repl, 1)
	if len(updated) > s.opts.MaxWriteFile {
		return toolResult{}, fmt.Errorf("%w: edited file is %d bytes, over %d", errTooLarge, len(updated), s.opts.MaxWriteFile)
	}
	code, err = s.exec(tctx, machine.Exec{
		Argv:    []string{"sh", "-c", editWriteCmd, "sh", gp, machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdin:   strings.NewReader(updated),
		Stderr:  &limitedWriter{w: io.Discard, max: 8 << 10},
	})
	if err != nil {
		return s.execTimeoutErr(ctx, tctx, ToolEditFile, "", err)
	}
	if code != 0 {
		return s.mapExecStatus(ToolEditFile, gp, code, false)
	}
	return textResult(fmt.Sprintf("edited %s", gp)), nil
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
	tctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	var out strings.Builder
	lw := &limitedWriter{w: &out, max: s.opts.MaxOutput, maxLines: s.opts.MaxListFiles}
	code, err := s.exec(tctx, machine.Exec{
		Argv:    []string{"sh", "-c", listCmd, "sh", gp, machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdout:  lw,
	})
	if err != nil {
		return s.execTimeoutErr(ctx, tctx, ToolListFiles, "", err)
	}
	if code != 0 {
		return s.mapExecStatus(ToolListFiles, gp, code, true)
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
	if strings.ContainsRune(cmd, 0) {
		return toolResult{}, fmt.Errorf("%w: command holds a NUL", errBadArgs)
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
	cctx, cancel := context.WithTimeout(ctx, s.opts.CommandTimeout)
	defer cancel()
	if gcwd != machine.GuestWorkspace {
		code, err := s.exec(cctx, machine.Exec{
			Argv:    []string{"sh", "-c", resolveDirCmd, "sh", gcwd, machine.GuestWorkspace},
			Workdir: machine.GuestWorkspace,
		})
		if err != nil {
			return s.execTimeoutErr(ctx, cctx, ToolRunCommand, "", err)
		}
		if code != 0 {
			return s.mapExecStatus(ToolRunCommand, gcwd, code, true)
		}
	}
	var out strings.Builder
	size := max(1, s.opts.MaxOutput/2)
	w := &limitedWriter{w: &out, max: size}
	code, err := s.exec(cctx, machine.Exec{
		Argv:    []string{"sh", "-c", commandCmd, "sh", cmd, gcwd, machine.GuestWorkspace},
		Workdir: machine.GuestWorkspace,
		Stdout:  w,
		Stderr:  w,
	})
	if err != nil {
		return s.execTimeoutErr(ctx, cctx, ToolRunCommand, out.String(), err)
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
	mu        sync.Mutex
	w         io.Writer
	max       int
	maxLines  int
	n         int
	lines     int
	truncated bool
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	n := len(p)
	if n == 0 {
		return 0, nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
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
	if len(p) > 0 {
		if _, err := l.w.Write(p); err != nil {
			return n, err
		}
		l.n += len(p)
	}
	// A writer is handed every byte and told so, even when it keeps a
	// prefix: what it drops is the bound, not a failure.
	return n, nil
}

// cutLines keeps at most maxLines complete lines of p, and marks
// truncated if any lines or trailing bytes past maxLines are dropped.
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
	if seen < remaining || (seen == remaining && cut == len(p)) {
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
		schema := map[string]any{"type": "object", "properties": props}
		if len(required) > 0 {
			schema["required"] = required
		}
		return map[string]any{
			"name":        name,
			"description": desc,
			"inputSchema": schema,
		}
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
