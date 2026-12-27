package romcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// ProtocolVersion is the MCP Streamable HTTP protocol revision served.
	ProtocolVersion = "2025-06-18"

	// DefaultMaxRequestBytes bounds an incoming JSON-RPC request body.
	DefaultMaxRequestBytes = 1 << 20 // 1 MiB
	// DefaultMaxResponseBytes bounds the serialized JSON payload of one tool call.
	DefaultMaxResponseBytes = 64 << 10 // 64 KiB
	// DefaultMaxUpstreamReadBytes bounds raw upstream JSON responses (e.g.
	// Kubernetes PodList/EventList, OpenObserve search/PromQL, or Forge PR
	// lists) before projection down to DefaultMaxResponseBytes.
	DefaultMaxUpstreamReadBytes = 16 << 20 // 16 MiB
	// DefaultRequestTimeout bounds a single tool call and its upstream HTTP calls.
	DefaultRequestTimeout = 15 * time.Second
	// DefaultIdentityHeader is Pomerium's worker identity header.
	DefaultIdentityHeader = "X-Sortie-Worker-Identity"
	// DefaultTenantID is the fallback tenant identifier used in single-tenant
	// compatibility mode (MultiTenant == false).
	DefaultTenantID = "default"

	// JSON-RPC 2.0 error codes.
	codeParse          = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternal       = -32603
	codeForbidden      = -32003
)

var (
	// ErrForbidden indicates a fail-closed policy violation (Secret access,
	// mutating verb, or disallowed admin/delete endpoint).
	ErrForbidden = errors.New("forbidden")
	// ErrBadArgs indicates invalid or missing tool arguments.
	ErrBadArgs = errors.New("invalid arguments")
	// ErrUnknownTool indicates a tools/call referencing an unregistered tool.
	ErrUnknownTool = errors.New("unknown tool")
)

type tenantContextKey struct{}
type identityContextKey struct{}

// ContextWithTenantID attaches a verified tenant identifier to ctx for
// downstream read-only MCP providers (such as PlanningStateProvider).
func ContextWithTenantID(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantContextKey{}, strings.TrimSpace(tenantID))
}

// TenantIDFromContext returns the verified tenant identifier attached to ctx,
// falling back to IdentityFromContext when present.
func TenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if tid, ok := ctx.Value(tenantContextKey{}).(string); ok && strings.TrimSpace(tid) != "" {
		return strings.TrimSpace(tid)
	}
	if id, ok := IdentityFromContext(ctx); ok && strings.TrimSpace(id.TenantID) != "" {
		return strings.TrimSpace(id.TenantID)
	}
	return ""
}

// ContextWithIdentity attaches the authenticated caller Identity to ctx.
func ContextWithIdentity(ctx context.Context, id Identity) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, identityContextKey{}, id)
}

// IdentityFromContext retrieves the authenticated caller Identity attached to ctx.
func IdentityFromContext(ctx context.Context) (Identity, bool) {
	if ctx == nil {
		return Identity{}, false
	}
	id, ok := ctx.Value(identityContextKey{}).(Identity)
	return id, ok
}

func effectiveDefaultTenantID(defaultTenantID string) string {
	if clean := strings.TrimSpace(defaultTenantID); clean != "" {
		return clean
	}
	return DefaultTenantID
}

func resolveTenantID(candidate string, multiTenant bool, defaultTenantID string) (string, bool) {
	if clean := strings.TrimSpace(candidate); clean != "" {
		return clean, true
	}
	if multiTenant {
		return "", false
	}
	return effectiveDefaultTenantID(defaultTenantID), true
}

// Identity is the authenticated caller context asserted by Pomerium +
// control-plane job-token introspection.
type Identity struct {
	TenantID     string `json:"tenant_id,omitempty"`
	Worker       string
	Job          string
	Attempt      uint64
	Flow         string
	WorkstreamID string
	AllowedMCP   []string
}

// TokenGrant is the introspection record returned by control-plane for a live token.
type TokenGrant struct {
	TenantID     string   `json:"tenant_id,omitempty"`
	Job          string   `json:"job"`
	Attempt      uint64   `json:"attempt"`
	Flow         string   `json:"flow"`
	WorkstreamID string   `json:"workstream_id,omitempty"`
	AllowedMCP   []string `json:"allowed_mcp,omitempty"`
}

// AuthError describes an authentication or authorization failure.
type AuthError struct {
	Status  int
	Message string
}

// Authenticator enforces Pomerium worker identity and job-token authorization
// before any MCP JSON-RPC request is processed.
type Authenticator interface {
	Authenticate(ctx context.Context, serverName string, r *http.Request) (Identity, *AuthError)
}

// IntrospectFunc checks a bearer job token and returns its active grant, or
// nil when unknown/revoked/expired.
type IntrospectFunc func(ctx context.Context, token string) (*TokenGrant, error)

// IntrospectAuthenticator validates Pomerium's worker identity header and a
// live control-plane job token with an allowed flow and optional per-server scope.
// InternalTokens optionally authenticates trusted cluster-internal control-plane
// services (such as steward-worker) presenting Authorization: Bearer <token>
// without Pomerium's worker identity header.
type IntrospectAuthenticator struct {
	IdentityHeader  string
	AllowedFlows    []string
	Introspect      IntrospectFunc
	InternalTokens  []string
	MultiTenant     bool
	DefaultTenantID string
}

// Authenticate verifies worker identity and job-token scope fail-closed.
func (a *IntrospectAuthenticator) Authenticate(ctx context.Context, serverName string, r *http.Request) (Identity, *AuthError) {
	if a == nil {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "authentication is not configured"}
	}
	token, hasToken := extractBearerToken(r.Header.Values("Authorization"))
	if hasToken && matchInternalToken(a.InternalTokens, token) {
		tenantID, ok := resolveTenantID(TenantIDFromContext(ctx), a.MultiTenant, a.DefaultTenantID)
		if !ok {
			return Identity{}, &AuthError{Status: http.StatusForbidden, Message: "unscoped internal token is forbidden in multi-tenant mode without verified tenant context"}
		}
		return Identity{
			TenantID: tenantID,
			Worker:   "internal-service",
			Flow:     "mcp",
		}, nil
	}
	if a.Introspect == nil {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "authentication is not configured"}
	}
	hdr := a.IdentityHeader
	if hdr == "" {
		hdr = DefaultIdentityHeader
	}
	worker := strings.TrimSpace(r.Header.Get(hdr))
	if worker == "" {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "missing worker identity header"}
	}
	if !hasToken {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "missing or invalid bearer job token"}
	}
	grant, err := a.Introspect(ctx, token)
	if err != nil {
		return Identity{}, &AuthError{Status: http.StatusServiceUnavailable, Message: "token introspection temporarily unavailable"}
	}
	if grant == nil {
		return Identity{}, &AuthError{Status: http.StatusUnauthorized, Message: "unknown or expired job token"}
	}
	allowedFlows := a.AllowedFlows
	if len(allowedFlows) == 0 {
		allowedFlows = []string{"mcp", "egress"}
	}
	if !slices.Contains(allowedFlows, grant.Flow) {
		return Identity{}, &AuthError{Status: http.StatusForbidden, Message: fmt.Sprintf("job token flow %q is not permitted for read-only MCP", grant.Flow)}
	}
	if len(grant.AllowedMCP) > 0 && !slices.Contains(grant.AllowedMCP, serverName) {
		return Identity{}, &AuthError{Status: http.StatusForbidden, Message: fmt.Sprintf("job token is not scoped for MCP server %q", serverName)}
	}
	tenantID, ok := resolveTenantID(grant.TenantID, a.MultiTenant, a.DefaultTenantID)
	if !ok {
		return Identity{}, &AuthError{Status: http.StatusForbidden, Message: "job token lacks required tenant_id"}
	}
	return Identity{
		TenantID:     tenantID,
		Worker:       worker,
		Job:          grant.Job,
		Attempt:      grant.Attempt,
		Flow:         grant.Flow,
		WorkstreamID: grant.WorkstreamID,
		AllowedMCP:   slices.Clone(grant.AllowedMCP),
	}, nil
}

func matchInternalToken(allowed []string, candidate string) bool {
	if candidate == "" || len(allowed) == 0 {
		return false
	}
	candHash := sha256.Sum256([]byte(candidate))
	matched := 0
	for _, tok := range allowed {
		trimmed := strings.TrimSpace(tok)
		if trimmed == "" {
			continue
		}
		tokHash := sha256.Sum256([]byte(trimmed))
		matched |= subtle.ConstantTimeCompare(candHash[:], tokHash[:])
	}
	return matched == 1
}

func extractBearerToken(vals []string) (string, bool) {
	if len(vals) != 1 {
		return "", false
	}
	const prefix = "Bearer "
	h := vals[0]
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	tok := strings.TrimSpace(h[len(prefix):])
	if tok == "" {
		return "", false
	}
	return tok, true
}

// ToolAnnotations advertises read-only semantics per MCP 2025-06-18.
type ToolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

// ToolDescriptor is the MCP tools/list metadata for one tool.
type ToolDescriptor struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations ToolAnnotations `json:"annotations"`
}

// ToolHandler executes a single read-only tool call and returns a structured
// result value (which the server redacts and size-bounds before returning).
type ToolHandler func(ctx context.Context, id Identity, args map[string]any) (any, error)

// Tool binds a descriptor with its handler.
type Tool struct {
	Descriptor ToolDescriptor
	Handler    ToolHandler
}

// ServerOptions configures a read-only MCP JSON-RPC 2.0 server.
type ServerOptions struct {
	Name             string
	Version          string
	Instructions     string
	Authenticator    Authenticator
	MultiTenant      bool
	DefaultTenantID  string
	Redactor         *Redactor
	MaxRequestBytes  int64
	MaxResponseBytes int
	RequestTimeout   time.Duration
	Logger           *slog.Logger
}

// Server serves one read-only MCP JSON-RPC 2.0 endpoint over HTTP.
type Server struct {
	opts     ServerOptions
	tools    []ToolDescriptor
	handlers map[string]ToolHandler
}

// NewServer constructs a read-only MCP server with the given tools.
func NewServer(opts ServerOptions, tools []Tool) *Server {
	if opts.Version == "" {
		opts.Version = "1"
	}
	if opts.MaxRequestBytes <= 0 {
		opts.MaxRequestBytes = DefaultMaxRequestBytes
	}
	if opts.MaxResponseBytes <= 0 {
		opts.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = DefaultRequestTimeout
	}
	if opts.Redactor == nil {
		opts.Redactor = NewRedactor()
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	descs := make([]ToolDescriptor, 0, len(tools))
	handlers := make(map[string]ToolHandler, len(tools))
	for _, t := range tools {
		d := t.Descriptor
		d.Annotations = ToolAnnotations{
			ReadOnlyHint:    true,
			DestructiveHint: false,
			IdempotentHint:  true,
			OpenWorldHint:   false,
		}
		descs = append(descs, d)
		handlers[d.Name] = t.Handler
	}
	return &Server{
		opts:     opts,
		tools:    descs,
		handlers: handlers,
	}
}

// Name returns the MCP server identifier.
func (s *Server) Name() string { return s.opts.Name }

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type toolCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

type mcpContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type mcpToolResult struct {
	Content []mcpContent `json:"content"`
	IsError bool         `json:"isError,omitempty"`
}

// ServeHTTP authenticates the caller, rejects mutating HTTP verbs fail-closed,
// and dispatches MCP JSON-RPC 2.0 requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.opts.Authenticator == nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane-mcp"`)
		writeRPC(w, http.StatusUnauthorized, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeForbidden, Message: "unauthorized: authenticator not configured"},
		})
		return
	}
	id, authErr := s.opts.Authenticator.Authenticate(r.Context(), s.opts.Name, r)
	if authErr != nil {
		s.opts.Logger.Info("readonly mcp auth refused",
			slog.String("server", s.opts.Name),
			slog.Int("status", authErr.Status),
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path))
		if authErr.Status == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane-mcp"`)
		}
		if authErr.Status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		writeRPC(w, authErr.Status, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeForbidden, Message: s.opts.Redactor.String(authErr.Message), Data: map[string]any{"http_status": authErr.Status}},
		})
		return
	}

	candidateTenant := strings.TrimSpace(id.TenantID)
	if candidateTenant == "" {
		candidateTenant = TenantIDFromContext(r.Context())
	}
	resolvedTenant, ok := resolveTenantID(candidateTenant, s.opts.MultiTenant, s.opts.DefaultTenantID)
	if !ok {
		s.opts.Logger.Info("readonly mcp auth refused: missing tenant_id",
			slog.String("server", s.opts.Name),
			slog.String("worker", id.Worker),
			slog.String("job", id.Job))
		writeRPC(w, http.StatusForbidden, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeForbidden, Message: "authenticated identity lacks required tenant_id", Data: map[string]any{"http_status": http.StatusForbidden}},
		})
		return
	}
	id.TenantID = resolvedTenant
	reqCtx := ContextWithIdentity(ContextWithTenantID(r.Context(), id.TenantID), id)
	r = r.WithContext(reqCtx)

	switch r.Method {
	case http.MethodPost:
		s.handlePost(w, r, id)
	case http.MethodPut, http.MethodPatch, http.MethodDelete:
		s.opts.Logger.Info("readonly mcp mutating verb refused",
			slog.String("server", s.opts.Name),
			slog.String("worker", id.Worker),
			slog.String("job", id.Job),
			slog.String("method", r.Method))
		writeRPC(w, http.StatusForbidden, rpcResponse{
			JSONRPC: "2.0",
			Error: &rpcError{
				Code:    codeForbidden,
				Message: fmt.Sprintf("forbidden: mutating HTTP verb %s is rejected on read-only MCP server %s", r.Method, s.opts.Name),
				Data:    map[string]any{"http_status": http.StatusForbidden, "code": "mutating_verb_forbidden"},
			},
		})
	default:
		w.Header().Set("Allow", http.MethodPost)
		writeRPC(w, http.StatusMethodNotAllowed, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeInvalidRequest, Message: "method not allowed: POST required for MCP JSON-RPC"},
		})
	}
}

func (s *Server) handlePost(w http.ResponseWriter, r *http.Request, id Identity) {
	r.Body = http.MaxBytesReader(w, r.Body, s.opts.MaxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeRPC(w, http.StatusRequestEntityTooLarge, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: codeInvalidRequest, Message: "request body too large"},
			})
			return
		}
		writeRPC(w, http.StatusBadRequest, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeParse, Message: "failed to read request body"},
		})
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		writeRPC(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeInvalidRequest, Message: "batch JSON-RPC requests are not supported"},
		})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		writeRPC(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: codeParse, Message: "parse error"},
		})
		return
	}
	idValid := validRPCID(req.ID)
	if req.JSONRPC != "2.0" || req.Method == "" || !idValid {
		rpcID := req.ID
		if !idValid {
			rpcID = nil
		}
		writeRPC(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			ID:      rpcID,
			Error:   &rpcError{Code: codeInvalidRequest, Message: "invalid JSON-RPC 2.0 request"},
		})
		return
	}
	status, resp, hasResp := s.dispatchRPC(r.Context(), id, req)
	if !hasResp {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeRPC(w, status, resp)
}

func (s *Server) dispatchRPC(ctx context.Context, id Identity, req rpcRequest) (int, rpcResponse, bool) {
	notification := len(req.ID) == 0
	resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}
	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{
			"protocolVersion": ProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": s.opts.Name, "version": s.opts.Version},
			"instructions":    s.opts.Instructions,
		}
	case "notifications/initialized", "notifications/cancelled":
		return http.StatusAccepted, rpcResponse{}, false
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{"tools": s.tools}
	case "tools/call":
		status, result, rpcErr := s.callTool(ctx, id, req.Params)
		if rpcErr != nil {
			resp.Error = rpcErr
			if notification && status != http.StatusForbidden {
				return http.StatusAccepted, rpcResponse{}, false
			}
			return status, resp, true
		}
		resp.Result = result
	default:
		if notification {
			return http.StatusAccepted, rpcResponse{}, false
		}
		resp.Error = &rpcError{Code: codeMethodNotFound, Message: "method not found"}
	}
	if notification {
		return http.StatusAccepted, rpcResponse{}, false
	}
	return http.StatusOK, resp, true
}

func (s *Server) callTool(ctx context.Context, id Identity, raw json.RawMessage) (int, *mcpToolResult, *rpcError) {
	var p toolCallParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return http.StatusOK, nil, &rpcError{Code: codeInvalidParams, Message: "invalid params: " + err.Error()}
		}
	}
	if p.Arguments == nil {
		p.Arguments = map[string]any{}
	}
	handler, ok := s.handlers[p.Name]
	if !ok {
		return http.StatusOK, nil, &rpcError{Code: codeInvalidParams, Message: fmt.Sprintf("%v %q", ErrUnknownTool, p.Name)}
	}
	callCtx, cancel := context.WithTimeout(ctx, s.opts.RequestTimeout)
	defer cancel()

	val, err := handler(callCtx, id, p.Arguments)
	if err != nil {
		redactedErr := s.opts.Redactor.String(err.Error())
		if errors.Is(err, ErrForbidden) {
			s.opts.Logger.Warn("readonly mcp policy refusal",
				slog.String("server", s.opts.Name),
				slog.String("tool", p.Name),
				slog.String("worker", id.Worker),
				slog.String("job", id.Job),
				slog.String("reason", redactedErr))
			return http.StatusForbidden, nil, &rpcError{
				Code:    codeForbidden,
				Message: redactedErr,
				Data:    map[string]any{"http_status": http.StatusForbidden, "code": "forbidden"},
			}
		}
		if errors.Is(err, ErrBadArgs) {
			return http.StatusOK, nil, &rpcError{Code: codeInvalidParams, Message: redactedErr}
		}
		s.opts.Logger.Warn("readonly mcp tool failed",
			slog.String("server", s.opts.Name),
			slog.String("tool", p.Name),
			slog.String("worker", id.Worker),
			slog.String("job", id.Job),
			slog.String("error", redactedErr))
		errPayload := formatBoundedJSON(s.opts.Redactor, s.opts.MaxResponseBytes, map[string]any{
			"error": redactedErr,
		})
		return http.StatusOK, &mcpToolResult{
			Content: []mcpContent{{Type: "text", Text: errPayload}},
			IsError: true,
		}, nil
	}

	s.opts.Logger.Info("readonly mcp tool call",
		slog.String("server", s.opts.Name),
		slog.String("tool", p.Name),
		slog.String("tenant_id", id.TenantID),
		slog.String("worker", id.Worker),
		slog.String("job", id.Job))

	text := formatBoundedJSON(s.opts.Redactor, s.opts.MaxResponseBytes, val)
	return http.StatusOK, &mcpToolResult{
		Content: []mcpContent{{Type: "text", Text: text}},
	}, nil
}

// formatBoundedJSON redacts val and serializes it as JSON strictly bounded to
// maxBytes. When trimming is needed, it truncates slice/text fields first while
// preserving valid JSON and setting truncated=true.
func formatBoundedJSON(redactor *Redactor, maxBytes int, val any) string {
	if maxBytes < 128 {
		maxBytes = 128
	}
	redacted := redactor.Value(val)
	b, err := json.Marshal(redacted)
	if err != nil {
		fallback, _ := json.Marshal(map[string]any{"error": redactor.String(err.Error())})
		return string(fallback)
	}
	if len(b) <= maxBytes {
		return string(b)
	}
	origLen := len(b)

	// Attempt structured truncation if top-level value is a JSON object.
	if m, ok := redacted.(map[string]any); ok {
		// Copy top-level map so we never mutate caller structures.
		cp := make(map[string]any, len(m)+4)
		maps.Copy(cp, m)
		cp["truncated"] = true
		cp["original_bytes"] = origLen
		cp["max_bytes"] = maxBytes

		// 1. Try truncating large text fields (e.g. pod logs), shrinking if
		// JSON escaping expands newlines/quotes beyond maxBytes.
		for _, field := range []string{"logs", "output", "content", "body"} {
			if txt, ok := cp[field].(string); ok && len(txt) > 0 {
				cp[field] = ""
				overhead, _ := json.Marshal(cp)
				budget := maxBytes - len(overhead) - 16
				for budget > 0 {
					cp[field] = truncateUTF8(txt, budget)
					if out, err := json.Marshal(cp); err == nil && len(out) <= maxBytes {
						return string(out)
					}
					next := budget * 3 / 4
					if next >= budget {
						next = budget - 1
					}
					budget = next
				}
				// Restore empty string and continue to fallback if still too big.
				cp[field] = ""
			}
		}

		// 2. Try trimming slice fields progressively via binary search.
		sliceFields := []string{
			"items", "hits", "pods", "events", "kustomizations", "workloads",
			"alerts", "prs", "checks", "runs", "digests", "repositories",
			"goals", "changes", "deliverables", "traces",
		}
		for _, field := range sliceFields {
			arr, ok := cp[field].([]any)
			if !ok || len(arr) == 0 {
				continue
			}
			total := len(arr)
			lo, hi := 0, total
			best := 0
			for lo <= hi {
				mid := (lo + hi) / 2
				cp[field] = arr[:mid]
				cp["returned_count"] = mid
				cp["total_count"] = total
				cand, err := json.Marshal(cp)
				if err == nil && len(cand) <= maxBytes {
					best = mid
					lo = mid + 1
				} else {
					hi = mid - 1
				}
			}
			cp[field] = arr[:best]
			cp["returned_count"] = best
			cp["total_count"] = total
			if out, err := json.Marshal(cp); err == nil && len(out) <= maxBytes {
				return string(out)
			}
		}
	}

	// 3. Final hard guarantee: valid JSON envelope strictly <= maxBytes.
	env := map[string]any{
		"truncated":      true,
		"original_bytes": origLen,
		"max_bytes":      maxBytes,
		"preview":        "",
	}
	base, _ := json.Marshal(env)
	budget := maxBytes - len(base) - 16
	if budget > 0 {
		env["preview"] = truncateUTF8(string(b), budget)
		if out, err := json.Marshal(env); err == nil && len(out) <= maxBytes {
			return string(out)
		}
	}
	// If JSON escaping expanded preview past maxBytes, shrink until it fits.
	for budget > 0 {
		budget = budget * 3 / 4
		env["preview"] = truncateUTF8(string(b), budget)
		if out, err := json.Marshal(env); err == nil && len(out) <= maxBytes {
			return string(out)
		}
	}
	delete(env, "preview")
	out, _ := json.Marshal(env)
	return string(out)
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		if maxBytes <= 0 {
			return ""
		}
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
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
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// --- Shared argument helpers ---

func optString(args map[string]any, key string) (string, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%w: %q must be a string", ErrBadArgs, key)
	}
	return strings.TrimSpace(s), nil
}

func reqString(args map[string]any, key string) (string, error) {
	s, err := optString(args, key)
	if err != nil {
		return "", err
	}
	if s == "" {
		return "", fmt.Errorf("%w: missing required %q", ErrBadArgs, key)
	}
	return s, nil
}

func optBool(args map[string]any, key string) (bool, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return false, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("%w: %q must be a boolean", ErrBadArgs, key)
	}
	return b, nil
}

func optInt(args map[string]any, key string, defVal, minVal, maxVal int) (int, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return defVal, nil
	}
	var n int
	switch x := v.(type) {
	case float64:
		if math.Trunc(x) != x || math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		n = int(x)
	case int:
		n = x
	case int64:
		n = int(x)
	case json.Number:
		i, err := x.Int64()
		if err != nil {
			return 0, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		n = int(i)
	case string:
		i, err := strconv.Atoi(strings.TrimSpace(x))
		if err != nil {
			return 0, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		n = i
	default:
		return 0, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
	}
	if n < minVal {
		return minVal, nil
	}
	if maxVal > 0 && n > maxVal {
		return maxVal, nil
	}
	return n, nil
}

func optInt64(args map[string]any, key string) (int64, bool, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return 0, false, nil
	}
	switch x := v.(type) {
	case float64:
		if math.Trunc(x) != x || math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		return int64(x), true, nil
	case int64:
		return x, true, nil
	case int:
		return int64(x), true, nil
	case json.Number:
		i, err := x.Int64()
		if err != nil {
			return 0, false, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		return i, true, nil
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
		}
		return i, true, nil
	default:
		return 0, false, fmt.Errorf("%w: %q must be an integer", ErrBadArgs, key)
	}
}

func optFloat(args map[string]any, key string) (float64, bool, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return 0, false, nil
	}
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false, fmt.Errorf("%w: %q must be a finite number", ErrBadArgs, key)
		}
		return x, true, nil
	case int:
		return float64(x), true, nil
	case int64:
		return float64(x), true, nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false, fmt.Errorf("%w: %q must be a number", ErrBadArgs, key)
		}
		return f, true, nil
	default:
		return 0, false, fmt.Errorf("%w: %q must be a number", ErrBadArgs, key)
	}
}

// rejectMutatingMethodArg rejects any caller-supplied method/http_method
// argument that is not in allowedVerbs (empty is always permitted).
func rejectMutatingMethodArg(args map[string]any, allowedVerbs ...string) error {
	for _, key := range []string{"method", "http_method", "verb"} {
		m, err := optString(args, key)
		if err != nil {
			return err
		}
		if m == "" {
			continue
		}
		upper := strings.ToUpper(m)
		if !slices.Contains(allowedVerbs, upper) {
			return fmt.Errorf("%w: HTTP verb %q is not permitted on read-only MCP server", ErrForbidden, upper)
		}
	}
	return nil
}

// readBoundedBody reads up to limit+1 bytes from r and reports whether it was
// truncated past limit.
func readBoundedBody(r io.Reader, limit int64) ([]byte, bool, error) {
	if limit <= 0 {
		limit = DefaultMaxResponseBytes * 4
	}
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(b)) > limit {
		return b[:limit], true, nil
	}
	return b, false, nil
}
