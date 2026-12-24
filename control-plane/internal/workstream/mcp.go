package workstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	// MCPServerName is the canonical MCP server name on the control-plane gateway.
	MCPServerName = "workstream"
	// DefaultMCPRoutePath is the HTTP endpoint mounted on cp-egress and Pomerium.
	DefaultMCPRoutePath = "/mcp/workstream"
	// ToolSpawnWorkstream is the canonical MCP tool name.
	ToolSpawnWorkstream = "spawn_workstream"
	// MCPProtocolVersion matches the control-plane MCP Streamable HTTP revision.
	MCPProtocolVersion = "2025-06-18"
	// DefaultIdentityHeader is Pomerium's worker identity header.
	DefaultIdentityHeader = "X-Sortie-Worker-Identity"
	// DefaultTenantID is the fallback tenant identifier used in single-tenant
	// compatibility mode (MultiTenant == false).
	DefaultTenantID = "default"

	defaultMCPMaxRequestBytes int64 = 1 << 20 // 1 MiB
	defaultMCPRequestTimeout        = 15 * time.Second

	rpcCodeParse          = -32700
	rpcCodeInvalidRequest = -32600
	rpcCodeMethodNotFound = -32601
	rpcCodeInvalidParams  = -32602
	rpcCodeUnauthorized   = -32001
	rpcCodeForbidden      = -32003
	rpcCodeLimitExceeded  = -32029
	rpcCodeBackendError   = -32050
)

type tenantContextKey struct{}

// ContextWithTenantID attaches a verified tenant identifier to ctx for
// downstream workstream stores, budget checks, and intake emitters.
func ContextWithTenantID(ctx context.Context, tenantID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantContextKey{}, strings.TrimSpace(tenantID))
}

// TenantIDFromContext retrieves the verified tenant identifier attached to ctx.
func TenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if tid, ok := ctx.Value(tenantContextKey{}).(string); ok {
		return strings.TrimSpace(tid)
	}
	return ""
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

// TokenGrant is the introspection record returned by control-plane for a live token.
type TokenGrant struct {
	TenantID     string   `json:"tenant_id,omitempty"`
	Job          string   `json:"job"`
	Attempt      uint64   `json:"attempt"`
	Flow         string   `json:"flow"`
	WorkstreamID string   `json:"workstream_id,omitempty"`
	WorkClass    string   `json:"workclass,omitempty"`
	SpawnDepth   int      `json:"spawn_depth,omitempty"`
	AllowedMCP   []string `json:"allowed_mcp,omitempty"`
}

// IntrospectFunc checks a bearer job token and returns its active grant, or
// nil when unknown/revoked/expired.
type IntrospectFunc func(ctx context.Context, token string) (*TokenGrant, error)

// Authenticator validates Pomerium worker identity and job-token authorization
// for the workstream MCP server.
type Authenticator interface {
	Authenticate(ctx context.Context, serverName string, r *http.Request) (CallerIdentity, *TypedError)
}

// IntrospectAuthenticator verifies Pomerium's worker identity header and a live
// control-plane job token with an allowed flow and optional per-server MCP scope.
type IntrospectAuthenticator struct {
	IdentityHeader  string
	AllowedFlows    []string
	Introspect      IntrospectFunc
	MultiTenant     bool
	DefaultTenantID string
}

// Authenticate validates the incoming HTTP request fail-closed.
func (a *IntrospectAuthenticator) Authenticate(ctx context.Context, serverName string, r *http.Request) (CallerIdentity, *TypedError) {
	if a == nil || a.Introspect == nil {
		return CallerIdentity{}, newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "authentication is not configured")
	}
	hdr := a.IdentityHeader
	if hdr == "" {
		hdr = DefaultIdentityHeader
	}
	worker := strings.TrimSpace(r.Header.Get(hdr))
	if worker == "" {
		return CallerIdentity{}, newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "missing worker identity header")
	}
	token, ok := extractSingleBearer(r.Header.Values("Authorization"))
	if !ok {
		return CallerIdentity{}, newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "missing or invalid bearer job token")
	}
	grant, err := a.Introspect(ctx, token)
	if err != nil {
		return CallerIdentity{}, newTypedError(http.StatusServiceUnavailable, ErrCodeStateUnavailable, "token introspection temporarily unavailable")
	}
	if grant == nil {
		return CallerIdentity{}, newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "unknown or expired job token")
	}
	allowedFlows := a.AllowedFlows
	if len(allowedFlows) == 0 {
		allowedFlows = []string{"mcp", "egress"}
	}
	if !slices.Contains(allowedFlows, grant.Flow) {
		return CallerIdentity{}, newTypedError(http.StatusForbidden, ErrCodeForbiddenFlow, fmt.Sprintf("job token flow %q is not permitted for workstream MCP", grant.Flow))
	}
	if len(grant.AllowedMCP) > 0 && !slices.Contains(grant.AllowedMCP, serverName) && !slices.Contains(grant.AllowedMCP, ToolSpawnWorkstream) {
		return CallerIdentity{}, newTypedError(http.StatusForbidden, ErrCodeForbiddenMCPScope, fmt.Sprintf("job token is not scoped for MCP server %q", serverName))
	}
	tenantID, ok := resolveTenantID(grant.TenantID, a.MultiTenant, a.DefaultTenantID)
	if !ok {
		return CallerIdentity{}, newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "job token lacks required tenant_id")
	}
	return CallerIdentity{
		TenantID:     tenantID,
		Worker:       worker,
		Job:          grant.Job,
		Attempt:      grant.Attempt,
		Flow:         grant.Flow,
		WorkstreamID: grant.WorkstreamID,
		WorkClass:    grant.WorkClass,
		SpawnDepth:   grant.SpawnDepth,
		AllowedMCP:   slices.Clone(grant.AllowedMCP),
	}, nil
}

// MCPConfig configures the control-plane workstream MCP JSON-RPC 2.0 server.
type MCPConfig struct {
	RoutePath       string
	AllowedFlows    []string
	MaxRequestBytes int64
	RequestTimeout  time.Duration
	MultiTenant     bool
	DefaultTenantID string
	Authenticator   Authenticator
	Spawner         *Spawner
	// SpawnerConfig is used to construct Spawner automatically when Spawner is nil.
	SpawnerConfig SpawnerConfig
	Logger        *slog.Logger
}

// MCPServer serves the policy-checked spawn_workstream tool over MCP
// Streamable HTTP JSON-RPC 2.0.
type MCPServer struct {
	routePath       string
	maxRequestBytes int64
	requestTimeout  time.Duration
	multiTenant     bool
	defaultTenantID string
	auth            Authenticator
	spawner         *Spawner
	log             *slog.Logger
}

// NewMCPServer builds an MCPServer from cfg.
func NewMCPServer(cfg MCPConfig) (*MCPServer, error) {
	routePath := strings.TrimRight(strings.TrimSpace(cfg.RoutePath), "/")
	if routePath == "" {
		routePath = DefaultMCPRoutePath
	}
	if !strings.HasPrefix(routePath, "/") {
		return nil, fmt.Errorf("workstream mcp route_path %q must start with /", cfg.RoutePath)
	}
	maxReq := cfg.MaxRequestBytes
	if maxReq <= 0 {
		maxReq = defaultMCPMaxRequestBytes
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = defaultMCPRequestTimeout
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	spawner := cfg.Spawner
	if spawner == nil {
		sc := cfg.SpawnerConfig
		if sc.Logger == nil {
			sc.Logger = log
		}
		if !sc.MultiTenant && cfg.MultiTenant {
			sc.MultiTenant = true
		}
		if strings.TrimSpace(sc.DefaultTenantID) == "" {
			sc.DefaultTenantID = cfg.DefaultTenantID
		}
		spawner = NewSpawner(sc)
	}
	return &MCPServer{
		routePath:       routePath,
		maxRequestBytes: maxReq,
		requestTimeout:  timeout,
		multiTenant:     cfg.MultiTenant,
		defaultTenantID: strings.TrimSpace(cfg.DefaultTenantID),
		auth:            cfg.Authenticator,
		spawner:         spawner,
		log:             log,
	}, nil
}

// RoutePath returns the mounted path (default "/mcp/workstream").
func (s *MCPServer) RoutePath() string { return s.routePath }

// Spawner returns the underlying policy-checked Spawner.
func (s *MCPServer) Spawner() *Spawner { return s.spawner }

// MatchesPath reports whether path targets this MCP server.
func (s *MCPServer) MatchesPath(path string) bool {
	if s == nil {
		return false
	}
	clean := strings.TrimRight(path, "/")
	return clean == s.routePath || clean == s.routePath+"/mcp"
}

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

// ServeHTTP authenticates the caller and serves MCP JSON-RPC 2.0 requests.
func (s *MCPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.auth == nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane-mcp"`)
		te := newTypedError(http.StatusUnauthorized, ErrCodeUnauthorized, "authenticator is not configured")
		writeRPC(w, http.StatusUnauthorized, rpcResponse{
			JSONRPC: "2.0",
			Error:   rpcErrorFromTyped(te),
		})
		return
	}
	caller, authErr := s.auth.Authenticate(r.Context(), MCPServerName, r)
	if authErr != nil {
		if authErr.HTTPStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane-mcp"`)
		}
		if authErr.HTTPStatus == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		s.log.Info("workstream mcp auth refused",
			slog.Int("status", authErr.HTTPStatus),
			slog.String("code", string(authErr.Code)),
			slog.String("path", r.URL.Path))
		writeRPC(w, authErr.HTTPStatus, rpcResponse{
			JSONRPC: "2.0",
			Error:   rpcErrorFromTyped(authErr),
		})
		return
	}
	candidateTenant := strings.TrimSpace(caller.TenantID)
	if candidateTenant == "" {
		candidateTenant = TenantIDFromContext(r.Context())
	}
	resolvedTenant, ok := resolveTenantID(candidateTenant, s.multiTenant, s.defaultTenantID)
	if !ok {
		te := newTypedError(http.StatusForbidden, ErrCodeUnauthorizedCaller, "caller identity lacks required tenant_id")
		s.log.Info("workstream mcp auth refused: missing tenant_id",
			slog.String("worker", caller.Worker),
			slog.String("job", caller.Job))
		writeRPC(w, te.HTTPStatus, rpcResponse{
			JSONRPC: "2.0",
			Error:   rpcErrorFromTyped(te),
		})
		return
	}
	caller.TenantID = resolvedTenant
	reqCtx := ContextWithTenantID(r.Context(), resolvedTenant)

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		te := newTypedError(http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "POST is required for MCP JSON-RPC")
		writeRPC(w, http.StatusMethodNotAllowed, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: te.Message, Data: te},
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.maxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			te := newTypedError(http.StatusRequestEntityTooLarge, ErrCodePayloadTooLarge, "request body too large")
			writeRPC(w, http.StatusRequestEntityTooLarge, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: te.Message, Data: te},
			})
			return
		}
		writeRPC(w, http.StatusBadRequest, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: rpcCodeParse, Message: "failed to read request body"},
		})
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		writeRPC(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: "batch JSON-RPC requests are not supported"},
		})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		writeRPC(w, http.StatusOK, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: rpcCodeParse, Message: "parse error"},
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
			Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: "invalid JSON-RPC 2.0 request"},
		})
		return
	}

	status, resp, hasResp := s.dispatchRPC(reqCtx, caller, req)
	if !hasResp {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeRPC(w, status, resp)
}

func (s *MCPServer) dispatchRPC(ctx context.Context, caller CallerIdentity, req rpcRequest) (int, rpcResponse, bool) {
	notification := len(req.ID) == 0
	resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}

	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{
			"protocolVersion": MCPProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": MCPServerName, "version": "1"},
			"instructions":    "Control-plane policy-checked workstream spawning gateway. Enforces WorkClass trigger, depth, open-PR, concurrency, and cp-egress budget policies without exposing Hatchet credentials.",
		}
	case "notifications/initialized", "notifications/cancelled":
		return http.StatusAccepted, rpcResponse{}, false
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{"tools": []any{spawnWorkstreamToolDescriptor()}}
	case "tools/call":
		status, result, rpcErr := s.handleToolCall(ctx, caller, req.Params)
		if rpcErr != nil {
			resp.Error = rpcErr
			if notification && status == http.StatusOK {
				return http.StatusAccepted, rpcResponse{}, false
			}
			return status, resp, true
		}
		resp.Result = result
	default:
		if notification {
			return http.StatusAccepted, rpcResponse{}, false
		}
		resp.Error = &rpcError{Code: rpcCodeMethodNotFound, Message: "method not found"}
	}
	if notification {
		return http.StatusAccepted, rpcResponse{}, false
	}
	return http.StatusOK, resp, true
}

func (s *MCPServer) handleToolCall(ctx context.Context, caller CallerIdentity, raw json.RawMessage) (int, any, *rpcError) {
	var params toolCallParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &params); err != nil {
			te := newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, "invalid params: "+err.Error())
			return http.StatusBadRequest, nil, &rpcError{Code: rpcCodeInvalidParams, Message: te.Message, Data: te}
		}
	}
	if params.Name != ToolSpawnWorkstream {
		te := newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unknown tool %q", params.Name))
		return http.StatusBadRequest, nil, &rpcError{Code: rpcCodeInvalidParams, Message: te.Message, Data: te}
	}
	if params.Arguments == nil {
		params.Arguments = map[string]any{}
	}

	spawnReq, te := parseSpawnArguments(params.Arguments)
	if te != nil {
		return te.HTTPStatus, nil, rpcErrorFromTyped(te)
	}

	callCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()

	res, te := s.spawner.Spawn(callCtx, caller, spawnReq)
	if te != nil {
		return te.HTTPStatus, nil, rpcErrorFromTyped(te)
	}

	encoded, err := json.Marshal(res)
	if err != nil {
		te := newTypedError(http.StatusInternalServerError, ErrCodeSubmitFailed, "failed to encode spawn response")
		return te.HTTPStatus, nil, rpcErrorFromTyped(te)
	}
	text := s.spawner.redactor.scrub(string(encoded))
	return http.StatusOK, map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": text},
		},
	}, nil
}

func spawnWorkstreamToolDescriptor() map[string]any {
	return map[string]any{
		"name":        ToolSpawnWorkstream,
		"description": "Spawn a policy-checked child workstream into Hatchet for an allowed target WorkClass. Enforces caller authority, WorkClass triggers, max_spawn_depth, max_open_prs, concurrency, cp-egress budget, and arch-boundary signed-approval invariants.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"workclass": map[string]any{
					"type":        "string",
					"description": "Target child WorkClass ID (e.g. ops-repair, autonomous-feature, research-spike).",
				},
				"title": map[string]any{
					"type":        "string",
					"description": "Concise human-readable title for the child workstream.",
				},
				"description": map[string]any{
					"type":        "string",
					"description": "Optional detailed task description for the child workstream.",
				},
				"repo": map[string]any{
					"type":        "string",
					"description": "Optional target repository (owner/repo) checked against WorkClass scope.repos.",
				},
				"goal_id": map[string]any{
					"type":        "string",
					"description": "Optional goal identifier for correlation.",
				},
				"change_id": map[string]any{
					"type":        "string",
					"description": "Optional OpenSpec change identifier.",
				},
				"slice_key": map[string]any{
					"type":        "string",
					"description": "Optional slice key within a planned decomposition.",
				},
				"plan_fingerprint": map[string]any{
					"type":        "string",
					"description": "Optional deterministic plan fingerprint.",
				},
				"target_paths": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "Optional list of repository paths the child workstream intends to modify (checked against protected_paths).",
				},
				"estimated_usd": map[string]any{
					"type":        "number",
					"description": "Optional estimated USD spend for budget admission.",
				},
				"correlation_id": map[string]any{
					"type":        "string",
					"description": "Optional upstream correlation identifier.",
				},
				"workflow_name": map[string]any{
					"type":        "string",
					"description": "Optional Hatchet workflow override (defaults to target WorkClass deliverable_adapter).",
				},
				"metadata": map[string]any{
					"type":                 "object",
					"additionalProperties": map[string]any{"type": "string"},
					"description":          "Optional custom string metadata (control-plane lineage keys cannot be overridden).",
				},
				"input": map[string]any{
					"type":        "object",
					"description": "Optional structured input forwarded to the child Hatchet workflow.",
				},
			},
			"required": []string{"workclass", "title"},
		},
		"annotations": map[string]any{
			"readOnlyHint":    false,
			"destructiveHint": false,
			"idempotentHint":  false,
			"openWorldHint":   false,
		},
	}
}

func parseSpawnArguments(args map[string]any) (SpawnWorkstreamRequest, *TypedError) {
	var req SpawnWorkstreamRequest
	wc, err := argString(args, "workclass")
	if err != nil {
		return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
	}
	if wc == "" {
		wc, err = argString(args, "work_class")
		if err != nil {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		}
	}
	req.WorkClass = wc

	for _, pair := range []struct {
		key string
		dst *string
	}{
		{"title", &req.Title},
		{"description", &req.Description},
		{"repo", &req.Repo},
		{"goal_id", &req.GoalID},
		{"change_id", &req.ChangeID},
		{"slice_key", &req.SliceKey},
		{"plan_fingerprint", &req.PlanFingerprint},
		{"trigger", &req.Trigger},
		{"parent_workstream_id", &req.ParentWorkstreamID},
		{"correlation_id", &req.CorrelationID},
		{"workflow_name", &req.WorkflowName},
	} {
		val, err := argString(args, pair.key)
		if err != nil {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		}
		*pair.dst = val
	}
	if req.Repo == "" {
		if altRepo, err := argString(args, "repository"); err != nil {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		} else if altRepo != "" {
			req.Repo = altRepo
		}
	}

	if v, ok := args["signed_approval"]; ok && v != nil {
		b, ok := v.(bool)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"signed_approval" must be a boolean`)
		}
		req.SignedApproval = b
	}
	if v, ok := args["estimated_usd"]; ok && v != nil {
		f, ok := toFiniteFloat(v)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"estimated_usd" must be a finite number`)
		}
		req.EstimatedUSD = f
	}
	if v, ok := args["spawn_depth"]; ok && v != nil {
		n, ok := toExactInt(v)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"spawn_depth" must be an integer`)
		}
		req.RequestedSpawnDepth = &n
	}
	if v, ok := args["target_paths"]; ok && v != nil {
		arr, ok := v.([]any)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"target_paths" must be an array of strings`)
		}
		paths := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"target_paths" elements must be strings`)
			}
			paths = append(paths, s)
		}
		req.TargetPaths = paths
	}
	if v, ok := args["metadata"]; ok && v != nil {
		m, ok := v.(map[string]any)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"metadata" must be a string map`)
		}
		meta := make(map[string]string, len(m))
		for k, val := range m {
			s, ok := val.(string)
			if !ok {
				return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("metadata[%q] must be a string", k))
			}
			meta[k] = s
		}
		req.Metadata = meta
	}
	if v, ok := args["input"]; ok && v != nil {
		m, ok := v.(map[string]any)
		if !ok {
			return req, newTypedError(http.StatusBadRequest, ErrCodeInvalidRequest, `"input" must be a JSON object`)
		}
		req.Input = m
	}
	return req, nil
}

func argString(args map[string]any, key string) (string, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("%q must be a string", key)
	}
	return strings.TrimSpace(s), nil
}

func toFiniteFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func toExactInt(v any) (int, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return 0, false
		}
		return int(x), true
	case int:
		return x, true
	case int64:
		return int(x), true
	case json.Number:
		i, err := x.Int64()
		if err != nil {
			return 0, false
		}
		return int(i), true
	default:
		return 0, false
	}
}

func rpcErrorFromTyped(te *TypedError) *rpcError {
	if te == nil {
		return &rpcError{Code: rpcCodeBackendError, Message: "internal error"}
	}
	code := rpcCodeForbidden
	switch te.HTTPStatus {
	case http.StatusBadRequest:
		code = rpcCodeInvalidParams
	case http.StatusUnauthorized:
		code = rpcCodeUnauthorized
	case http.StatusTooManyRequests:
		code = rpcCodeLimitExceeded
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusInternalServerError:
		code = rpcCodeBackendError
	}
	return &rpcError{
		Code:    code,
		Message: te.Message,
		Data:    te,
	}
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
