package intake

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
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workclass"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

const (
	// MCPServerName is the canonical MCP server name for workstream intake.
	MCPServerName = "workstream-intake"
	// DefaultMCPRoutePath is the default Streamable HTTP JSON-RPC endpoint.
	DefaultMCPRoutePath = "/mcp/intake"
	// MCPProtocolVersion matches the control-plane MCP Streamable HTTP revision.
	MCPProtocolVersion = "2025-06-18"

	// ToolSubmitWorkstream submits a policy-checked workstream via MCP intake.
	ToolSubmitWorkstream = "submit_workstream"
	// ToolGetWorkstreamIntakeStatus looks up intake status by workstream_id or thread.
	ToolGetWorkstreamIntakeStatus = "get_workstream_intake_status"

	defaultMCPMaxRequestBytes int64 = 1 << 20
	defaultMCPRequestTimeout        = 15 * time.Second

	rpcCodeParse          = -32700
	rpcCodeInvalidRequest = -32600
	rpcCodeMethodNotFound = -32601
	rpcCodeInvalidParams  = -32602
	rpcCodeUnauthorized   = -32001
	rpcCodeForbidden      = -32003
	rpcCodeNotFound       = -32004
	rpcCodeLimitExceeded  = -32029
	rpcCodeBackendError   = -32050
)

// MCPCaller describes the authenticated principal invoking MCP intake tools.
type MCPCaller struct {
	Principal string
	Worker    string
	Job       string
	WorkClass string
	Flow      string
}

// MCPAuthenticator validates incoming HTTP requests for the MCP intake server.
type MCPAuthenticator interface {
	Authenticate(ctx context.Context, r *http.Request) (MCPCaller, *IntakeError)
}

// BearerTokenAuthenticator authenticates MCP callers using constant-time
// SHA-256 bearer token matching and an optional identity header.
type BearerTokenAuthenticator struct {
	tokenHashes           [][32]byte
	rawTokens             []string
	identityHeader        string
	requireIdentityHeader bool
}

// BearerAuthConfig configures BearerTokenAuthenticator.
type BearerAuthConfig struct {
	Token                 string
	TokenFile             string
	Tokens                []string
	IdentityHeader        string
	RequireIdentityHeader bool
}

// NewBearerTokenAuthenticator builds a fail-closed BearerTokenAuthenticator.
func NewBearerTokenAuthenticator(cfg BearerAuthConfig) (*BearerTokenAuthenticator, error) {
	var rawTokens []string
	if tok, err := resolveSecret(cfg.Token, cfg.TokenFile); err != nil {
		return nil, fmt.Errorf("mcp bearer token: %w", err)
	} else if tok != "" {
		rawTokens = append(rawTokens, tok)
	}
	for _, t := range cfg.Tokens {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			rawTokens = append(rawTokens, trimmed)
		}
	}
	if len(rawTokens) == 0 {
		return nil, errors.New("mcp bearer authenticator requires at least one token")
	}
	hashes := make([][32]byte, 0, len(rawTokens))
	for _, t := range rawTokens {
		hashes = append(hashes, sha256.Sum256([]byte(t)))
	}
	idHeader := firstNonEmpty(cfg.IdentityHeader, "X-Intake-Principal")
	return &BearerTokenAuthenticator{
		tokenHashes:           hashes,
		rawTokens:             rawTokens,
		identityHeader:        idHeader,
		requireIdentityHeader: cfg.RequireIdentityHeader,
	}, nil
}

// SecretValues returns raw token values for error/response redaction.
func (a *BearerTokenAuthenticator) SecretValues() []string {
	if a == nil {
		return nil
	}
	return slices.Clone(a.rawTokens)
}

// Authenticate implements MCPAuthenticator fail-closed.
func (a *BearerTokenAuthenticator) Authenticate(_ context.Context, r *http.Request) (MCPCaller, *IntakeError) {
	if a == nil || len(a.tokenHashes) == 0 {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "mcp intake authentication is not configured")
	}
	tok, ok := extractSingleBearer(r.Header.Values("Authorization"))
	if !ok {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "missing or invalid bearer token")
	}
	sum := sha256.Sum256([]byte(tok))
	matched := 0
	for i := range a.tokenHashes {
		matched |= subtle.ConstantTimeCompare(sum[:], a.tokenHashes[i][:])
	}
	if matched != 1 {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "invalid bearer token")
	}
	principal := strings.TrimSpace(r.Header.Get(a.identityHeader))
	if principal == "" && a.requireIdentityHeader {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, fmt.Sprintf("missing required %s header", a.identityHeader))
	}
	if principal == "" {
		principal = "bearer"
	}
	return MCPCaller{Principal: principal}, nil
}

// IntrospectAuthenticator validates Pomerium worker identity headers and live
// Sortie job tokens via workstream.IntrospectFunc.
type IntrospectAuthenticator struct {
	IdentityHeader string
	AllowedFlows   []string
	Introspect     workstream.IntrospectFunc
}

// Authenticate implements MCPAuthenticator fail-closed.
func (a *IntrospectAuthenticator) Authenticate(ctx context.Context, r *http.Request) (MCPCaller, *IntakeError) {
	if a == nil || a.Introspect == nil {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "token introspection is not configured")
	}
	hdr := firstNonEmpty(a.IdentityHeader, workstream.DefaultIdentityHeader)
	worker := strings.TrimSpace(r.Header.Get(hdr))
	if worker == "" {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "missing worker identity header")
	}
	tok, ok := extractSingleBearer(r.Header.Values("Authorization"))
	if !ok {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "missing or invalid bearer job token")
	}
	grant, err := a.Introspect(ctx, tok)
	if err != nil {
		return MCPCaller{}, newIntakeError(http.StatusServiceUnavailable, ErrCodePolicyUnavailable, "token introspection temporarily unavailable")
	}
	if grant == nil {
		return MCPCaller{}, newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "unknown or expired job token")
	}
	allowedFlows := a.AllowedFlows
	if len(allowedFlows) == 0 {
		allowedFlows = []string{"mcp", "egress"}
	}
	if !slices.Contains(allowedFlows, grant.Flow) {
		return MCPCaller{}, newIntakeError(http.StatusForbidden, ErrCodeUnauthorized, fmt.Sprintf("job token flow %q is not permitted for MCP intake", grant.Flow))
	}
	if len(grant.AllowedMCP) > 0 &&
		!slices.Contains(grant.AllowedMCP, MCPServerName) &&
		!slices.Contains(grant.AllowedMCP, ToolSubmitWorkstream) {
		return MCPCaller{}, newIntakeError(http.StatusForbidden, ErrCodeUnauthorized, "job token is not scoped for workstream-intake MCP")
	}
	return MCPCaller{
		Principal: worker,
		Worker:    worker,
		Job:       grant.Job,
		WorkClass: grant.WorkClass,
		Flow:      grant.Flow,
	}, nil
}

func extractSingleBearer(vals []string) (string, bool) {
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

// MCPConfig configures the authenticated workstream intake MCP server.
type MCPConfig struct {
	RoutePath       string
	MaxRequestBytes int64
	RequestTimeout  time.Duration
	Authenticator   MCPAuthenticator
	Router          *Router
	Logger          *slog.Logger
}

// MCPServer serves submit_workstream and get_workstream_intake_status over
// authenticated MCP Streamable HTTP JSON-RPC 2.0.
type MCPServer struct {
	routePath       string
	maxRequestBytes int64
	requestTimeout  time.Duration
	auth            MCPAuthenticator
	router          *Router
	log             *slog.Logger
	redactor        *secretRedactor
}

// NewMCPServer validates cfg and constructs an MCPServer.
func NewMCPServer(cfg MCPConfig) (*MCPServer, error) {
	if cfg.Router == nil {
		return nil, errors.New("mcp intake server requires a non-nil Router")
	}
	routePath := strings.TrimRight(strings.TrimSpace(cfg.RoutePath), "/")
	if routePath == "" {
		routePath = DefaultMCPRoutePath
	}
	if !strings.HasPrefix(routePath, "/") {
		return nil, fmt.Errorf("mcp intake route_path %q must start with /", cfg.RoutePath)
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
	var secrets []string
	if sv, ok := cfg.Authenticator.(interface{ SecretValues() []string }); ok {
		secrets = append(secrets, sv.SecretValues()...)
	}
	return &MCPServer{
		routePath:       routePath,
		maxRequestBytes: maxReq,
		requestTimeout:  timeout,
		auth:            cfg.Authenticator,
		router:          cfg.Router,
		log:             log,
		redactor:        newSecretRedactor(secrets...),
	}, nil
}

// RoutePath returns the configured MCP HTTP route path.
func (s *MCPServer) RoutePath() string { return s.routePath }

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

// ServeHTTP authenticates callers fail-closed and dispatches MCP JSON-RPC 2.0.
func (s *MCPServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.auth == nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="workstream-intake-mcp"`)
		ie := newIntakeError(http.StatusUnauthorized, ErrCodeUnauthorized, "mcp intake authenticator is not configured")
		writeRPC(w, http.StatusUnauthorized, rpcResponse{
			JSONRPC: "2.0",
			Error:   rpcErrorFromIntake(ie),
		})
		return
	}

	caller, authErr := s.auth.Authenticate(r.Context(), r)
	if authErr != nil {
		if authErr.HTTPStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Bearer realm="workstream-intake-mcp"`)
		}
		s.log.Info("mcp intake auth refused",
			slog.Int("status", authErr.HTTPStatus),
			slog.String("code", string(authErr.Code)),
			slog.String("path", r.URL.Path))
		writeRPC(w, authErr.HTTPStatus, rpcResponse{
			JSONRPC: "2.0",
			Error:   rpcErrorFromIntake(authErr),
		})
		return
	}

	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		ie := newIntakeError(http.StatusMethodNotAllowed, ErrCodeMethodNotAllowed, "POST is required for MCP JSON-RPC")
		writeRPC(w, http.StatusMethodNotAllowed, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: ie.Message, Data: ie},
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.maxRequestBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			ie := newIntakeError(http.StatusRequestEntityTooLarge, ErrCodePayloadTooLarge, "mcp request body too large")
			writeRPC(w, http.StatusRequestEntityTooLarge, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: rpcCodeInvalidRequest, Message: ie.Message, Data: ie},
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

	status, resp, hasResp := s.dispatchRPC(r.Context(), caller, req)
	if !hasResp {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	writeRPC(w, status, resp)
}

func (s *MCPServer) dispatchRPC(ctx context.Context, caller MCPCaller, req rpcRequest) (int, rpcResponse, bool) {
	notification := len(req.ID) == 0
	resp := rpcResponse{JSONRPC: "2.0", ID: req.ID}

	switch req.Method {
	case "initialize":
		resp.Result = map[string]any{
			"protocolVersion": MCPProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": MCPServerName, "version": "1"},
			"instructions":    "Authenticated control-plane workstream intake MCP server. Routes submit_workstream and get_workstream_intake_status through workclasses.json with per-thread deduplication into Hatchet workstreams.",
		}
	case "notifications/initialized", "notifications/cancelled":
		return http.StatusAccepted, rpcResponse{}, false
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{
			"tools": []any{
				submitWorkstreamToolDescriptor(),
				getWorkstreamIntakeStatusToolDescriptor(),
			},
		}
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

func (s *MCPServer) handleToolCall(ctx context.Context, caller MCPCaller, raw json.RawMessage) (int, any, *rpcError) {
	var params toolCallParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &params); err != nil {
			ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "invalid params: "+err.Error())
			return http.StatusBadRequest, nil, &rpcError{Code: rpcCodeInvalidParams, Message: ie.Message, Data: ie}
		}
	}
	if params.Arguments == nil {
		params.Arguments = map[string]any{}
	}

	switch params.Name {
	case ToolSubmitWorkstream:
		return s.handleSubmitWorkstream(ctx, caller, params.Arguments)
	case ToolGetWorkstreamIntakeStatus:
		return s.handleGetStatus(params.Arguments)
	default:
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("unknown tool %q", params.Name))
		return http.StatusBadRequest, nil, &rpcError{Code: rpcCodeInvalidParams, Message: ie.Message, Data: ie}
	}
}

func (s *MCPServer) handleSubmitWorkstream(ctx context.Context, caller MCPCaller, args map[string]any) (int, any, *rpcError) {
	req, ie := parseSubmitWorkstreamArgs(caller, args)
	if ie != nil {
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}

	callCtx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()

	res, err := s.router.Route(callCtx, req)
	if err != nil {
		if intakeErr, ok := errors.AsType[*IntakeError](err); ok {
			return intakeErr.HTTPStatus, nil, rpcErrorFromIntake(intakeErr)
		}
		fallback := newIntakeError(http.StatusBadGateway, ErrCodeSubmitFailed, s.redactor.scrub(err.Error()))
		return fallback.HTTPStatus, nil, rpcErrorFromIntake(fallback)
	}

	return s.encodeToolResult(res)
}

func (s *MCPServer) handleGetStatus(args map[string]any) (int, any, *rpcError) {
	wsID, err := argString(args, "workstream_id")
	if err != nil {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	threadKey, err := argString(args, "thread_key")
	if err != nil {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	sourceStr, err := argString(args, "source")
	if err != nil {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	channelID, err := argString(args, "channel_id")
	if err != nil {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	threadID, err := argString(args, "thread_id")
	if err != nil {
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}

	var (
		rec IntakeRecord
		ok  bool
	)
	switch {
	case wsID != "":
		rec, ok = s.router.GetStatus(wsID)
	case threadKey != "":
		rec, ok = s.router.GetStatusByThread(threadKey)
	case channelID != "" || threadID != "":
		src := Source(sourceStr)
		if src == "" {
			src = SourceMCP
		}
		tk := ThreadRef{Source: src, ChannelID: channelID, ThreadID: threadID}.Key()
		rec, ok = s.router.GetStatusByThread(tk)
	default:
		ie := newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, "workstream_id, thread_key, or channel_id/thread_id is required")
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}

	if !ok {
		ie := newIntakeError(http.StatusNotFound, ErrCodeNotFound, "workstream intake record not found")
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	return s.encodeToolResult(rec)
}

func (s *MCPServer) encodeToolResult(v any) (int, any, *rpcError) {
	encoded, err := json.Marshal(v)
	if err != nil {
		ie := newIntakeError(http.StatusInternalServerError, ErrCodeSubmitFailed, "failed to encode response")
		return ie.HTTPStatus, nil, rpcErrorFromIntake(ie)
	}
	text := s.redactor.scrub(string(encoded))
	if s.router != nil && s.router.redactor != nil {
		text = s.router.redactor.scrub(text)
	}
	return http.StatusOK, map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": text},
		},
	}, nil
}

func parseSubmitWorkstreamArgs(caller MCPCaller, args map[string]any) (InboundRequest, *IntakeError) {
	var req InboundRequest
	req.Source = SourceMCP
	req.Connector = MCPServerName
	req.ActorID = firstNonEmpty(caller.Principal, caller.Worker)
	req.ActorName = req.ActorID

	wc, err := argString(args, "workclass")
	if err != nil {
		return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
	}
	if wc == "" {
		wc, err = argString(args, "workclass_id")
		if err != nil {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		}
	}
	req.WorkClassID = wc

	var (
		triggerStr string
		channelID  string
		threadID   string
	)
	for _, pair := range []struct {
		key string
		dst *string
	}{
		{"title", &req.Title},
		{"description", &req.Description},
		{"repo", &req.Repo},
		{"trigger", &triggerStr},
		{"channel_id", &channelID},
		{"thread_id", &threadID},
		{"correlation_id", &req.CorrelationID},
		{"workflow_name", &req.WorkflowName},
		{"external_event_id", &req.ExternalEventID},
	} {
		val, err := argString(args, pair.key)
		if err != nil {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		}
		*pair.dst = val
	}
	if req.Repo == "" {
		if alt, err := argString(args, "repository"); err != nil {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		} else if alt != "" {
			req.Repo = alt
		}
	}

	if triggerStr == "" {
		req.Trigger = workclass.TriggerManual
	} else {
		req.Trigger = workclass.Trigger(triggerStr)
	}

	if channelID != "" || threadID != "" {
		if channelID == "" {
			channelID = firstNonEmpty(caller.Principal, "mcp")
		}
		req.Thread = ThreadRef{
			Source:    SourceMCP,
			ChannelID: channelID,
			ThreadID:  threadID,
		}
	}

	if v, ok := args["estimated_usd"]; ok && v != nil {
		f, ok := toFiniteFloat(v)
		if !ok {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, `"estimated_usd" must be a finite number`)
		}
		req.EstimatedUSD = f
	}
	if v, ok := args["target_paths"]; ok && v != nil {
		arr, ok := v.([]any)
		if !ok {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, `"target_paths" must be an array of strings`)
		}
		paths := make([]string, 0, len(arr))
		for _, elem := range arr {
			s, ok := elem.(string)
			if !ok {
				return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, `"target_paths" elements must be strings`)
			}
			paths = append(paths, s)
		}
		req.TargetPaths = paths
	}
	if v, ok := args["metadata"]; ok && v != nil {
		m, ok := v.(map[string]any)
		if !ok {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, `"metadata" must be a string map`)
		}
		meta := make(map[string]string, len(m))
		for k, val := range m {
			s, ok := val.(string)
			if !ok {
				return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("metadata[%q] must be a string", k))
			}
			meta[k] = s
		}
		req.Metadata = meta
	}
	if v, ok := args["input"]; ok && v != nil {
		m, ok := v.(map[string]any)
		if !ok {
			return req, newIntakeError(http.StatusBadRequest, ErrCodeInvalidRequest, `"input" must be a JSON object`)
		}
		req.Input = m
	}

	return req, nil
}

func submitWorkstreamToolDescriptor() map[string]any {
	return map[string]any{
		"name":        ToolSubmitWorkstream,
		"description": "Submit a policy-checked workstream through workclasses.json into Hatchet with per-thread deduplication.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"workclass": map[string]any{
					"type":        "string",
					"description": "Target WorkClass ID declared in workclasses.json (e.g. ops-triage, research-spike, planner-steward).",
				},
				"title": map[string]any{
					"type":        "string",
					"description": "Short workstream title.",
				},
				"description": map[string]any{
					"type":        "string",
					"description": "Detailed workstream request description.",
				},
				"repo": map[string]any{
					"type":        "string",
					"description": "Optional target repository (owner/repo) validated against WorkClass scope.repos.",
				},
				"trigger": map[string]any{
					"type":        "string",
					"description": "Optional WorkClass trigger (defaults to manual; evaluated fail-closed against workclasses.json).",
				},
				"channel_id": map[string]any{
					"type":        "string",
					"description": "Optional logical channel identifier for per-thread deduplication.",
				},
				"thread_id": map[string]any{
					"type":        "string",
					"description": "Optional thread identifier for per-thread deduplication.",
				},
				"correlation_id": map[string]any{
					"type":        "string",
					"description": "Optional upstream correlation ID.",
				},
				"target_paths": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "Optional repository paths checked against protected_paths.",
				},
				"estimated_usd": map[string]any{
					"type":        "number",
					"description": "Optional estimated USD cost checked against WorkClass budget.max_usd.",
				},
				"metadata": map[string]any{
					"type":                 "object",
					"additionalProperties": map[string]any{"type": "string"},
					"description":          "Optional custom string metadata.",
				},
				"input": map[string]any{
					"type":        "object",
					"description": "Optional structured payload forwarded to Hatchet.",
				},
			},
			"required": []string{"workclass", "title"},
		},
		"annotations": map[string]any{
			"readOnlyHint":    false,
			"destructiveHint": false,
			"idempotentHint":  true,
			"openWorldHint":   false,
		},
	}
}

func getWorkstreamIntakeStatusToolDescriptor() map[string]any {
	return map[string]any{
		"name":        ToolGetWorkstreamIntakeStatus,
		"description": "Look up the current status and Hatchet run metadata for an intake workstream by workstream_id or thread key.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"workstream_id": map[string]any{
					"type":        "string",
					"description": "Workstream ID returned by submit_workstream or posted in a thread callback.",
				},
				"thread_key": map[string]any{
					"type":        "string",
					"description": "Canonical thread key (<source>:<channel_id>:<thread_id>).",
				},
				"source": map[string]any{
					"type":        "string",
					"description": "Source type (slack, discord, webhook, mcp) when querying by channel_id and thread_id.",
				},
				"channel_id": map[string]any{
					"type":        "string",
					"description": "Originating channel ID.",
				},
				"thread_id": map[string]any{
					"type":        "string",
					"description": "Originating thread ID.",
				},
			},
		},
		"annotations": map[string]any{
			"readOnlyHint":    true,
			"destructiveHint": false,
			"idempotentHint":  true,
			"openWorldHint":   false,
		},
	}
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

func rpcErrorFromIntake(ie *IntakeError) *rpcError {
	if ie == nil {
		return &rpcError{Code: rpcCodeBackendError, Message: "internal error"}
	}
	code := rpcCodeForbidden
	switch ie.HTTPStatus {
	case http.StatusBadRequest:
		code = rpcCodeInvalidParams
	case http.StatusUnauthorized:
		code = rpcCodeUnauthorized
	case http.StatusNotFound:
		code = rpcCodeNotFound
	case http.StatusTooManyRequests:
		code = rpcCodeLimitExceeded
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusInternalServerError:
		code = rpcCodeBackendError
	}
	return &rpcError{
		Code:    code,
		Message: ie.Message,
		Data:    ie,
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
