package apihttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

const (
	mcpProtocolVersion = "2025-06-18"
	mcpRemoteName      = "ao-control-remote-mcp"
	mcpWorkstreamName  = "ao-control-workstream-mcp"
	mcpServerVersion   = "1.0.0"

	mcpRPCCodeParse          = -32700
	mcpRPCCodeInvalidRequest = -32600
	mcpRPCCodeMethodNotFound = -32601
	mcpRPCCodeInvalidParams  = -32602
	mcpRPCCodeUnauthorized   = -32001
	mcpRPCCodeForbidden      = -32003
	mcpRPCCodeNotFound       = -32004
	mcpRPCCodeLimitExceeded  = -32029
	mcpRPCCodeBackendError   = -32050
)

// MCPRouteDeps groups dependencies for RegisterMCPRoutes.
type MCPRouteDeps struct {
	RemoteTasks *RemoteTaskService
	// WorkstreamWorkerHandler optionally handles worker-sandbox requests on
	// /mcp/workstream carrying the worker identity header (e.g.
	// workstream.MCPServer), avoiding colliding ServeMux registrations while
	// keeping operator/OIDC requests on RemoteTaskService.
	WorkstreamWorkerHandler http.Handler
	WorkerIdentityHeader    string
	SpanEmitter             SpanEmitter
	Redactor                *SecretRedactor
	MaxRequestBytes         int64
	RequestTimeout          time.Duration
	Logger                  *slog.Logger
}

// RegisterMCPRoutes mounts unified Streamable HTTP MCP JSON-RPC 2.0 endpoints:
//   - POST /mcp/remote     (5 remote subagent tools: dispatch_task, task_status, task_events, cancel_task, list_tasks)
//   - GET  /mcp/remote     (405 JSON-RPC Method Not Allowed)
//   - POST /mcp/workstream (unified workstream dispatch/status tools backed by RemoteTaskService)
//   - GET  /mcp/workstream (405 JSON-RPC Method Not Allowed)
func RegisterMCPRoutes(mux *http.ServeMux, auth *Authenticator, deps MCPRouteDeps) {
	redactor := deps.Redactor
	if redactor == nil && deps.RemoteTasks != nil {
		redactor = deps.RemoteTasks.Redactor()
	}
	if redactor == nil {
		redactor = NewSecretRedactor()
	}
	maxBytes := deps.MaxRequestBytes
	if maxBytes <= 0 {
		maxBytes = maxJSONBodyBytes
	}
	timeout := deps.RequestTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &mcpHandler{
		auth:     auth,
		svc:      deps.RemoteTasks,
		spans:    deps.SpanEmitter,
		redactor: redactor,
		maxBytes: maxBytes,
		timeout:  timeout,
		log:      log,
	}

	workerHeader := strings.TrimSpace(deps.WorkerIdentityHeader)
	if workerHeader == "" {
		workerHeader = "X-AO-Worker-Identity"
	}

	tr := NewTypedRouter(mux, auth)
	tr.HandlePublic("POST /mcp/remote", "custom JSON-RPC principal and CSRF verification in handleRemotePost", auth.Authenticate(http.HandlerFunc(h.handleRemotePost)))
	tr.HandlePublic("GET /mcp/remote", "405 method-not-allowed JSON-RPC stub for GET /mcp/remote", auth.Authenticate(http.HandlerFunc(h.handleMethodNotAllowed)))
	wsPost := auth.Authenticate(http.HandlerFunc(h.handleWorkstreamPost))
	if deps.WorkstreamWorkerHandler != nil {
		wsHandler := deps.WorkstreamWorkerHandler
		tr.HandlePublicFunc("POST /mcp/workstream", "worker identity or JSON-RPC principal and CSRF verification in RegisterMCPRoutes", func(w http.ResponseWriter, r *http.Request) {
			if strings.TrimSpace(r.Header.Get(workerHeader)) != "" {
				wsHandler.ServeHTTP(w, r)
				return
			}
			wsPost.ServeHTTP(w, r)
		})
	} else {
		tr.HandlePublic("POST /mcp/workstream", "JSON-RPC principal and CSRF verification in handleWorkstreamPost", wsPost)
	}
	tr.HandlePublic("GET /mcp/workstream", "405 method-not-allowed JSON-RPC stub for GET /mcp/workstream", auth.Authenticate(http.HandlerFunc(h.handleMethodNotAllowed)))
}

type mcpHandler struct {
	auth     *Authenticator
	svc      *RemoteTaskService
	spans    SpanEmitter
	redactor *SecretRedactor
	maxBytes int64
	timeout  time.Duration
	log      *slog.Logger
}

type mcpRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type mcpRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpToolCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
	Meta      map[string]any `json:"_meta"`
}

type mcpEndpointMode string

const (
	mcpModeRemote     mcpEndpointMode = "remote"
	mcpModeWorkstream mcpEndpointMode = "workstream"
)

func (h *mcpHandler) handleRemotePost(w http.ResponseWriter, r *http.Request) {
	h.servePost(w, r, mcpModeRemote)
}

func (h *mcpHandler) handleWorkstreamPost(w http.ResponseWriter, r *http.Request) {
	h.servePost(w, r, mcpModeWorkstream)
}

func (h *mcpHandler) handleMethodNotAllowed(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.requireMCPPrincipal(w, r); !ok {
		return
	}
	w.Header().Set("Allow", http.MethodPost)
	h.writeRPC(w, http.StatusMethodNotAllowed, mcpRPCResponse{
		JSONRPC: "2.0",
		ID:      json.RawMessage("null"),
		Error: &mcpRPCError{
			Code:    mcpRPCCodeInvalidRequest,
			Message: "POST is required for MCP JSON-RPC 2.0",
		},
	})
}

func (h *mcpHandler) requireMCPPrincipal(w http.ResponseWriter, r *http.Request) (domain.Principal, bool) {
	res, _ := authResultFromContext(r.Context())
	if !res.principal.IsAuthenticated() {
		status := res.errStatus
		if status == 0 {
			status = http.StatusUnauthorized
		}
		code := res.errCode
		if code == "" {
			code = "unauthorized"
		}
		msg := res.errMsg
		if msg == "" {
			msg = "authentication required"
		}
		rpcCode := mcpRPCCodeUnauthorized
		if status == http.StatusForbidden {
			rpcCode = mcpRPCCodeForbidden
		} else {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ao-control-mcp"`)
		}
		h.writeRPC(w, status, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error: &mcpRPCError{
				Code:    rpcCode,
				Message: h.redactor.Scrub(msg),
				Data: map[string]any{
					"code":        code,
					"message":     h.redactor.Scrub(msg),
					"http_status": status,
				},
			},
		})
		return domain.Principal{}, false
	}
	if !res.principal.CanOperate() {
		const msg = "this action requires the operator role"
		h.writeRPC(w, http.StatusForbidden, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error: &mcpRPCError{
				Code:    mcpRPCCodeForbidden,
				Message: msg,
				Data: map[string]any{
					"code":        "role_required",
					"message":     msg,
					"http_status": http.StatusForbidden,
				},
			},
		})
		return domain.Principal{}, false
	}
	if h.auth != nil {
		if csrfMsg := h.auth.checkOrigin(r); csrfMsg != "" {
			h.writeRPC(w, http.StatusForbidden, mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error: &mcpRPCError{
					Code:    mcpRPCCodeForbidden,
					Message: csrfMsg,
					Data: map[string]any{
						"code":        "csrf_forbidden",
						"message":     csrfMsg,
						"http_status": http.StatusForbidden,
					},
				},
			})
			return domain.Principal{}, false
		}
	}
	return res.principal, true
}

func (h *mcpHandler) servePost(w http.ResponseWriter, r *http.Request, mode mcpEndpointMode) {
	principal, ok := h.requireMCPPrincipal(w, r)
	if !ok {
		return
	}

	raw, err := readLimitedBody(w, r, h.maxBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			h.writeRPC(w, http.StatusRequestEntityTooLarge, mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      json.RawMessage("null"),
				Error: &mcpRPCError{
					Code:    mcpRPCCodeInvalidRequest,
					Message: "request body too large",
					Data:    map[string]any{"code": "payload_too_large", "http_status": http.StatusRequestEntityTooLarge},
				},
			})
			return
		}
		h.writeRPC(w, http.StatusBadRequest, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &mcpRPCError{Code: mcpRPCCodeParse, Message: "failed to read request body"},
		})
		return
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		h.writeRPC(w, http.StatusOK, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &mcpRPCError{Code: mcpRPCCodeParse, Message: "empty JSON-RPC payload"},
		})
		return
	}
	if trimmed[0] == '[' {
		h.writeRPC(w, http.StatusOK, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &mcpRPCError{Code: mcpRPCCodeInvalidRequest, Message: "batch JSON-RPC requests are not supported"},
		})
		return
	}

	var req mcpRPCRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		h.writeRPC(w, http.StatusOK, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &mcpRPCError{Code: mcpRPCCodeParse, Message: "parse error"},
		})
		return
	}

	idValid := isValidMCPRPCID(req.ID)
	if req.JSONRPC != "2.0" || strings.TrimSpace(req.Method) == "" || !idValid {
		rpcID := req.ID
		if !idValid || len(rpcID) == 0 {
			rpcID = json.RawMessage("null")
		}
		h.writeRPC(w, http.StatusOK, mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      rpcID,
			Error:   &mcpRPCError{Code: mcpRPCCodeInvalidRequest, Message: "invalid JSON-RPC 2.0 request"},
		})
		return
	}

	trace := TraceContextFromRequest(r, "", "")
	w.Header().Set("traceparent", trace.Traceparent())
	if trace.RequestID != "" {
		w.Header().Set("X-Request-ID", trace.RequestID)
	}

	status, resp, hasResp := h.dispatchRPC(r.Context(), mode, principal, req, trace)
	if !hasResp {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusAccepted)
		return
	}
	h.writeRPC(w, status, resp)
}

func (h *mcpHandler) dispatchRPC(
	ctx context.Context,
	mode mcpEndpointMode,
	caller domain.Principal,
	req mcpRPCRequest,
	trace TraceContext,
) (int, mcpRPCResponse, bool) {
	notification := len(req.ID) == 0
	resp := mcpRPCResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
	}

	switch req.Method {
	case "notifications/initialized", "notifications/cancelled":
		return http.StatusAccepted, mcpRPCResponse{}, false

	case "initialize":
		serverName := mcpRemoteName
		instructions := "ao-control remote subagent MCP server. Enforces workclasses.json policy fail-closed, routes by capabilities, persists durable task state, and redacts secrets."
		if mode == mcpModeWorkstream {
			serverName = mcpWorkstreamName
			instructions = "ao-control workstream MCP server. Spawns and inspects policy-checked workstreams backed by canonical pkg/workclass and api_store."
		}
		resp.Result = map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": serverName, "version": mcpServerVersion},
			"instructions":    instructions,
		}
		if notification {
			return http.StatusAccepted, mcpRPCResponse{}, false
		}
		return http.StatusOK, resp, true

	case "ping":
		if notification {
			return http.StatusAccepted, mcpRPCResponse{}, false
		}
		resp.Result = map[string]any{}
		return http.StatusOK, resp, true

	case "tools/list":
		if notification {
			return http.StatusAccepted, mcpRPCResponse{}, false
		}
		resp.Result = map[string]any{"tools": mcpToolDescriptors(mode)}
		return http.StatusOK, resp, true

	case "tools/call":
		status, result, rpcErr := h.handleToolCall(ctx, mode, caller, req.Params, trace)
		if notification {
			return http.StatusAccepted, mcpRPCResponse{}, false
		}
		if rpcErr != nil {
			resp.Error = rpcErr
			return status, resp, true
		}
		resp.Result = result
		return http.StatusOK, resp, true

	default:
		if notification {
			return http.StatusAccepted, mcpRPCResponse{}, false
		}
		resp.Error = &mcpRPCError{
			Code:    mcpRPCCodeMethodNotFound,
			Message: "method not found: " + h.redactor.Scrub(req.Method),
		}
		return http.StatusOK, resp, true
	}
}

func (h *mcpHandler) handleToolCall(
	ctx context.Context,
	mode mcpEndpointMode,
	caller domain.Principal,
	rawParams json.RawMessage,
	trace TraceContext,
) (int, any, *mcpRPCError) {
	if h.svc == nil {
		return http.StatusServiceUnavailable, nil, &mcpRPCError{
			Code:    mcpRPCCodeBackendError,
			Message: "remote task service is not configured",
			Data:    map[string]any{"code": "service_unavailable", "http_status": http.StatusServiceUnavailable},
		}
	}

	var params mcpToolCallParams
	if len(rawParams) == 0 {
		return http.StatusBadRequest, nil, &mcpRPCError{
			Code:    mcpRPCCodeInvalidParams,
			Message: "tools/call params must be an object",
		}
	}
	if err := json.Unmarshal(rawParams, &params); err != nil {
		return http.StatusBadRequest, nil, &mcpRPCError{
			Code:    mcpRPCCodeInvalidParams,
			Message: h.redactor.Scrub("invalid params: " + err.Error()),
		}
	}
	toolName := strings.TrimSpace(params.Name)
	if toolName == "" {
		return http.StatusBadRequest, nil, &mcpRPCError{
			Code:    mcpRPCCodeInvalidParams,
			Message: "tools/call requires string name",
		}
	}
	args := params.Arguments
	if args == nil {
		args = map[string]any{}
	}
	if metaTP := stringArg(params.Meta, "traceparent"); metaTP != "" {
		trace = ResolveTraceContext(metaTP, trace.CorrelationID, trace.RequestID)
	}

	callCtx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()

	start := time.Now().UTC()
	toolData, err := h.dispatchTool(callCtx, mode, toolName, args, caller, trace)
	if err != nil {
		status, rpcErr := h.rpcErrorFromErr(err)
		h.emitMCPSpan(ctx, mode, toolName, caller, trace, start, false, rpcErr.Message)
		h.log.Info("mcp tool call failed",
			slog.String("endpoint", string(mode)),
			slog.String("tool", toolName),
			slog.String("actor", caller.Key()),
			slog.String("trace_id", trace.TraceID),
			slog.String("request_id", trace.RequestID),
			slog.Int("status", status))
		return status, nil, rpcErr
	}

	scrubbed, _ := h.redactor.ScrubValue(toolData).(map[string]any)
	encoded, err := json.Marshal(scrubbed)
	if err != nil {
		return http.StatusInternalServerError, nil, &mcpRPCError{
			Code:    mcpRPCCodeBackendError,
			Message: "failed to encode tool response",
		}
	}
	text := h.redactor.Scrub(string(encoded))

	h.emitMCPSpan(ctx, mode, toolName, caller, trace, start, true, "")
	h.log.Info("mcp tool call succeeded",
		slog.String("endpoint", string(mode)),
		slog.String("tool", toolName),
		slog.String("actor", caller.Key()),
		slog.String("trace_id", trace.TraceID),
		slog.String("request_id", trace.RequestID))

	return http.StatusOK, map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": text},
		},
		"structuredContent": scrubbed,
		"isError":           false,
	}, nil
}

func (h *mcpHandler) dispatchTool(
	ctx context.Context,
	mode mcpEndpointMode,
	toolName string,
	args map[string]any,
	caller domain.Principal,
	trace TraceContext,
) (map[string]any, error) {
	switch toolName {
	case "dispatch_task":
		if mode != mcpModeRemote {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "unknown_tool", Message: fmt.Sprintf("unknown tool %q", toolName)}
		}
		return h.svc.DispatchTask(ctx, args, caller, trace)

	case "spawn_workstream":
		if mode != mcpModeWorkstream {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "unknown_tool", Message: fmt.Sprintf("unknown tool %q", toolName)}
		}
		spawnArgs := cloneMap(args)
		if stringArg(spawnArgs, "prompt") == "" && stringArg(spawnArgs, "description") != "" {
			spawnArgs["prompt"] = stringArg(spawnArgs, "description")
		}
		if corr := stringArg(spawnArgs, "correlation_id"); corr != "" {
			trace = ResolveTraceContext(trace.Traceparent(), corr, trace.RequestID)
		}
		return h.svc.DispatchTask(ctx, spawnArgs, caller, trace)

	case "task_status":
		tid := firstNonEmpty(stringArg(args, "task_id"), stringArg(args, "workstream_id"))
		refresh, err := parseBoolArg(args, "refresh", true)
		if err != nil {
			return nil, err
		}
		return h.svc.TaskStatus(ctx, tid, refresh, trace)

	case "task_events":
		tid := firstNonEmpty(stringArg(args, "task_id"), stringArg(args, "workstream_id"))
		sinceSeq, err := parseOptionalInt64Cursor(args)
		if err != nil {
			return nil, err
		}
		limit := 100
		if rawLim, ok := args["limit"]; ok && rawLim != nil {
			limPtr, err := parseOptionalNonNegInt(args, "limit")
			if err != nil {
				return nil, err
			}
			if limPtr != nil {
				limit = *limPtr
			}
		}
		return h.svc.TaskEvents(ctx, tid, sinceSeq, limit, trace)

	case "cancel_task":
		tid := firstNonEmpty(stringArg(args, "task_id"), stringArg(args, "workstream_id"))
		reason := stringArg(args, "reason")
		return h.svc.CancelTask(ctx, tid, caller, reason, trace)

	case "list_tasks":
		limit := 50
		if rawLim, ok := args["limit"]; ok && rawLim != nil {
			limPtr, err := parseOptionalNonNegInt(args, "limit")
			if err != nil {
				return nil, err
			}
			if limPtr != nil {
				limit = *limPtr
			}
		}
		var nestedPtr *bool
		if _, ok := args["nested"]; ok && args["nested"] != nil {
			b, err := parseBoolArg(args, "nested", false)
			if err != nil {
				return nil, err
			}
			nestedPtr = &b
		}
		return h.svc.ListTasks(ctx, ListTasksFilter{
			Status:    stringArg(args, "status"),
			WorkClass: firstNonEmpty(stringArg(args, "workclass"), stringArg(args, "work_class")),
			Repo:      firstNonEmpty(stringArg(args, "repo"), stringArg(args, "repository")),
			Project:   stringArg(args, "project"),
			Nested:    nestedPtr,
			Limit:     limit,
		})

	case "list_providers":
		return h.svc.ListSubagentProviders(ctx, caller)

	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "unknown_tool", Message: fmt.Sprintf("unknown tool %q", toolName)}
	}
}

func (h *mcpHandler) rpcErrorFromErr(err error) (int, *mcpRPCError) {
	if rte, ok := errors.AsType[*RemoteTaskError](err); ok {
		status := rte.Status
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		if status >= http.StatusInternalServerError {
			slog.Error("mcp remote task 5xx error",
				slog.Int("status", status),
				slog.String("code", rte.Code),
				slog.String("error", h.redactor.Scrub(rte.Message)),
			)
			code := rte.Code
			if code == "" {
				code = "internal_error"
			}
			safeMsg := clientSafe5xxMessage(status)
			return status, &mcpRPCError{
				Code:    rpcCodeForHTTPStatus(status),
				Message: safeMsg,
				Data: map[string]any{
					"code":        code,
					"message":     safeMsg,
					"http_status": status,
				},
			}
		}
		data := rte.AsMap(h.redactor)
		data["http_status"] = status
		return status, &mcpRPCError{
			Code:    rpcCodeForHTTPStatus(status),
			Message: h.redactor.Scrub(rte.Message),
			Data:    h.redactor.ScrubValue(data),
		}
	}
	if de, ok := errors.AsType[*domain.Error](err); ok {
		status := mapDomainErrorStatus(de.Code)
		if status == http.StatusInternalServerError {
			slog.Error("mcp internal domain error",
				slog.String("code", string(de.Code)),
				slog.String("error", h.redactor.Scrub(err.Error())),
			)
			return http.StatusInternalServerError, &mcpRPCError{
				Code:    mcpRPCCodeBackendError,
				Message: "internal server error",
				Data: map[string]any{
					"code":        "internal_error",
					"message":     "internal server error",
					"http_status": http.StatusInternalServerError,
				},
			}
		}
		msg := h.redactor.Scrub(de.Message)
		if msg == "" {
			msg = string(de.Code)
		}
		return status, &mcpRPCError{
			Code:    rpcCodeForHTTPStatus(status),
			Message: msg,
			Data: map[string]any{
				"code":        string(de.Code),
				"message":     msg,
				"http_status": status,
			},
		}
	}
	slog.Error("mcp internal server error",
		slog.String("error", h.redactor.Scrub(err.Error())),
	)
	return http.StatusInternalServerError, &mcpRPCError{
		Code:    mcpRPCCodeBackendError,
		Message: "internal server error",
		Data: map[string]any{
			"code":        "internal_error",
			"message":     "internal server error",
			"http_status": http.StatusInternalServerError,
		},
	}
}

func (h *mcpHandler) emitMCPSpan(ctx context.Context, mode mcpEndpointMode, toolName string, caller domain.Principal, trace TraceContext, start time.Time, ok bool, errMsg string) {
	if h.spans == nil {
		return
	}
	h.spans.EmitSpan(ctx, SpanRecord{
		Name:      "mcp." + string(mode) + "." + toolName,
		Trace:     trace,
		StartTime: start,
		EndTime:   time.Now().UTC(),
		Attributes: map[string]any{
			"mcp.endpoint": string(mode),
			"mcp.tool":     toolName,
			"actor.id":     caller.Key(),
		},
		StatusOK:    ok,
		StatusError: h.redactor.Scrub(errMsg),
	})
}

func (h *mcpHandler) writeRPC(w http.ResponseWriter, status int, resp mcpRPCResponse) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

func rpcCodeForHTTPStatus(status int) int {
	switch status {
	case http.StatusBadRequest:
		return mcpRPCCodeInvalidParams
	case http.StatusUnauthorized:
		return mcpRPCCodeUnauthorized
	case http.StatusForbidden:
		return mcpRPCCodeForbidden
	case http.StatusNotFound:
		return mcpRPCCodeNotFound
	case http.StatusTooManyRequests:
		return mcpRPCCodeLimitExceeded
	default:
		if status >= 500 {
			return mcpRPCCodeBackendError
		}
		return mcpRPCCodeInvalidRequest
	}
}

func isValidMCPRPCID(id json.RawMessage) bool {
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

func parseOptionalInt64Cursor(args map[string]any) (*int64, error) {
	raw, ok := args["since_seq"]
	if !ok || raw == nil {
		raw, ok = args["cursor"]
		if !ok || raw == nil {
			return nil, nil
		}
	}
	switch x := raw.(type) {
	case float64:
		v := int64(x)
		if float64(v) != x {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "since_seq/cursor must be an integer"}
		}
		return &v, nil
	case int:
		v := int64(x)
		return &v, nil
	case int64:
		v := x
		return &v, nil
	case string:
		trimmed := strings.TrimSpace(x)
		if trimmed == "" {
			return nil, nil
		}
		v, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "since_seq/cursor must be an integer"}
		}
		return &v, nil
	default:
		return nil, &RemoteTaskError{Status: http.StatusBadRequest, Code: "invalid_request", Message: "since_seq/cursor must be an integer"}
	}
}

func mcpToolDescriptors(mode mcpEndpointMode) []map[string]any {
	dispatchTool := map[string]any{
		"name":        "dispatch_task",
		"description": "Dispatch a durable remote subagent task with fail-closed workclasses.json policy enforcement, deterministic capability routing, CNPG/SQLite persistence, and traceparent propagation.",
		"inputSchema": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"workclass":              map[string]any{"type": "string", "description": "WorkClass ID from workclasses.json."},
				"title":                  map[string]any{"type": "string", "description": "Short human-readable task title."},
				"prompt":                 map[string]any{"type": "string", "description": "Task instructions for the remote subagent."},
				"description":            map[string]any{"type": "string", "description": "Optional detailed description."},
				"repo":                   map[string]any{"type": "string", "description": "Target repository (owner/repo) checked against scope.repos."},
				"branch":                 map[string]any{"type": "string", "description": "Optional Git branch name."},
				"project":                map[string]any{"type": "string", "description": "Optional project slug."},
				"plan_key":               map[string]any{"type": "string", "description": "Optional story plan_key."},
				"target_paths":           map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Repository-relative paths checked against protected_paths."},
				"nested":                 map[string]any{"type": "boolean", "default": false, "description": "True for nested VM workloads; routes exclusively to smolvm."},
				"requires_kvm":           map[string]any{"type": "boolean", "default": false, "description": "True when KVM is required; routes exclusively to smolvm."},
				"backend":                map[string]any{"type": "string", "description": "Optional sandbox backend (smolvm, k8s-sandbox, gvisor)."},
				"provider":               map[string]any{"type": "string", "description": "Optional logical provider ID for subagent execution (from list_providers, e.g. antigravity, anthropic, openai, bedrock, local)."},
				"model":                  map[string]any{"type": "string", "description": "Optional model ID or logical alias supported by the selected provider."},
				"acp_policy":             map[string]any{"type": "string", "description": "Optional ACP routing policy name (e.g. build, review) when provider is omitted."},
				"deploy_env":             map[string]any{"type": "string", "description": "Target deploy_env."},
				"estimated_usd":          map[string]any{"type": "number", "description": "Estimated USD spend checked against budget.max_usd."},
				"max_usd":                map[string]any{"type": "number", "description": "Requested max USD bound."},
				"max_wall_clock_seconds": map[string]any{"type": "number", "description": "Requested wall clock bound in seconds."},
				"max_retries":            map[string]any{"type": "integer", "description": "Requested retry count bound."},
				"spawn_depth":            map[string]any{"type": "integer", "description": "Spawn recursion depth."},
				"trigger":                map[string]any{"type": "string", "description": "Optional trigger kind validated against WorkClass triggers."},
				"workflow_name":          map[string]any{"type": "string", "description": "Optional Hatchet workflow name."},
				"broker_url":             map[string]any{"type": "string", "description": "Optional acp-broker HTTP URL for event tailing."},
				"correlation_id":         map[string]any{"type": "string", "description": "Optional correlation identifier."},
				"traceparent":            map[string]any{"type": "string", "description": "Optional W3C traceparent header value."},
				"metadata":               map[string]any{"type": "object", "description": "Optional string metadata."},
				"input":                  map[string]any{"type": "object", "description": "Optional extra workflow input."},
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

	if mode == mcpModeWorkstream {
		dispatchTool["name"] = "spawn_workstream"
		dispatchTool["description"] = "Spawn a policy-checked workstream with fail-closed pkg/workclass admission, budget bounds, protected_paths enforcement, and durable api_store tracking."
	}

	return []map[string]any{
		dispatchTool,
		{
			"name":        "task_status",
			"description": "Return durable status for a remote task or workstream, refreshing live status from the dispatcher when available.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string", "description": "Remote task / workstream ID."},
					"refresh": map[string]any{"type": "boolean", "default": true, "description": "Refresh status from the dispatcher."},
				},
				"required": []string{"task_id"},
			},
			"annotations": map[string]any{
				"readOnlyHint":    true,
				"destructiveHint": false,
				"idempotentHint":  true,
				"openWorldHint":   false,
			},
		},
		{
			"name":        "task_events",
			"description": "Tail live or buffered events for a remote task or workstream with secrets redacted.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id":   map[string]any{"type": "string", "description": "Remote task / workstream ID."},
					"since_seq": map[string]any{"type": "integer", "description": "Return events with seq > since_seq."},
					"cursor":    map[string]any{"type": "string", "description": "Opaque cursor from prior task_events response."},
					"limit":     map[string]any{"type": "integer", "default": 100, "description": "Maximum events to return (1..1000)."},
				},
				"required": []string{"task_id"},
			},
			"annotations": map[string]any{
				"readOnlyHint":    true,
				"destructiveHint": false,
				"idempotentHint":  true,
				"openWorldHint":   false,
			},
		},
		{
			"name":        "cancel_task",
			"description": "Cancel a running or queued remote task or workstream and persist cancelled state.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"task_id": map[string]any{"type": "string", "description": "Remote task / workstream ID."},
					"reason":  map[string]any{"type": "string", "description": "Optional cancellation reason."},
				},
				"required": []string{"task_id"},
			},
			"annotations": map[string]any{
				"readOnlyHint":    false,
				"destructiveHint": true,
				"idempotentHint":  true,
				"openWorldHint":   false,
			},
		},
		{
			"name":        "list_tasks",
			"description": "List durable remote tasks and workstreams with optional status, workclass, repo, project, and nested filters.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"status":    map[string]any{"type": "string", "description": "Filter by status (queued, running, waiting_hitl, completed, failed, cancelled)."},
					"workclass": map[string]any{"type": "string", "description": "Filter by WorkClass ID."},
					"repo":      map[string]any{"type": "string", "description": "Filter by repository."},
					"project":   map[string]any{"type": "string", "description": "Filter by project slug."},
					"nested":    map[string]any{"type": "boolean", "description": "Filter by nested capability flag."},
					"limit":     map[string]any{"type": "integer", "default": 50, "description": "Maximum tasks to return (1..500)."},
				},
			},
			"annotations": map[string]any{
				"readOnlyHint":    true,
				"destructiveHint": false,
				"idempotentHint":  true,
				"openWorldHint":   false,
			},
		},
		{
			"name":        "list_providers",
			"description": "List all LLM and ACP providers and models authorized for delegated subagent execution for the caller's tenant and principal (including org-entitled providers and opted-in personal subscriptions).",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
			"annotations": map[string]any{
				"readOnlyHint":    true,
				"destructiveHint": false,
				"idempotentHint":  true,
				"openWorldHint":   false,
			},
		},
	}
}
