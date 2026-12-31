package apihttp

import (
	"bufio"
	"context"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/filespolicy"
)

const (
	// PathACPWebSocket is the canonical ACP-over-WebSocket JSON-RPC 2.0 endpoint.
	PathACPWebSocket = "/api/v1/acp" // #nosec G101 -- HTTP route path, not a credential

	acpWSGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11" // #nosec G101 -- RFC 6455 fixed WebSocket handshake GUID

	wsOpcodeContinuation byte = 0x0
	wsOpcodeText         byte = 0x1
	wsOpcodeBinary       byte = 0x2
	wsOpcodeClose        byte = 0x8
	wsOpcodePing         byte = 0x9
	wsOpcodePong         byte = 0xA

	wsCloseNormal        uint16 = 1000
	wsCloseProtocolError uint16 = 1002
	wsCloseTooBig        uint16 = 1009

	wsMaxControlPayload    uint64 = 125
	defaultACPWSReadLimit  int64  = 4 << 20
	defaultACPWSWriteLimit int64  = 4 << 20

	acpSupportedProtocolVersion = 1
	defaultACPSessionListLimit  = 50
	maxACPSessionListLimit      = 200
	maxPendingACPServerReqs     = 128
)

// ACPStream represents a bidirectional JSON-RPC 2.0 frame stream to an
// interactive session's upstream ACP backend (such as acp-broker or acp-gateway).
type ACPStream interface {
	Send(ctx context.Context, frame []byte) error
	Recv(ctx context.Context) ([]byte, error)
	Close() error
}

// ACPStreamDialer opens an upstream ACPStream for an authorized interactive session.
type ACPStreamDialer interface {
	DialSession(ctx context.Context, sess domain.Session, principal domain.Principal) (ACPStream, error)
}

// ACPWebSocketRouteDeps supplies dependencies for RegisterACPWebSocketRoutes.
type ACPWebSocketRouteDeps struct {
	Manager    *InteractiveSessionManager
	Dialer     ACPStreamDialer
	ReadLimit  int64
	WriteLimit int64
	Logger     *slog.Logger
}

// ACPWebSocketHandler serves standard ACP-over-WebSocket JSON-RPC 2.0 frames at
// WS /api/v1/acp, compatible with formulahendry/acp-ui and ao acp-proxy.
type ACPWebSocketHandler struct {
	auth       *Authenticator
	manager    *InteractiveSessionManager
	dialer     ACPStreamDialer
	readLimit  int64
	writeLimit int64
	log        *slog.Logger
}

// RegisterACPWebSocketRoutes mounts GET /api/v1/acp onto mux protected by
// Authenticator (all 4 auth modes) and RequireOrigin (blocking cross-origin WS hijacking).
func RegisterACPWebSocketRoutes(mux *http.ServeMux, auth *Authenticator, deps ACPWebSocketRouteDeps) *ACPWebSocketHandler {
	h := NewACPWebSocketHandler(auth, deps)
	h.RegisterRoutes(mux)
	return h
}

// NewACPWebSocketHandler constructs an ACPWebSocketHandler.
func NewACPWebSocketHandler(auth *Authenticator, deps ACPWebSocketRouteDeps) *ACPWebSocketHandler {
	readLim := deps.ReadLimit
	if readLim <= 0 {
		readLim = defaultACPWSReadLimit
	}
	writeLim := deps.WriteLimit
	if writeLim <= 0 {
		writeLim = defaultACPWSWriteLimit
	}
	log := deps.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &ACPWebSocketHandler{
		auth:       auth,
		manager:    deps.Manager,
		dialer:     deps.Dialer,
		readLimit:  readLim,
		writeLimit: writeLim,
		log:        log,
	}
}

// RegisterRoutes mounts GET /api/v1/acp onto mux.
func (h *ACPWebSocketHandler) RegisterRoutes(mux *http.ServeMux) {
	tr := NewTypedRouter(mux, h.auth)
	tr.HandleTenantFunc("GET "+PathACPWebSocket, RouteSecurity{
		Role:          domain.RoleOperator,
		RequireOrigin: true,
		AuditAction:   "acp.websocket",
	}, h.ServeHTTP)
}

// ServeHTTP upgrades an authenticated, Origin-verified request to RFC 6455
// WebSocket and runs the bidirectional ACP JSON-RPC 2.0 session loop.
func (h *ACPWebSocketHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	principal, ok := PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "sign in first")
		return
	}
	if h.manager == nil {
		writeError(w, http.StatusServiceUnavailable, "sessions_unconfigured", "interactive session manager is not configured")
		return
	}

	ws, err := upgradeACPWebSocket(w, r, h.readLimit, h.writeLimit)
	if err != nil {
		// upgradeACPWebSocket writes the HTTP rejection response before returning.
		return
	}

	connCtx, connCancel := context.WithCancel(r.Context())
	stopAfter := context.AfterFunc(connCtx, func() {
		_ = ws.Close()
	})

	sessConn := &acpWSClient{
		handler:     h,
		ws:          ws,
		principal:   principal,
		ctx:         connCtx,
		attached:    make(map[string]ACPStream),
		pendingReqs: make(map[string]pendingACPServerReq),
	}

	defer func() {
		connCancel()
		stopAfter()
		sessConn.closeAllAttached()
		sessConn.clearAllPending()
		_ = ws.Close()
		sessConn.wg.Wait()
	}()

	for {
		raw, err := ws.readMessage()
		if err != nil {
			if !errors.Is(err, io.EOF) && connCtx.Err() == nil {
				h.log.Debug("acp websocket closed with read error",
					slog.String("principal", principal.CanonicalID()),
					slog.String("error", err.Error()),
				)
			}
			return
		}
		sessConn.handleFrame(raw)
	}
}

type pendingACPServerReq struct {
	sessionID   string
	method      string
	rawID       any
	brokerReqID string
	params      map[string]any
	upstream    ACPStream
}

type acpWSClient struct {
	handler   *ACPWebSocketHandler
	ws        *acpWSConn
	principal domain.Principal
	ctx       context.Context

	attachMu sync.Mutex
	attached map[string]ACPStream

	pendingMu   sync.Mutex
	pendingReqs map[string]pendingACPServerReq

	wg sync.WaitGroup
}

func (c *acpWSClient) handleFrame(raw []byte) {
	var msg map[string]any
	if err := json.Unmarshal(raw, &msg); err != nil {
		_ = c.ws.sendJSON(rpcErrorFrame(nil, -32700, "parse error: invalid JSON", nil))
		return
	}
	reqID, hasID := msg["id"]
	method := strings.TrimSpace(asString(msg["method"]))
	_, hasResult := msg["result"]
	_, hasError := msg["error"]
	if method == "" {
		// Handle bidirectional JSON-RPC 2.0 responses to server-to-client
		// requests (such as session/request_permission).
		if hasID && reqID != nil && (hasResult || hasError) {
			c.handleClientResponse(raw, reqID, msg)
			return
		}
		var idVal any
		if hasID {
			idVal = reqID
		}
		_ = c.ws.sendJSON(rpcErrorFrame(idVal, -32600, "invalid JSON-RPC request", nil))
		return
	}
	params, _ := msg["params"].(map[string]any)
	if params == nil {
		params = map[string]any{}
	}

	sendErr := func(err error) {
		if !hasID || reqID == nil {
			return
		}
		mapped := mapPolicyOrStoreErr(err)
		if se, ok := errors.AsType[*InteractiveSessionError](mapped); ok {
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, statusToRPCCode(se.Status), se.Message, se.Payload()))
			return
		}
		slog.Error("acp_ws unmapped error", slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32000, "internal server error", nil))
	}

	switch method {
	case "initialize":
		if hasID && reqID != nil {
			negotiated := negotiateACPProtocolVersion(params["protocolVersion"])
			_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{
				"protocolVersion": negotiated,
				"agentInfo": map[string]any{
					"name":    "ao-control-acp",
					"title":   "Agentic Orchestration",
					"version": "1.0.0",
				},
				"agentCapabilities": map[string]any{
					"loadSession": true,
					"sessionList": true,
					"sessionCapabilities": map[string]any{
						"list":   map[string]any{},
						"resume": map[string]any{},
						"close":  map[string]any{},
					},
					"promptCapabilities": map[string]any{
						"text":            true,
						"image":           false,
						"audio":           false,
						"embeddedContext": true,
					},
				},
				"authMethods": []any{},
				"sessionMode": SessionModeInteractive,
				"principal":   c.principal.CanonicalID(),
			}))
		}

	case "session/new":
		c.handleSessionNew(reqID, hasID, params, sendErr)

	case "session/list":
		c.handleSessionList(reqID, hasID, params, sendErr)

	case "session/load":
		c.handleSessionLoad(reqID, hasID, params, sendErr)

	case "session/resume":
		c.handleSessionResume(reqID, hasID, params, sendErr)

	case "session/close":
		c.handleSessionClose(reqID, hasID, params, sendErr)

	case "session/set_config_option":
		c.handleSetConfigOption(reqID, hasID, params, sendErr)

	case "session/prompt":
		c.handleSessionPrompt(raw, reqID, hasID, params, sendErr)

	case "session/cancel":
		c.handleSessionCancel(raw, reqID, hasID, params, sendErr)

	default:
		// If a sessionId is targeted and an upstream ACPStreamDialer is configured,
		// enforce principal ownership/RBAC and forward the frame transparently.
		sid := extractRPCParamSessionID(params)
		if sid != "" && c.handler.dialer != nil {
			stream, err := c.ensureAttachedUpstream(sid, false)
			if err != nil {
				sendErr(err)
				return
			}
			if err := stream.Send(c.ctx, raw); err != nil {
				slog.Error("acp_ws upstream send failed", slog.String("session_id", sid), slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
				sendErr(newSessionError(http.StatusBadGateway, "acp_upstream_send_failed", "upstream ACP send failed"))
			}
			return
		}
		if hasID && reqID != nil {
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32601, "method not found: "+method, nil))
		}
	}
}

func (c *acpWSClient) handleSessionNew(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	cwdVal := strings.TrimSpace(asString(params["cwd"]))
	wsURI := firstNonEmpty(
		asString(params["workspaceUri"]),
		asString(params["workspace_uri"]),
		asString(params["workspace"]),
	)
	if wsURI == "" {
		if strings.HasPrefix(cwdVal, "git://") || strings.HasPrefix(cwdVal, "scratch://") || strings.HasPrefix(cwdVal, "files://") || strings.HasPrefix(cwdVal, "local://") {
			wsURI = cwdVal
		} else {
			wsURI = "scratch://" + firstNonEmpty(c.principal.Username, c.principal.Subject, "workspace")
		}
	}

	req := CreateSessionRequest{
		Profile:           firstNonEmpty(asString(params["profile"]), "standard"),
		WorkspaceURI:      wsURI,
		SeedCheckpointRef: firstNonEmpty(asString(params["seedCheckpointRef"]), asString(params["seed_checkpoint_ref"])),
		LocalCoWHost:      firstNonEmpty(asString(params["localCowHost"]), asString(params["local_cow_host"])),
		Bindings:          parseRPCBindings(params["bindings"]),
		ForgeRepos:        parseRPCForgeRepos(params["forgeRepos"], params["forge_repos"]),
		Model:             asString(params["model"]),
		RequestedScopes:   extractStringSlice(params, "requestedScopes"),
		Packs:             extractStringSlice(params, "packs"),
		WarmBaselines:     extractStringSlice(params, "warmBaselines"),
		SessionID:         firstNonEmpty(asString(params["sessionId"]), asString(params["session_id"])),
	}
	if len(req.RequestedScopes) == 0 {
		req.RequestedScopes = extractStringSlice(params, "requested_scopes")
	}
	if len(req.WarmBaselines) == 0 {
		req.WarmBaselines = extractStringSlice(params, "warm_baselines")
	}
	if b, ok := params["nested"].(bool); ok {
		req.Nested = &b
	}
	if idle, ok := parseIntAny(params["idleTimeoutSeconds"]); ok && idle > 0 {
		req.IdleTimeoutSeconds = &idle
	} else if idle, ok := parseIntAny(params["idle_timeout_seconds"]); ok && idle > 0 {
		req.IdleTimeoutSeconds = &idle
	}
	meta := map[string]any{}
	if existingMeta, ok := params["metadata"].(map[string]any); ok {
		maps.Copy(meta, existingMeta)
	}
	if title := strings.TrimSpace(asString(params["title"])); title != "" {
		meta["title"] = title
	}
	if cwdVal != "" && !isRemoteWorkspaceScheme(cwdVal) {
		if strings.TrimSpace(asString(meta["local_workspace_path"])) == "" {
			meta["local_workspace_path"] = cwdVal
		}
	}
	if len(meta) > 0 {
		req.Metadata = meta
	}

	if rawMCP, ok := params["mcpServers"].([]any); ok && len(rawMCP) > 0 {
		c.handler.log.Debug("acp session/new ignored client-supplied mcpServers to preserve zero-credential sandbox isolation",
			slog.String("principal", c.principal.CanonicalID()),
			slog.Int("count", len(rawMCP)),
		)
	}
	created, err := c.handler.manager.Create(c.ctx, c.principal, req)
	if err != nil {
		sendErr(err)
		return
	}
	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{
			"sessionId":       created.Session.ID,
			"configOptions":   created.ConfigOptions,
			"sessionMode":     SessionModeInteractive,
			"backend":         created.Session.Backend,
			"workerId":        created.Session.WorkerID,
			"status":          created.Session.Status,
			"workspaceUri":    created.Session.WorkspaceURI,
			"capabilityGrant": created.CapabilityGrant,
		}))
	}
}

func (c *acpWSClient) handleSessionList(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	cwdFilter := normalizeACPCWD(asString(params["cwd"]))
	offset, err := decodeACPSessionListCursor(asString(params["cursor"]))
	if err != nil {
		sendErr(newSessionError(http.StatusBadRequest, "invalid_cursor", "cursor must be a valid session/list cursor"))
		return
	}
	limit := defaultACPSessionListLimit
	if rawLim, ok := parseIntAny(params["limit"]); ok && rawLim > 0 {
		limit = min(rawLim, maxACPSessionListLimit)
	}

	sessions, err := c.handler.manager.List(c.ctx, c.principal, SessionListOptions{
		Status:  asString(params["status"]),
		Profile: asString(params["profile"]),
		Limit:   1000,
	})
	if err != nil {
		sendErr(err)
		return
	}

	filtered := make([]SessionDTO, 0, len(sessions))
	for _, s := range sessions {
		if cwdFilter != "" {
			scwd := normalizeACPCWD(effectiveSessionCWD(s))
			suri := normalizeACPCWD(s.WorkspaceURI)
			if scwd != cwdFilter && suri != cwdFilter {
				continue
			}
		}
		filtered = append(filtered, s)
	}

	if offset > len(filtered) {
		offset = len(filtered)
	}
	end := min(offset+limit, len(filtered))
	page := filtered[offset:end]

	items := make([]map[string]any, 0, len(page))
	for _, s := range page {
		cwd := effectiveSessionCWD(s)
		updatedAt := epochSecondsToRFC3339(s.UpdatedAt)
		lastActivityAt := epochSecondsToRFC3339(s.LastActivityAt)
		meta := map[string]any{
			"status":         s.Status,
			"profile":        s.Profile,
			"model":          s.Model,
			"backend":        s.Backend,
			"nested":         s.Nested,
			"workspaceUri":   s.WorkspaceURI,
			"lastActivityAt": lastActivityAt,
		}
		item := map[string]any{
			"sessionId":    s.ID,
			"cwd":          cwd,
			"workspaceUri": s.WorkspaceURI,
			"title":        effectiveSessionTitle(s),
			"status":       s.Status,
			"profile":      s.Profile,
			"model":        s.Model,
			"backend":      s.Backend,
			"nested":       s.Nested,
			"updatedAt":    updatedAt,
			"_meta":        meta,
		}
		if s.Usage != nil {
			usageMap := map[string]any{
				"recordCount":  s.Usage.RecordCount,
				"inputTokens":  s.Usage.InputTokens,
				"outputTokens": s.Usage.OutputTokens,
				"cachedTokens": s.Usage.CachedTokens,
				"totalTokens":  s.Usage.TotalTokens,
				"totalCostUsd": s.Usage.TotalCostUSD,
			}
			meta["usage"] = usageMap
			item["usage"] = usageMap
		}
		items = append(items, item)
	}
	if hasID && reqID != nil {
		result := map[string]any{"sessions": items}
		if end < len(filtered) {
			result["nextCursor"] = encodeACPSessionListCursor(end)
		}
		_ = c.ws.sendJSON(rpcResultFrame(reqID, result))
	}
}

func (c *acpWSClient) handleSessionLoad(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	if sid == "" {
		sendErr(newSessionError(http.StatusBadRequest, "missing_session_id", "sessionId is required"))
		return
	}
	sess, resumed, err := c.handler.manager.Resume(c.ctx, c.principal, sid)
	if err != nil {
		sendErr(err)
		return
	}

	// Replay historical user prompts and agent session/update notifications on reconnect/resume.
	history, err := c.handler.manager.ListHistoryEvents(c.ctx, c.principal, sid, 0)
	if err == nil {
		for _, ev := range history {
			switch ev.EventType {
			case "user_prompt":
				if txt := strings.TrimSpace(asString(ev.Payload["text"])); txt != "" {
					_ = c.ws.sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": sid,
							"update": map[string]any{
								"sessionUpdate": "user_message_chunk",
								"content": map[string]any{
									"type": "text",
									"text": txt,
								},
							},
						},
					})
				}
			case "update":
				if upd, ok := ev.Payload["update"].(map[string]any); ok {
					_ = c.ws.sendJSON(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params":  map[string]any{"sessionId": sid, "update": upd},
					})
				}
			}
		}
	}

	// If an upstream ACPStreamDialer is configured, attach now so unsolicited
	// upstream updates start streaming immediately.
	if c.handler.dialer != nil {
		if _, err := c.attachUpstreamStream(sess); err != nil {
			sendErr(err)
			return
		}
	}

	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{
			"sessionId":     sid,
			"status":        string(sess.Status),
			"resumed":       resumed,
			"backend":       sess.Backend,
			"configOptions": c.handler.manager.ConfigOptionsForPrincipal(c.ctx, c.principal, sess),
			"sessionMode":   SessionModeInteractive,
		}))
	}
}

func (c *acpWSClient) handleSessionResume(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	if sid == "" {
		sendErr(newSessionError(http.StatusBadRequest, "missing_session_id", "sessionId is required"))
		return
	}
	sess, resumed, err := c.handler.manager.Resume(c.ctx, c.principal, sid)
	if err != nil {
		sendErr(err)
		return
	}
	if c.handler.dialer != nil {
		if _, err := c.attachUpstreamStream(sess); err != nil {
			sendErr(err)
			return
		}
	}
	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{
			"sessionId":     sid,
			"status":        string(sess.Status),
			"resumed":       resumed,
			"backend":       sess.Backend,
			"configOptions": c.handler.manager.ConfigOptionsForPrincipal(c.ctx, c.principal, sess),
			"sessionMode":   SessionModeInteractive,
		}))
	}
}

func (c *acpWSClient) handleSessionClose(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	if sid == "" {
		sendErr(newSessionError(http.StatusBadRequest, "missing_session_id", "sessionId is required"))
		return
	}
	c.clearPendingForSession(sid)
	c.detachUpstream(sid)
	closed, err := c.handler.manager.CloseSession(c.ctx, c.principal, sid)
	if err != nil {
		sendErr(err)
		return
	}
	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{
			"sessionId": closed.ID,
			"status":    closed.Status,
			"closed":    true,
		}))
	}
}

func (c *acpWSClient) handleSetConfigOption(reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	configID := firstNonEmpty(asString(params["configId"]), asString(params["config_id"]))
	if sid == "" || configID == "" {
		sendErr(newSessionError(http.StatusBadRequest, "invalid_params", "sessionId and configId are required"))
		return
	}
	opts, err := c.handler.manager.SetConfigOption(c.ctx, c.principal, sid, configID, params["value"])
	if err != nil {
		sendErr(err)
		return
	}
	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, map[string]any{"configOptions": opts}))
	}
}

func (c *acpWSClient) handleSessionPrompt(raw []byte, reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	if sid == "" {
		sendErr(newSessionError(http.StatusBadRequest, "missing_session_id", "sessionId is required"))
		return
	}

	// Upstream ACPStreamDialer mode: verify ownership/RBAC + resume, then stream
	// the raw JSON-RPC 2.0 frame directly to the session's upstream backend.
	if c.handler.dialer != nil {
		stream, err := c.ensureAttachedUpstream(sid, true)
		if err != nil {
			sendErr(err)
			return
		}
		if err := stream.Send(c.ctx, raw); err != nil {
			slog.Error("acp_ws prompt upstream send failed", slog.String("session_id", sid), slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
			sendErr(newSessionError(http.StatusBadGateway, "acp_upstream_send_failed", "upstream ACP send failed"))
		}
		return
	}

	// Manager-backed mode: run ExecutePrompt asynchronously so session/cancel
	// can arrive concurrently on the same WebSocket connection.
	promptText := extractACPPromptText(params)
	toolReqs := parseRPCToolRequests(params)

	c.wg.Go(func() {
		defer func() {
			if rec := recover(); rec != nil {
				c.handler.log.Error("acp_ws prompt goroutine panic",
					slog.String("session_id", sid),
					slog.Any("panic", rec),
				)
				sendErr(newSessionError(http.StatusInternalServerError, "internal_error", "internal server error"))
			}
		}()
		onUpdate := func(updateObj map[string]any) {
			_ = c.ws.sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params":  map[string]any{"sessionId": sid, "update": updateObj},
			})
		}
		onPermission := func(brokerReqID string, reqParams map[string]any) {
			payloadParams := maps.Clone(reqParams)
			if payloadParams == nil {
				payloadParams = map[string]any{}
			}
			if extractRPCParamSessionID(payloadParams) == "" {
				payloadParams["sessionId"] = sid
			}
			rpcID := c.allocateServerReqID(sid, brokerReqID)
			c.registerPendingServerReq(pendingACPServerReq{
				sessionID:   sid,
				method:      "session/request_permission",
				rawID:       rpcID,
				brokerReqID: brokerReqID,
				params:      payloadParams,
			})
			_ = c.ws.sendJSON(map[string]any{
				"jsonrpc": "2.0",
				"id":      rpcID,
				"method":  "session/request_permission",
				"params":  payloadParams,
			})
		}
		res, err := c.handler.manager.ExecutePrompt(c.ctx, c.principal, sid, PromptRequest{
			PromptText:   promptText,
			ToolRequests: toolReqs,
			OnPermission: onPermission,
		}, onUpdate)
		if err != nil {
			sendErr(err)
			return
		}
		if hasID && reqID != nil {
			_ = c.ws.sendJSON(rpcResultFrame(reqID, res))
		}
	})
}

func (c *acpWSClient) handleSessionCancel(raw []byte, reqID any, hasID bool, params map[string]any, sendErr func(error)) {
	sid := extractRPCParamSessionID(params)
	if sid == "" {
		sendErr(newSessionError(http.StatusBadRequest, "missing_session_id", "sessionId is required"))
		return
	}
	if _, err := c.handler.manager.GetDomainSession(c.ctx, c.principal, sid); err != nil {
		sendErr(err)
		return
	}
	c.clearPendingForSession(sid)

	c.attachMu.Lock()
	upstream := c.attached[sid]
	c.attachMu.Unlock()
	if upstream != nil {
		if err := upstream.Send(c.ctx, raw); err != nil {
			slog.Error("acp_ws cancel upstream send failed", slog.String("session_id", sid), slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
			sendErr(newSessionError(http.StatusBadGateway, "acp_upstream_send_failed", "upstream ACP send failed"))
			return
		}
		_, _ = c.handler.manager.CancelPrompt(c.ctx, c.principal, sid)
		return
	}

	cancelled, err := c.handler.manager.CancelPrompt(c.ctx, c.principal, sid)
	if err != nil {
		sendErr(err)
		return
	}
	if hasID && reqID != nil {
		_ = c.ws.sendJSON(rpcResultFrame(reqID, cancelled))
	}
}

func (c *acpWSClient) handleClientResponse(raw []byte, reqID any, msg map[string]any) {
	pending, ok := c.popPendingServerReq(reqID)
	if !ok {
		_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32602, "unknown or already resolved server request id", nil))
		return
	}

	if pending.method == "session/request_permission" {
		outcome, optID, optKind, parseErr := parseACPPermissionResponse(msg, pending.params)
		if parseErr != nil {
			c.registerPendingServerReq(pending)
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32602, parseErr.Error(), nil))
			return
		}
		toolTitle, toolKind, toolPaths, toolScopes := extractACPPermissionToolInfo(pending.params)
		brokerReqID := firstNonEmpty(pending.brokerReqID, strings.TrimSpace(asString(reqID)))
		_, err := c.handler.manager.ResolvePermission(c.ctx, c.principal, pending.sessionID, ResolvePermissionRequest{
			RequestID:   brokerReqID,
			Outcome:     outcome,
			OptionID:    optID,
			OptionKind:  optKind,
			ToolTitle:   toolTitle,
			ToolKind:    toolKind,
			ToolPaths:   toolPaths,
			ToolScopes:  toolScopes,
			Source:      "acp_ws",
			SkipForward: pending.upstream != nil,
		})
		if err != nil {
			mapped := mapPolicyOrStoreErr(err)
			if se, ok := errors.AsType[*InteractiveSessionError](mapped); ok {
				if se.Status == http.StatusForbidden || se.Status == http.StatusBadRequest {
					c.registerPendingServerReq(pending)
				}
				_ = c.ws.sendJSON(rpcErrorFrame(reqID, statusToRPCCode(se.Status), se.Message, se.Payload()))
				return
			}
			slog.Error("acp_ws permission resolution failed",
				slog.String("session_id", pending.sessionID),
				slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
			)
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32000, "internal server error", nil))
			return
		}
		if pending.upstream != nil {
			if err := pending.upstream.Send(c.ctx, raw); err != nil {
				slog.Error("acp_ws upstream permission response send failed",
					slog.String("session_id", pending.sessionID),
					slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
				)
				_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32000, "upstream ACP send failed", nil))
			}
		}
		return
	}

	// Other server->client requests (upstream ACPStreamDialer mode): verify
	// session access before forwarding the client response upstream.
	if _, err := c.handler.manager.GetDomainSession(c.ctx, c.principal, pending.sessionID); err != nil {
		mapped := mapPolicyOrStoreErr(err)
		if se, ok := errors.AsType[*InteractiveSessionError](mapped); ok {
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, statusToRPCCode(se.Status), se.Message, se.Payload()))
			return
		}
		_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32003, "session access denied", nil))
		return
	}
	if pending.upstream != nil {
		if err := pending.upstream.Send(c.ctx, raw); err != nil {
			slog.Error("acp_ws upstream response send failed",
				slog.String("session_id", pending.sessionID),
				slog.String("method", pending.method),
				slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
			)
			_ = c.ws.sendJSON(rpcErrorFrame(reqID, -32000, "upstream ACP send failed", nil))
		}
	}
}

func (c *acpWSClient) allocateServerReqID(sessionID, brokerReqID string) string {
	cand := strings.TrimSpace(brokerReqID)
	if cand == "" {
		cand = "perm-" + sessionID
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	if _, exists := c.pendingReqs[canonicalRPCIDKey(cand)]; !exists {
		return cand
	}
	return sessionID + ":" + cand
}

func (c *acpWSClient) registerPendingServerReq(req pendingACPServerReq) {
	key := canonicalRPCIDKey(req.rawID)
	if key == "" {
		return
	}
	c.pendingMu.Lock()
	if len(c.pendingReqs) >= maxPendingACPServerReqs {
		c.pendingMu.Unlock()
		c.handler.log.Warn("acp_ws dropped server request exceeding max pending cap",
			slog.String("session_id", req.sessionID),
			slog.String("method", req.method),
		)
		return
	}
	c.pendingReqs[key] = req
	c.pendingMu.Unlock()
}

func (c *acpWSClient) popPendingServerReq(rawID any) (pendingACPServerReq, bool) {
	key := canonicalRPCIDKey(rawID)
	if key == "" {
		return pendingACPServerReq{}, false
	}
	c.pendingMu.Lock()
	req, ok := c.pendingReqs[key]
	if ok {
		delete(c.pendingReqs, key)
	}
	c.pendingMu.Unlock()
	return req, ok
}

func (c *acpWSClient) clearPendingForSession(sessionID string) {
	c.pendingMu.Lock()
	for k, req := range c.pendingReqs {
		if req.sessionID == sessionID {
			delete(c.pendingReqs, k)
		}
	}
	c.pendingMu.Unlock()
}

func (c *acpWSClient) clearAllPending() {
	c.pendingMu.Lock()
	clear(c.pendingReqs)
	c.pendingMu.Unlock()
}

func (c *acpWSClient) detachUpstream(sessionID string) {
	c.attachMu.Lock()
	st, ok := c.attached[sessionID]
	if ok {
		delete(c.attached, sessionID)
	}
	c.attachMu.Unlock()
	if ok && st != nil {
		_ = st.Close()
	}
}

func (c *acpWSClient) ensureAttachedUpstream(sid string, resumeIfHibernated bool) (ACPStream, error) {
	var sess domain.Session
	var err error
	if resumeIfHibernated {
		sess, _, err = c.handler.manager.Resume(c.ctx, c.principal, sid)
	} else {
		sess, err = c.handler.manager.GetDomainSession(c.ctx, c.principal, sid)
	}
	if err != nil {
		return nil, err
	}
	return c.attachUpstreamStream(sess)
}

func (c *acpWSClient) attachUpstreamStream(sess domain.Session) (ACPStream, error) {
	sid := sess.ID.String()
	c.attachMu.Lock()
	if existing, ok := c.attached[sid]; ok {
		c.attachMu.Unlock()
		return existing, nil
	}
	c.attachMu.Unlock()

	stream, err := c.handler.dialer.DialSession(c.ctx, sess, c.principal)
	if err != nil {
		slog.Error("acp_ws upstream dial failed", slog.String("session_id", sid), slog.String("error", defaultErrorRedactor.Scrub(err.Error())))
		return nil, newSessionError(http.StatusBadGateway, "acp_upstream_dial_failed", "upstream ACP dial failed")
	}

	c.attachMu.Lock()
	if c.ctx.Err() != nil {
		c.attachMu.Unlock()
		_ = stream.Close()
		return nil, c.ctx.Err()
	}
	if existing, ok := c.attached[sid]; ok {
		c.attachMu.Unlock()
		_ = stream.Close()
		return existing, nil
	}
	c.attached[sid] = stream
	c.wg.Add(1)
	c.attachMu.Unlock()

	go c.pumpUpstream(sid, stream)
	return stream, nil
}

func (c *acpWSClient) pumpUpstream(sessionID string, stream ACPStream) {
	defer c.wg.Done()
	defer func() {
		if rec := recover(); rec != nil {
			c.handler.log.Error("acp_ws upstream pump panic",
				slog.String("session_id", sessionID),
				slog.Any("panic", rec),
			)
		}
		c.attachMu.Lock()
		if cur, ok := c.attached[sessionID]; ok && cur == stream {
			delete(c.attached, sessionID)
		}
		c.attachMu.Unlock()
		_ = stream.Close()
	}()

	for {
		frame, err := stream.Recv(c.ctx)
		if err != nil {
			return
		}
		if len(frame) == 0 {
			continue
		}
		// Track upstream server->client JSON-RPC requests (e.g.
		// session/request_permission) so client responses can be validated,
		// audited, and routed back to the originating upstream stream.
		var msg map[string]any
		if json.Unmarshal(frame, &msg) == nil {
			idVal, hasID := msg["id"]
			method := strings.TrimSpace(asString(msg["method"]))
			if hasID && idVal != nil && method != "" {
				params, _ := msg["params"].(map[string]any)
				c.registerPendingServerReq(pendingACPServerReq{
					sessionID:   sessionID,
					method:      method,
					rawID:       idVal,
					brokerReqID: strings.TrimSpace(asString(idVal)),
					params:      params,
					upstream:    stream,
				})
			}
		}
		if err := c.ws.sendText(frame); err != nil {
			return
		}
	}
}

func (c *acpWSClient) closeAllAttached() {
	c.attachMu.Lock()
	streams := make([]ACPStream, 0, len(c.attached))
	for sid, st := range c.attached {
		streams = append(streams, st)
		delete(c.attached, sid)
	}
	c.attachMu.Unlock()
	for _, st := range streams {
		_ = st.Close()
	}
}

// ---------------------------------------------------------------------------
// Pure-Go RFC 6455 WebSocket Server Framing
// ---------------------------------------------------------------------------

type acpWSConn struct {
	conn       net.Conn
	br         *bufio.Reader
	readLimit  int64
	writeLimit int64

	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    bool
}

func upgradeACPWebSocket(w http.ResponseWriter, r *http.Request, readLimit, writeLimit int64) (*acpWSConn, error) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET only for WebSocket upgrade")
		return nil, errors.New("method not allowed")
	}
	if !isWebSocketUpgrade(r) {
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Connection", "Upgrade")
		writeError(w, http.StatusUpgradeRequired, "upgrade_required", "WebSocket upgrade required")
		return nil, errors.New("upgrade required")
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		writeError(w, http.StatusUpgradeRequired, "unsupported_ws_version", "Sec-WebSocket-Version: 13 is required")
		return nil, errors.New("unsupported websocket version")
	}
	secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	decodedKey, err := base64.StdEncoding.DecodeString(secKey)
	if err != nil || len(decodedKey) != 16 {
		writeError(w, http.StatusBadRequest, "invalid_ws_key", "invalid Sec-WebSocket-Key header")
		return nil, errors.New("invalid websocket key")
	}

	rc := http.NewResponseController(w)
	conn, rw, err := rc.Hijack()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "hijack_failed", "WebSocket hijack unsupported by server")
		return nil, err
	}

	accept := computeACPWSAccept(secKey)
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := rw.WriteString(resp); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &acpWSConn{
		conn:       conn,
		br:         rw.Reader,
		readLimit:  readLimit,
		writeLimit: writeLimit,
	}, nil
}

func computeACPWSAccept(secKey string) string {
	h := sha1.New() // #nosec G401 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
	_, _ = io.WriteString(h, secKey+acpWSGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func (w *acpWSConn) readMessage() ([]byte, error) {
	var msgBuf []byte
	inFragment := false

	for {
		fin, opcode, payload, err := w.readFrame()
		if err != nil {
			return nil, err
		}
		switch opcode {
		case wsOpcodePing:
			if err := w.writeFrame(wsOpcodePong, payload); err != nil {
				return nil, err
			}
			continue
		case wsOpcodePong:
			continue
		case wsOpcodeClose:
			w.sendClose(wsCloseNormal)
			return nil, io.EOF
		case wsOpcodeText, wsOpcodeBinary:
			if inFragment {
				w.sendClose(wsCloseProtocolError)
				return nil, errors.New("unexpected data frame during fragmented message")
			}
			if fin {
				return payload, nil
			}
			msgBuf = append(msgBuf[:0], payload...)
			inFragment = true
		case wsOpcodeContinuation:
			if !inFragment {
				w.sendClose(wsCloseProtocolError)
				return nil, errors.New("unexpected continuation frame")
			}
			if int64(len(msgBuf))+int64(len(payload)) > w.readLimit {
				w.sendClose(wsCloseTooBig)
				return nil, errors.New("websocket message exceeds read limit")
			}
			msgBuf = append(msgBuf, payload...)
			if fin {
				out := make([]byte, len(msgBuf))
				copy(out, msgBuf)
				return out, nil
			}
		default:
			w.sendClose(wsCloseProtocolError)
			return nil, fmt.Errorf("unsupported websocket opcode 0x%x", opcode)
		}
	}
}

func (w *acpWSConn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(w.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin = (hdr[0] & 0x80) != 0
	if (hdr[0] & 0x70) != 0 {
		w.sendClose(wsCloseProtocolError)
		return false, 0, nil, errors.New("non-zero RSV bits without negotiated extension")
	}
	opcode = hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	if !masked {
		// RFC 6455 Section 5.1: server MUST close connection upon receiving an unmasked client frame.
		w.sendClose(wsCloseProtocolError)
		return false, 0, nil, errors.New("client websocket frame must be masked")
	}

	isControl := opcode >= 0x8
	if isControl && !fin {
		w.sendClose(wsCloseProtocolError)
		return false, 0, nil, errors.New("fragmented websocket control frame")
	}

	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(w.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(w.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		if (ext[0] & 0x80) != 0 {
			w.sendClose(wsCloseProtocolError)
			return false, 0, nil, errors.New("invalid 64-bit frame length MSB")
		}
		length = binary.BigEndian.Uint64(ext[:])
	}

	if isControl && length > wsMaxControlPayload {
		w.sendClose(wsCloseProtocolError)
		return false, 0, nil, errors.New("control frame payload exceeds 125 bytes")
	}
	if w.readLimit > 0 && length > uint64(w.readLimit) {
		w.sendClose(wsCloseTooBig)
		return false, 0, nil, errors.New("websocket frame exceeds read limit")
	}

	var maskKey [4]byte
	if _, err := io.ReadFull(w.br, maskKey[:]); err != nil {
		return false, 0, nil, err
	}

	payload = make([]byte, int(length)) // #nosec G115 -- length bounded by readLimit (<= 4 MiB)
	if length > 0 {
		if _, err := io.ReadFull(w.br, payload); err != nil {
			return false, 0, nil, err
		}
		for i := range payload {
			payload[i] ^= maskKey[i&3]
		}
	}
	return fin, opcode, payload, nil
}

func (w *acpWSConn) sendJSON(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.sendText(raw)
}

func (w *acpWSConn) sendText(payload []byte) error {
	if w.writeLimit > 0 && int64(len(payload)) > w.writeLimit {
		return errors.New("websocket message exceeds write limit")
	}
	return w.writeFrame(wsOpcodeText, payload)
}

func (w *acpWSConn) sendClose(code uint16) {
	var body [2]byte
	binary.BigEndian.PutUint16(body[:], code)
	_ = w.writeFrame(wsOpcodeClose, body[:])
}

func (w *acpWSConn) writeFrame(opcode byte, payload []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.closed {
		return net.ErrClosed
	}

	var header [10]byte
	header[0] = 0x80 | (opcode & 0x0F)
	n := len(payload)
	var hdrLen int
	switch {
	case n < 126:
		header[1] = byte(n)
		hdrLen = 2
	case n <= 0xFFFF:
		header[1] = 126
		binary.BigEndian.PutUint16(header[2:4], uint16(n))
		hdrLen = 4
	default:
		header[1] = 127
		binary.BigEndian.PutUint64(header[2:10], uint64(n))
		hdrLen = 10
	}

	if _, err := w.conn.Write(header[:hdrLen]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (w *acpWSConn) Close() error {
	var closeErr error
	w.closeOnce.Do(func() {
		w.writeMu.Lock()
		w.closed = true
		w.writeMu.Unlock()
		closeErr = w.conn.Close()
	})
	return closeErr
}

// ---------------------------------------------------------------------------
// JSON-RPC 2.0 ACP helpers
// ---------------------------------------------------------------------------

func rpcResultFrame(reqID, result any) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"result":  result,
	}
}

func rpcErrorFrame(reqID any, code int, message string, data any) map[string]any {
	errObj := map[string]any{
		"code":    code,
		"message": message,
	}
	if data != nil {
		errObj["data"] = data
	}
	return map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"error":   errObj,
	}
}

func statusToRPCCode(status int) int {
	switch status {
	case http.StatusBadRequest:
		return -32602
	case http.StatusUnauthorized:
		return -32001
	case http.StatusForbidden:
		return -32003
	case http.StatusNotFound:
		return -32004
	case http.StatusConflict:
		return -32009
	default:
		return -32000
	}
}

func extractRPCParamSessionID(params map[string]any) string {
	return firstNonEmpty(asString(params["sessionId"]), asString(params["session_id"]))
}

func extractACPPromptText(params map[string]any) string {
	if raw, ok := params["prompt"]; ok {
		switch v := raw.(type) {
		case string:
			return strings.TrimSpace(v)
		case []any:
			var parts []string
			for _, item := range v {
				switch blk := item.(type) {
				case map[string]any:
					if txt := strings.TrimSpace(asString(blk["text"])); txt != "" {
						parts = append(parts, txt)
						continue
					}
					if res, ok := blk["resource"].(map[string]any); ok {
						if rtxt := strings.TrimSpace(asString(res["text"])); rtxt != "" {
							uri := strings.TrimSpace(asString(res["uri"]))
							if uri != "" {
								parts = append(parts, fmt.Sprintf("[resource %s]\n%s", uri, rtxt))
							} else {
								parts = append(parts, rtxt)
							}
						}
					}
				case string:
					if txt := strings.TrimSpace(blk); txt != "" {
						parts = append(parts, txt)
					}
				}
			}
			return strings.TrimSpace(strings.Join(parts, "\n"))
		}
	}
	return strings.TrimSpace(asString(params["text"]))
}

func negotiateACPProtocolVersion(raw any) int {
	if v, ok := parseIntAny(raw); ok && v >= 1 {
		if v <= acpSupportedProtocolVersion {
			return v
		}
	}
	return acpSupportedProtocolVersion
}

func canonicalRPCIDKey(v any) string {
	if v == nil {
		return ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

func isRemoteWorkspaceScheme(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(s, "git://") || strings.HasPrefix(s, "scratch://") || strings.HasPrefix(s, "files://")
}

func effectiveSessionCWD(s SessionDTO) string {
	if s.Metadata != nil {
		if local := strings.TrimSpace(asString(s.Metadata["local_workspace_path"])); local != "" {
			return local
		}
	}
	return "/workspace"
}

func effectiveSessionTitle(s SessionDTO) string {
	if s.Metadata != nil {
		if title := strings.TrimSpace(asString(s.Metadata["title"])); title != "" {
			return title
		}
	}
	return fmt.Sprintf("%s (%s)", s.Profile, s.WorkspaceURI)
}

func normalizeACPCWD(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || s == "/" {
		return s
	}
	return strings.TrimRight(s, "/")
}

func epochSecondsToRFC3339(epochSec float64) string {
	if epochSec <= 0 || math.IsNaN(epochSec) || math.IsInf(epochSec, 0) {
		return ""
	}
	sec, frac := math.Modf(epochSec)
	return time.Unix(int64(sec), int64(frac*1e9)).UTC().Format(time.RFC3339)
}

func encodeACPSessionListCursor(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte("offset:" + strconv.Itoa(offset)))
}

func decodeACPSessionListCursor(cursor string) (int, error) {
	clean := strings.TrimSpace(cursor)
	if clean == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(clean)
	if err != nil {
		return 0, err
	}
	numStr, ok := strings.CutPrefix(string(raw), "offset:")
	if !ok {
		return 0, errors.New("invalid cursor prefix")
	}
	n, err := strconv.Atoi(numStr)
	if err != nil || n < 0 {
		return 0, errors.New("invalid cursor offset")
	}
	return n, nil
}

func parseACPPermissionResponse(msg, reqParams map[string]any) (outcome, optionID, optionKind string, err error) {
	if msg["error"] != nil {
		return "cancelled", "", "", nil
	}
	resMap, ok := msg["result"].(map[string]any)
	if !ok || resMap == nil {
		return "", "", "", errors.New("permission response requires result object")
	}
	outcomeObj, ok := resMap["outcome"].(map[string]any)
	if !ok || outcomeObj == nil {
		return "", "", "", errors.New("permission response requires result.outcome object")
	}
	outcome = strings.ToLower(strings.TrimSpace(asString(outcomeObj["outcome"])))
	switch outcome {
	case "cancelled":
		return "cancelled", "", "", nil
	case "selected":
		optionID = firstNonEmpty(
			strings.TrimSpace(asString(outcomeObj["optionId"])),
			strings.TrimSpace(asString(outcomeObj["option_id"])),
		)
		if optionID == "" {
			return "", "", "", errors.New("permission response requires outcome.optionId when outcome is selected")
		}
		if opts, hasOpts := reqParams["options"].([]any); hasOpts && len(opts) > 0 {
			matched := false
			for _, item := range opts {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				candID := strings.TrimSpace(asString(m["optionId"]))
				candKind := strings.TrimSpace(asString(m["kind"]))
				if optionID == candID || (candKind != "" && optionID == candKind) {
					if candID != "" {
						optionID = candID
					}
					optionKind = candKind
					matched = true
					break
				}
			}
			if !matched {
				return "", "", "", fmt.Errorf("permission optionId %q was not advertised in request options", optionID)
			}
		}
		return "selected", optionID, optionKind, nil
	default:
		return "", "", "", fmt.Errorf("unsupported permission outcome %q (want selected or cancelled)", outcome)
	}
}

func extractACPPermissionToolInfo(reqParams map[string]any) (title, kind string, paths, scopes []string) {
	if reqParams == nil {
		return "", "", nil, nil
	}
	tc, _ := reqParams["toolCall"].(map[string]any)
	if tc == nil {
		tc, _ = reqParams["tool_call"].(map[string]any)
	}
	if tc == nil {
		return "", "", nil, nil
	}
	title = strings.TrimSpace(asString(tc["title"]))
	kind = strings.TrimSpace(asString(tc["kind"]))
	seenPath := map[string]struct{}{}
	addPath := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		if _, dup := seenPath[p]; dup {
			return
		}
		seenPath[p] = struct{}{}
		paths = append(paths, p)
	}
	if locs, ok := tc["locations"].([]any); ok {
		for _, item := range locs {
			if m, ok := item.(map[string]any); ok {
				addPath(asString(m["path"]))
			}
		}
	}
	if rawIn, ok := tc["rawInput"].(map[string]any); ok {
		addPath(asString(rawIn["path"]))
		addPath(asString(rawIn["file_path"]))
		addPath(asString(rawIn["filePath"]))
		if sc := strings.TrimSpace(asString(rawIn["external_scope"])); sc != "" {
			scopes = append(scopes, sc)
		}
	}
	return title, kind, paths, scopes
}

func parseRPCBindings(raw any) []filespolicy.BindingRequest {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]filespolicy.BindingRequest, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		br := filespolicy.BindingRequest{
			URI:       asString(m["uri"]),
			Mode:      asString(m["mode"]),
			MountPath: firstNonEmpty(asString(m["mount_path"]), asString(m["mountPath"])),
		}
		if mb, ok := parseIntAny(m["max_workspace_mb"]); ok && mb > 0 {
			br.MaxWorkspaceMB = &mb
		}
		out = append(out, br)
	}
	return out
}

func parseRPCForgeRepos(primary, fallback any) []ForgeRepoSpec {
	raw := primary
	if raw == nil {
		raw = fallback
	}
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]ForgeRepoSpec, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		repo := strings.TrimSpace(asString(m["repository"]))
		access := strings.TrimSpace(asString(m["access"]))
		if repo != "" {
			out = append(out, ForgeRepoSpec{Repository: repo, Access: access})
		}
	}
	return out
}

func normalizeForgeRepoSpecs(specs []ForgeRepoSpec) ([]ForgeRepoSpec, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	if len(specs) > 16 {
		return nil, errors.New("forge_repos exceeds maximum of 16 repositories")
	}
	seen := make(map[string]struct{}, len(specs))
	out := make([]ForgeRepoSpec, 0, len(specs))
	for _, s := range specs {
		repo := strings.TrimSpace(s.Repository)
		owner, name, ok := strings.Cut(repo, "/")
		if !ok || owner == "" || name == "" || strings.Contains(name, "/") || strings.Contains(repo, "..") || !isSafePathSegment(owner) || !isSafePathSegment(name) || strings.HasSuffix(strings.ToLower(name), ".git") {
			return nil, fmt.Errorf("invalid forge repository %q (want owner/repo)", s.Repository)
		}
		access := strings.ToLower(strings.TrimSpace(s.Access))
		if access == "" {
			access = "read"
		}
		if access != "read" && access != "write" {
			return nil, fmt.Errorf("invalid forge access %q for %s (want read or write)", s.Access, repo)
		}
		key := strings.ToLower(owner + "/" + name)
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate forge repository %q", repo)
		}
		seen[key] = struct{}{}
		out = append(out, ForgeRepoSpec{
			Repository: owner + "/" + name,
			Access:     access,
		})
	}
	return out, nil
}

func parseRPCToolRequests(params map[string]any) []map[string]any {
	raw := params["toolRequests"]
	if raw == nil {
		raw = params["tool_requests"]
	}
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(arr))
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
