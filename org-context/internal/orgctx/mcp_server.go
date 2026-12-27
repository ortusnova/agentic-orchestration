package orgctx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	MCPProtocolVersion     = "2025-06-18"
	ServerName             = "org-context"
	ServerVersion          = "0.1.0"
	DefaultRoutePath       = "/mcp/org-context"
	DefaultMaxRequestBytes = 1 << 20
	DefaultMaxRespBytes    = 65536
)

var spoofingArgKeys = []string{"tenant_id", "principal", "owner_principal", "groups", "allowed_groups"}

type badArgsError struct{ msg string }

func (e badArgsError) Error() string { return e.msg }

type forbiddenToolError struct{ msg string }

func (e forbiddenToolError) Error() string { return e.msg }

type docNotFoundError struct{ msg string }

func (e docNotFoundError) Error() string { return e.msg }

// ServerConfig configures MCPServer.
type ServerConfig struct {
	Store            ContextStore
	Embedder         Embedder
	Authenticator    *Authenticator
	Redactor         *SecretRedactor
	Tracer           *Tracer
	RoutePath        string
	MaxRequestBytes  int
	MaxResponseBytes int
	Logger           *slog.Logger
}

// MCPServer serves /healthz, /readyz, and permission-scoped MCP JSON-RPC 2.0.
type MCPServer struct {
	store            ContextStore
	embedder         Embedder
	auth             *Authenticator
	redactor         *SecretRedactor
	tracer           *Tracer
	routePath        string
	maxRequestBytes  int
	maxResponseBytes int
	logger           *slog.Logger
}

// NewMCPServer constructs an MCPServer.
func NewMCPServer(cfg ServerConfig) *MCPServer {
	routePath := strings.TrimRight(strings.TrimSpace(cfg.RoutePath), "/")
	if routePath == "" {
		routePath = DefaultRoutePath
	}
	maxReq := cfg.MaxRequestBytes
	if maxReq <= 0 {
		maxReq = DefaultMaxRequestBytes
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = DefaultMaxRespBytes
	}
	red := cfg.Redactor
	if red == nil {
		red = NewSecretRedactor()
	}
	if cfg.Authenticator != nil {
		red.AddSecretValues(cfg.Authenticator.Secrets()...)
	}
	if cfg.Tracer != nil {
		red.AddSecretValues(cfg.Tracer.Secrets()...)
	}
	return &MCPServer{
		store:            cfg.Store,
		embedder:         cfg.Embedder,
		auth:             cfg.Authenticator,
		redactor:         red,
		tracer:           cfg.Tracer,
		routePath:        routePath,
		maxRequestBytes:  maxReq,
		maxResponseBytes: maxResp,
		logger:           cfg.Logger,
	}
}

// Handler returns the http.Handler implementing /healthz, /readyz, and MCP.
func (s *MCPServer) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *MCPServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	cleanPath := strings.TrimRight(r.URL.Path, "/")
	if cleanPath == "" {
		cleanPath = "/"
	}

	if cleanPath == "/healthz" {
		s.handleHealthz(w, r)
		return
	}
	if cleanPath == "/readyz" {
		s.handleReadyz(w, r)
		return
	}
	if !s.matchesMCPPath(cleanPath) {
		writeJSONResp(w, http.StatusNotFound, map[string]any{"error": "not found"})
		return
	}

	reqCtx := r.Context()
	if tc, ok := ExtractTraceContext(r.Header); ok {
		reqCtx = WithTraceContext(reqCtx, tc)
	}

	// Fail-closed auth runs BEFORE HTTP verb checks.
	caller, err := s.auth.Authenticate(reqCtx, r)
	if err != nil {
		if ae, ok := errors.AsType[*AuthError](err); ok {
			if ae.HTTPStatus == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", `Bearer realm="org-context-mcp"`)
			}
			if ae.RetryAfter != "" {
				w.Header().Set("Retry-After", ae.RetryAfter)
			}
			writeRPCError(w, ae.HTTPStatus, nil, ae.RPCCode, s.redactor.ScrubText(ae.Message), nil)
			return
		}
		w.Header().Set("WWW-Authenticate", `Bearer realm="org-context-mcp"`)
		writeRPCError(w, http.StatusUnauthorized, nil, -32001, "authentication required", nil)
		return
	}

	switch r.Method {
	case http.MethodPut, http.MethodPatch, http.MethodDelete:
		writeRPCError(w, http.StatusForbidden, nil, -32003, "mutating HTTP methods are forbidden on read-only org-context MCP", map[string]any{
			"http_status": http.StatusForbidden,
			"code":        "mutating_verb_forbidden",
		})
		return
	case http.MethodPost:
		// proceed
	default:
		w.Header().Set("Allow", "POST")
		writeRPCError(w, http.StatusMethodNotAllowed, nil, -32600, "only POST is supported for MCP JSON-RPC", nil)
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, int64(s.maxRequestBytes)+1))
	if err != nil {
		writeRPCError(w, http.StatusBadRequest, nil, -32700, "failed to read request body", nil)
		return
	}
	if len(raw) > s.maxRequestBytes {
		writeRPCError(w, http.StatusRequestEntityTooLarge, nil, -32600, "request body exceeds max_request_bytes", nil)
		return
	}
	if !utf8.Valid(raw) {
		writeRPCError(w, http.StatusOK, nil, -32700, "parse error", nil)
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeRPCError(w, http.StatusOK, nil, -32700, "parse error", nil)
		return
	}
	if trimmed[0] == '[' {
		writeRPCError(w, http.StatusOK, nil, -32600, "batch JSON-RPC requests are not supported", nil)
		return
	}

	var envelope map[string]any
	if err := json.Unmarshal(trimmed, &envelope); err != nil || envelope == nil {
		writeRPCError(w, http.StatusOK, nil, -32700, "parse error", nil)
		return
	}

	rpcVer, _ := envelope["jsonrpc"].(string)
	method, _ := envelope["method"].(string)
	rawID, hasID := envelope["id"]
	if hasID && rawID != nil {
		switch rawID.(type) {
		case string, float64:
			// valid JSON-RPC id
		default:
			writeRPCError(w, http.StatusOK, nil, -32600, "invalid JSON-RPC id", nil)
			return
		}
	}
	if rpcVer != "2.0" || strings.TrimSpace(method) == "" {
		writeRPCError(w, http.StatusOK, rawID, -32600, "invalid JSON-RPC 2.0 request", nil)
		return
	}
	isNotification := !hasID || rawID == nil

	if method == "notifications/initialized" || method == "notifications/cancelled" {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch method {
	case "initialize":
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeRPCResult(w, rawID, map[string]any{
			"protocolVersion": MCPProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": ServerName, "version": ServerVersion},
			"instructions":    "Read-only permission-scoped organizational knowledge retrieval via pgvector + FTS hybrid search.",
		})
	case "ping":
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeRPCResult(w, rawID, map[string]any{})
	case "tools/list":
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeRPCResult(w, rawID, map[string]any{"tools": toolDefinitions()})
	case "tools/call":
		s.handleToolsCall(w, reqCtx, rawID, isNotification, envelope["params"], caller)
	default:
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		writeRPCError(w, http.StatusOK, rawID, -32601, fmt.Sprintf("unknown method %q", method), nil)
	}
}

func (s *MCPServer) matchesMCPPath(cleanPath string) bool {
	return cleanPath == s.routePath || cleanPath == s.routePath+"/mcp" || cleanPath == "/mcp" || cleanPath == "/"
}

func (s *MCPServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"server":  ServerName,
		"version": ServerVersion,
	})
}

func (s *MCPServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.store == nil {
		writeJSONResp(w, http.StatusServiceUnavailable, map[string]any{"status": "unavailable", "error": "store not initialized"})
		return
	}
	if _, err := s.store.AppliedMigrations(r.Context()); err != nil {
		writeJSONResp(w, http.StatusServiceUnavailable, map[string]any{
			"status": "unavailable",
			"error":  s.redactor.ScrubText(err.Error()),
		})
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSONResp(w, http.StatusOK, map[string]any{
		"status":  "ready",
		"backend": s.store.Backend(),
	})
}

func (s *MCPServer) handleToolsCall(w http.ResponseWriter, ctx context.Context, rawID any, isNotification bool, rawParams any, caller AuthenticatedCaller) {
	params, ok := rawParams.(map[string]any)
	if !ok {
		writeRPCError(w, http.StatusOK, rawID, -32602, "params must be an object", nil)
		return
	}
	toolName, _ := params["name"].(string)
	if strings.TrimSpace(toolName) == "" {
		writeRPCError(w, http.StatusOK, rawID, -32602, "missing tool name", nil)
		return
	}
	args, _ := params["arguments"].(map[string]any)
	if args == nil {
		args = map[string]any{}
	}

	result, err := s.dispatchTool(ctx, toolName, args, caller)
	if err != nil {
		if bad, ok := errors.AsType[badArgsError](err); ok {
			if isNotification {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			writeRPCError(w, http.StatusOK, rawID, -32602, s.redactor.ScrubText(bad.Error()), nil)
			return
		}
		if forb, ok := errors.AsType[forbiddenToolError](err); ok {
			writeRPCError(w, http.StatusForbidden, rawID, -32003, s.redactor.ScrubText(forb.Error()), map[string]any{
				"http_status": http.StatusForbidden,
				"code":        "forbidden",
			})
			return
		}
		if nf, ok := errors.AsType[docNotFoundError](err); ok {
			if isNotification {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			writeRPCError(w, http.StatusNotFound, rawID, -32004, s.redactor.ScrubText(nf.Error()), map[string]any{
				"http_status": http.StatusNotFound,
				"code":        "not_found",
			})
			return
		}
		if isNotification {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		errText := s.redactor.FormatBoundedJSON(map[string]any{"error": err.Error()}, s.maxResponseBytes)
		writeRPCResult(w, rawID, map[string]any{
			"content": []map[string]any{{"type": "text", "text": errText}},
			"isError": true,
		})
		return
	}

	if isNotification {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	text := s.redactor.FormatBoundedJSON(result, s.maxResponseBytes)
	writeRPCResult(w, rawID, map[string]any{
		"content": []map[string]any{{"type": "text", "text": text}},
	})
}

func spanNameForTool(toolName string) string {
	switch toolName {
	case "search_org_context":
		return "search_context"
	default:
		return toolName
	}
}

func (s *MCPServer) dispatchTool(ctx context.Context, name string, args map[string]any, caller AuthenticatedCaller) (any, error) {
	corr := CorrelationAttrs{
		TenantID:     caller.TenantID,
		WorkstreamID: caller.WorkstreamID,
		JobID:        caller.JobID,
	}
	ctx = WithCorrelation(ctx, corr)
	spanAttrs := map[string]string{
		"mcp.tool":  name,
		"auth.kind": caller.AuthKind,
	}
	spanCtx, span := s.tracer.StartSpan(ctx, spanNameForTool(name), SpanKindServer, spanAttrs)
	defer span.End()

	for _, k := range spoofingArgKeys {
		if _, exists := args[k]; exists {
			err := forbiddenToolError{msg: fmt.Sprintf("caller-supplied %q argument is forbidden", k)}
			span.SetError(errors.New(s.redactor.ScrubText(err.Error())))
			return nil, err
		}
	}
	var (
		res any
		err error
	)
	switch name {
	case "search_org_context":
		res, err = s.toolSearch(spanCtx, args, caller)
	case "get_context_doc":
		res, err = s.toolGetDoc(spanCtx, args, caller)
	case "list_context_sources":
		res, err = s.toolListSources(spanCtx, args, caller)
	default:
		err = badArgsError{msg: fmt.Sprintf("unknown tool %q", name)}
	}
	if err != nil {
		span.SetError(errors.New(s.redactor.ScrubText(err.Error())))
		return nil, err
	}
	return res, nil
}

func effectiveACL(caller AuthenticatedCaller, args map[string]any) (CallerACL, error) {
	acl := caller.ACL
	rawScope := strings.TrimSpace(strArg(args, "acl_scope"))
	if rawScope == "" {
		rawScope = strings.TrimSpace(strArg(args, "scope"))
	}
	rawWS := strings.TrimSpace(strArg(args, "workstream_id"))
	rawNS := strings.TrimSpace(strArg(args, "namespace"))
	rawSpace := strings.TrimSpace(strArg(args, "space_id"))

	if rawWS != "" {
		wsID, err := ValidateWorkstreamID(rawWS)
		if err != nil {
			return CallerACL{}, badArgsError{msg: err.Error()}
		}
		wsScope := WorkstreamPrefix + wsID
		if rawScope != "" && rawScope != wsScope {
			return CallerACL{}, badArgsError{msg: "conflicting acl_scope and workstream_id arguments"}
		}
		rawScope = wsScope
	}

	if rawScope != "" {
		validScope, err := ValidateACLScope(rawScope)
		if err != nil {
			return CallerACL{}, badArgsError{msg: err.Error()}
		}
		if validScope == ScopeOperatorPrivate && !caller.IsOperator {
			return CallerACL{}, forbiddenToolError{msg: "operator-private scope requires operator authorization"}
		}
		if spID, ok := strings.CutPrefix(validScope, SpacePrefix); ok {
			if rawSpace != "" && rawSpace != spID {
				return CallerACL{}, badArgsError{msg: "conflicting acl_scope and space_id arguments"}
			}
			rawSpace = spID
		} else {
			if !slices.Contains(caller.ACL.Scopes, validScope) {
				return CallerACL{}, forbiddenToolError{msg: fmt.Sprintf("scope %q is outside caller permissions", validScope)}
			}
			acl.Scopes = []string{validScope}
			// Narrowing to a non-space scope strips space identity so space rows cannot widen results.
			acl.Principal = ""
			acl.Groups = []string{}
			acl.SpaceIDs = nil
		}
	}

	if rawSpace != "" {
		spID, err := ValidateSpaceID(rawSpace)
		if err != nil {
			return CallerACL{}, badArgsError{msg: err.Error()}
		}
		if !acl.HasSpaceIdentity() {
			return CallerACL{}, forbiddenToolError{msg: "caller has no space identity for space_id access"}
		}
		acl.SpaceIDs = []string{spID}
		acl.Scopes = nil
	}

	if rawNS != "" {
		validNS, err := ValidateNamespace(rawNS)
		if err != nil {
			return CallerACL{}, badArgsError{msg: err.Error()}
		}
		if acl.Namespaces != nil && !slices.Contains(acl.Namespaces, validNS) {
			return CallerACL{}, forbiddenToolError{msg: fmt.Sprintf("namespace %q is outside caller permissions", validNS)}
		}
		acl.Namespaces = []string{validNS}
	}

	return acl, nil
}

func (s *MCPServer) toolSearch(ctx context.Context, args map[string]any, caller AuthenticatedCaller) (any, error) {
	query := strings.TrimSpace(strArg(args, "query"))
	if query == "" {
		return nil, badArgsError{msg: "query must be a non-empty string"}
	}
	acl, err := effectiveACL(caller, args)
	if err != nil {
		return nil, err
	}
	limit := clampInt(intArg(args, "limit", 10), 1, 50)
	sourceIDs := strSliceArg(args, "source_ids")

	hits, err := HybridSearch(ctx, s.store, s.embedder, query, acl, sourceIDs, limit, SearchOptions{}, s.logger)
	if err != nil {
		return nil, err
	}

	outHits := make([]map[string]any, 0, len(hits))
	for _, h := range hits {
		var vecScore any
		if h.VectorScore != nil {
			vecScore = RoundScore(*h.VectorScore)
		}
		var ftsScore any
		if h.FTSScore != nil {
			ftsScore = RoundScore(*h.FTSScore)
		}
		relPath, _ := h.Chunk.Metadata["path"].(string)
		if relPath == "" {
			relPath = h.DocumentExternal
		}
		heading, _ := h.Chunk.Metadata["heading"].(string)
		docType, _ := h.Chunk.Metadata["doc_type"].(string)
		outHits = append(outHits, map[string]any{
			"tenant_id":       h.Chunk.TenantID,
			"doc_id":          h.Chunk.DocumentID,
			"chunk_id":        h.Chunk.ID,
			"source_id":       h.Chunk.SourceID,
			"chunk_index":     h.Chunk.ChunkIndex,
			"title":           h.DocumentTitle,
			"uri":             h.DocumentURI,
			"path":            relPath,
			"heading":         heading,
			"doc_type":        docType,
			"acl_scope":       h.Chunk.ACLScope,
			"namespace":       h.Chunk.Namespace,
			"space_id":        h.Chunk.SpaceID,
			"owner_principal": h.Chunk.OwnerPrincipal,
			"allowed_groups":  NonNilStrings(h.Chunk.AllowedGroups),
			"excerpt":         h.Chunk.Content,
			"rrf_score":       RoundScore(h.RRFScore),
			"vector_score":    vecScore,
			"fts_score":       ftsScore,
			"metadata":        CloneMap(h.Chunk.Metadata),
		})
	}
	return map[string]any{
		"query":    query,
		"hits":     outHits,
		"returned": len(outHits),
		"scopes":   NonNilStrings(acl.Scopes),
	}, nil
}

func (s *MCPServer) toolGetDoc(ctx context.Context, args map[string]any, caller AuthenticatedCaller) (any, error) {
	acl, err := effectiveACL(caller, args)
	if err != nil {
		return nil, err
	}
	docID := strings.TrimSpace(strArg(args, "doc_id"))
	if docID == "" {
		docID = strings.TrimSpace(strArg(args, "document_id"))
	}
	sourceID := strings.TrimSpace(strArg(args, "source_id"))
	relPath := strings.TrimSpace(strArg(args, "path"))

	var doc *ContextDocument
	switch {
	case docID != "":
		doc, err = s.store.GetDocument(ctx, docID, acl)
	case sourceID != "" && relPath != "":
		doc, err = s.store.GetDocumentByPath(ctx, sourceID, relPath, acl)
	default:
		return nil, badArgsError{msg: "provide doc_id or both source_id and path"}
	}
	if err != nil {
		return nil, err
	}
	if doc == nil {
		return nil, docNotFoundError{msg: "document not found or outside caller ACL"}
	}

	maxChunks := clampInt(intArg(args, "max_chunks", 50), 1, 200)
	chunks, err := s.store.GetDocumentChunks(ctx, doc.ID, acl, maxChunks)
	if err != nil {
		return nil, err
	}

	var parts []string
	outChunks := make([]map[string]any, 0, len(chunks))
	for _, ch := range chunks {
		parts = append(parts, ch.Content)
		heading, _ := ch.Metadata["heading"].(string)
		outChunks = append(outChunks, map[string]any{
			"chunk_id":    ch.ID,
			"chunk_index": ch.ChunkIndex,
			"heading":     heading,
			"start_line":  intFromAny(ch.Metadata["start_line"]),
			"end_line":    intFromAny(ch.Metadata["end_line"]),
			"content":     ch.Content,
		})
	}
	sourceName := doc.SourceID
	if src, serr := s.store.GetSource(ctx, doc.SourceID, acl); serr == nil && src != nil && src.Name != "" {
		sourceName = src.Name
	}

	return map[string]any{
		"tenant_id":       doc.TenantID,
		"doc_id":          doc.ID,
		"source_id":       doc.SourceID,
		"source_name":     sourceName,
		"path":            doc.ExternalID,
		"title":           doc.Title,
		"uri":             doc.URI,
		"content_hash":    doc.ContentHash,
		"acl_scope":       doc.ACLScope,
		"namespace":       doc.Namespace,
		"space_id":        doc.SpaceID,
		"owner_principal": doc.OwnerPrincipal,
		"allowed_groups":  NonNilStrings(doc.AllowedGroups),
		"metadata":        CloneMap(doc.Metadata),
		"content":         strings.Join(parts, "\n\n"),
		"chunks":          outChunks,
		"chunk_count":     len(outChunks),
	}, nil
}

func (s *MCPServer) toolListSources(ctx context.Context, args map[string]any, caller AuthenticatedCaller) (any, error) {
	acl, err := effectiveACL(caller, args)
	if err != nil {
		return nil, err
	}
	sourceType := strings.TrimSpace(strArg(args, "source_type"))
	limit := clampInt(intArg(args, "limit", 50), 1, 200)

	sources, total, err := s.store.ListSources(ctx, acl, sourceType, limit)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(sources))
	for _, src := range sources {
		out = append(out, map[string]any{
			"tenant_id":       src.TenantID,
			"id":              src.ID,
			"name":            src.Name,
			"source_type":     src.SourceType,
			"uri":             src.URI,
			"acl_scope":       src.ACLScope,
			"namespace":       src.Namespace,
			"space_id":        src.SpaceID,
			"owner_principal": src.OwnerPrincipal,
			"allowed_groups":  NonNilStrings(src.AllowedGroups),
			"metadata":        CloneMap(src.Metadata),
			"updated_at":      src.UpdatedAt.UTC().Format("2006-01-02T15:04:05Z07:00"),
		})
	}
	return map[string]any{
		"sources":  out,
		"returned": len(out),
		"total":    total,
		"caller": map[string]any{
			"tenant_id": acl.TenantID,
			"subject":   caller.Subject,
			"auth_kind": caller.AuthKind,
			"scopes":    NonNilStrings(acl.Scopes),
			"principal": acl.Principal,
			"groups":    NonNilStrings(acl.Groups),
		},
	}, nil
}

func toolDefinitions() []map[string]any {
	roAnnotations := map[string]any{
		"readOnlyHint":    true,
		"destructiveHint": false,
		"idempotentHint":  true,
		"openWorldHint":   false,
	}
	return []map[string]any{
		{
			"name":        "search_org_context",
			"description": "Search indexed organizational knowledge with hybrid pgvector + full-text RRF ranking under caller ACL.",
			"annotations": roAnnotations,
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query":         map[string]any{"type": "string"},
					"source_ids":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"acl_scope":     map[string]any{"type": "string"},
					"workstream_id": map[string]any{"type": "string"},
					"namespace":     map[string]any{"type": "string"},
					"space_id":      map[string]any{"type": "string"},
					"limit":         map[string]any{"type": "integer", "minimum": 1, "maximum": 50},
				},
				"required": []string{"query"},
			},
		},
		{
			"name":        "get_context_doc",
			"description": "Retrieve an indexed document and its chunks by doc_id or (source_id, path) under caller ACL.",
			"annotations": roAnnotations,
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"doc_id":        map[string]any{"type": "string"},
					"document_id":   map[string]any{"type": "string"},
					"source_id":     map[string]any{"type": "string"},
					"path":          map[string]any{"type": "string"},
					"max_chunks":    map[string]any{"type": "integer", "minimum": 1, "maximum": 200},
					"acl_scope":     map[string]any{"type": "string"},
					"workstream_id": map[string]any{"type": "string"},
					"namespace":     map[string]any{"type": "string"},
					"space_id":      map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "list_context_sources",
			"description": "List indexed organizational knowledge sources visible to the caller ACL.",
			"annotations": roAnnotations,
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"source_type": map[string]any{"type": "string"},
					"namespace":   map[string]any{"type": "string"},
					"space_id":    map[string]any{"type": "string"},
					"limit":       map[string]any{"type": "integer", "minimum": 1, "maximum": 200},
				},
			},
		},
	}
}

func writeJSONResp(w http.ResponseWriter, status int, payload any) {
	b, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func writeRPCResult(w http.ResponseWriter, id, result any) {
	writeJSONResp(w, http.StatusOK, map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func writeRPCError(w http.ResponseWriter, status int, id any, code int, message string, data map[string]any) {
	errObj := map[string]any{
		"code":    code,
		"message": message,
	}
	if len(data) > 0 {
		errObj["data"] = data
	}
	writeJSONResp(w, status, map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   errObj,
	})
}

func strArg(args map[string]any, key string) string {
	v, _ := args[key].(string)
	return v
}

func intArg(args map[string]any, key string, def int) int {
	switch v := args[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	default:
		return def
	}
}

func strSliceArg(args map[string]any, key string) []string {
	raw, ok := args[key].([]any)
	if !ok {
		return nil
	}
	var out []string
	for _, item := range raw {
		if s, ok := item.(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
	}
	return out
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
