package acpgateway

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	defaultPiMaxConcurrent = 64
	defaultPiMaxToolSteps  = 24
	maxPiResponseBytes     = 8 << 20
	maxPiRPCLineBytes      = 8 << 20

	piProtocolOpenAIChat      = "openai-chat"
	piProtocolAnthropic       = "anthropic-messages"
	piProtocolOpenAIResponses = "openai-responses"
)

// PiHTTPDriver implements [ACPAgentDriver] for the lean multiplexed `pi-http`
// adapter. Host fs/bash tools are always disabled; strictly `sandboxmcp` plus
// session-scoped MCPs are attached via the gateway's loopback relay; and all
// LLM inference is routed exclusively through `cp-egress`.
//
// When AgentConfig.Binary is set (e.g., `/usr/local/bin/pi` installed in
// acp-gateway.Dockerfile), PiHTTPDriver launches the pinned `pi` CLI in
// headless RPC mode (`--mode rpc --no-tools --no-session`) bridged to ACP.
// When AgentConfig.Binary is empty, PiHTTPDriver runs the lean in-process
// multiplexed HTTP/MCP agent loop directly over a shared HTTP transport pool.
type piHTTPRuntimeKey struct {
	tenantID  string
	agentName string
	egressURL string
}

type PiHTTPDriver struct {
	mu       sync.Mutex
	runtimes map[piHTTPRuntimeKey]*piHTTPMultiplexRuntime
}

// NewPiHTTPDriver constructs a multiplexed pi-http driver.
func NewPiHTTPDriver() *PiHTTPDriver {
	return &PiHTTPDriver{
		runtimes: make(map[piHTTPRuntimeKey]*piHTTPMultiplexRuntime),
	}
}

// Name returns "pi-http".
func (d *PiHTTPDriver) Name() string { return DriverNamePiHTTP }

// ValidateAgent validates pi-http agent configuration.
func (d *PiHTTPDriver) ValidateAgent(cfg AgentConfig) error {
	if err := validateCLIAgentBinaryAndArgs(cfg); err != nil {
		return err
	}
	if cfg.Protocol != "" {
		switch cfg.Protocol {
		case piProtocolOpenAIChat, piProtocolAnthropic, piProtocolOpenAIResponses:
		default:
			return fmt.Errorf("agent %q: unsupported pi-http protocol %q (want %q, %q, or %q)",
				cfg.Name, cfg.Protocol, piProtocolOpenAIChat, piProtocolAnthropic, piProtocolOpenAIResponses)
		}
	}
	return nil
}

// Start opens a multiplexed pi-http session handle.
func (d *PiHTTPDriver) Start(ctx context.Context, opts DriverStartOptions) (ACPAgentSession, error) {
	egressURL := strings.TrimRight(strings.TrimSpace(opts.EgressURL), "/")
	if egressURL == "" {
		egressURL = strings.TrimRight(strings.TrimSpace(opts.Agent.EgressURL), "/")
	}
	if egressURL == "" {
		return nil, fmt.Errorf("pi-http agent %q: cp-egress URL is required (set egress_url or -egress-url)", opts.Agent.Name)
	}
	if strings.TrimSpace(opts.Agent.Binary) != "" {
		return startPiSubprocessSession(opts, egressURL), nil
	}
	tenantID := cmp.Or(strings.TrimSpace(opts.Principal.TenantID), strings.TrimSpace(TenantIDFromContext(ctx)))
	rt := d.runtimeFor(tenantID, opts.Agent, egressURL, opts.EgressHTTPClient)
	return rt.openHandle(opts, egressURL)
}

func (d *PiHTTPDriver) runtimeFor(tenantID string, agent AgentConfig, egressURL string, customClient *http.Client) *piHTTPMultiplexRuntime {
	key := piHTTPRuntimeKey{
		tenantID:  strings.TrimSpace(tenantID),
		agentName: agent.Name,
		egressURL: egressURL,
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if rt, ok := d.runtimes[key]; ok {
		return rt
	}
	maxConc := agent.MaxConcurrentSessions
	if maxConc <= 0 {
		maxConc = defaultPiMaxConcurrent
	}
	client := customClient
	if client == nil {
		tr := &http.Transport{
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       60 * time.Second,
			ResponseHeaderTimeout: 3 * time.Minute,
		}
		client = &http.Client{Transport: tr}
	}
	rt := &piHTTPMultiplexRuntime{
		agentName: agent.Name,
		egressURL: egressURL,
		protocol:  cmp.Or(agent.Protocol, piProtocolOpenAIChat),
		client:    client,
		sem:       make(chan struct{}, maxConc),
	}
	d.runtimes[key] = rt
	return rt
}

// piHTTPMultiplexRuntime is the shared multiplexed transport and concurrency
// limiter serving concurrent pi-http sessions for one provider backend.
type piHTTPMultiplexRuntime struct {
	agentName string
	egressURL string
	protocol  string
	client    *http.Client
	sem       chan struct{}

	activeCount atomic.Int64
}

func (rt *piHTTPMultiplexRuntime) openHandle(opts DriverStartOptions, egressURL string) (*piHTTPSession, error) {
	select {
	case rt.sem <- struct{}{}:
	default:
		return nil, fmt.Errorf("%w: pi-http concurrency limit reached for %s", acpclient.ErrQuotaExceeded, rt.agentName)
	}
	rt.activeCount.Add(1)

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &piHTTPSession{
		rt:        rt,
		opts:      opts,
		egressURL: egressURL,
		protocol:  cmp.Or(opts.Agent.Protocol, rt.protocol, piProtocolOpenAIChat),
		model:     opts.Model,
		logger:    logger,
		sessions:  make(map[string]*piSessionState),
		mcpHTTP: httpx.NewOutboundClient(httpx.OutboundPolicy{
			AllowLoopback:       true,
			AllowedHosts:        []string{"127.0.0.1", "localhost", "::1"},
			RequireAllowedHosts: true,
			RedirectMode:        httpx.RedirectReject,
			Timeout:             2 * time.Minute,
		}),
		releaseSlot: func() { rt.activeCount.Add(-1); <-rt.sem },
	}, nil
}

type piMCPTool struct {
	QualifiedName string
	ServerName    string
	ServerURL     string
	ToolName      string
	Description   string
	InputSchema   json.RawMessage
}

type piChatMessage struct {
	Role       string             `json:"role"`
	Content    any                `json:"content,omitempty"`
	ToolCalls  []piOpenAIToolCall `json:"tool_calls,omitempty"`
	ToolCallID string             `json:"tool_call_id,omitempty"`
	Name       string             `json:"name,omitempty"`
}

type piOpenAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type piSessionState struct {
	id           string
	model        string
	systemPrompt string
	servers      []acpclient.MCPServer
	tools        map[string]piMCPTool
	toolList     []piMCPTool
	history      []piChatMessage

	mu         sync.Mutex
	cancelTurn context.CancelFunc
	closed     bool
}

// piHTTPSession implements [ACPAgentSession] using the lean multiplexed
// pi-http agent loop with zero host tools, strictly sandboxmcp + session-scoped
// MCPs attached, and all inference routed via cp-egress.
type piHTTPSession struct {
	rt          *piHTTPMultiplexRuntime
	opts        DriverStartOptions
	egressURL   string
	protocol    string
	model       string
	logger      *slog.Logger
	mcpHTTP     *http.Client
	releaseSlot func()

	mu       sync.Mutex
	sessions map[string]*piSessionState
	closed   bool

	deniedRequests  atomic.Int64
	allowedRequests atomic.Int64
	closeOnce       sync.Once
}

func (s *piHTTPSession) Initialize(_ context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion: 1,
		AgentInfo: acpclient.AgentInfo{
			Name:    "pi-http",
			Version: "1",
		},
		AgentCapabilities: acpclient.AgentCapabilities{
			LoadSession: false,
			MCPCapabilities: acpclient.MCPCapabilities{
				HTTP: true,
				SSE:  false,
			},
			Meta: &acpclient.AgentMeta{
				Antigravity: &acpclient.AntigravityCapabilities{
					SystemPrompt: acpclient.AntigravitySystemPromptCapability{Append: true},
				},
			},
		},
	}, nil
}

func (s *piHTTPSession) NewSession(ctx context.Context, opts acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	sid := "pi-sess-" + hex.EncodeToString(rnd[:])

	// Discover tools strictly from attached MCP servers (sandbox + session MCPs).
	// ZERO host fs/bash tools are ever exposed.
	toolsByName := make(map[string]piMCPTool)
	var toolList []piMCPTool
	for _, srv := range opts.MCPServers {
		if srv.Name == "" || srv.URL == "" {
			continue
		}
		discovered, err := s.discoverMCPTools(ctx, srv)
		if err != nil {
			s.logger.Warn("pi-http: mcp tools/list failed",
				slog.String("server", srv.Name),
				slog.String("error", acpclient.RedactSecrets(err.Error())),
			)
			continue
		}
		for _, t := range discovered {
			if srv.Name == SandboxMCPName && !IsKnownSandboxTool(t.ToolName) {
				continue
			}
			toolsByName[t.QualifiedName] = t
			toolList = append(toolList, t)
		}
	}

	sysPrompt := opts.SystemPromptAppend
	if sysPrompt == "" {
		sysPrompt = WorkspaceSystemPromptAppend(opts.MCPServers)
	}

	st := &piSessionState{
		id:           sid,
		model:        s.model,
		systemPrompt: sysPrompt,
		servers:      slices.Clone(opts.MCPServers),
		tools:        toolsByName,
		toolList:     toolList,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return acpclient.SessionInfo{}, fmt.Errorf("%w: pi-http session closed", acpclient.ErrProcess)
	}
	s.sessions[sid] = st
	s.mu.Unlock()

	availModels := make([]acpclient.ModelInfo, 0, len(s.opts.Agent.Models))
	for _, m := range s.opts.Agent.Models {
		availModels = append(availModels, acpclient.ModelInfo{ModelID: m, Name: m})
	}
	var models *acpclient.SessionModels
	if s.model != "" || len(availModels) > 0 {
		models = &acpclient.SessionModels{
			CurrentModelID:  s.model,
			AvailableModels: availModels,
		}
	}
	return acpclient.SessionInfo{
		SessionID: sid,
		Models:    models,
	}, nil
}

func (s *piHTTPSession) SetModel(_ context.Context, sessionID, modelID string) error {
	s.mu.Lock()
	st := s.sessions[sessionID]
	s.mu.Unlock()
	if st == nil {
		return fmt.Errorf("pi-http: unknown session %q", sessionID)
	}
	st.mu.Lock()
	st.model = modelID
	st.mu.Unlock()
	return nil
}

func (s *piHTTPSession) SetConfigOption(ctx context.Context, sessionID, configID, value string) ([]acpclient.ConfigOption, error) {
	if configID == "model" {
		if err := s.SetModel(ctx, sessionID, value); err != nil {
			return nil, err
		}
	}
	return []acpclient.ConfigOption{{ID: configID, Category: configID, CurrentValue: value}}, nil
}

func (s *piHTTPSession) StartPrompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	s.mu.Lock()
	st := s.sessions[req.SessionID]
	s.mu.Unlock()
	if st == nil {
		return nil, fmt.Errorf("pi-http: unknown session %q", req.SessionID)
	}

	promptText := flattenPromptBlocks(req)
	if promptText == "" {
		return nil, errors.New("pi-http: prompt text is required")
	}

	turnCtx, cancel := context.WithCancel(ctx)
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		cancel()
		return nil, fmt.Errorf("%w: session closed", acpclient.ErrProcess)
	}
	if st.cancelTurn != nil {
		st.mu.Unlock()
		cancel()
		return nil, fmt.Errorf("%w: prompt already in progress", acpclient.ErrProcess)
	}
	st.cancelTurn = cancel
	st.history = append(st.history, piChatMessage{Role: "user", Content: promptText})
	st.mu.Unlock()

	done := make(chan acpclient.PromptOutcome, 1)
	go func() {
		var (
			res acpclient.PromptResult
			err error
		)
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("pi-http: panic recovered in prompt loop",
					slog.String("session_id", req.SessionID),
					slog.Any("panic", rec),
				)
				res = acpclient.PromptResult{}
				err = fmt.Errorf("%w: internal panic in prompt loop", acpclient.ErrProcess)
			}
			cancel()
			st.mu.Lock()
			st.cancelTurn = nil
			st.mu.Unlock()
			done <- acpclient.PromptOutcome{Result: res, Err: err}
		}()
		res, err = s.runToolLoop(turnCtx, st, onUpdate)
	}()
	return done, nil
}

func (s *piHTTPSession) Prompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	done, err := s.StartPrompt(ctx, req, onUpdate)
	if err != nil {
		return acpclient.PromptResult{}, err
	}
	out := <-done
	return out.Result, out.Err
}

func (s *piHTTPSession) Cancel(sessionID string) error {
	s.mu.Lock()
	st := s.sessions[sessionID]
	s.mu.Unlock()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	if st.cancelTurn != nil {
		st.cancelTurn()
	}
	st.mu.Unlock()
	return nil
}

func (s *piHTTPSession) CloseSession(_ context.Context, sessionID string) error {
	s.mu.Lock()
	st := s.sessions[sessionID]
	delete(s.sessions, sessionID)
	s.mu.Unlock()
	if st != nil {
		st.mu.Lock()
		st.closed = true
		if st.cancelTurn != nil {
			st.cancelTurn()
		}
		st.mu.Unlock()
	}
	return nil
}

func (s *piHTTPSession) PID() int               { return 0 }
func (s *piHTTPSession) DeniedRequests() int64  { return s.deniedRequests.Load() }
func (s *piHTTPSession) AllowedRequests() int64 { return s.allowedRequests.Load() }

func (s *piHTTPSession) Close() error { return s.Stop() }

func (s *piHTTPSession) Stop() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		for id, st := range s.sessions {
			st.mu.Lock()
			st.closed = true
			if st.cancelTurn != nil {
				st.cancelTurn()
			}
			st.mu.Unlock()
			delete(s.sessions, id)
		}
		s.mu.Unlock()
		if s.releaseSlot != nil {
			s.releaseSlot()
		}
	})
	return nil
}

func (s *piHTTPSession) runToolLoop(ctx context.Context, st *piSessionState, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	if onUpdate == nil {
		onUpdate = s.opts.OnUpdate
	}
	var totalIn, totalOut, totalCacheRead, totalCacheWrite int64

	for step := range defaultPiMaxToolSteps {
		if err := ctx.Err(); err != nil {
			return acpclient.PromptResult{StopReason: "cancelled"}, err
		}

		st.mu.Lock()
		model := cmp.Or(st.model, s.model)
		sysPrompt := st.systemPrompt
		msgs := slices.Clone(st.history)
		tools := slices.Clone(st.toolList)
		st.mu.Unlock()

		onDelta := func(delta string) {
			if delta != "" {
				emitPiMessageUpdate(st.id, delta, 0, 0, 0, 0, onUpdate)
			}
		}
		resp, err := s.callEgress(ctx, model, sysPrompt, msgs, tools, onDelta)
		if err != nil {
			return acpclient.PromptResult{}, err
		}

		totalIn += resp.InputTokens
		totalOut += resp.OutputTokens
		totalCacheRead += resp.CacheReadTokens
		totalCacheWrite += resp.CacheWriteTokens

		assistantMsg := piChatMessage{
			Role:      "assistant",
			Content:   resp.Text,
			ToolCalls: resp.ToolCalls,
		}
		st.mu.Lock()
		st.history = append(st.history, assistantMsg)
		st.mu.Unlock()

		if resp.StreamedText {
			if totalIn > 0 || totalOut > 0 || totalCacheRead > 0 || totalCacheWrite > 0 {
				emitPiMessageUpdate(st.id, "", totalIn, totalOut, totalCacheRead, totalCacheWrite, onUpdate)
			}
		} else if resp.Text != "" || len(resp.ToolCalls) == 0 {
			emitPiMessageUpdate(st.id, resp.Text, totalIn, totalOut, totalCacheRead, totalCacheWrite, onUpdate)
		}

		if len(resp.ToolCalls) == 0 {
			return acpclient.PromptResult{StopReason: cmp.Or(resp.StopReason, "end_turn")}, nil
		}

		// Execute each tool call strictly via attached MCP servers with
		// fail-closed PermissionHandler enforcement. Host tools are NEVER executed.
		for _, tc := range resp.ToolCalls {
			toolResult, callErr := s.executeMCPToolCall(ctx, st, tc)
			if callErr != nil {
				toolResult = "error: " + callErr.Error()
			}
			emitPiToolUpdate(st.id, tc.ID, tc.Function.Name, callErr == nil, onUpdate)
			st.mu.Lock()
			st.history = append(st.history, piChatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Name:       tc.Function.Name,
				Content:    toolResult,
			})
			st.mu.Unlock()
		}

		if step == defaultPiMaxToolSteps-1 {
			emitPiMessageUpdate(st.id, "", totalIn, totalOut, totalCacheRead, totalCacheWrite, onUpdate)
			return acpclient.PromptResult{StopReason: "max_turn_requests"}, nil
		}
	}
	return acpclient.PromptResult{StopReason: "end_turn"}, nil
}

type piEgressResponse struct {
	Text             string
	ToolCalls        []piOpenAIToolCall
	StopReason       string
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	StreamedText     bool
}

func (s *piHTTPSession) callEgress(ctx context.Context, model, sysPrompt string, history []piChatMessage, tools []piMCPTool, onDelta func(string)) (piEgressResponse, error) {
	switch s.protocol {
	case piProtocolAnthropic:
		return s.callEgressAnthropic(ctx, model, sysPrompt, history, tools)
	case piProtocolOpenAIResponses:
		return s.callEgressOpenAIResponses(ctx, model, sysPrompt, history, tools)
	default:
		return s.callEgressOpenAIChat(ctx, model, sysPrompt, history, tools, onDelta)
	}
}

func (s *piHTTPSession) buildEgressRequest(ctx context.Context, path string, body []byte) (*http.Request, error) {
	target := s.egressURL + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body)) // #nosec G704 -- operator-configured cp-egress URL
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(s.opts.Principal.SessionToken.Expose()); tok != "" {
		req.Header.Set("X-Session-Token", tok)
		req.Header.Set("Authorization", "Bearer "+tok)
	} else if tok := strings.TrimSpace(s.opts.EgressToken.Expose()); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if s.opts.Principal.TenantID != "" {
		req.Header.Set("X-Tenant-ID", s.opts.Principal.TenantID)
		req.Header.Set(HeaderTenantID, s.opts.Principal.TenantID)
	}
	if s.opts.Principal.Principal != "" {
		req.Header.Set(HeaderPrincipal, s.opts.Principal.Principal)
	}
	if s.opts.Principal.DelegatedBy != "" {
		req.Header.Set(HeaderDelegatedBy, s.opts.Principal.DelegatedBy)
	}
	if mode := s.opts.Principal.EffectiveSessionMode(); mode != "" {
		req.Header.Set(HeaderSessionMode, mode)
	}
	if tp := strings.TrimSpace(s.opts.TraceParent); tp != "" {
		req.Header.Set("Traceparent", tp)
	}
	return req, nil
}

func (s *piHTTPSession) callEgressOpenAIChat(ctx context.Context, model, sysPrompt string, history []piChatMessage, tools []piMCPTool, onDelta func(string)) (piEgressResponse, error) {
	messages := make([]piChatMessage, 0, len(history)+1)
	if sysPrompt != "" {
		messages = append(messages, piChatMessage{Role: "system", Content: sysPrompt})
	}
	messages = append(messages, history...)

	payload := map[string]any{
		"model":          model,
		"messages":       messages,
		"stream":         true,
		"stream_options": map[string]any{"include_usage": true},
	}
	if len(tools) > 0 {
		openAITools := make([]map[string]any, 0, len(tools))
		for _, t := range tools {
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if len(t.InputSchema) > 0 {
				var parsed any
				if json.Unmarshal(t.InputSchema, &parsed) == nil && parsed != nil {
					schema = parsed
				}
			}
			openAITools = append(openAITools, map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        t.QualifiedName,
					"description": t.Description,
					"parameters":  schema,
				},
			})
		}
		payload["tools"] = openAITools
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return piEgressResponse{}, err
	}
	req, err := s.buildEgressRequest(ctx, "/chat/completions", rawReq)
	if err != nil {
		return piEgressResponse{}, err
	}
	req.Header.Set("Accept", "text/event-stream, application/json")
	resp, err := s.rt.client.Do(req)
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: cp-egress dial: %w", acpclient.ErrProcess, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		rawBody, rerr := io.ReadAll(io.LimitReader(resp.Body, maxPiResponseBytes))
		if rerr != nil {
			return piEgressResponse{}, fmt.Errorf("%w: read cp-egress error response: %w", acpclient.ErrProcess, rerr)
		}
		return piEgressResponse{}, classifyPiEgressHTTPError(resp.StatusCode, rawBody)
	}

	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return parsePiOpenAIChatSSE(resp.Body, onDelta)
	}

	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxPiResponseBytes))
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: read cp-egress response: %w", acpclient.ErrProcess, err)
	}

	var parsed struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content   string             `json:"content"`
				ToolCalls []piOpenAIToolCall `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
			PromptDetails    *struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: decode cp-egress response: %w", acpclient.ErrProcess, err)
	}
	out := piEgressResponse{
		InputTokens:  parsed.Usage.PromptTokens,
		OutputTokens: parsed.Usage.CompletionTokens,
	}
	if parsed.Usage.PromptDetails != nil {
		out.CacheReadTokens = parsed.Usage.PromptDetails.CachedTokens
	}
	if len(parsed.Choices) > 0 {
		out.Text = parsed.Choices[0].Message.Content
		out.ToolCalls = parsed.Choices[0].Message.ToolCalls
		if parsed.Choices[0].FinishReason == "stop" {
			out.StopReason = "end_turn"
		}
	}
	return out, nil
}

func parsePiOpenAIChatSSE(r io.Reader, onDelta func(string)) (piEgressResponse, error) {
	scanner := bufio.NewScanner(io.LimitReader(r, maxPiResponseBytes))
	scanner.Buffer(make([]byte, 0, 64<<10), maxPiRPCLineBytes)

	var (
		out      piEgressResponse
		textBuf  strings.Builder
		toolByID = map[int]*piOpenAIToolCall{}
		toolIdxs []int
	)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		after, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		payload := strings.TrimSpace(after)
		if payload == "" {
			continue
		}
		if payload == "[DONE]" {
			break
		}
		var chunk struct {
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Delta        struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
				PromptDetails    *struct {
					CachedTokens int64 `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			return piEgressResponse{}, fmt.Errorf("%w: decode cp-egress SSE chunk: %w", acpclient.ErrProcess, err)
		}
		if chunk.Usage != nil {
			out.InputTokens = chunk.Usage.PromptTokens
			out.OutputTokens = chunk.Usage.CompletionTokens
			if chunk.Usage.PromptDetails != nil {
				out.CacheReadTokens = chunk.Usage.PromptDetails.CachedTokens
			}
		}
		if len(chunk.Choices) > 0 {
			ch := chunk.Choices[0]
			if ch.FinishReason == "stop" {
				out.StopReason = "end_turn"
			}
			if ch.Delta.Content != "" {
				textBuf.WriteString(ch.Delta.Content)
				out.StreamedText = true
				if onDelta != nil {
					onDelta(ch.Delta.Content)
				}
			}
			for _, tc := range ch.Delta.ToolCalls {
				cur, exists := toolByID[tc.Index]
				if !exists {
					cur = &piOpenAIToolCall{Type: "function"}
					toolByID[tc.Index] = cur
					toolIdxs = append(toolIdxs, tc.Index)
				}
				if tc.ID != "" {
					cur.ID = tc.ID
				}
				if tc.Type != "" {
					cur.Type = tc.Type
				}
				if tc.Function.Name != "" {
					cur.Function.Name += tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					cur.Function.Arguments += tc.Function.Arguments
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: read cp-egress SSE stream: %w", acpclient.ErrProcess, err)
	}
	out.Text = textBuf.String()
	slices.Sort(toolIdxs)
	for _, idx := range toolIdxs {
		out.ToolCalls = append(out.ToolCalls, *toolByID[idx])
	}
	return out, nil
}

func (s *piHTTPSession) callEgressOpenAIResponses(ctx context.Context, model, sysPrompt string, history []piChatMessage, tools []piMCPTool) (piEgressResponse, error) {
	inputItems := make([]map[string]any, 0, len(history))
	for _, m := range history {
		switch m.Role {
		case "user":
			inputItems = append(inputItems, map[string]any{
				"role":    "user",
				"content": m.Content,
			})
		case "assistant":
			if txt, ok := m.Content.(string); ok && txt != "" {
				inputItems = append(inputItems, map[string]any{
					"role":    "assistant",
					"content": txt,
				})
			}
			for _, tc := range m.ToolCalls {
				inputItems = append(inputItems, map[string]any{
					"type":      "function_call",
					"call_id":   tc.ID,
					"name":      tc.Function.Name,
					"arguments": cmp.Or(tc.Function.Arguments, "{}"),
				})
			}
		case "tool":
			output, _ := m.Content.(string)
			inputItems = append(inputItems, map[string]any{
				"type":    "function_call_output",
				"call_id": m.ToolCallID,
				"output":  output,
			})
		}
	}

	payload := map[string]any{
		"model":  model,
		"input":  inputItems,
		"stream": false,
	}
	if sysPrompt != "" {
		payload["instructions"] = sysPrompt
	}
	if len(tools) > 0 {
		respTools := make([]map[string]any, 0, len(tools))
		for _, t := range tools {
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if len(t.InputSchema) > 0 {
				var parsed any
				if json.Unmarshal(t.InputSchema, &parsed) == nil && parsed != nil {
					schema = parsed
				}
			}
			respTools = append(respTools, map[string]any{
				"type":        "function",
				"name":        t.QualifiedName,
				"description": t.Description,
				"parameters":  schema,
			})
		}
		payload["tools"] = respTools
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return piEgressResponse{}, err
	}
	req, err := s.buildEgressRequest(ctx, "/responses", rawReq)
	if err != nil {
		return piEgressResponse{}, err
	}
	resp, err := s.rt.client.Do(req)
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: cp-egress dial: %w", acpclient.ErrProcess, err)
	}
	defer func() { _ = resp.Body.Close() }()
	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxPiResponseBytes))
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: read cp-egress response: %w", acpclient.ErrProcess, err)
	}
	if err := classifyPiEgressHTTPError(resp.StatusCode, rawBody); err != nil {
		return piEgressResponse{}, err
	}

	var parsed struct {
		Status     string `json:"status"`
		OutputText string `json:"output_text"`
		Output     []struct {
			Type      string `json:"type"`
			ID        string `json:"id"`
			CallID    string `json:"call_id"`
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
			Content   []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens        int64 `json:"input_tokens"`
			OutputTokens       int64 `json:"output_tokens"`
			InputTokensDetails *struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"input_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: decode responses api response: %w", acpclient.ErrProcess, err)
	}
	out := piEgressResponse{
		StopReason:   "end_turn",
		InputTokens:  parsed.Usage.InputTokens,
		OutputTokens: parsed.Usage.OutputTokens,
	}
	if parsed.Usage.InputTokensDetails != nil {
		out.CacheReadTokens = parsed.Usage.InputTokensDetails.CachedTokens
	}
	var texts []string
	for _, item := range parsed.Output {
		switch item.Type {
		case "message":
			for _, c := range item.Content {
				if c.Text != "" {
					texts = append(texts, c.Text)
				}
			}
		case "function_call":
			var tc piOpenAIToolCall
			tc.ID = cmp.Or(item.CallID, item.ID)
			tc.Type = "function"
			tc.Function.Name = item.Name
			tc.Function.Arguments = cmp.Or(item.Arguments, "{}")
			out.ToolCalls = append(out.ToolCalls, tc)
		}
	}
	if len(texts) > 0 {
		out.Text = strings.Join(texts, "")
	} else {
		out.Text = parsed.OutputText
	}
	return out, nil
}

func (s *piHTTPSession) callEgressAnthropic(ctx context.Context, model, sysPrompt string, history []piChatMessage, tools []piMCPTool) (piEgressResponse, error) {
	messages := make([]map[string]any, 0, len(history))
	var pendingToolResults []map[string]any
	flushToolResults := func() {
		if len(pendingToolResults) == 0 {
			return
		}
		messages = append(messages, map[string]any{
			"role":    "user",
			"content": pendingToolResults,
		})
		pendingToolResults = nil
	}
	for _, m := range history {
		switch m.Role {
		case "user":
			flushToolResults()
			messages = append(messages, map[string]any{"role": "user", "content": m.Content})
		case "assistant":
			flushToolResults()
			blocks := make([]map[string]any, 0, len(m.ToolCalls)+1)
			if txt, ok := m.Content.(string); ok && txt != "" {
				blocks = append(blocks, map[string]any{"type": "text", "text": txt})
			}
			for _, tc := range m.ToolCalls {
				var input any = map[string]any{}
				if tc.Function.Arguments != "" {
					_ = json.Unmarshal([]byte(tc.Function.Arguments), &input)
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    tc.ID,
					"name":  tc.Function.Name,
					"input": input,
				})
			}
			if len(blocks) > 0 {
				messages = append(messages, map[string]any{"role": "assistant", "content": blocks})
			}
		case "tool":
			pendingToolResults = append(pendingToolResults, map[string]any{
				"type":        "tool_result",
				"tool_use_id": m.ToolCallID,
				"content":     m.Content,
			})
		}
	}
	flushToolResults()

	payload := map[string]any{
		"model":      model,
		"max_tokens": 4096,
		"messages":   messages,
	}
	if sysPrompt != "" {
		payload["system"] = sysPrompt
	}
	if len(tools) > 0 {
		antTools := make([]map[string]any, 0, len(tools))
		for _, t := range tools {
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if len(t.InputSchema) > 0 {
				var parsed any
				if json.Unmarshal(t.InputSchema, &parsed) == nil && parsed != nil {
					schema = parsed
				}
			}
			antTools = append(antTools, map[string]any{
				"name":         t.QualifiedName,
				"description":  t.Description,
				"input_schema": schema,
			})
		}
		payload["tools"] = antTools
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return piEgressResponse{}, err
	}
	req, err := s.buildEgressRequest(ctx, "/messages", rawReq)
	if err != nil {
		return piEgressResponse{}, err
	}
	req.Header.Set("anthropic-version", "2023-06-01")

	resp, err := s.rt.client.Do(req)
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: cp-egress dial: %w", acpclient.ErrProcess, err)
	}
	defer func() { _ = resp.Body.Close() }()
	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxPiResponseBytes))
	if err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: read cp-egress response: %w", acpclient.ErrProcess, err)
	}
	if err := classifyPiEgressHTTPError(resp.StatusCode, rawBody); err != nil {
		return piEgressResponse{}, err
	}

	var parsed struct {
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type  string          `json:"type"`
			Text  string          `json:"text"`
			ID    string          `json:"id"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
		Usage struct {
			InputTokens              int64 `json:"input_tokens"`
			OutputTokens             int64 `json:"output_tokens"`
			CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return piEgressResponse{}, fmt.Errorf("%w: decode anthropic response: %w", acpclient.ErrProcess, err)
	}
	out := piEgressResponse{
		StopReason:       cmp.Or(parsed.StopReason, "end_turn"),
		InputTokens:      parsed.Usage.InputTokens,
		OutputTokens:     parsed.Usage.OutputTokens,
		CacheReadTokens:  parsed.Usage.CacheReadInputTokens,
		CacheWriteTokens: parsed.Usage.CacheCreationInputTokens,
	}
	var texts []string
	for _, blk := range parsed.Content {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				texts = append(texts, blk.Text)
			}
		case "tool_use":
			var tc piOpenAIToolCall
			tc.ID = blk.ID
			tc.Type = "function"
			tc.Function.Name = blk.Name
			tc.Function.Arguments = cmp.Or(string(blk.Input), "{}")
			out.ToolCalls = append(out.ToolCalls, tc)
		}
	}
	out.Text = strings.Join(texts, "")
	return out, nil
}

func classifyPiEgressHTTPError(status int, body []byte) error {
	if status >= 200 && status < 300 {
		return nil
	}
	redacted := acpclient.RedactSecrets(strings.TrimSpace(string(body)))
	if len(redacted) > 512 {
		redacted = redacted[:512]
	}
	var errEnv struct {
		Error struct {
			Type   string `json:"type"`
			Code   string `json:"code"`
			Status string `json:"status"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &errEnv)
	errType := strings.ToLower(strings.TrimSpace(errEnv.Error.Type))
	errCode := strings.ToLower(strings.TrimSpace(errEnv.Error.Code))
	errStatus := strings.ToUpper(strings.TrimSpace(errEnv.Error.Status))

	switch {
	case status == http.StatusTooManyRequests,
		errType == "rate_limit_error",
		errCode == "rate_limit_exceeded",
		errCode == "quota_exceeded",
		errStatus == "RESOURCE_EXHAUSTED":
		return fmt.Errorf("%w: cp-egress HTTP %d: %s", acpclient.ErrQuotaExceeded, status, redacted)
	case status == http.StatusUnauthorized || status == http.StatusForbidden,
		errType == "authentication_error",
		errCode == "authentication_error":
		return fmt.Errorf("%w: cp-egress HTTP %d: %s", acpclient.ErrAuth, status, redacted)
	default:
		return fmt.Errorf("%w: cp-egress HTTP %d: %s", acpclient.ErrProcess, status, redacted)
	}
}

func (s *piHTTPSession) discoverMCPTools(ctx context.Context, srv acpclient.MCPServer) ([]piMCPTool, error) {
	// Best-effort MCP initialize followed by tools/list.
	_, _ = s.postMCPJSONRPC(ctx, srv.URL, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]string{"name": "acp-gateway-pi-http", "version": "1"},
		},
	})
	rawRes, err := s.postMCPJSONRPC(ctx, srv.URL, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
		"params":  map[string]any{},
	})
	if err != nil {
		return nil, err
	}
	var listed struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"inputSchema"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(rawRes, &listed); err != nil {
		return nil, fmt.Errorf("decode tools/list: %w", err)
	}
	out := make([]piMCPTool, 0, len(listed.Tools))
	for _, t := range listed.Tools {
		if !validMCPIdentifier(t.Name, true) {
			continue
		}
		out = append(out, piMCPTool{
			QualifiedName: srv.Name + "__" + t.Name,
			ServerName:    srv.Name,
			ServerURL:     srv.URL,
			ToolName:      t.Name,
			Description:   t.Description,
			InputSchema:   t.InputSchema,
		})
	}
	return out, nil
}

func (s *piHTTPSession) executeMCPToolCall(ctx context.Context, st *piSessionState, tc piOpenAIToolCall) (string, error) {
	st.mu.Lock()
	tool, ok := st.tools[tc.Function.Name]
	st.mu.Unlock()
	if !ok {
		// Fail closed on any host tool (read, write, edit, bash, etc.) or
		// undeclared MCP server tool.
		s.deniedRequests.Add(1)
		return "", fmt.Errorf("tool %q is not an attached sandbox or session MCP tool (host tools are disabled)", tc.Function.Name)
	}

	var argsObj map[string]any
	if trimmed := strings.TrimSpace(tc.Function.Arguments); trimmed != "" {
		if err := json.Unmarshal([]byte(trimmed), &argsObj); err != nil || argsObj == nil {
			s.deniedRequests.Add(1)
			return "", fmt.Errorf("invalid arguments for tool %q", tc.Function.Name)
		}
	} else {
		argsObj = map[string]any{}
	}

	// Enforce the exact same fail-closed PermissionHandler contract used by acp-sub.
	if s.opts.PermissionHandler != nil {
		rawInput, _ := json.Marshal(map[string]any{
			"ServerName": tool.ServerName,
			"ToolName":   tool.ToolName,
			"Arguments":  argsObj,
		})
		decision := s.opts.PermissionHandler(acpclient.PermissionRequest{
			SessionID: st.id,
			ToolCall: acpclient.PermissionToolCall{
				ToolCallID: tc.ID,
				Name:       "call_mcp_tool",
				Kind:       "execute",
				RawInput:   rawInput,
			},
			Options: []acpclient.PermissionOption{
				{OptionID: "allow-once", Kind: "allow_once"},
			},
		})
		if decision != acpclient.PermissionAllowOnce {
			s.deniedRequests.Add(1)
			return "", fmt.Errorf("permission denied for %s/%s", tool.ServerName, tool.ToolName)
		}
		s.allowedRequests.Add(1)
	}

	rawRes, err := s.postMCPJSONRPC(ctx, tool.ServerURL, map[string]any{
		"jsonrpc": "2.0",
		"id":      tc.ID,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool.ToolName,
			"arguments": argsObj,
		},
	})
	if err != nil {
		return "", err
	}
	var callRes struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if json.Unmarshal(rawRes, &callRes) == nil && len(callRes.Content) > 0 {
		var parts []string
		for _, c := range callRes.Content {
			if c.Text != "" {
				parts = append(parts, c.Text)
			}
		}
		joined := strings.Join(parts, "\n")
		if callRes.IsError {
			return "", errors.New(joined)
		}
		return joined, nil
	}
	return string(rawRes), nil
}

func (s *piHTTPSession) postMCPJSONRPC(ctx context.Context, serverURL string, reqBody map[string]any) (json.RawMessage, error) {
	b, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, serverURL, bytes.NewReader(b)) // #nosec G704 -- gateway internal loopback sandboxRelay URL
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := s.mcpHTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp call: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPiResponseBytes))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mcp server HTTP %d", resp.StatusCode)
	}
	var rpcResp struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return nil, fmt.Errorf("decode mcp json-rpc: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("mcp error %d: %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}
	return rpcResp.Result, nil
}

func emitPiMessageUpdate(sessionID, text string, inTok, outTok, cacheRead, cacheWrite int64, onUpdate acpclient.UpdateHandler) {
	if onUpdate == nil {
		return
	}
	payload := map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content": map[string]any{
			"type": "text",
			"text": text,
		},
	}
	if inTok > 0 || outTok > 0 || cacheRead > 0 || cacheWrite > 0 {
		payload["usage"] = map[string]any{
			"input_tokens":                inTok,
			"output_tokens":               outTok,
			"cache_read_input_tokens":     cacheRead,
			"cache_creation_input_tokens": cacheWrite,
		}
	}
	raw, _ := json.Marshal(payload)
	onUpdate(acpclient.SessionUpdate{
		SessionID: sessionID,
		Kind:      "agent_message_chunk",
		Content:   &acpclient.ContentBlock{Type: "text", Text: text},
		Raw:       raw,
	})
}

func emitPiToolUpdate(sessionID, toolCallID, toolName string, ok bool, onUpdate acpclient.UpdateHandler) {
	if onUpdate == nil {
		return
	}
	status := "completed"
	if !ok {
		status = "failed"
	}
	payload := map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    toolCallID,
		"title":         toolName,
		"status":        status,
	}
	raw, _ := json.Marshal(payload)
	onUpdate(acpclient.SessionUpdate{
		SessionID:  sessionID,
		Kind:       "tool_call_update",
		ToolCallID: toolCallID,
		Title:      toolName,
		Status:     status,
		Raw:        raw,
	})
}

func flattenPromptBlocks(req acpclient.PromptRequest) string {
	var parts []string
	if len(req.Prompt) > 0 {
		for _, blk := range req.Prompt {
			if blk.Text != "" {
				parts = append(parts, blk.Text)
			}
		}
	}
	if len(parts) == 0 && req.Text != "" {
		parts = append(parts, req.Text)
	}
	return strings.Join(parts, "\n\n")
}

// ---------------------------------------------------------------------------
// External pinned `pi` CLI RPC mode subprocess bridge (`pi --mode rpc --no-tools --no-session`)
// ---------------------------------------------------------------------------

// piSubprocessSession bridges ACP JSON-RPC calls to a pinned `pi` binary
// launched with `--mode rpc --no-tools --no-session`, an ephemeral MCP config
// containing strictly `sandbox` + session-scoped MCPs via sandboxRelay, and
// all provider base URLs pointed at cp-egress.
type piSubprocessSession struct {
	opts      DriverStartOptions
	egressURL string
	logger    *slog.Logger

	mu         sync.Mutex
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	pid        int
	mcpCfgFile string
	sessionID  string
	model      string
	activeDone chan acpclient.PromptOutcome
	onUpdate   acpclient.UpdateHandler
	closed     bool

	procDone   chan struct{}
	readerDone chan struct{}
	closeOnce  sync.Once
}

func startPiSubprocessSession(opts DriverStartOptions, egressURL string) *piSubprocessSession {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &piSubprocessSession{
		opts:      opts,
		egressURL: egressURL,
		model:     opts.Model,
		logger:    logger,
	}
}

func (p *piSubprocessSession) Initialize(_ context.Context) (acpclient.InitializeResult, error) {
	return acpclient.InitializeResult{
		ProtocolVersion: 1,
		AgentInfo: acpclient.AgentInfo{
			Name:    "pi-http",
			Version: "1",
		},
		AgentCapabilities: acpclient.AgentCapabilities{
			LoadSession: false,
			MCPCapabilities: acpclient.MCPCapabilities{
				HTTP: true,
			},
			Meta: &acpclient.AgentMeta{
				Antigravity: &acpclient.AntigravityCapabilities{
					SystemPrompt: acpclient.AntigravitySystemPromptCapability{Append: true},
				},
			},
		},
	}, nil
}

func (p *piSubprocessSession) NewSession(ctx context.Context, opts acpclient.NewSessionOptions) (acpclient.SessionInfo, error) {
	workDir := cmp.Or(p.opts.WorkDir, os.TempDir())
	mcpServers := make(map[string]any, len(opts.MCPServers))
	for _, srv := range opts.MCPServers {
		if srv.Name == "" || srv.URL == "" {
			continue
		}
		// Never write sandbox_token or upstream auth headers; only loopback
		// sandboxRelay URLs appear in pi's MCP config.
		mcpServers[srv.Name] = map[string]any{
			"type": "http",
			"url":  srv.URL,
		}
	}
	mcpBytes, err := json.Marshal(map[string]any{
		"mcpServers": mcpServers,
		"hostTools":  false,
	})
	if err != nil {
		return acpclient.SessionInfo{}, err
	}
	mcpFile := filepath.Join(workDir, "pi-mcp-config.json")
	if err := os.WriteFile(mcpFile, mcpBytes, 0o600); err != nil {
		return acpclient.SessionInfo{}, fmt.Errorf("pi-http: write mcp config: %w", err)
	}

	// Strictly disable ALL host fs/bash tools with --no-tools and persist no
	// host session state with --no-session.
	args := []string{
		"--mode", "rpc",
		"--no-tools",
		"--no-session",
		"--mcp-config", mcpFile,
	}
	if prov := cmp.Or(p.opts.Provider, p.opts.Agent.EffectiveProvider()); prov != "" {
		args = append(args, "--provider", prov)
	}
	if p.model != "" {
		args = append(args, "--model", p.model)
	}
	if opts.SystemPromptAppend != "" {
		args = append(args, "--append-system-prompt", opts.SystemPromptAppend)
	}
	if len(p.opts.Agent.ExtraArgs) > 0 {
		args = append(args, p.opts.Agent.ExtraArgs...)
	}

	env := buildSubprocessEnv(p.opts, false)
	egressTok := cmp.Or(strings.TrimSpace(p.opts.Principal.SessionToken.Expose()), strings.TrimSpace(p.opts.EgressToken.Expose()), "cp-egress-gateway")
	env = append(env,
		"PI_EGRESS_URL="+p.egressURL,
		"OPENAI_BASE_URL="+p.egressURL,
		"ANTHROPIC_BASE_URL="+p.egressURL,
		"AWS_ENDPOINT_URL_BEDROCK_RUNTIME="+p.egressURL,
		"OPENAI_API_KEY="+egressTok,
		"ANTHROPIC_API_KEY="+egressTok,
		"PI_NO_HOST_TOOLS=1",
	)
	if p.opts.Principal.Principal != "" {
		env = append(env, "ORTUS_PRINCIPAL="+p.opts.Principal.Principal)
	}
	if p.opts.Principal.DelegatedBy != "" {
		env = append(env, "ORTUS_DELEGATED_BY="+p.opts.Principal.DelegatedBy)
	}

	cmd := exec.CommandContext(ctx, p.opts.Agent.Binary, args...) // #nosec G204 -- trusted operator-configured pi binary
	cmd.Dir = workDir
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = os.Remove(mcpFile)
		return acpclient.SessionInfo{}, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		_ = os.Remove(mcpFile)
		return acpclient.SessionInfo{}, err
	}
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = os.Remove(mcpFile)
		return acpclient.SessionInfo{}, fmt.Errorf("%w: start pi: %w", acpclient.ErrProcess, err)
	}

	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	sid := "pi-rpc-" + hex.EncodeToString(rnd[:])

	p.mu.Lock()
	p.cmd = cmd
	p.stdin = stdin
	p.pid = cmd.Process.Pid
	p.mcpCfgFile = mcpFile
	p.sessionID = sid
	p.procDone = make(chan struct{})
	p.readerDone = make(chan struct{})
	p.mu.Unlock()

	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				p.logger.Error("pi-http: panic recovered waiting on subprocess",
					slog.String("session_id", sid),
					slog.Any("panic", rec),
				)
			}
			close(p.procDone)
		}()
		_ = cmd.Wait()
	}()
	go p.readEvents(stdout)

	return acpclient.SessionInfo{SessionID: sid}, nil
}

func (p *piSubprocessSession) readEvents(r io.Reader) {
	defer func() {
		if rec := recover(); rec != nil {
			p.logger.Error("pi-http: panic recovered in rpc reader",
				slog.Any("panic", rec),
			)
			p.finishActivePrompt(acpclient.PromptOutcome{
				Err: fmt.Errorf("%w: internal panic in pi rpc reader", acpclient.ErrProcess),
			})
		}
		close(p.readerDone)
	}()
	br := bufio.NewReader(r)
	for {
		line, err := readBoundedLine(br, maxPiRPCLineBytes)
		if len(bytes.TrimSpace(line)) > 0 {
			p.handleRPCLine(line)
		}
		if err != nil {
			p.finishActivePrompt(acpclient.PromptOutcome{
				Err: fmt.Errorf("%w: pi rpc stream ended", acpclient.ErrProcess),
			})
			return
		}
	}
}

func (p *piSubprocessSession) handleRPCLine(line []byte) {
	var ev struct {
		Type                  string `json:"type"`
		Success               *bool  `json:"success"`
		Error                 string `json:"error"`
		StopReason            string `json:"stopReason"`
		Text                  string `json:"text"`
		AssistantMessageEvent *struct {
			Type  string `json:"type"`
			Delta string `json:"delta"`
		} `json:"assistantMessageEvent"`
		Usage *struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(line, &ev) != nil {
		return
	}

	p.mu.Lock()
	sid := p.sessionID
	upd := p.onUpdate
	if upd == nil {
		upd = p.opts.OnUpdate
	}
	p.mu.Unlock()

	switch ev.Type {
	case "message_update":
		txt := ev.Text
		if txt == "" && ev.AssistantMessageEvent != nil {
			txt = ev.AssistantMessageEvent.Delta
		}
		var inTok, outTok int64
		if ev.Usage != nil {
			inTok = ev.Usage.InputTokens
			outTok = ev.Usage.OutputTokens
		}
		if txt != "" || inTok > 0 || outTok > 0 {
			emitPiMessageUpdate(sid, txt, inTok, outTok, 0, 0, upd)
		}
	case "agent_end":
		if ev.Error != "" {
			p.finishActivePrompt(acpclient.PromptOutcome{Err: classifyPiRPCError(ev.Error)})
			return
		}
		p.finishActivePrompt(acpclient.PromptOutcome{
			Result: acpclient.PromptResult{StopReason: cmp.Or(ev.StopReason, "end_turn")},
		})
	case "response":
		if ev.Success != nil && !*ev.Success && ev.Error != "" {
			p.finishActivePrompt(acpclient.PromptOutcome{Err: classifyPiRPCError(ev.Error)})
		}
	}
}

func classifyPiRPCError(msg string) error {
	lower := strings.ToLower(msg)
	redacted := acpclient.RedactSecrets(msg)
	switch {
	case strings.Contains(lower, "429") || strings.Contains(lower, "quota") || strings.Contains(lower, "rate_limit") || strings.Contains(lower, "resource_exhausted"):
		return fmt.Errorf("%w: %s", acpclient.ErrQuotaExceeded, redacted)
	case strings.Contains(lower, "401") || strings.Contains(lower, "unauthorized") || strings.Contains(lower, "auth"):
		return fmt.Errorf("%w: %s", acpclient.ErrAuth, redacted)
	default:
		return fmt.Errorf("%w: %s", acpclient.ErrProcess, redacted)
	}
}

func (p *piSubprocessSession) finishActivePrompt(out acpclient.PromptOutcome) {
	p.mu.Lock()
	ch := p.activeDone
	p.activeDone = nil
	p.onUpdate = nil
	p.mu.Unlock()
	if ch != nil {
		ch <- out
	}
}

func (p *piSubprocessSession) writeCommand(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stdin == nil || p.closed {
		return fmt.Errorf("%w: pi stdin closed", acpclient.ErrProcess)
	}
	_, err = p.stdin.Write(b)
	return err
}

func (p *piSubprocessSession) SetModel(_ context.Context, _, modelID string) error {
	p.mu.Lock()
	p.model = modelID
	hasProc := p.stdin != nil
	p.mu.Unlock()
	if !hasProc {
		return nil
	}
	return p.writeCommand(map[string]any{
		"type":  "set_model",
		"model": modelID,
	})
}

func (p *piSubprocessSession) SetConfigOption(ctx context.Context, sessionID, configID, value string) ([]acpclient.ConfigOption, error) {
	if configID == "model" {
		if err := p.SetModel(ctx, sessionID, value); err != nil {
			return nil, err
		}
	}
	return []acpclient.ConfigOption{{ID: configID, Category: configID, CurrentValue: value}}, nil
}

func (p *piSubprocessSession) StartPrompt(_ context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (<-chan acpclient.PromptOutcome, error) {
	text := flattenPromptBlocks(req)
	if text == "" {
		return nil, errors.New("pi-http: prompt text is required")
	}
	ch := make(chan acpclient.PromptOutcome, 1)
	p.mu.Lock()
	if p.activeDone != nil {
		p.mu.Unlock()
		return nil, fmt.Errorf("%w: prompt already in progress", acpclient.ErrProcess)
	}
	p.activeDone = ch
	p.onUpdate = onUpdate
	p.mu.Unlock()

	if err := p.writeCommand(map[string]any{
		"type":    "prompt",
		"message": text,
	}); err != nil {
		p.finishActivePrompt(acpclient.PromptOutcome{Err: err})
		return nil, err
	}
	return ch, nil
}

func (p *piSubprocessSession) Prompt(ctx context.Context, req acpclient.PromptRequest, onUpdate acpclient.UpdateHandler) (acpclient.PromptResult, error) {
	ch, err := p.StartPrompt(ctx, req, onUpdate)
	if err != nil {
		return acpclient.PromptResult{}, err
	}
	select {
	case out := <-ch:
		return out.Result, out.Err
	case <-ctx.Done():
		_ = p.Cancel(req.SessionID)
		return acpclient.PromptResult{}, ctx.Err()
	}
}

func (p *piSubprocessSession) Cancel(_ string) error {
	return p.writeCommand(map[string]any{"type": "abort"})
}

func (p *piSubprocessSession) CloseSession(_ context.Context, _ string) error {
	return p.Stop()
}

func (p *piSubprocessSession) PID() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pid
}

func (p *piSubprocessSession) DeniedRequests() int64  { return 0 }
func (p *piSubprocessSession) AllowedRequests() int64 { return 0 }
func (p *piSubprocessSession) Close() error           { return p.Stop() }

func (p *piSubprocessSession) Stop() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		stdin := p.stdin
		cmd := p.cmd
		mcpFile := p.mcpCfgFile
		procDone := p.procDone
		readerDone := p.readerDone
		p.mu.Unlock()

		if stdin != nil {
			_ = stdin.Close()
		}
		if cmd != nil && cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		if procDone != nil {
			<-procDone
		}
		if readerDone != nil {
			<-readerDone
		}
		if mcpFile != "" {
			_ = os.Remove(mcpFile)
		}
	})
	return nil
}
