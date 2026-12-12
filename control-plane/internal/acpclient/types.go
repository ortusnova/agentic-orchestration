package acpclient

import (
	"encoding/json"
	"log/slog"
	"time"
)

// Default timeouts and command name.
const (
	DefaultBinary         = "agy"
	DefaultRequestTimeout = 30 * time.Second
	DefaultStopGrace      = 2 * time.Second
	DefaultClientName     = "acp-gateway"
	DefaultClientVersion  = "1"
)

// ACP JSON-RPC method names.
const (
	methodInitialize        = "initialize"
	methodSessionNew        = "session/new"
	methodSessionSetModel   = "session/set_model"
	methodSessionSetConfig  = "session/set_config_option"
	methodSessionPrompt     = "session/prompt"
	methodSessionCancel     = "session/cancel"
	methodSessionClose      = "session/close"
	methodSessionUpdate     = "session/update"
	methodRequestPermission = "session/request_permission"
)

// Standard JSON-RPC 2.0 error codes.
const (
	codeMethodNotFound = -32601
)

// ClientInfo identifies this ACP client during initialize.
type ClientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Options configures an isolated agy acp subprocess client.
type Options struct {
	// Binary is the agy executable path or name. Defaults to "agy".
	Binary string
	// AppDataDir passes --app-data-dir when non-empty.
	AppDataDir string
	// GeminiDir passes --gemini-dir when non-empty.
	GeminiDir string
	// Sandbox passes --sandbox when true.
	Sandbox bool
	// WorkDir sets the subprocess working directory and default
	// session/new cwd when NewSessionOptions.CWD is empty.
	WorkDir string
	// Env sets the subprocess environment when non-nil; nil inherits
	// the current process environment.
	Env []string
	// ExtraArgs appends extra flags after the standard agy acp flags.
	ExtraArgs []string
	// Args, when non-nil, overrides the default agy acp CLI flags completely
	// (used by pluggable ACP CLI drivers such as claude-agent-acp and codex).
	Args []string
	// Multiplexed enables concurrent multi-session multiplexing over a single
	// long-lived ACP subprocess (omitting --process-per-session for agy and
	// routing concurrent session/prompt updates per sessionId).
	Multiplexed bool
	// RequestTimeout bounds each control RPC call (and Prompt when
	// PromptTimeout is zero and RequestTimeout > 0). Zero uses
	// DefaultRequestTimeout for control RPCs and lets Prompt rely on
	// the caller context.
	RequestTimeout time.Duration
	// PromptTimeout optionally bounds session/prompt calls when > 0.
	PromptTimeout time.Duration
	// StopGrace bounds how long Close or cancellation waits after
	// SIGTERM to the process group before sending SIGKILL. Zero uses
	// DefaultStopGrace.
	StopGrace time.Duration
	// ClientInfo overrides the name and version advertised in
	// initialize.
	ClientInfo ClientInfo
	// Logger receives structured lifecycle diagnostics with secrets,
	// prompts, completions, and raw tool inputs omitted. Nil discards logs.
	Logger *slog.Logger
	// OnUpdate receives session/update notifications when no per-prompt
	// UpdateHandler is active.
	OnUpdate UpdateHandler
	// PermissionHandler optionally evaluates incoming
	// session/request_permission RPCs. When nil, every permission request
	// is denied fail-closed. Non-permission server-to-client RPCs (such as
	// fs/* and terminal/*) are always denied regardless of PermissionHandler.
	PermissionHandler PermissionHandler
}

// PermissionDecision is the action returned by a [PermissionHandler] for
// an incoming session/request_permission RPC.
type PermissionDecision int

const (
	// PermissionDeny refuses the permission request (selecting
	// reject_once/reject_always if offered alongside an allow option, or
	// returning outcome "cancelled").
	PermissionDeny PermissionDecision = iota
	// PermissionAllowOnce approves the single tool call by selecting an
	// allow_once option. If no allow_once option is offered, the client
	// denies fail-closed.
	PermissionAllowOnce
)

// PermissionLocation describes a filesystem path referenced by a toolCall.
type PermissionLocation struct {
	Path string `json:"path,omitempty"`
}

// PermissionToolCall describes the toolCall object inside a
// session/request_permission request.
type PermissionToolCall struct {
	SessionUpdate string               `json:"sessionUpdate,omitempty"`
	ToolCallID    string               `json:"toolCallId,omitempty"`
	Name          string               `json:"name,omitempty"`
	Title         string               `json:"title,omitempty"`
	Kind          string               `json:"kind,omitempty"`
	Status        string               `json:"status,omitempty"`
	Args          json.RawMessage      `json:"args,omitempty"`
	RawInput      json.RawMessage      `json:"rawInput,omitempty"`
	Locations     []PermissionLocation `json:"locations,omitempty"`
}

// PermissionOption describes one selectable option in a
// session/request_permission request.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name,omitempty"`
	Kind     string `json:"kind"`
}

// PermissionRequest is the parsed payload of an incoming
// session/request_permission server-to-client RPC.
type PermissionRequest struct {
	SessionID string             `json:"sessionId"`
	ToolCall  PermissionToolCall `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
	Raw       json.RawMessage    `json:"-"`
}

// PermissionHandler evaluates an incoming session/request_permission RPC.
// Returning anything other than [PermissionAllowOnce] denies fail-closed.
type PermissionHandler func(PermissionRequest) PermissionDecision

// AgentInfo describes the ACP agent returned by initialize.
type AgentInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// MCPCapabilities describes which MCP transports the agent supports.
type MCPCapabilities struct {
	HTTP bool `json:"http"`
	SSE  bool `json:"sse"`
}

// PromptCapabilities describes prompt block capabilities reported by the agent.
type PromptCapabilities struct {
	Image           bool `json:"image"`
	Audio           bool `json:"audio"`
	EmbeddedContext bool `json:"embeddedContext"`
}

// AntigravitySystemPromptCapability describes agent support for
// session/new _meta.antigravity.systemPrompt extensions.
type AntigravitySystemPromptCapability struct {
	Append bool `json:"append,omitempty"`
}

// AntigravityCapabilities describes Antigravity-specific capabilities
// reported under agentCapabilities._meta.antigravity.
type AntigravityCapabilities struct {
	SystemPrompt AntigravitySystemPromptCapability `json:"systemPrompt,omitempty"`
}

// AgentMeta describes extension metadata under agentCapabilities._meta.
type AgentMeta struct {
	Antigravity *AntigravityCapabilities `json:"antigravity,omitempty"`
}

// AgentCapabilities describes capabilities returned by initialize.
type AgentCapabilities struct {
	LoadSession        bool               `json:"loadSession"`
	PromptCapabilities PromptCapabilities `json:"promptCapabilities"`
	MCPCapabilities    MCPCapabilities    `json:"mcpCapabilities"`
	Meta               *AgentMeta         `json:"_meta,omitempty"`
}

// AuthMethod describes an authentication method advertised by the agent.
type AuthMethod struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

// InitializeResult is the parsed response from initialize.
type InitializeResult struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities"`
	AgentInfo         AgentInfo         `json:"agentInfo"`
	AuthMethods       []AuthMethod      `json:"authMethods"`
}

// SupportsSystemPromptAppend reports whether the agent advertised support
// for _meta.antigravity.systemPrompt.append in session/new.
func (r InitializeResult) SupportsSystemPromptAppend() bool {
	return r.AgentCapabilities.Meta != nil &&
		r.AgentCapabilities.Meta.Antigravity != nil &&
		r.AgentCapabilities.Meta.Antigravity.SystemPrompt.Append
}

// HTTPHeader is one HTTP header entry for an HTTP MCP server in session/new.
type HTTPHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPServer declares an MCP server passed to session/new.
type MCPServer struct {
	Type    string       `json:"type"`
	Name    string       `json:"name"`
	URL     string       `json:"url"`
	Headers []HTTPHeader `json:"headers"`
}

// NewSessionOptions configures session/new.
type NewSessionOptions struct {
	CWD                string
	MCPServers         []MCPServer
	SystemPromptAppend string
}

// ModelInfo describes one available model returned by session/new.
type ModelInfo struct {
	ModelID     string `json:"modelId"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionModels describes the session's current and available models.
type SessionModels struct {
	CurrentModelID  string      `json:"currentModelId"`
	AvailableModels []ModelInfo `json:"availableModels"`
}

// ModeInfo describes one available agent mode returned by session/new.
type ModeInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionModes describes the session's current and available modes.
type SessionModes struct {
	CurrentModeID  string     `json:"currentModeId"`
	AvailableModes []ModeInfo `json:"availableModes"`
}

// ConfigSelectOption describes one selectable option in a ConfigOption.
type ConfigSelectOption struct {
	Value       string `json:"value"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// ConfigOption describes one session configuration entry from session/new
// or session/set_config_option.
type ConfigOption struct {
	ID           string               `json:"id"`
	Name         string               `json:"name"`
	Category     string               `json:"category,omitempty"`
	Type         string               `json:"type"`
	CurrentValue string               `json:"currentValue"`
	Options      []ConfigSelectOption `json:"options,omitempty"`
}

// SessionInfo is the parsed response from session/new.
type SessionInfo struct {
	SessionID     string         `json:"sessionId"`
	Models        *SessionModels `json:"models,omitempty"`
	Modes         *SessionModes  `json:"modes,omitempty"`
	ConfigOptions []ConfigOption `json:"configOptions,omitempty"`
}

// ContentBlock represents an ACP prompt or message content block.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// PromptRequest describes a session/prompt call. When Prompt is empty,
// Text is wrapped into a single text content block.
type PromptRequest struct {
	SessionID string
	Text      string
	Prompt    []ContentBlock
}

// PromptResult is the parsed response from session/prompt.
type PromptResult struct {
	StopReason string `json:"stopReason"`
}

// SessionUpdate is one parsed session/update notification.
type SessionUpdate struct {
	SessionID     string          `json:"sessionId"`
	Kind          string          `json:"sessionUpdate"`
	Content       *ContentBlock   `json:"content,omitempty"`
	ToolCallID    string          `json:"toolCallId,omitempty"`
	Title         string          `json:"title,omitempty"`
	ToolKind      string          `json:"kind,omitempty"`
	Status        string          `json:"status,omitempty"`
	ConfigOptions []ConfigOption  `json:"configOptions,omitempty"`
	CurrentModeID string          `json:"currentModeId,omitempty"`
	Raw           json.RawMessage `json:"-"`
}

// UpdateHandler receives ordered session/update notifications.
type UpdateHandler func(SessionUpdate)
