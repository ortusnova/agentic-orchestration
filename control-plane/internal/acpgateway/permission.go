package acpgateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

const (
	// SandboxMCPName is the MCP server name registered for the job's isolated
	// workspace tools.
	SandboxMCPName = "sandbox"

	// GuestWorkspace is the canonical workspace root inside the job sandbox.
	GuestWorkspace = "/workspace"
)

// IsKnownSandboxTool reports whether name is one of the five canonical
// sandboxmcp tools (matching worker-daemon/internal/sandboxmcp.IsKnownTool).
func IsKnownSandboxTool(name string) bool {
	switch name {
	case "read_file", "write_file", "edit_file", "list_files", "run_command":
		return true
	default:
		return false
	}
}

// WorkspaceSystemPromptAppend builds the _meta.antigravity.systemPrompt.append
// guidance instructing agy to route all workspace operations through the
// `sandbox` MCP server and all control-plane tools through declared Sortie MCP
// servers.
func WorkspaceSystemPromptAppend(servers []acpclient.MCPServer) string {
	var extra []string
	for _, srv := range servers {
		if srv.Name != "" && srv.Name != SandboxMCPName {
			extra = append(extra, srv.Name)
		}
	}
	msg := "WORKSPACE EXECUTION POLICY: The job workspace at " + GuestWorkspace +
		" lives inside an isolated sandbox, NOT on this gateway host filesystem. " +
		"For ALL workspace file reads, writes, edits, directory listings, and shell commands, " +
		"you MUST call the `" + SandboxMCPName + "` MCP server via `call_mcp_tool` " +
		"(`ServerName: \"" + SandboxMCPName + "\"`, tools: `read_file`, `write_file`, `edit_file`, `list_files`, `run_command`). " +
		"NEVER use built-in `read_file`, `write_file`, `edit_file`, or `run_command` on repository paths or workspace commands — they target the host machine and are blocked."
	if len(extra) > 0 {
		msg += " For control-plane tools on declared MCP servers (" + strings.Join(extra, ", ") + "), also invoke them via `call_mcp_tool` with their exact `ServerName`."
	}
	return msg
}

// PermissionScope tracks the active ACP session ID and declared MCP server
// allowlist for strict fail-closed evaluation of session/request_permission.
type PermissionScope struct {
	mu                sync.RWMutex
	activeSessionID   string
	allowedMCPServers map[string]struct{}
}

// Set updates the active session ID and allowed MCP server names.
func (p *PermissionScope) Set(sessionID string, servers []acpclient.MCPServer) {
	allowed := make(map[string]struct{}, len(servers))
	for _, srv := range servers {
		if srv.Name != "" {
			allowed[srv.Name] = struct{}{}
		}
	}
	p.mu.Lock()
	p.activeSessionID = sessionID
	p.allowedMCPServers = allowed
	p.mu.Unlock()
}

// Clear revokes all active permissions once a session closes.
func (p *PermissionScope) Clear() {
	p.mu.Lock()
	p.activeSessionID = ""
	p.allowedMCPServers = nil
	p.mu.Unlock()
}

// Evaluate enforces the strict fail-closed permission allowlist:
//   - ToolCall.Name == "call_mcp_tool"
//   - ToolCall.Kind == "execute"
//   - empty ToolCall.Locations
//   - valid RawInput with only {ServerName, ToolName, Arguments}
//   - if Args is present and non-null, canonical RawInput and Args must match
//   - req.SessionID matches the active sessionId
//   - ServerName is in {sandbox, <declared Sortie MCP servers>}
//   - for ServerName == "sandbox", IsKnownSandboxTool(ToolName) must be true
//   - req.Options contains an allow_once option with non-empty optionId
//
// Everything else (host built-in tools, fs/*, terminal/*, spoofed fields,
// undeclared MCP servers, unknown sandbox tools, allow_always-only requests)
// is denied fail-closed.
func (p *PermissionScope) Evaluate(req acpclient.PermissionRequest) acpclient.PermissionDecision {
	if req.ToolCall.Name != "call_mcp_tool" ||
		req.ToolCall.Kind != "execute" ||
		len(req.ToolCall.Locations) != 0 {
		return acpclient.PermissionDeny
	}

	serverName, toolName, rawCanon, ok := parseMCPToolInput(req.ToolCall.RawInput)
	if !ok {
		return acpclient.PermissionDeny
	}
	if trimmedArgs := bytes.TrimSpace(req.ToolCall.Args); len(trimmedArgs) > 0 && !bytes.Equal(trimmedArgs, []byte("null")) {
		argServer, argTool, argCanon, argOK := parseMCPToolInput(trimmedArgs)
		if !argOK || argServer != serverName || argTool != toolName || argCanon != rawCanon {
			return acpclient.PermissionDeny
		}
	}

	p.mu.RLock()
	activeSession := p.activeSessionID
	_, serverAllowed := p.allowedMCPServers[serverName]
	p.mu.RUnlock()

	if activeSession == "" || req.SessionID != activeSession || !serverAllowed {
		return acpclient.PermissionDeny
	}
	if serverName == SandboxMCPName && !IsKnownSandboxTool(toolName) {
		return acpclient.PermissionDeny
	}
	if !hasAllowOnceOption(req.Options) {
		return acpclient.PermissionDeny
	}
	return acpclient.PermissionAllowOnce
}

func parseMCPToolInput(raw json.RawMessage) (string, string, string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", "", "", false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil || len(fields) == 0 {
		return "", "", "", false
	}
	for k := range fields {
		switch k {
		case "ServerName", "ToolName", "Arguments":
		default:
			return "", "", "", false
		}
	}
	rawServer, hasServer := fields["ServerName"]
	rawTool, hasTool := fields["ToolName"]
	if !hasServer || !hasTool {
		return "", "", "", false
	}
	var serverName, toolName string
	if json.Unmarshal(rawServer, &serverName) != nil || !validMCPIdentifier(serverName, false) {
		return "", "", "", false
	}
	if json.Unmarshal(rawTool, &toolName) != nil || !validMCPIdentifier(toolName, true) {
		return "", "", "", false
	}
	canonArgs, ok := canonicalMCPArguments(fields["Arguments"])
	if !ok {
		return "", "", "", false
	}
	return serverName, toolName, canonArgs, true
}

func validMCPIdentifier(s string, allowSlash bool) bool {
	if s == "" || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || r == '\\' {
			return false
		}
		if !allowSlash && r == '/' {
			return false
		}
	}
	return true
}

func canonicalMCPArguments(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "{}", true
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
		return "", false
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return "", false
	}
	canon, err := json.Marshal(obj)
	if err != nil {
		return "", false
	}
	return string(canon), true
}

func hasAllowOnceOption(options []acpclient.PermissionOption) bool {
	for _, opt := range options {
		if opt.Kind == "allow_once" && opt.OptionID != "" {
			return true
		}
	}
	return false
}
