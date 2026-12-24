package acpgateway

import (
	"encoding/json"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpclient"
)

func TestPermissionScopeFailClosedMatrix(t *testing.T) {
	var scope PermissionScope
	scope.Set("sess-active", []acpclient.MCPServer{
		{Type: "http", Name: SandboxMCPName, URL: "http://127.0.0.1:9001/mcp"},
		{Type: "http", Name: "control-tools", URL: "http://127.0.0.1:9002/mcp"},
	})

	allowOpts := []acpclient.PermissionOption{
		{OptionID: "allow-once", Kind: "allow_once"},
		{OptionID: "reject-once", Kind: "reject_once"},
	}
	allowAlwaysOnly := []acpclient.PermissionOption{
		{OptionID: "allow-always", Kind: "allow_always"},
		{OptionID: "reject-once", Kind: "reject_once"},
	}

	// All 5 known sandbox tools must be allowed.
	for _, tool := range []string{"read_file", "write_file", "edit_file", "list_files", "run_command"} {
		if !IsKnownSandboxTool(tool) {
			t.Fatalf("IsKnownSandboxTool(%q) = false", tool)
		}
		rawInput := json.RawMessage(`{"ServerName":"sandbox","ToolName":"` + tool + `","Arguments":{"path":"a.go","b":1}}`)
		// Canonical match with reordered JSON keys in Args.
		args := json.RawMessage(`{"ToolName":"` + tool + `","ServerName":"sandbox","Arguments":{"b":1,"path":"a.go"}}`)
		req := acpclient.PermissionRequest{
			SessionID: "sess-active",
			ToolCall: acpclient.PermissionToolCall{
				Name:     "call_mcp_tool",
				Kind:     "execute",
				RawInput: rawInput,
				Args:     args,
			},
			Options: allowOpts,
		}
		if got := scope.Evaluate(req); got != acpclient.PermissionAllowOnce {
			t.Fatalf("sandbox tool %q: got %v, want PermissionAllowOnce", tool, got)
		}
	}

	// Declared control-plane MCP server tool is allowed.
	controlReq := acpclient.PermissionRequest{
		SessionID: "sess-active",
		ToolCall: acpclient.PermissionToolCall{
			Name:     "call_mcp_tool",
			Kind:     "execute",
			RawInput: json.RawMessage(`{"ServerName":"control-tools","ToolName":"tracker_api","Arguments":{"operation":"fetch_issue"}}`),
		},
		Options: allowOpts,
	}
	if got := scope.Evaluate(controlReq); got != acpclient.PermissionAllowOnce {
		t.Fatalf("declared control-tools: got %v, want PermissionAllowOnce", got)
	}

	deniedCases := []struct {
		name string
		req  acpclient.PermissionRequest
	}{
		{
			name: "host_builtin_run_command",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall:  acpclient.PermissionToolCall{Name: "run_command", Kind: "execute"},
				Options:   allowOpts,
			},
		},
		{
			name: "wrong_kind",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "read",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file","Arguments":{"path":"a"}}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "non_empty_locations",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:      "call_mcp_tool",
					Kind:      "execute",
					RawInput:  json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file","Arguments":{"path":"a"}}`),
					Locations: []acpclient.PermissionLocation{{Path: "/etc/passwd"}},
				},
				Options: allowOpts,
			},
		},
		{
			name: "mismatched_raw_input_and_args",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file","Arguments":{"path":"a"}}`),
					Args:     json.RawMessage(`{"ServerName":"sandbox","ToolName":"run_command","Arguments":{"command":"id"}}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "unknown_key_in_raw_input",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file","Extra":true}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "wrong_session_id",
			req: acpclient.PermissionRequest{
				SessionID: "sess-other",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file","Arguments":{"path":"a"}}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "undeclared_mcp_server",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"rogue-mcp","ToolName":"read_file"}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "unknown_sandbox_tool",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"host_shell"}`),
				},
				Options: allowOpts,
			},
		},
		{
			name: "allow_always_without_allow_once",
			req: acpclient.PermissionRequest{
				SessionID: "sess-active",
				ToolCall: acpclient.PermissionToolCall{
					Name:     "call_mcp_tool",
					Kind:     "execute",
					RawInput: json.RawMessage(`{"ServerName":"sandbox","ToolName":"read_file"}`),
				},
				Options: allowAlwaysOnly,
			},
		},
	}

	for _, tc := range deniedCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := scope.Evaluate(tc.req); got != acpclient.PermissionDeny {
				t.Fatalf("case %s: got %v, want PermissionDeny", tc.name, got)
			}
		})
	}

	// Clearing scope denies all subsequent requests.
	scope.Clear()
	if got := scope.Evaluate(controlReq); got != acpclient.PermissionDeny {
		t.Fatalf("after Clear: got %v, want PermissionDeny", got)
	}
}
