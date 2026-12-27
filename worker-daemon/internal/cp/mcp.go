package cp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// ErrMCPEmptyResponse is returned when an MCP endpoint answers 2xx with an
// empty response body or an empty result when a decoded output was requested.
var ErrMCPEmptyResponse = errors.New("cp: mcp empty response")

// defaultMCPHTTPClient relies on each call's context.WithTimeout so caller
// timeouts exceeding 30s are honored, and forbids HTTP redirects so bearer
// credentials are never forwarded across redirect targets.
var defaultMCPHTTPClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return errors.New("cp: mcp redirects are forbidden")
	},
}

// MCPClient is the shared JSON-RPC 2.0 Streamable HTTP (`tools/call`) client
// used by worker-daemon stewards, release-steward, and ops deliverables.
type MCPClient struct {
	Endpoint       string
	BearerToken    secret.Secret
	TokenFile      string
	IdentityHeader string
	WorkerID       string
	Timeout        time.Duration
	HTTP           *http.Client

	nextID atomic.Int64
}

type mcpRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpToolContent struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type mcpToolResult struct {
	Content           []mcpToolContent `json:"content,omitempty"`
	StructuredContent json.RawMessage  `json:"structuredContent,omitempty"`
	IsError           bool             `json:"isError,omitempty"`
}

// CallToolRaw invokes tool over JSON-RPC 2.0 Streamable HTTP and returns the
// unwrapped JSON payload (structuredContent, content[].text, or raw result).
// Returned error strings are scrubbed through pkg/secret.
func (c *MCPClient) CallToolRaw(ctx context.Context, tool string, args any) (json.RawMessage, error) {
	if c == nil || strings.TrimSpace(c.Endpoint) == "" {
		return nil, fmt.Errorf("cp: mcp endpoint is not configured for tool %q", tool)
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	body, err := json.Marshal(mcpRPCRequest{
		JSONRPC: "2.0",
		ID:      c.nextID.Add(1),
		Method:  "tools/call",
		Params: map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("cp: encode mcp %s request: %w", tool, err)
	}

	req, err := http.NewRequestWithContext(cctx, http.MethodPost, strings.TrimRight(strings.TrimSpace(c.Endpoint), "/"), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("cp: build mcp %s request: %w", tool, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	tok, err := c.resolveToken()
	if err != nil {
		return nil, fmt.Errorf("cp: read mcp token for %s: %w", tool, err)
	}
	var scrubLiterals []string
	if !tok.IsEmpty() {
		rawTok := tok.Expose()
		scrubLiterals = append(scrubLiterals, rawTok)
		req.Header.Set("Authorization", "Bearer "+rawTok)
	}
	if wid := strings.TrimSpace(c.WorkerID); wid != "" {
		idHdr := strings.TrimSpace(c.IdentityHeader)
		if idHdr == "" {
			idHdr = protocol.DefaultIdentityHeader
		}
		req.Header.Set(idHdr, wid)
	}
	if tid := strings.TrimSpace(TenantIDFromContext(ctx)); tid != "" {
		req.Header.Set(HeaderTenantID, tid)
	}

	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = defaultMCPHTTPClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("cp: mcp %s: %s", tool, secret.Scrub(err.Error(), scrubLiterals...))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("cp: read mcp %s response: %w", tool, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("cp: mcp %s HTTP %d: %s", tool, resp.StatusCode, secret.Scrub(strings.TrimSpace(string(raw)), scrubLiterals...))
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("cp: mcp %s: %w", tool, ErrMCPEmptyResponse)
	}

	payload := raw
	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		extracted, ok := extractMCPSSEJSONPayload(raw)
		if !ok {
			return nil, fmt.Errorf("cp: decode mcp %s sse response: no JSON data event", tool)
		}
		payload = extracted
	}

	var rpcResp mcpRPCResponse
	if err := json.Unmarshal(payload, &rpcResp); err != nil {
		return nil, fmt.Errorf("cp: decode mcp %s rpc response: %w", tool, err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("cp: mcp %s error %d: %s", tool, rpcResp.Error.Code, secret.Scrub(rpcResp.Error.Message, scrubLiterals...))
	}
	if len(bytes.TrimSpace(rpcResp.Result)) == 0 {
		return nil, nil
	}

	var toolRes mcpToolResult
	hasToolRes := json.Unmarshal(rpcResp.Result, &toolRes) == nil &&
		(toolRes.IsError || len(toolRes.StructuredContent) > 0 || len(toolRes.Content) > 0)
	if hasToolRes {
		if toolRes.IsError {
			msg := "tool reported error"
			if len(toolRes.Content) > 0 && strings.TrimSpace(toolRes.Content[0].Text) != "" {
				msg = strings.TrimSpace(toolRes.Content[0].Text)
			}
			return nil, fmt.Errorf("cp: mcp %s failed: %s", tool, secret.Scrub(msg, scrubLiterals...))
		}
		if len(bytes.TrimSpace(toolRes.StructuredContent)) > 0 {
			return toolRes.StructuredContent, nil
		}
		var firstText string
		for _, block := range toolRes.Content {
			txt := strings.TrimSpace(block.Text)
			if txt == "" {
				continue
			}
			if json.Valid([]byte(txt)) {
				return json.RawMessage(txt), nil
			}
			if firstText == "" {
				firstText = txt
			}
		}
		if firstText != "" {
			return json.RawMessage(firstText), nil
		}
	}
	return rpcResp.Result, nil
}

// CallTool invokes tool over JSON-RPC 2.0 Streamable HTTP and decodes the
// unwrapped payload into out when out is non-nil.
func (c *MCPClient) CallTool(ctx context.Context, tool string, args any, out any) error {
	raw, err := c.CallToolRaw(ctx, tool, args)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("cp: mcp %s: %w", tool, ErrMCPEmptyResponse)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("cp: decode mcp %s result: %w", tool, err)
	}
	return nil
}

func (c *MCPClient) resolveToken() (secret.Secret, error) {
	if !c.BearerToken.IsEmpty() {
		return secret.New(strings.TrimSpace(c.BearerToken.Expose())), nil
	}
	if strings.TrimSpace(c.TokenFile) == "" {
		return secret.Secret{}, nil
	}
	raw, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return secret.Secret{}, err
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return secret.Secret{}, fmt.Errorf("token file %q is empty", c.TokenFile)
	}
	return secret.New(tok), nil
}

func extractMCPSSEJSONPayload(raw []byte) ([]byte, bool) {
	var dataLines []string
	var last []byte
	flush := func() {
		if len(dataLines) == 0 {
			return
		}
		candidate := bytes.TrimSpace([]byte(strings.Join(dataLines, "\n")))
		dataLines = dataLines[:0]
		if len(candidate) > 0 && json.Valid(candidate) {
			last = candidate
		}
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			flush()
			continue
		}
		if rest, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(rest))
		}
	}
	flush()
	return last, len(last) > 0
}
