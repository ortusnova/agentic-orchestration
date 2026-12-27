package aocli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	rpcBackendError = -32000
	rpcAuthError    = -32001
)

// MCPBridgeOptions configures RunMCPStdioBridge.
type MCPBridgeOptions struct {
	URL         string
	Token       secret.Secret
	Cookie      string
	Headers     map[string]string
	ResolveAuth func(ctx context.Context) (resolvedClientAuth, error)
	Timeout     time.Duration
	HTTPClient  *http.Client
	Stdin       io.Reader
	Stdout      io.Writer
}

// ResolveMCPEndpoint normalizes a base ao-control URL or explicit MCP endpoint
// URL into the target Streamable HTTP MCP URL (defaulting to /mcp/remote).
func ResolveMCPEndpoint(rawURL string) (string, error) {
	cleaned := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if !strings.HasPrefix(cleaned, "http://") && !strings.HasPrefix(cleaned, "https://") {
		return "", fmt.Errorf("invalid MCP URL %q: expected http:// or https://", rawURL)
	}
	u, err := url.Parse(cleaned)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid MCP URL %q", rawURL)
	}
	if strings.HasSuffix(u.Path, "/mcp/remote") || strings.HasSuffix(u.Path, "/mcp/workstream") || strings.Contains(u.Path, "/mcp/") {
		return cleaned, nil
	}
	return cleaned + "/mcp/remote", nil
}

// RunMCPStdioBridge bridges newline-delimited JSON-RPC 2.0 MCP requests on
// stdin to Streamable HTTP MCP (POST /mcp/remote) and writes responses to
// stdout with secret redaction.
func RunMCPStdioBridge(ctx context.Context, opts MCPBridgeOptions) error {
	endpoint, err := ResolveMCPEndpoint(opts.URL)
	if err != nil {
		return err
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: timeout}
	}
	tok := strings.TrimSpace(opts.Token.Expose())
	ck := strings.TrimSpace(opts.Cookie)
	hdrs := opts.Headers

	br := bufio.NewReader(opts.Stdin)
	sessionID := ""

	for {
		line, readErr := br.ReadString('\n')
		if line != "" {
			stripped := strings.TrimSpace(line)
			if stripped != "" {
				reqTok, reqCookie, reqHdrs := tok, ck, hdrs
				if opts.ResolveAuth != nil {
					if dynamic, aerr := opts.ResolveAuth(ctx); aerr == nil {
						if dynamic.Token != "" {
							reqTok = strings.TrimSpace(dynamic.Token)
						}
						if dynamic.Cookie != "" {
							reqCookie = strings.TrimSpace(dynamic.Cookie)
						}
						if len(dynamic.Headers) > 0 {
							reqHdrs = dynamic.Headers
						}
					}
				}
				secrets := []string{reqTok, reqCookie}
				var err2 error
				sessionID, err2 = forwardMCPMessage(ctx, hc, endpoint, stripped, reqTok, reqCookie, reqHdrs, sessionID, secrets, opts.Stdout)
				if err2 != nil {
					return err2
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			return readErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func forwardMCPMessage(
	ctx context.Context,
	hc *http.Client,
	endpoint string,
	payload string,
	token string,
	cookie string,
	extraHeaders map[string]string,
	sessionID string,
	secrets []string,
	stdout io.Writer,
) (string, error) {
	rpcID, hasID := extractJSONRPCID(payload)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(payload))
	if err != nil {
		if hasID {
			if werr := writeMCPRPCError(stdout, rpcID, rpcBackendError, Redact(fmt.Sprintf("remote MCP bridge error: %v", err), secrets...)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if cookie != "" {
		req.Header.Add("Cookie", "workbench_session="+cookie)
	}
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}

	resp, err := hc.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return sessionID, err
		}
		if hasID {
			if werr := writeMCPRPCError(stdout, rpcID, rpcBackendError, Redact(fmt.Sprintf("remote MCP bridge error: %v", err), secrets...)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}
	defer func() { _ = resp.Body.Close() }()

	if sid := strings.TrimSpace(resp.Header.Get("Mcp-Session-Id")); sid != "" {
		sessionID = sid
	}

	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, resp.Body)
		return sessionID, nil
	}

	ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if strings.HasPrefix(ct, "text/event-stream") && resp.StatusCode < 400 {
		err := ParseSSE(resp.Body, func(ev SSEEvent) error {
			raw := strings.TrimSpace(ev.Raw)
			if raw == "" {
				return nil
			}
			clean := Redact(compactJSONLine(raw), secrets...)
			_, werr := io.WriteString(stdout, clean+"\n")
			return werr
		})
		if err != nil && hasID {
			if werr := writeMCPRPCError(stdout, rpcID, rpcBackendError, Redact(fmt.Sprintf("remote MCP stream error: %v", err), secrets...)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		if hasID {
			if werr := writeMCPRPCError(stdout, rpcID, rpcBackendError, Redact(fmt.Sprintf("remote MCP read error: %v", err), secrets...)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}
	trimmed := bytes.TrimSpace(bodyBytes)
	if len(trimmed) == 0 {
		if resp.StatusCode >= 400 && hasID {
			code := rpcBackendError
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				code = rpcAuthError
			}
			if werr := writeMCPRPCError(stdout, rpcID, code, fmt.Sprintf("remote MCP HTTP %d", resp.StatusCode)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}

	// If server returned a valid JSON-RPC envelope (even with HTTP 4xx/5xx), forward it directly.
	var probe map[string]any
	if json.Unmarshal(trimmed, &probe) == nil && probe["jsonrpc"] == "2.0" {
		clean := Redact(compactJSONLine(string(trimmed)), secrets...)
		_, werr := io.WriteString(stdout, clean+"\n")
		return sessionID, werr
	}

	if resp.StatusCode >= 400 {
		if hasID {
			_, msg, _ := extractError(resp.StatusCode, trimmed)
			code := rpcBackendError
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				code = rpcAuthError
			}
			if werr := writeMCPRPCError(stdout, rpcID, code, Redact(msg, secrets...)); werr != nil {
				return sessionID, werr
			}
		}
		return sessionID, nil
	}

	clean := Redact(compactJSONLine(string(trimmed)), secrets...)
	_, werr := io.WriteString(stdout, clean+"\n")
	return sessionID, werr
}

func extractJSONRPCID(raw string) (any, bool) {
	var parsed map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil || parsed == nil {
		return nil, false
	}
	id, ok := parsed["id"]
	if !ok || id == nil {
		return nil, false
	}
	switch id.(type) {
	case string, float64:
		return id, true
	default:
		return nil, false
	}
}

func compactJSONLine(raw string) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(raw)); err == nil {
		return buf.String()
	}
	return strings.ReplaceAll(strings.TrimSpace(raw), "\n", " ")
}

func writeMCPRPCError(w io.Writer, id any, code int, msg string) error {
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	_, err = io.WriteString(w, string(raw)+"\n")
	return err
}
