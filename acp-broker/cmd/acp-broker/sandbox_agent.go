package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	maxSandboxAgentLineBytes  = 4 << 20
	maxSandboxAgentRespBytes  = 4 << 20
	maxSandboxToolIterations  = 24
	maxSandboxFileReadBytes   = 256 << 10
	maxSandboxToolOutputBytes = 64 << 10
	defaultSandboxBashTimeout = 30 * time.Second
	maxSandboxBashTimeout     = 120 * time.Second
)

type sandboxAgentConfig struct {
	SessionID    string
	EgressURL    string
	SessionToken secret.Secret
	Model        string
	Workdir      string
	HTTPClient   *http.Client
}

// runSandboxAgent serves a minimal ACP JSON-RPC 2.0 stdio agent inside
// hardened sandboxes (ao-sandbox). It completes headless acp-broker initialize
// and session/new bootstrap cleanly; when AO_EGRESS_URL is configured, each
// session/prompt executes a real multi-turn LLM + confined /workspace tool
// loop against ao-egress (/v1/llm/chat/completions) and streams real
// session/update notifications and token usage.
func runSandboxAgent(_ []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	wd, _ := os.Getwd()
	egressTok := strings.TrimSpace(os.Getenv("AO_EGRESS_TOKEN"))
	if egressTok == "" {
		egressTok = strings.TrimSpace(os.Getenv("AO_SESSION_TOKEN"))
	}
	cfg := sandboxAgentConfig{
		SessionID:    os.Getenv("AO_SESSION_ID"),
		EgressURL:    os.Getenv("AO_EGRESS_URL"),
		SessionToken: secret.New(egressTok),
		Model:        os.Getenv("AO_MODEL"),
		Workdir:      wd,
	}
	if err := serveSandboxAgentWithConfig(ctx, os.Stdin, os.Stdout, cfg); err != nil {
		return 1
	}
	return 0
}

func serveSandboxAgent(ctx context.Context, r io.Reader, w io.Writer, defaultSessionID string) error {
	return serveSandboxAgentWithConfig(ctx, r, w, sandboxAgentConfig{
		SessionID: defaultSessionID,
	})
}

type sandboxChatMessage struct {
	Role       string            `json:"role"`
	Content    any               `json:"content,omitempty"`
	ToolCalls  []sandboxToolCall `json:"tool_calls,omitempty"`
	ToolCallID string            `json:"tool_call_id,omitempty"`
	Name       string            `json:"name,omitempty"`
}

type sandboxToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

func serveSandboxAgentWithConfig(ctx context.Context, r io.Reader, w io.Writer, cfg sandboxAgentConfig) error {
	lines := make(chan []byte, 4)
	readErrCh := make(chan error, 1)
	var readWG sync.WaitGroup
	readWG.Go(func() {
		defer close(lines)
		defer func() {
			if rec := recover(); rec != nil {
				readErrCh <- fmt.Errorf("sandbox-agent stdin reader panic: %v", rec)
			}
		}()
		br := bufio.NewReader(r)
		for {
			line, err := readBoundedLine(br, maxSandboxAgentLineBytes)
			if len(line) > 0 {
				select {
				case lines <- line:
				case <-ctx.Done():
					readErrCh <- nil
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					readErrCh <- nil
				} else {
					readErrCh <- err
				}
				return
			}
		}
	})

	sessionID := strings.TrimSpace(cfg.SessionID)
	if sessionID == "" {
		sessionID = newSandboxSessionID()
	}
	egressURL := strings.TrimRight(strings.TrimSpace(cfg.EgressURL), "/")
	sessionTok := strings.TrimSpace(cfg.SessionToken.Expose())
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = "default"
	}
	baseWorkdir := strings.TrimSpace(cfg.Workdir)
	if baseWorkdir == "" {
		if wd, err := os.Getwd(); err == nil {
			baseWorkdir = wd
		}
	}
	if absBase, err := filepath.Abs(baseWorkdir); err == nil {
		if realBase, rerr := filepath.EvalSymlinks(absBase); rerr == nil {
			baseWorkdir = realBase
		} else {
			baseWorkdir = absBase
		}
	}
	workdir := baseWorkdir
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: 2 * time.Minute,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12},
			},
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	var history []sandboxChatMessage

	writeMsg := func(msg any) error {
		b, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case raw, ok := <-lines:
			if !ok {
				return <-readErrCh
			}
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) == 0 {
				continue
			}
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := json.Unmarshal(trimmed, &req); err != nil {
				continue
			}
			hasID := len(bytes.TrimSpace(req.ID)) > 0 && string(bytes.TrimSpace(req.ID)) != "null"

			switch req.Method {
			case "initialize":
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"protocolVersion": 1,
							"agentInfo": map[string]string{
								"name":    "ao-sandbox-agent",
								"version": "1.0",
							},
						},
					}); err != nil {
						return err
					}
				}
			case "session/new":
				var p struct {
					Cwd string `json:"cwd"`
				}
				if json.Unmarshal(req.Params, &p) == nil && strings.TrimSpace(p.Cwd) != "" {
					if absCwd, cerr := filepath.Abs(strings.TrimSpace(p.Cwd)); cerr == nil {
						if realCwd, rerr := filepath.EvalSymlinks(absCwd); rerr == nil {
							if info, serr := os.Stat(realCwd); serr == nil && info.IsDir() {
								if baseWorkdir == "" || realCwd == baseWorkdir || strings.HasPrefix(realCwd, baseWorkdir+string(filepath.Separator)) {
									workdir = realCwd
								}
							}
						}
					}
				}
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"sessionId": sessionID,
						},
					}); err != nil {
						return err
					}
				}
			case "session/load":
				var p struct {
					SessionID string `json:"sessionId"`
				}
				if json.Unmarshal(req.Params, &p) == nil && strings.TrimSpace(p.SessionID) != "" {
					sessionID = strings.TrimSpace(p.SessionID)
				}
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{},
					}); err != nil {
						return err
					}
				}
			case "session/prompt":
				if egressURL == "" {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": sessionID,
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content": map[string]string{
									"type": "text",
									"text": "Interactive sandbox session is active and ready.",
								},
							},
						},
					}); err != nil {
						return err
					}
					if hasID {
						if err := writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"result": map[string]any{
								"stopReason": "end_turn",
							},
						}); err != nil {
							return err
						}
					}
					continue
				}

				promptText := extractSandboxPromptText(req.Params)
				if promptText == "" {
					if hasID {
						if err := writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error": map[string]any{
								"code":    -32602,
								"message": "empty prompt",
							},
						}); err != nil {
							return err
						}
					}
					continue
				}

				history = append(history, sandboxChatMessage{Role: "user", Content: promptText})
				res, updatedHist, turnErr := runSandboxLLMTurn(ctx, client, egressURL, sessionTok, sessionID, model, workdir, history, writeMsg)
				history = updatedHist
				if turnErr != nil {
					if hasID {
						if err := writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error": map[string]any{
								"code":    -32000,
								"message": turnErr.Error(),
							},
						}); err != nil {
							return err
						}
					}
					continue
				}
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  res,
					}); err != nil {
						return err
					}
				}
			case "session/cancel", "session/close":
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{},
					}); err != nil {
						return err
					}
				}
			default:
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"error": map[string]any{
							"code":    -32601,
							"message": "method not found: " + req.Method,
						},
					}); err != nil {
						return err
					}
				}
			}
		}
	}
}

func extractSandboxPromptText(raw json.RawMessage) string {
	var params map[string]any
	if err := json.Unmarshal(raw, &params); err != nil || params == nil {
		return ""
	}
	if s, ok := params["text"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	switch p := params["prompt"].(type) {
	case string:
		return strings.TrimSpace(p)
	case []any:
		var parts []string
		for _, item := range p {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if txt, ok := m["text"].(string); ok && strings.TrimSpace(txt) != "" {
				parts = append(parts, txt)
			}
		}
		return strings.TrimSpace(strings.Join(parts, "\n"))
	}
	return ""
}

func sandboxEgressChatURL(base string) string {
	b := strings.TrimRight(strings.TrimSpace(base), "/")
	switch {
	case strings.HasSuffix(b, "/chat/completions"):
		return b
	case strings.HasSuffix(b, "/v1/llm"):
		return b + "/chat/completions"
	default:
		return b + "/v1/llm/chat/completions"
	}
}

func sandboxSystemPrompt(forgeEnabled bool) string {
	var b strings.Builder
	b.WriteString("You are running inside an isolated AO sandbox workspace (/workspace). ")
	b.WriteString("File edits happen inside this sandbox and do not modify the user's host workspace until they apply changes (e.g. `ao session diff` / `ao session apply`).\n")
	if forgeEnabled {
		b.WriteString("Zero-credential GitHub egress is enabled for this session via `ao-egress` -> `nono`:\n")
		b.WriteString("- No real GitHub credentials exist inside this sandbox. `$GH_TOKEN` is an intentional placeholder (`ao-egress-injected`); do not treat it as an error or run `gh auth status`.\n")
		b.WriteString("- `git fetch`, `git ls-remote`, and `git push` against `origin` authenticate automatically through the egress proxy (subject to the session's read/write repository policy).\n")
		b.WriteString("- For GitHub PRs, issues, comments, and checks, use REST paths under `/repos/<owner>/<repo>/...` via `gh api repos/<owner>/<repo>/...` (or `curl https://api.github.com/repos/<owner>/<repo>/...`).\n")
		b.WriteString("- Do NOT use high-level `gh` subcommands that call `/graphql` or `/user` (`gh pr create`, `gh issue create`, `gh pr list`, `gh auth status`): `ao-egress` intentionally blocks `/graphql` and non-repo endpoints to enforce strict per-repository isolation. Example PR creation: `gh api repos/<owner>/<repo>/pulls -f title=\"...\" -f head=\"<branch>\" -f base=\"main\" -f body=\"...\"`.\n")
	} else {
		b.WriteString("Outbound GitHub/internet egress is disabled by policy for this session (zero-credential offline sandbox). ")
		b.WriteString("Local file, git, build, and test commands work inside `/workspace`. If the user wants sandbox-initiated `git fetch`/`git push`/GitHub API access, tell them to enable `forge_access: read` or `write` in `~/.config/ao/config.yml` or pass `--forge-access read|write`.\n")
	}
	return b.String()
}

func sandboxWorkspaceTools(forgeEnabled bool) []map[string]any {
	bashDesc := "Execute a shell command inside the isolated sandbox workspace (for git, tests, builds, etc.)."
	if forgeEnabled {
		bashDesc += " Git fetch/push authenticate via the zero-credential egress proxy; for GitHub PRs/issues use REST via `gh api repos/<owner>/<repo>/...` (not GraphQL subcommands like `gh pr create` or `gh auth status`)."
	}
	return []map[string]any{
		{
			"type": "function",
			"function": map[string]any{
				"name":        "read_file",
				"description": "Read a UTF-8 file relative to the sandbox workspace.",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path": map[string]any{"type": "string"},
					},
					"required": []string{"path"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "write_file",
				"description": "Write UTF-8 text to a file relative to the sandbox workspace.",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":    map[string]any{"type": "string"},
						"content": map[string]any{"type": "string"},
					},
					"required": []string{"path", "content"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "edit_file",
				"description": "Replace exact text in a UTF-8 file relative to the sandbox workspace.",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":        map[string]any{"type": "string"},
						"target":      map[string]any{"type": "string"},
						"replacement": map[string]any{"type": "string"},
					},
					"required": []string{"path", "target", "replacement"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "grep",
				"description": "Search files inside the sandbox workspace using ripgrep (rg) or regex.",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"pattern": map[string]any{"type": "string"},
						"path":    map[string]any{"type": "string"},
						"glob":    map[string]any{"type": "string"},
					},
					"required": []string{"pattern"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "bash",
				"description": bashDesc,
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"command":         map[string]any{"type": "string"},
						"timeout_seconds": map[string]any{"type": "integer"},
					},
					"required": []string{"command"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "list_files",
				"description": "List entries inside a directory relative to the sandbox workspace.",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path": map[string]any{"type": "string"},
					},
				},
			},
		},
	}
}

func runSandboxLLMTurn(
	ctx context.Context,
	client *http.Client,
	egressURL string,
	sessionTok string,
	sessionID string,
	model string,
	workdir string,
	history []sandboxChatMessage,
	writeMsg func(any) error,
) (map[string]any, []sandboxChatMessage, error) {
	endpoint := sandboxEgressChatURL(egressURL)
	forgeEnabled := strings.TrimSpace(os.Getenv("AO_FORGE_PROXY_URL")) != ""
	tools := sandboxWorkspaceTools(forgeEnabled)
	sysMsg := sandboxChatMessage{
		Role:    "system",
		Content: sandboxSystemPrompt(forgeEnabled),
	}
	var totalIn, totalOut int64

	for step := range maxSandboxToolIterations {
		outbound := make([]sandboxChatMessage, 0, 1+len(history))
		outbound = append(outbound, sysMsg)
		outbound = append(outbound, history...)
		payload := map[string]any{
			"model":    model,
			"messages": outbound,
			"tools":    tools,
			"stream":   false,
		}
		rawReq, err := json.Marshal(payload)
		if err != nil {
			return nil, history, err
		}
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq)) // #nosec G704 -- operator-configured AO_EGRESS_URL
		if err != nil {
			return nil, history, err
		}
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Accept", "application/json")
		httpReq.Header.Set("X-Ortus-Session-Mode", "interactive")
		if sessionTok != "" {
			httpReq.Header.Set("Authorization", "Bearer "+sessionTok)
			httpReq.Header.Set("X-Session-Token", sessionTok)
		}

		resp, err := client.Do(httpReq) // #nosec G704 -- operator-configured AO_EGRESS_URL
		if err != nil {
			return nil, history, fmt.Errorf("egress request failed: %w", err)
		}
		rawResp, rerr := io.ReadAll(io.LimitReader(resp.Body, maxSandboxAgentRespBytes))
		_ = resp.Body.Close()
		if rerr != nil {
			return nil, history, fmt.Errorf("read egress response: %w", rerr)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := strings.TrimSpace(string(rawResp))
			if len(snippet) > 512 {
				snippet = snippet[:512] + "...(truncated)"
			}
			return nil, history, fmt.Errorf("egress HTTP %d: %s", resp.StatusCode, snippet)
		}

		var parsed struct {
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Message      struct {
					Content          string            `json:"content"`
					ReasoningContent string            `json:"reasoning_content"`
					Reasoning        string            `json:"reasoning"`
					ToolCalls        []sandboxToolCall `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
			Usage struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(rawResp, &parsed); err != nil {
			return nil, history, fmt.Errorf("decode egress response: %w", err)
		}
		totalIn += parsed.Usage.PromptTokens
		totalOut += parsed.Usage.CompletionTokens

		var text, thinking string
		var calls []sandboxToolCall
		if len(parsed.Choices) > 0 {
			msg := parsed.Choices[0].Message
			text = msg.Content
			thinking = strings.TrimSpace(msg.ReasoningContent)
			if thinking == "" {
				thinking = strings.TrimSpace(msg.Reasoning)
			}
			calls = msg.ToolCalls
		}
		history = append(history, sandboxChatMessage{
			Role:      "assistant",
			Content:   text,
			ToolCalls: calls,
		})

		if thinking != "" {
			if err := writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update": map[string]any{
						"sessionUpdate": "agent_thought_chunk",
						"content": map[string]string{
							"type": "text",
							"text": thinking,
						},
					},
				},
			}); err != nil {
				return nil, history, err
			}
		}

		if text != "" || len(calls) == 0 {
			upd := map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content": map[string]string{
					"type": "text",
					"text": text,
				},
			}
			if totalIn > 0 || totalOut > 0 {
				upd["usage"] = map[string]any{
					"input_tokens":  totalIn,
					"output_tokens": totalOut,
				}
			}
			if err := writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update":    upd,
				},
			}); err != nil {
				return nil, history, err
			}
		}

		if len(calls) == 0 {
			return map[string]any{
				"stopReason": "end_turn",
				"usage": map[string]any{
					"inputTokens":  totalIn,
					"outputTokens": totalOut,
					"totalTokens":  totalIn + totalOut,
				},
			}, history, nil
		}

		for _, tc := range calls {
			toolOut, toolErr := executeSandboxWorkspaceTool(ctx, workdir, tc.Function.Name, tc.Function.Arguments)
			status := "completed"
			if toolErr != nil {
				status = "failed"
				toolOut = "error: " + toolErr.Error()
			}
			if err := writeMsg(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sessionID,
					"update": map[string]any{
						"sessionUpdate": "tool_call_update",
						"toolCallId":    tc.ID,
						"title":         tc.Function.Name,
						"status":        status,
					},
				},
			}); err != nil {
				return nil, history, err
			}
			history = append(history, sandboxChatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Name:       tc.Function.Name,
				Content:    toolOut,
			})
		}

		if step == maxSandboxToolIterations-1 {
			return map[string]any{
				"stopReason": "max_turn_requests",
				"usage": map[string]any{
					"inputTokens":  totalIn,
					"outputTokens": totalOut,
					"totalTokens":  totalIn + totalOut,
				},
			}, history, nil
		}
	}

	return map[string]any{
		"stopReason": "end_turn",
		"usage": map[string]any{
			"inputTokens":  totalIn,
			"outputTokens": totalOut,
			"totalTokens":  totalIn + totalOut,
		},
	}, history, nil
}

func executeSandboxWorkspaceTool(ctx context.Context, workdir, name, rawArgs string) (string, error) {
	var args map[string]any
	if strings.TrimSpace(rawArgs) != "" {
		if err := json.Unmarshal([]byte(rawArgs), &args); err != nil {
			return "", fmt.Errorf("invalid tool arguments: %w", err)
		}
	}
	if args == nil {
		args = map[string]any{}
	}
	relPath, _ := args["path"].(string)

	// Normalize bare or qualified names (e.g. "sandbox__write_file" -> "write_file").
	if _, after, ok := strings.Cut(name, "__"); ok {
		name = after
	}

	switch name {
	case "read_file":
		cleanRel, err := cleanSandboxRelPath(relPath)
		if err != nil {
			return "", err
		}
		root, err := os.OpenRoot(workdir)
		if err != nil {
			return "", err
		}
		defer func() { _ = root.Close() }()
		f, err := root.Open(cleanRel)
		if err != nil {
			return "", err
		}
		defer func() { _ = f.Close() }()
		b, err := io.ReadAll(io.LimitReader(f, maxSandboxFileReadBytes))
		if err != nil {
			return "", err
		}
		return string(b), nil

	case "write_file":
		cleanRel, err := cleanSandboxRelPath(relPath)
		if err != nil {
			return "", err
		}
		root, err := os.OpenRoot(workdir)
		if err != nil {
			return "", err
		}
		defer func() { _ = root.Close() }()
		if dir := filepath.Dir(cleanRel); dir != "." && dir != "" {
			if err := mkdirAllInRoot(root, dir, 0o750); err != nil {
				return "", err
			}
		}
		content, _ := args["content"].(string)
		f, err := root.OpenFile(cleanRel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return "", err
		}
		_, werr := f.Write([]byte(content))
		cerr := f.Close()
		if werr != nil {
			return "", werr
		}
		if cerr != nil {
			return "", cerr
		}
		return fmt.Sprintf("wrote %d bytes to %s", len(content), relPath), nil

	case "edit_file":
		cleanRel, err := cleanSandboxRelPath(relPath)
		if err != nil {
			return "", err
		}
		targetText, _ := args["target"].(string)
		replacement, _ := args["replacement"].(string)
		if targetText == "" {
			return "", errors.New("edit_file requires non-empty target")
		}
		root, err := os.OpenRoot(workdir)
		if err != nil {
			return "", err
		}
		defer func() { _ = root.Close() }()
		rf, err := root.Open(cleanRel)
		if err != nil {
			return "", err
		}
		raw, rerr := io.ReadAll(io.LimitReader(rf, maxSandboxFileReadBytes+1))
		_ = rf.Close()
		if rerr != nil {
			return "", rerr
		}
		if len(raw) > maxSandboxFileReadBytes {
			return "", fmt.Errorf("file %s exceeds maximum editable size (%d bytes)", relPath, maxSandboxFileReadBytes)
		}
		orig := string(raw)
		count := strings.Count(orig, targetText)
		if count == 0 {
			return "", fmt.Errorf("target text not found in %s", relPath)
		}
		updated := strings.ReplaceAll(orig, targetText, replacement)
		wf, err := root.OpenFile(cleanRel, os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return "", err
		}
		_, werr := wf.Write([]byte(updated))
		cerr := wf.Close()
		if werr != nil {
			return "", werr
		}
		if cerr != nil {
			return "", cerr
		}
		return fmt.Sprintf("replaced %d occurrence(s) in %s", count, relPath), nil

	case "grep":
		pattern, _ := args["pattern"].(string)
		if strings.TrimSpace(pattern) == "" {
			return "", errors.New("grep requires non-empty pattern")
		}
		searchRel := strings.TrimSpace(relPath)
		if searchRel == "" {
			searchRel = "."
		}
		searchRoot, err := confineSandboxPath(workdir, searchRel)
		if err != nil {
			return "", err
		}
		globFilter, _ := args["glob"].(string)
		return executeSandboxGrep(ctx, workdir, searchRoot, pattern, globFilter)

	case "bash":
		command, _ := args["command"].(string)
		if strings.TrimSpace(command) == "" {
			return "", errors.New("bash requires non-empty command")
		}
		timeout := defaultSandboxBashTimeout
		if rawSecs, ok := args["timeout_seconds"].(float64); ok && rawSecs > 0 {
			d := time.Duration(rawSecs) * time.Second
			timeout = min(d, maxSandboxBashTimeout)
		}
		return executeSandboxBash(ctx, workdir, command, timeout)

	case "list_files":
		if strings.TrimSpace(relPath) == "" {
			relPath = "."
		}
		target, err := confineSandboxPath(workdir, relPath)
		if err != nil {
			return "", err
		}
		entries, err := os.ReadDir(target)
		if err != nil {
			return "", err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			n := e.Name()
			if e.IsDir() {
				n += "/"
			}
			names = append(names, n)
		}
		slices.Sort(names)
		return strings.Join(names, "\n"), nil

	default:
		return "", fmt.Errorf("unsupported workspace tool %q", name)
	}
}

type boundedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
			b.truncated = true
		} else {
			_, _ = b.buf.Write(p)
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	s := b.buf.String()
	if b.truncated {
		s += "\n... (output truncated)"
	}
	return s
}

func sandboxToolChildEnv() []string {
	forgeProxy := strings.TrimSpace(os.Getenv("AO_FORGE_PROXY_URL"))
	stripped := map[string]struct{}{
		"AO_SESSION_TOKEN":     {},
		"AO_EGRESS_TOKEN":      {},
		"AO_CONTROL_TOKEN":     {},
		"AO_OTLP_BEARER_TOKEN": {},
	}
	if forgeProxy != "" {
		stripped["HTTP_PROXY"] = struct{}{}
		stripped["HTTPS_PROXY"] = struct{}{}
		stripped["http_proxy"] = struct{}{}
		stripped["https_proxy"] = struct{}{}
		stripped["GH_TOKEN"] = struct{}{}
		stripped["GITHUB_TOKEN"] = struct{}{}
	}
	env := os.Environ()
	out := make([]string, 0, len(env)+6)
	for _, kv := range env {
		k, _, ok := strings.Cut(kv, "=")
		if ok {
			if _, drop := stripped[k]; drop {
				continue
			}
		}
		out = append(out, kv)
	}
	if forgeProxy != "" {
		out = append(out,
			"HTTP_PROXY="+forgeProxy,
			"HTTPS_PROXY="+forgeProxy,
			"http_proxy="+forgeProxy,
			"https_proxy="+forgeProxy,
			"GH_TOKEN=ao-egress-injected",
			"GIT_TERMINAL_PROMPT=0",
		)
	}
	return out
}

func executeSandboxGrep(ctx context.Context, workdir, searchRoot, pattern, globFilter string) (string, error) {
	if rgBin, err := exec.LookPath("rg"); err == nil {
		grepCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		args := []string{
			"--line-number",
			"--no-heading",
			"--color=never",
			"--max-count=50",
			"--max-filesize=1M",
			"--glob", "!.git/**",
		}
		if g := strings.TrimSpace(globFilter); g != "" {
			args = append(args, "--glob", g)
		}
		args = append(args, "--", pattern, searchRoot)

		cmd := exec.CommandContext(grepCtx, rgBin, args...) // #nosec G204 -- rgBin resolved via LookPath with fixed flags and '--' separator
		cmd.Dir = workdir
		cmd.Env = sandboxToolChildEnv()
		outBuf := &boundedBuffer{limit: maxSandboxToolOutputBytes}
		cmd.Stdout = outBuf
		cmd.Stderr = outBuf
		runErr := cmd.Run()
		if runErr != nil {
			if exitErr, ok := errors.AsType[*exec.ExitError](runErr); ok && exitErr.ExitCode() == 1 {
				return "(no matches)", nil
			}
			out := strings.TrimSpace(outBuf.String())
			if out != "" {
				return "", fmt.Errorf("rg failed: %s", out)
			}
			return "", fmt.Errorf("rg failed: %w", runErr)
		}
		// Normalize absolute prefix to workspace-relative paths.
		relOut := strings.ReplaceAll(outBuf.String(), workdir+string(filepath.Separator), "")
		if strings.TrimSpace(relOut) == "" {
			return "(no matches)", nil
		}
		return strings.TrimRight(relOut, "\n"), nil
	}

	return executeSandboxGrepGo(workdir, searchRoot, pattern, globFilter)
}

func executeSandboxGrepGo(workdir, searchRoot, pattern, globFilter string) (string, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return "", fmt.Errorf("invalid grep pattern: %w", err)
	}
	root, err := os.OpenRoot(workdir)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()

	var out boundedBuffer
	out.limit = maxSandboxToolOutputBytes
	matches := 0
	const maxTotalMatches = 200

	walkErr := filepath.WalkDir(searchRoot, func(path string, d os.DirEntry, werr error) error {
		if werr != nil {
			return nil //nolint:nilerr // skip unreadable files during workspace grep
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if matches >= maxTotalMatches || out.truncated {
			return filepath.SkipAll
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil //nolint:nilerr // skip vanished/unstatable entry during grep
		}
		if !info.Mode().IsRegular() || info.Size() > 1<<20 {
			return nil
		}
		rel, rerr := filepath.Rel(workdir, path)
		if rerr != nil {
			return nil //nolint:nilerr // skip paths outside workspace root
		}
		if g := strings.TrimSpace(globFilter); g != "" {
			matched, merr := filepath.Match(g, filepath.Base(rel))
			if merr != nil {
				return fmt.Errorf("invalid glob %q: %w", g, merr)
			}
			if !matched {
				return nil
			}
		}
		data, rerr := root.ReadFile(rel)
		if rerr != nil {
			return nil //nolint:nilerr // skip unreadable files during workspace grep
		}
		if bytes.IndexByte(data, 0) >= 0 {
			return nil
		}
		scanner := bufio.NewScanner(bytes.NewReader(data))
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		lineNo := 0
		for scanner.Scan() {
			lineNo++
			line := scanner.Text()
			if re.MatchString(line) {
				_, _ = fmt.Fprintf(&out, "%s:%d:%s\n", rel, lineNo, line)
				matches++
				if matches >= maxTotalMatches || out.truncated {
					break
				}
			}
		}
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, filepath.SkipAll) {
		return "", walkErr
	}
	if matches == 0 {
		return "(no matches)", nil
	}
	return strings.TrimRight(out.String(), "\n"), nil
}

func executeSandboxBash(ctx context.Context, workdir, command string, timeout time.Duration) (string, error) {
	if strings.TrimSpace(workdir) == "" {
		return "", errors.New("workspace directory is not configured")
	}
	bashCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	shellBin := "/bin/bash"
	if _, err := os.Stat(shellBin); err != nil {
		shellBin = "/bin/sh"
	}
	cmd := exec.CommandContext(bashCtx, shellBin, "-lc", command) // #nosec G204 -- intentional sandboxed bash tool execution inside isolated ao-sandbox container
	cmd.Dir = workdir
	cmd.Env = sandboxToolChildEnv()
	configureBashProcessGroup(cmd)
	outBuf := &boundedBuffer{limit: maxSandboxToolOutputBytes}
	cmd.Stdout = outBuf
	cmd.Stderr = outBuf

	err := cmd.Run()
	output := strings.TrimRight(outBuf.String(), "\n")
	if err != nil {
		if errors.Is(bashCtx.Err(), context.DeadlineExceeded) {
			if output != "" {
				return "", fmt.Errorf("command timed out after %s:\n%s", timeout, output)
			}
			return "", fmt.Errorf("command timed out after %s", timeout)
		}
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			if output != "" {
				return fmt.Sprintf("exit_code=%d\n%s", exitErr.ExitCode(), output), nil
			}
			return fmt.Sprintf("exit_code=%d", exitErr.ExitCode()), nil
		}
		return "", fmt.Errorf("bash execution failed: %w", err)
	}
	if output == "" {
		return "exit_code=0", nil
	}
	return fmt.Sprintf("exit_code=0\n%s", output), nil
}

func cleanSandboxRelPath(rel string) (string, error) {
	cleanRel := strings.TrimSpace(rel)
	if cleanRel == "" {
		return "", errors.New("path is required")
	}
	if filepath.IsAbs(cleanRel) || strings.ContainsRune(cleanRel, 0) {
		return "", fmt.Errorf("path %q must be relative to workspace", rel)
	}
	cleaned := filepath.Clean(cleanRel)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace root", rel)
	}
	return cleaned, nil
}

func mkdirAllInRoot(root *os.Root, relDir string, perm os.FileMode) error {
	cleaned := filepath.Clean(relDir)
	if cleaned == "." || cleaned == "" {
		return nil
	}
	parts := strings.Split(filepath.ToSlash(cleaned), "/")
	cur := ""
	for _, p := range parts {
		if p == "" || p == "." {
			continue
		}
		if cur == "" {
			cur = p
		} else {
			cur = cur + "/" + p
		}
		if err := root.Mkdir(cur, perm); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
	}
	return nil
}

func confineSandboxPath(workdir, rel string) (string, error) {
	if strings.TrimSpace(workdir) == "" {
		return "", errors.New("workspace directory is not configured")
	}
	root, err := filepath.Abs(workdir)
	if err != nil {
		return "", err
	}
	if realRoot, rerr := filepath.EvalSymlinks(root); rerr == nil {
		root = realRoot
	}
	cleanRel := strings.TrimSpace(rel)
	if cleanRel == "" {
		return "", errors.New("path is required")
	}
	if filepath.IsAbs(cleanRel) {
		return "", fmt.Errorf("path %q must be relative to workspace", rel)
	}
	candidate := filepath.Clean(filepath.Join(root, cleanRel))
	if candidate != root && !strings.HasPrefix(candidate, root+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace root", rel)
	}
	if resolved, rerr := filepath.EvalSymlinks(candidate); rerr == nil {
		if resolved != root && !strings.HasPrefix(resolved, root+string(filepath.Separator)) {
			return "", fmt.Errorf("symlink %q escapes workspace root", rel)
		}
	}
	return candidate, nil
}

func readBoundedLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var out []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(out)+len(frag) > maxBytes {
			return nil, errors.New("acp-broker: sandbox-agent input line too large")
		}
		out = append(out, frag...)
		if err == nil {
			return out, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return out, err
	}
}

func newSandboxSessionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "sb-session"
	}
	return "sb-" + hex.EncodeToString(b[:])
}
