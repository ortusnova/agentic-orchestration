package acpgateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const fakeGatewayAgyEnv = "ACPGATEWAY_FAKE_AGY_MODE"

func TestMain(m *testing.M) {
	if mode := os.Getenv(fakeGatewayAgyEnv); mode != "" {
		os.Exit(runFakeGatewayAgy(mode))
	}
	os.Exit(m.Run())
}

// runFakeGatewayAgy implements a self-exec fake `agy` binary speaking ACP
// JSON-RPC 2.0 on stdio, verifying isolation flags, calling the internal
// sandbox MCP relay, exercising fail-closed host RPCs and permissions, testing
// the L7 CONNECT proxy, and simulating quota exhaustion with a grandchild.
func runFakeGatewayAgy(mode string) int {
	wantFlags := []string{
		"acp",
		"--stdio",
		"--process-per-session",
		"--include-default-customizations=false",
		"--disable-telemetry",
	}
	for _, f := range wantFlags {
		if !slices.Contains(os.Args[1:], f) {
			fmt.Fprintf(os.Stderr, "missing flag %s\n", f)
			return 2
		}
	}

	if pidFile := os.Getenv("FAKE_AGY_CHILD_PID_FILE"); pidFile != "" && runtime.GOOS != "windows" {
		cmd := exec.Command("sleep", "60")
		if err := cmd.Start(); err == nil {
			_ = os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
		}
	}

	var writeMu sync.Mutex
	send := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		writeMu.Lock()
		_, _ = os.Stdout.Write(b)
		writeMu.Unlock()
	}

	type rawMsg struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Method  string          `json:"method,omitempty"`
		Params  json.RawMessage `json:"params,omitempty"`
		Result  json.RawMessage `json:"result,omitempty"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error,omitempty"`
	}

	var pendingMu sync.Mutex
	pending := map[string]chan rawMsg{}
	var nextServerID int64 = 5000
	callClient := func(method string, params any) rawMsg {
		nextServerID++
		id := nextServerID
		key := strconv.FormatInt(id, 10)
		ch := make(chan rawMsg, 1)
		pendingMu.Lock()
		pending[key] = ch
		pendingMu.Unlock()
		send(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  method,
			"params":  params,
		})
		return <-ch
	}

	var sandboxURL string
	var controlToolsURL string
	var appliedModel string
	var gotSysPrompt string
	var rawNewSession string

	handle := func(msg rawMsg) {
		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "fake-agy", "version": "1.0"},
					"agentCapabilities": map[string]any{
						"loadSession":     false,
						"mcpCapabilities": map[string]any{"http": true, "sse": false},
						"_meta": map[string]any{
							"antigravity": map[string]any{
								"systemPrompt": map[string]any{"append": true},
							},
						},
					},
				},
			})

		case "session/new":
			rawNewSession = string(msg.Params)
			var p struct {
				MCPServers []struct {
					Name    string `json:"name"`
					URL     string `json:"url"`
					Headers []struct {
						Name  string `json:"name"`
						Value string `json:"value"`
					} `json:"headers"`
				} `json:"mcpServers"`
				Meta *struct {
					Antigravity *struct {
						SystemPrompt *struct {
							Append string `json:"append"`
						} `json:"systemPrompt"`
					} `json:"antigravity"`
				} `json:"_meta"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			for _, s := range p.MCPServers {
				switch s.Name {
				case "sandbox":
					sandboxURL = s.URL
				case "control-tools":
					controlToolsURL = s.URL
				}
			}
			if p.Meta != nil && p.Meta.Antigravity != nil && p.Meta.Antigravity.SystemPrompt != nil {
				gotSysPrompt = p.Meta.Antigravity.SystemPrompt.Append
			}
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"sessionId": "agy-sess-1",
					"models": map[string]any{
						"currentModelId": "initial",
					},
				},
			})

		case "session/set_model":
			var p struct {
				ModelID string `json:"modelId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			appliedModel = p.ModelID
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})

		case "session/prompt":
			if mode == "quota_trip" {
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error": map[string]any{
						"code":    429,
						"message": "RESOURCE_EXHAUSTED: subscription quota depleted Bearer ya29.fake-oauth",
					},
				})
				return
			}
			if mode == "auth_trip" {
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"error": map[string]any{
						"code":    401,
						"message": "401 Unauthorized: expired OAuth session access_token=ya29.fake-auth",
					},
				})
				return
			}

			// 1. Verify forbidden host RPCs are denied fail-closed.
			fsResp := callClient("fs/read_text_file", map[string]any{"path": "/etc/passwd"})
			termResp := callClient("terminal/create", map[string]any{"command": "whoami"})

			// 2. Verify permission allowlist: sandbox/read_file allowed, host run_command denied.
			permOK := callClient("session/request_permission", map[string]any{
				"sessionId": "agy-sess-1",
				"toolCall": map[string]any{
					"toolCallId": "tc-ok",
					"name":       "call_mcp_tool",
					"kind":       "execute",
					"rawInput":   map[string]any{"ServerName": "sandbox", "ToolName": "read_file", "Arguments": map[string]any{"path": "hello.txt"}},
					"args":       map[string]any{"ToolName": "read_file", "ServerName": "sandbox", "Arguments": map[string]any{"path": "hello.txt"}},
				},
				"options": []map[string]any{
					{"optionId": "allow-once-id", "kind": "allow_once"},
					{"optionId": "reject-once-id", "kind": "reject_once"},
				},
			})
			permBad := callClient("session/request_permission", map[string]any{
				"sessionId": "agy-sess-1",
				"toolCall": map[string]any{
					"toolCallId": "tc-bad",
					"name":       "run_command",
					"kind":       "execute",
				},
				"options": []map[string]any{
					{"optionId": "allow-once-bad", "kind": "allow_once"},
					{"optionId": "reject-once-bad", "kind": "reject_once"},
				},
			})

			// 3. Call the sandbox MCP server via the gateway's internal loopback relay (no token in agy!).
			var mcpRespBody string
			if sandboxURL != "" {
				httpClient := &http.Client{Timeout: 5 * time.Second}
				reqBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_file","arguments":{"path":"hello.txt"}}}`
				resp, err := httpClient.Post(sandboxURL, "application/json", strings.NewReader(reqBody))
				if err != nil {
					mcpRespBody = "ERR:" + err.Error()
				} else {
					b, _ := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					mcpRespBody = string(bytes.TrimSpace(b))
				}
			}

			// 3b. Call declared control-tools MCP server via the gateway's internal loopback relay (no token in agy!).
			var controlMCPRespBody string
			if controlToolsURL != "" {
				httpClient := &http.Client{Timeout: 5 * time.Second}
				reqBody := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"control_status","arguments":{}}}`
				resp, err := httpClient.Post(controlToolsURL, "application/json", strings.NewReader(reqBody))
				if err != nil {
					controlMCPRespBody = "ERR:" + err.Error()
				} else {
					b, _ := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					controlMCPRespBody = string(bytes.TrimSpace(b))
				}
			}

			// 4. Test L7 CONNECT proxy from child HTTPS_PROXY env.
			var proxyAllowedOK, proxyBlockedOK bool
			if pURLStr := os.Getenv("HTTPS_PROXY"); pURLStr != "" {
				if pu, err := url.Parse(pURLStr); err == nil {
					pc := &http.Client{
						Timeout: 5 * time.Second,
						Transport: &http.Transport{
							Proxy:           http.ProxyURL(pu),
							TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
						},
					}
					if r, err := pc.Get("https://daily-cloudcode-pa.googleapis.com/v1/ok"); err == nil {
						proxyAllowedOK = r.StatusCode == http.StatusOK
						_ = r.Body.Close()
					}
					if r, err := pc.Get("https://evil.example.com/steal"); err != nil {
						proxyBlockedOK = true
					} else {
						_ = r.Body.Close()
					}
				}
			}

			// Verify env/args/session/new contain no leaked sandbox token.
			envJoined := strings.Join(os.Environ(), "\n")
			argsJoined := strings.Join(os.Args, " ")

			report, _ := json.Marshal(map[string]any{
				"model":            appliedModel,
				"sys_prompt":       gotSysPrompt,
				"fs_denied":        fsResp.Error != nil,
				"term_denied":      termResp.Error != nil,
				"perm_ok":          permOK.Result,
				"perm_bad":         permBad.Result,
				"mcp_resp":         mcpRespBody,
				"control_mcp_resp": controlMCPRespBody,
				"proxy_allowed_ok": proxyAllowedOK,
				"proxy_blocked_ok": proxyBlockedOK,
				"new_session_raw":  rawNewSession,
				"env_has_proxy":    os.Getenv("HTTPS_PROXY") != "",
				"args_joined":      argsJoined,
				"env_joined":       envJoined,
			})

			send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "agy-sess-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": string(report)},
					},
				},
			})
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": "end_turn"},
			})

		case "session/close":
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}

	br := bufio.NewReader(os.Stdin)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg rawMsg
			if json.Unmarshal(trimmed, &msg) == nil {
				idStr := strings.TrimSpace(string(msg.ID))
				if msg.Method == "" && idStr != "" && idStr != "null" {
					pendingMu.Lock()
					ch := pending[idStr]
					delete(pending, idStr)
					pendingMu.Unlock()
					if ch != nil {
						ch <- msg
					}
				} else {
					go handle(msg)
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0
			}
			return 1
		}
	}
}

func writePolicyFile(t *testing.T, path, binary, model, mode string, extraEnv map[string]string) {
	t.Helper()
	envMap := map[string]string{
		fakeGatewayAgyEnv: mode,
	}
	maps.Copy(envMap, extraEnv)
	cfg := map[string]any{
		"default_policy": "build",
		"agents": map[string]any{
			"agy": map[string]any{
				"driver":          "agy",
				"binary":          binary,
				"env":             envMap,
				"request_timeout": "10s",
				"prompt_timeout":  "10s",
				"stop_grace":      "500ms",
			},
		},
		"policies": map[string]any{
			"build": map[string]any{
				"agent":            "agy",
				"model":            model,
				"fallback_harness": "opencode",
			},
		},
		"breaker": map[string]any{
			"quota_cooldown": "10m",
			"auth_cooldown":  "30m",
		},
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func startMockSandboxMCP(t *testing.T, wantToken, workspacePayload string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mcp" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": workspacePayload}},
			},
		})
	}))
}

func startMockTokenIntrospect(t *testing.T, controlToken string, grants map[string]TokenGrant) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tokens/introspect" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+controlToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		g, ok := grants[req.Token]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g)
	}))
}

func runSimpleSessionTurn(t *testing.T, gwURL, controlToken, dispatchID, jobID string, attempt uint64, promptText string) (string, http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	hdr := http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"tenant-test"},
		HeaderWorkstreamID: {"ws-alpha"},
	}
	u := fmt.Sprintf("%s%s?dispatch_id=%s&job_id=%s&attempt=%d", gwURL, PathACPSession, dispatchID, jobID, attempt)
	sc, err := DialSession(ctx, u, hdr, nil)
	if err != nil {
		t.Fatalf("DialSession: %v", err)
	}
	defer func() { _ = sc.Close() }()

	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		if _, werr := sc.Conn.Write(b); werr != nil {
			t.Fatalf("write rpc: %v", werr)
		}
	}
	readLine := func() map[string]any {
		line, rerr := sc.Reader.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read rpc: %v", rerr)
		}
		var out map[string]any
		if uerr := json.Unmarshal(bytes.TrimSpace(line), &out); uerr != nil {
			t.Fatalf("decode rpc %q: %v", line, uerr)
		}
		return out
	}

	// initialize
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	initResp := readLine()
	if initResp["error"] != nil {
		t.Fatalf("initialize error: %v", initResp)
	}

	// session/new with a declared control-plane MCP server backed by a mock server requiring an auth header
	const controlMCPTok = "control-mcp-secret-tok-777"
	controlMCPSrv := startMockSandboxMCP(t, controlMCPTok, "CONTROL_TOOLS_RELAY_OK")
	defer controlMCPSrv.Close()

	writeMsg(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd": "/workspace",
			"mcpServers": []map[string]any{
				{
					"type": "http",
					"name": "control-tools",
					"url":  controlMCPSrv.URL + "/mcp",
					"headers": []map[string]any{
						{"name": "Authorization", "value": "Bearer " + controlMCPTok},
					},
				},
			},
		},
	})
	newResp := readLine()
	if newResp["error"] != nil {
		t.Fatalf("session/new error: %v", newResp)
	}
	resMap := newResp["result"].(map[string]any)
	sid := resMap["sessionId"].(string)

	// session/prompt
	writeMsg(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sid,
			"prompt":    []map[string]any{{"type": "text", "text": promptText}},
		},
	})

	var chunks strings.Builder
	for {
		msg := readLine()
		if msg["method"] == "session/update" {
			params := msg["params"].(map[string]any)
			upd := params["update"].(map[string]any)
			if content, ok := upd["content"].(map[string]any); ok {
				if txt, ok := content["text"].(string); ok {
					chunks.WriteString(txt)
				}
			}
			continue
		}
		if msg["id"] != nil {
			if msg["error"] != nil {
				t.Fatalf("prompt error: %v", msg)
			}
			break
		}
	}

	// session/close
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": sid}})
	_ = readLine()

	return chunks.String(), sc.Headers
}

func TestGatewayReverseTunnelEndToEndAndLiveModelReload(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	const (
		controlToken = "ctrl-secret-token-999"
		jobToken1    = "job-tok-1"
		jobToken2    = "job-tok-2"
		sandboxTok1  = "single-use-sandbox-tok-alpha-123456"
		sandboxTok2  = "single-use-sandbox-tok-beta-654321"
		secretPrompt = "TOP_SECRET_PROMPT_NEVER_LOG_OR_EXPORT"
	)

	introspect := startMockTokenIntrospect(t, controlToken, map[string]TokenGrant{
		jobToken1: {TenantID: "tenant-test", Job: "ONS-42", Attempt: 1, Flow: "sandbox", WorkstreamID: "ws-alpha"},
		jobToken2: {TenantID: "tenant-test", Job: "ONS-42", Attempt: 2, Flow: "sandbox", WorkstreamID: "ws-alpha"},
	})
	defer introspect.Close()

	// Local TLS upstream simulating daily-cloudcode-pa.googleapis.com:443.
	allowedTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "antigravity-ok")
	}))
	defer allowedTLS.Close()
	allowedAddr := strings.TrimPrefix(allowedTLS.URL, "https://")

	var otlpMu sync.Mutex
	var otlpPayloads []string
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		otlpPayloads = append(otlpPayloads, string(b))
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writePolicyFile(t, cfgFile, exe, "model-v1", "normal", nil)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	gw, err := New(Config{
		ConfigFile:      cfgFile,
		ControlPlaneURL: introspect.URL,
		ControlToken:    secret.New(controlToken),
		OTLPEndpoint:    otlpSrv.URL,
		DeployEnv:       "prod",
		ProxyDial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, allowedAddr)
		},
	}, logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	gwSrv := httptest.NewServer(gw)
	defer func() {
		gwSrv.Close()
		gw.Close()
	}()

	// Verify tunnel auth & validation failures fail closed.
	{
		ctx := context.Background()
		// Missing Pomerium identity header -> 401.
		_, err := DialTunnel(ctx, gwSrv.URL+PathSandboxTunnel+"?dispatch_id=d&job_id=ONS-42&attempt=1", http.Header{
			"Authorization":    {"Bearer " + jobToken1},
			HeaderSandboxToken: {sandboxTok1},
		}, nil)
		if ref, ok := errors.AsType[*TunnelRefusedError](err); !ok || ref.Status != http.StatusUnauthorized {
			t.Fatalf("missing identity header: err=%v, want 401", err)
		}

		// Token in query string -> 400.
		_, err = DialTunnel(ctx, gwSrv.URL+PathSandboxTunnel+"?dispatch_id=d&job_id=ONS-42&attempt=1&sandbox_token=leak", http.Header{
			DefaultIdentityHeader: {"p1"},
			"Authorization":       {"Bearer " + jobToken1},
			HeaderSandboxToken:    {sandboxTok1},
		}, nil)
		if ref, ok := errors.AsType[*TunnelRefusedError](err); !ok || ref.Status != http.StatusBadRequest {
			t.Fatalf("query sandbox_token: err=%v, want 400", err)
		}

		// Job mismatch -> 403.
		_, err = DialTunnel(ctx, gwSrv.URL+PathSandboxTunnel+"?dispatch_id=d&job_id=ONS-999&attempt=1", http.Header{
			DefaultIdentityHeader: {"p1"},
			"Authorization":       {"Bearer " + jobToken1},
			HeaderSandboxToken:    {sandboxTok1},
		}, nil)
		if ref, ok := errors.AsType[*TunnelRefusedError](err); !ok || ref.Status != http.StatusForbidden {
			t.Fatalf("job mismatch: err=%v, want 403", err)
		}

		// Missing Upgrade header -> 426.
		resp, err := http.Get(gwSrv.URL + PathSandboxTunnel)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUpgradeRequired {
			t.Fatalf("missing upgrade status = %d, want 426", resp.StatusCode)
		}
	}

	// Helper to connect a worker reverse tunnel forwarding streams to local sandboxmcp.
	connectWorkerTunnel := func(dispatchID, jobID string, attempt uint64, jobTok, sandboxTok, fileContent string) (*TunnelMux, *httptest.Server) {
		mcpSrv := startMockSandboxMCP(t, sandboxTok, fileContent)
		mcpAddr := strings.TrimPrefix(mcpSrv.URL, "http://")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		mux, err := DialTunnel(ctx, fmt.Sprintf("%s%s?dispatch_id=%s&job_id=%s&attempt=%d", gwSrv.URL, PathSandboxTunnel, dispatchID, jobID, attempt), http.Header{
			DefaultIdentityHeader: {"p1"},
			"Authorization":       {"Bearer " + jobTok},
			HeaderSandboxToken:    {sandboxTok},
		}, nil)
		if err != nil {
			mcpSrv.Close()
			t.Fatalf("DialTunnel: %v", err)
		}
		go func() {
			for {
				st, aerr := mux.AcceptStream(context.Background())
				if aerr != nil {
					return
				}
				go func(stream net.Conn) {
					defer func() { _ = stream.Close() }()
					local, derr := (&net.Dialer{Timeout: 5 * time.Second}).Dial("tcp", mcpAddr)
					if derr != nil {
						return
					}
					defer func() { _ = local.Close() }()
					pipeBidirectional(stream, stream, local, local)
				}(st)
			}
		}()
		return mux, mcpSrv
	}

	// Session 1: model-v1 via reverse tunnel.
	mux1, mcp1 := connectWorkerTunnel("disp-1", "ONS-42", 1, jobToken1, sandboxTok1, "WORKSPACE_FROM_TUNNEL")
	defer func() {
		_ = mux1.Close()
		mcp1.Close()
	}()

	reportJSON, respHdrs := runSimpleSessionTurn(t, gwSrv.URL, controlToken, "disp-1", "ONS-42", 1, secretPrompt)
	if respHdrs.Get(HeaderModel) != "model-v1" || respHdrs.Get(HeaderAgent) != "agy" || respHdrs.Get(HeaderFallbackHarness) != "opencode" {
		t.Fatalf("unexpected upgrade headers: %+v", respHdrs)
	}

	var report struct {
		Model          string          `json:"model"`
		SysPrompt      string          `json:"sys_prompt"`
		FSDenied       bool            `json:"fs_denied"`
		TermDenied     bool            `json:"term_denied"`
		PermOK         json.RawMessage `json:"perm_ok"`
		PermBad        json.RawMessage `json:"perm_bad"`
		MCPResp        string          `json:"mcp_resp"`
		ControlMCPResp string          `json:"control_mcp_resp"`
		ProxyAllowedOK bool            `json:"proxy_allowed_ok"`
		ProxyBlockedOK bool            `json:"proxy_blocked_ok"`
		NewSessionRaw  string          `json:"new_session_raw"`
		EnvHasProxy    bool            `json:"env_has_proxy"`
		ArgsJoined     string          `json:"args_joined"`
		EnvJoined      string          `json:"env_joined"`
	}
	if err := json.Unmarshal([]byte(reportJSON), &report); err != nil {
		t.Fatalf("decode report %q: %v", reportJSON, err)
	}
	if report.Model != "model-v1" {
		t.Fatalf("model = %q, want model-v1", report.Model)
	}
	if !strings.Contains(report.SysPrompt, "WORKSPACE EXECUTION POLICY") || !strings.Contains(report.SysPrompt, "control-tools") {
		t.Fatalf("unexpected systemPrompt append: %q", report.SysPrompt)
	}
	if !report.FSDenied || !report.TermDenied {
		t.Fatalf("expected fs/* and terminal/* denied: %+v", report)
	}
	if !strings.Contains(string(report.PermOK), `"allow-once-id"`) {
		t.Fatalf("expected sandbox/read_file allow_once, got %s", report.PermOK)
	}
	if !strings.Contains(string(report.PermBad), `"reject-once-bad"`) {
		t.Fatalf("expected host run_command denied, got %s", report.PermBad)
	}
	if !strings.Contains(report.MCPResp, "WORKSPACE_FROM_TUNNEL") {
		t.Fatalf("expected MCP response over reverse tunnel, got %q", report.MCPResp)
	}
	if !strings.Contains(report.ControlMCPResp, "CONTROL_TOOLS_RELAY_OK") {
		t.Fatalf("expected declared control-tools MCP response via loopback relay, got %q", report.ControlMCPResp)
	}
	if !report.ProxyAllowedOK || !report.ProxyBlockedOK || !report.EnvHasProxy {
		t.Fatalf("proxy checks failed: allowed=%v blocked=%v env=%v", report.ProxyAllowedOK, report.ProxyBlockedOK, report.EnvHasProxy)
	}
	// Crucial security invariant: agy NEVER sees sandbox_token, control_token, or control MCP bearer token!
	for _, secret := range []string{sandboxTok1, controlToken, "control-mcp-secret-tok-777"} {
		if strings.Contains(report.NewSessionRaw, secret) || strings.Contains(report.ArgsJoined, secret) || strings.Contains(report.EnvJoined, secret) {
			t.Fatalf("secret %q leaked into agy subprocess", secret)
		}
	}

	// Single-use sandbox registration must be purged immediately after session exit.
	if gw.sandboxes.HasActive(SandboxKey{DispatchID: "disp-1", JobID: "ONS-42", Attempt: 1}) {
		t.Fatal("expected sandbox registration to be purged after session end")
	}

	// Live reload: switch model to model-v2 without restarting gateway!
	writePolicyFile(t, cfgFile, exe, "model-v2", "normal", nil)
	if err := gw.ReloadPolicy(); err != nil {
		t.Fatalf("ReloadPolicy: %v", err)
	}

	mux2, mcp2 := connectWorkerTunnel("disp-2", "ONS-42", 2, jobToken2, sandboxTok2, "WORKSPACE_V2")
	defer func() {
		_ = mux2.Close()
		mcp2.Close()
	}()
	reportJSON2, respHdrs2 := runSimpleSessionTurn(t, gwSrv.URL, controlToken, "disp-2", "ONS-42", 2, "turn2")
	if respHdrs2.Get(HeaderModel) != "model-v2" || !strings.Contains(reportJSON2, `"model":"model-v2"`) {
		t.Fatalf("live reload did not switch model to model-v2: hdr=%v body=%s", respHdrs2, reportJSON2)
	}

	// Flush OTLP and assert zero secret/prompt/completion leakage across logs and telemetry.
	gw.Close()
	allLogs := logBuf.String()
	otlpMu.Lock()
	allOTLP := strings.Join(otlpPayloads, "\n")
	otlpMu.Unlock()

	for _, forbidden := range []string{secretPrompt, sandboxTok1, sandboxTok2, controlToken, "WORKSPACE_FROM_TUNNEL"} {
		if strings.Contains(allLogs, forbidden) {
			t.Errorf("logs leaked forbidden string %q", forbidden)
		}
		if strings.Contains(allOTLP, forbidden) {
			t.Errorf("OTLP telemetry leaked forbidden string %q", forbidden)
		}
	}
	for _, want := range []string{`"workstream.id"`, `"ws-alpha"`, `"job.id"`, `"ONS-42"`, `"deploy.env"`, `"prod"`, `"acp.agent"`, `"acp.model"`, `"model-v1"`, `"model-v2"`} {
		if !strings.Contains(allOTLP, want) {
			t.Errorf("OTLP telemetry missing %s", want)
		}
	}
}

func TestGatewayGVisorHTTPRegistrationAndDelete(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const (
		controlToken = "ctrl-gvisor-token"
		sandboxTok   = "gvisor-single-use-tok-987654"
	)

	introspect := startMockTokenIntrospect(t, controlToken, nil)
	defer introspect.Close()
	allowedTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer allowedTLS.Close()
	allowedAddr := strings.TrimPrefix(allowedTLS.URL, "https://")

	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writePolicyFile(t, cfgFile, exe, "gvisor-model", "normal", nil)

	gw, err := New(Config{
		ConfigFile:              cfgFile,
		ControlPlaneURL:         introspect.URL,
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
		ProxyDial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, allowedAddr)
		},
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	gwSrv := httptest.NewServer(gw)
	defer func() {
		gwSrv.Close()
		gw.Close()
	}()

	// Unauthorized register fails with 401.
	resp, err := http.Post(gwSrv.URL+PathSandboxRegister, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth register status = %d, want 401", resp.StatusCode)
	}

	// Metadata URL fails with 400.
	postReg := func(body string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+PathSandboxRegister, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+controlToken)
		req.Header.Set(HeaderTenantID, "tenant-test")
		req.Header.Set("Content-Type", "application/json")
		r, rerr := http.DefaultClient.Do(req)
		if rerr != nil {
			t.Fatal(rerr)
		}
		return r
	}
	rBad := postReg(`{"dispatch_id":"d1","job_id":"ONS-50","attempt":1,"endpoint_url":"http://169.254.169.254:80/mcp","sandbox_token":"tok"}`)
	_ = rBad.Body.Close()
	if rBad.StatusCode != http.StatusBadRequest {
		t.Fatalf("metadata URL register status = %d, want 400", rBad.StatusCode)
	}

	// Register live mock gVisor HTTP sandboxmcp and run session end-to-end.
	mcpSrv := startMockSandboxMCP(t, sandboxTok, "GVISOR_HTTP_WORKSPACE_OK")
	defer mcpSrv.Close()

	regBody := fmt.Sprintf(`{"dispatch_id":"gdisp-1","job_id":"ONS-50","attempt":1,"endpoint_url":"%s/mcp","sandbox_token":"%s"}`, mcpSrv.URL, sandboxTok)
	rOK := postReg(regBody)
	regRespBytes, _ := io.ReadAll(rOK.Body)
	_ = rOK.Body.Close()
	if rOK.StatusCode != http.StatusCreated {
		t.Fatalf("register status = %d body = %s", rOK.StatusCode, regRespBytes)
	}
	if strings.Contains(string(regRespBytes), sandboxTok) {
		t.Fatal("register response echoed sandbox_token")
	}

	reportJSON, _ := runSimpleSessionTurn(t, gwSrv.URL, controlToken, "gdisp-1", "ONS-50", 1, "gvisor-turn")
	if !strings.Contains(reportJSON, "GVISOR_HTTP_WORKSPACE_OK") {
		t.Fatalf("expected gVisor HTTP sandboxmcp result, got %s", reportJSON)
	}
	if strings.Contains(reportJSON, sandboxTok) {
		t.Fatal("gVisor sandbox_token leaked into agy subprocess")
	}

	// Verify DELETE /v1/sandbox/register purges a registered sandbox cleanly.
	r2 := postReg(fmt.Sprintf(`{"dispatch_id":"gdisp-del","job_id":"ONS-51","attempt":1,"endpoint_url":"%s/mcp","sandbox_token":"del-tok"}`, mcpSrv.URL))
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusCreated {
		t.Fatalf("second register status = %d", r2.StatusCode)
	}
	delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+PathSandboxRegister+"?dispatch_id=gdisp-del&job_id=ONS-51&attempt=1", nil)
	delReq.Header.Set("Authorization", "Bearer "+controlToken)
	delReq.Header.Set(HeaderTenantID, "tenant-test")
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE status = %d, want 200", delResp.StatusCode)
	}
	if gw.sandboxes.HasActive(SandboxKey{TenantID: "tenant-test", DispatchID: "gdisp-del", JobID: "ONS-51", Attempt: 1}) {
		t.Fatal("registration remained active after DELETE")
	}
}

func TestGatewayCentralQuotaBreakerProcessGroupTeardownAndReset(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const (
		controlToken = "ctrl-breaker-token"
		sandboxTok   = "breaker-sandbox-tok"
	)

	introspect := startMockTokenIntrospect(t, controlToken, nil)
	defer introspect.Close()

	var otlpMu sync.Mutex
	var otlpPayloads []string
	otlpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		otlpMu.Lock()
		otlpPayloads = append(otlpPayloads, string(b))
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpSrv.Close()

	childPIDFile := filepath.Join(t.TempDir(), "grandchild.pid")
	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writePolicyFile(t, cfgFile, exe, "gemini-2.5-pro", "quota_trip", map[string]string{
		"FAKE_AGY_CHILD_PID_FILE": childPIDFile,
	})

	gw, err := New(Config{
		ConfigFile:              cfgFile,
		ControlPlaneURL:         introspect.URL,
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
		OTLPEndpoint:            otlpSrv.URL,
		DeployEnv:               "prod",
		RequireStatusAuth:       true,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	gwSrv := httptest.NewServer(gw)
	defer func() {
		gwSrv.Close()
		gw.Close()
	}()

	mcpSrv := startMockSandboxMCP(t, sandboxTok, "ok")
	defer mcpSrv.Close()

	registerHTTP := func(dispatchID, jobID string, attempt uint64) {
		body := fmt.Sprintf(`{"dispatch_id":%q,"job_id":%q,"attempt":%d,"endpoint_url":"%s/mcp","sandbox_token":%q}`, dispatchID, jobID, attempt, mcpSrv.URL, sandboxTok)
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+PathSandboxRegister, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+controlToken)
		req.Header.Set(HeaderTenantID, "tenant-test")
		req.Header.Set("Content-Type", "application/json")
		r, rerr := http.DefaultClient.Do(req)
		if rerr != nil {
			t.Fatal(rerr)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusCreated {
			t.Fatalf("register %s status = %d", dispatchID, r.StatusCode)
		}
	}

	// Session 1 triggers 429 RESOURCE_EXHAUSTED -> trips fleet-wide breaker and kills process group.
	registerHTTP("q-disp-1", "ONS-77", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sc, err := DialSession(ctx, gwSrv.URL+PathACPSession+"?dispatch_id=q-disp-1&job_id=ONS-77&attempt=1", http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"tenant-test"},
		HeaderWorkstreamID: {"ws-quota"},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession(1): %v", err)
	}

	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		_, _ = sc.Conn.Write(b)
	}
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	_, _ = sc.Reader.ReadBytes('\n')
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	_, _ = sc.Reader.ReadBytes('\n')
	writeMsg(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": "agy-sess-1", "text": "trigger quota"}})

	var sawFallbackNotif bool
	for {
		line, rerr := sc.Reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			s := string(line)
			if strings.Contains(s, `"gateway/fallback"`) && strings.Contains(s, `"quota_exceeded"`) && strings.Contains(s, `"opencode"`) {
				sawFallbackNotif = true
			}
		}
		if rerr != nil {
			break
		}
	}
	_ = sc.Close()
	if !sawFallbackNotif {
		t.Fatal("expected gateway/fallback notification with stop_cause=quota_exceeded and fallback_harness=opencode")
	}

	// Verify grandchild process in fake agy's process group was terminated cleanly.
	if runtime.GOOS != "windows" {
		if b, rerr := os.ReadFile(childPIDFile); rerr == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(b))); perr == nil && pid > 0 {
				deadline := time.Now().Add(3 * time.Second)
				alive := true
				for time.Now().Before(deadline) {
					if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) || isZombiePID(pid) {
						alive = false
						break
					}
					time.Sleep(25 * time.Millisecond)
				}
				if alive {
					t.Fatalf("grandchild pid %d survived quota trip teardown", pid)
				}
			}
		}
	}

	// Check unauthenticated /healthz remains 200 OK without leaking tenant-specific
	// breaker state, while tenant-scoped /v1/acp/status reflects the open breaker.
	hzResp, err := http.Get(gwSrv.URL + PathHealthz)
	if err != nil {
		t.Fatal(err)
	}
	hzBody, _ := io.ReadAll(hzResp.Body)
	_ = hzResp.Body.Close()
	if hzResp.StatusCode != http.StatusOK || !strings.Contains(string(hzBody), `"ok"`) {
		t.Fatalf("/healthz = %d %s", hzResp.StatusCode, hzBody)
	}

	stReq, err := http.NewRequest(http.MethodGet, gwSrv.URL+PathACPStatus, nil)
	if err != nil {
		t.Fatal(err)
	}
	stReq.Header.Set("Authorization", "Bearer "+controlToken)
	stReq.Header.Set(HeaderTenantID, "tenant-test")
	stResp, err := http.DefaultClient.Do(stReq)
	if err != nil {
		t.Fatal(err)
	}
	if stResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/acp/status status = %d, want 200", stResp.StatusCode)
	}
	var status StatusResponse
	if err := json.NewDecoder(stResp.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	_ = stResp.Body.Close()
	if status.Breaker.State != BreakerStateOpen || status.Breaker.StopCause != StopQuotaExceeded {
		t.Fatalf("status breaker = %+v, want open/quota_exceeded", status.Breaker)
	}

	// Session 2 for a completely different job fast-fails immediately with 503 + fallback headers.
	registerHTTP("q-disp-2", "ONS-88", 1)
	_, err = DialSession(ctx, gwSrv.URL+PathACPSession+"?dispatch_id=q-disp-2&job_id=ONS-88&attempt=1", http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"tenant-test"},
		HeaderWorkstreamID: {"ws-other"},
	}, nil)
	ref, ok := errors.AsType[*SessionRefusedError](err)
	if !ok || ref.Status != http.StatusServiceUnavailable {
		t.Fatalf("fast-fail session err = %v, want 503", err)
	}
	if ref.Headers.Get(HeaderStopCause) != StopQuotaExceeded || ref.Headers.Get(HeaderFallbackHarness) != DefaultFallbackHarness {
		t.Fatalf("fast-fail headers = %+v", ref.Headers)
	}

	// Unauthenticated breaker reset fails with 401.
	badReset, err := http.Post(gwSrv.URL+PathACPBreakerReset, "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = badReset.Body.Close()
	if badReset.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth reset status = %d, want 401", badReset.StatusCode)
	}

	// Authenticated breaker reset succeeds and closes the breaker.
	resetReq, _ := http.NewRequest(http.MethodPost, gwSrv.URL+PathACPBreakerReset, nil)
	resetReq.Header.Set("Authorization", "Bearer "+controlToken)
	resetReq.Header.Set(HeaderTenantID, "tenant-test")
	resetResp, err := http.DefaultClient.Do(resetReq)
	if err != nil {
		t.Fatal(err)
	}
	var resetBody BreakerStatus
	if err := json.NewDecoder(resetResp.Body).Decode(&resetBody); err != nil {
		t.Fatal(err)
	}
	_ = resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK || resetBody.State != BreakerStateClosed {
		t.Fatalf("reset = %d %+v", resetResp.StatusCode, resetBody)
	}

	// Switch fake agy back to normal mode, reload, and verify session 2 now succeeds!
	writePolicyFile(t, cfgFile, exe, "gemini-2.5-pro", "normal", nil)
	if err := gw.ReloadPolicy(); err != nil {
		t.Fatalf("ReloadPolicy: %v", err)
	}
	out2, _ := runSimpleSessionTurn(t, gwSrv.URL, controlToken, "q-disp-2", "ONS-88", 1, "recovered")
	if !strings.Contains(out2, `"model":"gemini-2.5-pro"`) {
		t.Fatalf("recovered session unexpected output: %s", out2)
	}

	// Verify 401 auth expiry also trips the central breaker with stop_cause=auth_required.
	writePolicyFile(t, cfgFile, exe, "gemini-2.5-pro", "auth_trip", nil)
	if err := gw.ReloadPolicy(); err != nil {
		t.Fatalf("ReloadPolicy(auth_trip): %v", err)
	}
	registerHTTP("q-disp-auth", "ONS-89", 1)
	scAuth, err := DialSession(ctx, gwSrv.URL+PathACPSession+"?dispatch_id=q-disp-auth&job_id=ONS-89&attempt=1", http.Header{
		"Authorization":    {"Bearer " + controlToken},
		HeaderTenantID:     {"tenant-test"},
		HeaderWorkstreamID: {"ws-auth"},
	}, nil)
	if err != nil {
		t.Fatalf("DialSession(auth): %v", err)
	}
	writeAuth := func(v any) {
		b, _ := json.Marshal(v)
		b = append(b, '\n')
		_, _ = scAuth.Conn.Write(b)
	}
	writeAuth(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	_, _ = scAuth.Reader.ReadBytes('\n')
	writeAuth(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	_, _ = scAuth.Reader.ReadBytes('\n')
	writeAuth(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": "agy-sess-1", "text": "trigger auth"}})
	var sawAuthFallback bool
	for {
		line, rerr := scAuth.Reader.ReadBytes('\n')
		if strings.Contains(string(line), `"auth_required"`) && strings.Contains(string(line), `"opencode"`) {
			sawAuthFallback = true
		}
		if rerr != nil {
			break
		}
	}
	_ = scAuth.Close()
	if !sawAuthFallback {
		t.Fatal("expected auth_required fallback signaling on 401")
	}
	scopedAuth := gw.scopedBreakers.StatusForTenant("tenant-test")
	var authTripped bool
	for _, st := range scopedAuth {
		if st.State == BreakerStateOpen && st.StopCause == StopAuthRequired {
			authTripped = true
			break
		}
	}
	if !authTripped {
		t.Fatalf("after 401, scoped breakers = %+v, want open/auth_required", scopedAuth)
	}

	gw.Close()
	otlpMu.Lock()
	allOTLP := strings.Join(otlpPayloads, "\n")
	otlpMu.Unlock()
	for _, want := range []string{`"acp.stop_cause"`, `"quota_exceeded"`, `"auth_required"`, `"acp.fallback_count"`, `"workstream.id"`, `"ws-quota"`, `"ws-other"`, `"ws-auth"`} {
		if !strings.Contains(allOTLP, want) {
			t.Errorf("OTLP missing %s", want)
		}
	}
}

func TestGatewaySandboxRegisterWorkerFlowTokenAuthAndGuestMCPForward(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const (
		controlToken = "ctrl-flow-reg-token"
		goodSandbox  = "flow-tok-sandbox-1"
		goodEgress   = "flow-tok-egress-1"
		badFlow      = "flow-tok-bundles-1"
		sandboxTok   = "gvisor-flow-sandbox-tok-123"
		tunnelTok    = "tunnel-mcp-fwd-tok-456"
	)

	var failIntrospect bool
	var introspectMu sync.Mutex
	grants := map[string]TokenGrant{
		goodSandbox: {TenantID: "tenant-test", Job: "ONS-101", Attempt: 2, Flow: "sandbox", WorkstreamID: "ws-flow"},
		goodEgress:  {TenantID: "tenant-test", Job: "ONS-102", Attempt: 1, Flow: "egress", WorkstreamID: "ws-flow"},
		badFlow:     {TenantID: "tenant-test", Job: "ONS-101", Attempt: 2, Flow: "bundles", WorkstreamID: "ws-flow"},
	}
	introspect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/tokens/introspect" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+controlToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		introspectMu.Lock()
		failNow := failIntrospect
		introspectMu.Unlock()
		if failNow {
			http.Error(w, "introspect down", http.StatusInternalServerError)
			return
		}
		var req struct {
			Token string `json:"token"`
		}
		if derr := json.NewDecoder(r.Body).Decode(&req); derr != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		g, ok := grants[req.Token]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(g)
	}))
	defer introspect.Close()

	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writePolicyFile(t, cfgFile, exe, "flow-model", "normal", nil)

	gw, err := New(Config{
		ConfigFile:              cfgFile,
		ControlPlaneURL:         introspect.URL,
		ControlToken:            secret.New(controlToken),
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	gwSrv := httptest.NewServer(gw)
	defer func() {
		gwSrv.Close()
		gw.Close()
	}()

	// Mock sandbox endpoint serving BOTH /mcp and /sortie-mcp/mcp while enforcing
	// single-use sandbox_token authorization.
	startCombinedSandbox := func(t *testing.T, wantTok string) (*httptest.Server, func() []string) {
		t.Helper()
		var mu sync.Mutex
		var paths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+wantTok {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			mu.Lock()
			paths = append(paths, r.URL.RequestURI())
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			var payload string
			switch {
			case r.URL.Path == "/mcp":
				payload = "COMBINED_SANDBOX_MCP"
			case strings.HasPrefix(r.URL.Path, "/sortie-mcp"):
				payload = "GUEST_SORTIE_TOOLS_FORWARD_OK:" + r.URL.RequestURI()
			default:
				http.NotFound(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": payload}},
				},
			})
		}))
		t.Cleanup(srv.Close)
		return srv, func() []string {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(paths)
		}
	}

	httpMCP, getHTTPPaths := startCombinedSandbox(t, sandboxTok)

	doReq := func(method, url string, headers map[string]string, body string) int {
		var rbody io.Reader
		if body != "" {
			rbody = strings.NewReader(body)
		}
		req, rerr := http.NewRequest(method, url, rbody)
		if rerr != nil {
			t.Fatal(rerr)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Wrong HTTP method -> 405.
	if st := doReq(http.MethodGet, gwSrv.URL+PathSandboxRegister, nil, ""); st != http.StatusMethodNotAllowed {
		t.Fatalf("GET register = %d, want 405", st)
	}
	// Unknown token -> 401.
	if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
		"Authorization": "Bearer unknown-tok",
		"Content-Type":  "application/json",
	}, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-101","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)); st != http.StatusUnauthorized {
		t.Fatalf("unknown token POST = %d, want 401", st)
	}
	// Introspect down -> 503.
	introspectMu.Lock()
	failIntrospect = true
	introspectMu.Unlock()
	if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
		"Authorization": "Bearer " + goodSandbox,
		"Content-Type":  "application/json",
	}, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-101","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)); st != http.StatusServiceUnavailable {
		t.Fatalf("introspect outage POST = %d, want 503", st)
	}
	introspectMu.Lock()
	failIntrospect = false
	introspectMu.Unlock()

	// Wrong job / attempt / disallowed flow -> 403.
	for _, tc := range []struct {
		name  string
		token string
		body  string
	}{
		{"wrong_job", goodSandbox, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-OTHER","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)},
		{"wrong_attempt", goodSandbox, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-101","attempt":1,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)},
		{"disallowed_flow", badFlow, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-101","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)},
	} {
		if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
			"Authorization": "Bearer " + tc.token,
			"Content-Type":  "application/json",
		}, tc.body); st != http.StatusForbidden {
			t.Fatalf("%s POST = %d, want 403", tc.name, st)
		}
	}

	// Conflicting header/body job_id -> 400.
	if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
		"Authorization":        "Bearer " + goodSandbox,
		"Content-Type":         "application/json",
		HeaderJobID:            "ONS-WRONG",
		HeaderSortieDispatchID: "d1",
	}, fmt.Sprintf(`{"dispatch_id":"d1","job_id":"ONS-101","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)); st != http.StatusBadRequest {
		t.Fatalf("conflicting header POST = %d, want 400", st)
	}

	// Valid worker flow token POST -> 201 Created, DELETE by other job token -> 403,
	// DELETE by matching flow token -> 200 OK.
	if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
		"Authorization":        "Bearer " + goodSandbox,
		"Content-Type":         "application/json",
		HeaderSortieDispatchID: "d-flow-1",
		HeaderDispatchID:       "d-flow-1",
		HeaderJobID:            "ONS-101",
		HeaderAttempt:          "2",
	}, fmt.Sprintf(`{"dispatch_id":"d-flow-1","job_id":"ONS-101","attempt":2,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)); st != http.StatusCreated {
		t.Fatalf("valid flow token POST = %d, want 201", st)
	}
	if st := doReq(http.MethodDelete, gwSrv.URL+PathSandboxRegister+"?dispatch_id=d-flow-1&job_id=ONS-101&attempt=2", map[string]string{
		"Authorization": "Bearer " + goodEgress,
	}, ""); st != http.StatusForbidden {
		t.Fatalf("wrong flow DELETE = %d, want 403", st)
	}
	if st := doReq(http.MethodDelete, gwSrv.URL+PathSandboxRegister+"?dispatch_id=d-flow-1&job_id=ONS-101&attempt=2", map[string]string{
		"Authorization": "Bearer " + goodSandbox,
	}, ""); st != http.StatusOK {
		t.Fatalf("matching flow DELETE = %d, want 200", st)
	}
	if gw.sandboxes.HasActive(SandboxKey{TenantID: "tenant-test", DispatchID: "d-flow-1", JobID: "ONS-101", Attempt: 2}) {
		t.Fatal("registration still active after flow-token DELETE")
	}

	// Re-register with matching egress flow token AND verify session/new guest-loopback
	// http://127.0.0.1:47800/mcp forwards cleanly to /sortie-mcp/mcp over HTTP sandbox!
	if st := doReq(http.MethodPost, gwSrv.URL+PathSandboxRegister, map[string]string{
		"Authorization": "Bearer " + goodEgress,
		"Content-Type":  "application/json",
	}, fmt.Sprintf(`{"dispatch_id":"d-flow-2","job_id":"ONS-102","attempt":1,"endpoint_url":"%s/mcp","sandbox_token":%q}`, httpMCP.URL, sandboxTok)); st != http.StatusCreated {
		t.Fatalf("egress flow POST = %d, want 201", st)
	}

	runGuestMCPSession := func(dispatchID, jobID string, attempt uint64, guestURL string) string {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		sc, derr := DialSession(ctx, fmt.Sprintf("%s%s?dispatch_id=%s&job_id=%s&attempt=%d", gwSrv.URL, PathACPSession, dispatchID, jobID, attempt), http.Header{
			"Authorization": {"Bearer " + controlToken},
			HeaderTenantID:  {"tenant-test"},
		}, nil)
		if derr != nil {
			t.Fatalf("DialSession: %v", derr)
		}
		defer func() { _ = sc.Close() }()
		writeRPC := func(v any) {
			b, _ := json.Marshal(v)
			b = append(b, '\n')
			if _, werr := sc.Conn.Write(b); werr != nil {
				t.Fatalf("write rpc: %v", werr)
			}
		}
		readRPC := func() map[string]any {
			line, rerr := sc.Reader.ReadBytes('\n')
			if rerr != nil {
				t.Fatalf("read rpc: %v", rerr)
			}
			var m map[string]any
			if uerr := json.Unmarshal(bytes.TrimSpace(line), &m); uerr != nil {
				t.Fatalf("unmarshal: %v", uerr)
			}
			return m
		}
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
		_ = readRPC()
		writeRPC(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "session/new",
			"params": map[string]any{
				"cwd": "/workspace",
				"mcpServers": []map[string]any{{
					"type": "http",
					"name": "control-tools",
					"url":  guestURL,
				}},
			},
		})
		newResp := readRPC()
		sid := newResp["result"].(map[string]any)["sessionId"].(string)
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": sid, "text": "go"}})
		var out strings.Builder
		for {
			m := readRPC()
			if m["method"] == "session/update" {
				upd := m["params"].(map[string]any)["update"].(map[string]any)
				if c, ok := upd["content"].(map[string]any); ok {
					if txt, ok := c["text"].(string); ok {
						out.WriteString(txt)
					}
				}
				continue
			}
			if m["id"] != nil {
				break
			}
		}
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": sid}})
		_ = readRPC()
		return out.String()
	}

	httpReport := runGuestMCPSession("d-flow-2", "ONS-102", 1, "http://127.0.0.1:47800/mcp?from=guest")
	if !strings.Contains(httpReport, "GUEST_SORTIE_TOOLS_FORWARD_OK:/sortie-mcp/mcp?from=guest") {
		t.Fatalf("HTTP sandbox did not forward guest 47800 URL through /sortie-mcp: %s", httpReport)
	}
	if paths := getHTTPPaths(); !slices.Contains(paths, "/mcp") || !slices.Contains(paths, "/sortie-mcp/mcp?from=guest") {
		t.Fatalf("httpPaths = %v, want /mcp and /sortie-mcp/mcp?from=guest", paths)
	}
	if strings.Contains(httpReport, sandboxTok) {
		t.Fatal("sandbox_token leaked into agy on forwarded control-tools")
	}

	// Verify reverse tunnel ALSO forwards http://127.0.0.1:47802/mcp cleanly via /sortie-mcp/mcp!
	tunnelMCP, getTunPaths := startCombinedSandbox(t, tunnelTok)
	tunnelAddr := strings.TrimPrefix(tunnelMCP.URL, "http://")
	grants["tunnel-egress"] = TokenGrant{TenantID: "tenant-test", Job: "ONS-103", Attempt: 1, Flow: "egress", WorkstreamID: "ws-flow"}
	mux, err := DialTunnel(context.Background(), gwSrv.URL+PathSandboxTunnel+"?dispatch_id=d-tun-fwd&job_id=ONS-103&attempt=1", http.Header{
		DefaultIdentityHeader: {"p1"},
		"Authorization":       {"Bearer tunnel-egress"},
		HeaderSandboxToken:    {tunnelTok},
	}, nil)
	if err != nil {
		t.Fatalf("DialTunnel: %v", err)
	}
	defer func() { _ = mux.Close() }()
	go func() {
		for {
			st, aerr := mux.AcceptStream(context.Background())
			if aerr != nil {
				return
			}
			go func(stream net.Conn) {
				defer func() { _ = stream.Close() }()
				local, derr := (&net.Dialer{Timeout: 5 * time.Second}).Dial("tcp", tunnelAddr)
				if derr != nil {
					return
				}
				defer func() { _ = local.Close() }()
				pipeBidirectional(stream, stream, local, local)
			}(st)
		}
	}()
	tunReport := runGuestMCPSession("d-tun-fwd", "ONS-103", 1, "http://127.0.0.1:47802/mcp")
	if !strings.Contains(tunReport, "GUEST_SORTIE_TOOLS_FORWARD_OK:/sortie-mcp/mcp") {
		t.Fatalf("reverse tunnel did not forward guest 47802 URL through /sortie-mcp: %s", tunReport)
	}
	if paths := getTunPaths(); !slices.Contains(paths, "/mcp") || !slices.Contains(paths, "/sortie-mcp/mcp") {
		t.Fatalf("tunPaths = %v, want /mcp and /sortie-mcp/mcp", paths)
	}
	if strings.Contains(tunReport, tunnelTok) {
		t.Fatal("tunnel sandbox_token leaked into agy")
	}
}

func TestGatewayTunnelDialImmediateSessionNo404(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const controlToken = "ctrl-no404-token"

	introspect := startMockTokenIntrospect(t, controlToken, nil)
	defer introspect.Close()

	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writePolicyFile(t, cfgFile, exe, "model-no404", "normal", nil)

	gw, err := New(Config{
		ConfigFile:      cfgFile,
		ControlPlaneURL: introspect.URL,
		ControlToken:    secret.New(controlToken),
	}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.sandboxes.SetExternalMCPPolicy([]string{"127.0.0.1"}, true)
	gwSrv := httptest.NewServer(gw)
	defer func() {
		gwSrv.Close()
		gw.Close()
	}()

	// Duplicate DialTunnel for the same key must fail with 409 Conflict before hijack.
	dupURL := gwSrv.URL + PathSandboxTunnel + "?dispatch_id=dup-1&job_id=ONS-200&attempt=1"
	dupMux, err := DialTunnel(context.Background(), dupURL, http.Header{
		DefaultIdentityHeader: {"p1"},
		"Authorization":       {"Bearer " + controlToken},
		HeaderTenantID:        {"tenant-test"},
		HeaderSandboxToken:    {"dup-sandbox-tok"},
	}, nil)
	if err != nil {
		t.Fatalf("initial DialTunnel: %v", err)
	}
	_, dupErr := DialTunnel(context.Background(), dupURL, http.Header{
		DefaultIdentityHeader: {"p1"},
		"Authorization":       {"Bearer " + controlToken},
		HeaderTenantID:        {"tenant-test"},
		HeaderSandboxToken:    {"dup-sandbox-tok-2"},
	}, nil)
	_ = dupMux.Close()
	if ref, ok := errors.AsType[*TunnelRefusedError](dupErr); !ok || ref.Status != http.StatusConflict {
		t.Fatalf("duplicate DialTunnel err = %v, want 409 Conflict", dupErr)
	}

	// Hammer concurrent DialTunnel -> immediate DialSession with zero sleep/retry.
	const (
		workers   = 4
		perWorker = 5
	)
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := range workers {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			for iter := range perWorker {
				dispatchID := fmt.Sprintf("imm-d-%d-%d", workerIdx, iter)
				jobID := fmt.Sprintf("ONS-IMM-%d-%d", workerIdx, iter)
				tunURL := fmt.Sprintf("%s%s?dispatch_id=%s&job_id=%s&attempt=1", gwSrv.URL, PathSandboxTunnel, dispatchID, jobID)
				mux, derr := DialTunnel(context.Background(), tunURL, http.Header{
					DefaultIdentityHeader: {"p1"},
					"Authorization":       {"Bearer " + controlToken},
					HeaderTenantID:        {"tenant-test"},
					HeaderSandboxToken:    {fmt.Sprintf("sb-tok-%d-%d", workerIdx, iter)},
				}, nil)
				if derr != nil {
					errs <- fmt.Errorf("DialTunnel(%s): %w", dispatchID, derr)
					return
				}

				sessURL := fmt.Sprintf("%s%s?dispatch_id=%s&job_id=%s&attempt=1", gwSrv.URL, PathACPSession, dispatchID, jobID)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				sc, serr := DialSession(ctx, sessURL, http.Header{
					"Authorization":    {"Bearer " + controlToken},
					HeaderTenantID:     {"tenant-test"},
					HeaderWorkstreamID: {"ws-imm"},
				}, nil)
				cancel()
				_ = mux.Close()
				if serr != nil {
					errs <- fmt.Errorf("DialSession(%s) immediately after DialTunnel: %w", dispatchID, serr)
					return
				}
				_ = sc.Close()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
