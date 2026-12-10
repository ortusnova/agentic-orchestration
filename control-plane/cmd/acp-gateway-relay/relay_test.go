package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
)

const testChildEnv = "ACPGATEWAY_RELAY_TEST_MODE"

func TestMain(m *testing.M) {
	switch os.Getenv(testChildEnv) {
	case "agy":
		os.Exit(runTestFakeAgy())
	case "stdio-bridge-normal":
		os.Exit(runTestStdioBridgeNormal())
	case "stdio-bridge-fallback":
		os.Exit(runTestStdioBridgeFallback())
	case "credential-check":
		os.Exit(runTestCredentialCheck())
	}
	os.Exit(m.Run())
}

func runTestFakeAgy() int {
	mode := os.Getenv("FAKE_AGY_MODE")
	var (
		writeMu        sync.Mutex
		sandboxURL     string
		sortieToolsURL string
		promptCount    int
	)
	send := func(v any) {
		b, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(b, '\n'))
		writeMu.Unlock()
	}

	br := bufio.NewReader(os.Stdin)
	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(trimmed, &msg) == nil {
				switch msg.Method {
				case "initialize":
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"result": map[string]any{
							"protocolVersion": 1,
							"agentInfo":       map[string]any{"name": "fake-agy", "version": "1.0"},
							"agentCapabilities": map[string]any{
								"mcpCapabilities": map[string]any{"http": true},
							},
						},
					})
				case "session/new":
					if mode == "auth_on_new" {
						send(map[string]any{
							"jsonrpc": "2.0",
							"id":      msg.ID,
							"error":   map[string]any{"code": 401, "message": "401 Unauthorized"},
						})
						break
					}
					var p struct {
						MCPServers []struct {
							Name string `json:"name"`
							URL  string `json:"url"`
						} `json:"mcpServers"`
					}
					_ = json.Unmarshal(msg.Params, &p)
					for _, s := range p.MCPServers {
						switch s.Name {
						case "sandbox":
							sandboxURL = s.URL
						case "sortie-tools":
							sortieToolsURL = s.URL
						}
					}
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"result":  map[string]any{"sessionId": "agy-sess-1"},
					})
				case "session/set_model":
					send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
				case "session/prompt":
					promptCount++
					if mode == "quota_second_turn" && promptCount == 2 {
						send(map[string]any{
							"jsonrpc": "2.0",
							"id":      msg.ID,
							"error":   map[string]any{"code": 429, "message": "RESOURCE_EXHAUSTED: quota exceeded"},
						})
						break
					}
					var sandboxResp, sortieResp string
					if sandboxURL != "" {
						r, rerr := http.Post(sandboxURL, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_file","arguments":{"path":"a.txt"}}}`))
						if rerr == nil {
							b, _ := io.ReadAll(r.Body)
							_ = r.Body.Close()
							sandboxResp = string(bytes.TrimSpace(b))
						}
					}
					if sortieToolsURL != "" {
						r, rerr := http.Post(sortieToolsURL, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sortie_status"}}`))
						if rerr == nil {
							b, _ := io.ReadAll(r.Body)
							_ = r.Body.Close()
							sortieResp = string(bytes.TrimSpace(b))
						}
					}
					send(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "agy-sess-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content": map[string]any{
									"type": "text",
									"text": "AGY_TURN:" + strconv.Itoa(promptCount) + "|" + sandboxResp + "|" + sortieResp,
								},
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
		}
		if err != nil {
			return 0
		}
	}
}

// runTestStdioBridgeNormal simulates `sortie stdio-bridge <sock>`: it expects zero
// stdin bytes while ACP runs centrally through acp-gateway, and exits 0 only once
// its stdin hits EOF (`FrameStdinClosed`).
func runTestStdioBridgeNormal() int {
	b, err := io.ReadAll(os.Stdin)
	if marker := os.Getenv("FAKE_CHILD_MARKER_FILE"); marker != "" {
		_ = os.WriteFile(marker, []byte("bytes="+strconv.Itoa(len(b))+" err="+errString(err)), 0o600)
	}
	if err != nil || len(b) != 0 {
		return 3
	}
	return 0
}

func errString(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

// runTestStdioBridgeFallback simulates `sortie stdio-bridge` relaying fallback
// ACP requests to in-sandbox `agent-acp` (`opencode`).
func runTestStdioBridgeFallback() int {
	br := bufio.NewReader(os.Stdin)
	var recMu sync.Mutex
	var recorded []string

	send := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	for {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			recMu.Lock()
			recorded = append(recorded, string(trimmed))
			recMu.Unlock()

			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params struct {
					SessionID string `json:"sessionId"`
					Prompt    []struct {
						Text string `json:"text"`
					} `json:"prompt"`
					Text string `json:"text"`
				} `json:"params"`
			}
			if json.Unmarshal(trimmed, &msg) == nil {
				switch msg.Method {
				case "initialize":
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"result":  map[string]any{"protocolVersion": 1, "agentInfo": map[string]any{"name": "opencode-fallback"}},
					})
				case "session/new":
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"result":  map[string]any{"sessionId": "opencode-sess-99"},
					})
				case "session/prompt":
					text := msg.Params.Text
					if text == "" && len(msg.Params.Prompt) > 0 {
						text = msg.Params.Prompt[0].Text
					}
					send(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "opencode-sess-99",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content": map[string]any{
									"type": "text",
									"text": "OPENCODE_FALLBACK_REPLY:" + msg.Params.SessionID + ":" + text,
								},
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
		}
		if err != nil {
			if marker := os.Getenv("FAKE_CHILD_MARKER_FILE"); marker != "" {
				recMu.Lock()
				_ = os.WriteFile(marker, []byte(strings.Join(recorded, "\n")), 0o600)
				recMu.Unlock()
			}
			return 0
		}
	}
}

func runTestCredentialCheck() int {
	b, _ := io.ReadAll(os.Stdin)
	_, _ = os.Stdout.Write(append([]byte("PASSTHROUGH:"), b...))
	return 7
}

func TestParseRelayConfigAttemptAndEnvMapping(t *testing.T) {
	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("secret-ctrl\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	env := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}

	// First Sortie dispatch has empty SORTIE_ATTEMPT -> attempt 1, fallback dispatch_id ONS-1-1.
	cfg, err := parseRelayConfig([]string{
		"-gateway", "http://acp-gateway.homelab.svc:7692",
		"-token-file", tokFile,
		"--", "sortie", "stdio-bridge", "/run/s.sock",
	}, env(map[string]string{
		"SORTIE_ISSUE_IDENTIFIER": "ONS-1",
		"SORTIE_ISSUE_ID":         "uuid-1",
		"SORTIE_RULE":             "implement",
	}), io.Discard)
	if err != nil {
		t.Fatalf("parseRelayConfig(1): %v", err)
	}
	if cfg.jobID != "ONS-1" || cfg.attempt != 1 || cfg.dispatchID != "ONS-1-1" || cfg.role != "implement" || cfg.policy != "" {
		t.Fatalf("unexpected cfg(1): %+v", cfg)
	}

	// Sortie retry SORTIE_ATTEMPT="2" -> 1-based attempt 3, keeping explicit SORTIE_DISPATCH_ID.
	cfg2, err := parseRelayConfig([]string{
		"-gateway", "http://acp-gateway.homelab.svc:7692",
		"-token", "inline-tok",
		"--", "sortie", "stdio-bridge", "/run/s.sock",
	}, env(map[string]string{
		"SORTIE_ISSUE_IDENTIFIER": "ONS-2",
		"SORTIE_ATTEMPT":          "2",
		"SORTIE_DISPATCH_ID":      "disp-xyz",
	}), io.Discard)
	if err != nil {
		t.Fatalf("parseRelayConfig(2): %v", err)
	}
	if cfg2.attempt != 3 || cfg2.dispatchID != "disp-xyz" {
		t.Fatalf("unexpected cfg(2): attempt=%d dispatch=%q", cfg2.attempt, cfg2.dispatchID)
	}

	// credential-check skips gateway & token requirements cleanly.
	cfgCheck, err := parseRelayConfig([]string{"--", "sortie", "stdio-bridge", "/run/s.sock"}, env(map[string]string{
		"SORTIE_SESSION_PURPOSE": "credential-check",
	}), io.Discard)
	if err != nil {
		t.Fatalf("parseRelayConfig(credential-check): %v", err)
	}
	if cfgCheck.purpose != "credential-check" {
		t.Fatalf("purpose = %q, want credential-check", cfgCheck.purpose)
	}
}

type relayGatewayHarness struct {
	gw      *acpgateway.Gateway
	gwSrv   *httptest.Server
	cfgFile string
	exe     string
	token   string
}

func startRelayGatewayHarness(t *testing.T, agyMode string) *relayGatewayHarness {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const controlToken = "relay-ctrl-secret"

	sortie := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/tokens/introspect" && r.Method == http.MethodPost {
			var req struct {
				Token string `json:"token"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Token == "flow-tok" {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(acpgateway.SortieGrant{
					Job:          "ONS-55",
					Attempt:      2,
					Flow:         "egress",
					WorkstreamID: "ws-relay",
				})
				return
			}
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(sortie.Close)

	cfgFile := filepath.Join(t.TempDir(), "acp-gateway.json")
	writeRelayPolicy(t, cfgFile, exe, agyMode)

	gw, err := acpgateway.New(acpgateway.Config{
		ConfigFile:              cfgFile,
		SortieURL:               sortie.URL,
		ControlToken:            controlToken,
		AllowLoopbackSandboxURL: true,
	}, nil)
	if err != nil {
		t.Fatalf("acpgateway.New: %v", err)
	}
	gwSrv := httptest.NewServer(gw)
	t.Cleanup(func() {
		gwSrv.Close()
		gw.Close()
	})
	return &relayGatewayHarness{gw: gw, gwSrv: gwSrv, cfgFile: cfgFile, exe: exe, token: controlToken}
}

func writeRelayPolicy(t *testing.T, path, binary, mode string) {
	t.Helper()
	cfg := map[string]any{
		"default_policy": "build",
		"agents": map[string]any{
			"agy": map[string]any{
				"driver": "agy",
				"binary": binary,
				"env": map[string]string{
					testChildEnv:    "agy",
					"FAKE_AGY_MODE": mode,
				},
				"request_timeout": "10s",
				"prompt_timeout":  "10s",
				"stop_grace":      "500ms",
			},
		},
		"policies": map[string]any{
			"build": map[string]any{
				"agent":            "agy",
				"model":            "test-model",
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

func startRelaySandboxServer(t *testing.T, wantTok string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+wantTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		payload := "SANDBOX_MCP_OK"
		if strings.HasPrefix(r.URL.Path, "/sortie-mcp") {
			payload = "SORTIE_MCP_OK"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": payload}},
			},
		})
	}))
}

func registerSandboxDelayed(t *testing.T, gwURL, controlToken, dispatchID, jobID string, attempt uint64, mcpURL, sandboxTok string, delay time.Duration) {
	t.Helper()
	go func() {
		time.Sleep(delay)
		body := `{"dispatch_id":` + strconv.Quote(dispatchID) + `,"job_id":` + strconv.Quote(jobID) + `,"attempt":` + strconv.FormatUint(attempt, 10) + `,"endpoint_url":` + strconv.Quote(mcpURL+"/mcp") + `,"sandbox_token":` + strconv.Quote(sandboxTok) + `}`
		req, _ := http.NewRequest(http.MethodPost, gwURL+acpgateway.PathSandboxRegister, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+controlToken)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
}

func TestRelayEndToEndGatewaySessionAndLateSandboxRetry(t *testing.T) {
	h := startRelayGatewayHarness(t, "normal")
	const sandboxTok = "relay-sandbox-tok-1"
	mcpSrv := startRelaySandboxServer(t, sandboxTok)
	defer mcpSrv.Close()

	// Delay sandbox registration by 120ms so acp-gateway-relay exercises 404 retry backoff.
	registerSandboxDelayed(t, h.gwSrv.URL, h.token, "disp-normal", "ONS-55", 2, mcpSrv.URL, sandboxTok, 120*time.Millisecond)

	marker := filepath.Join(t.TempDir(), "child.marker")
	t.Setenv(testChildEnv, "stdio-bridge-normal")
	t.Setenv("FAKE_CHILD_MARKER_FILE", marker)

	tokFile := filepath.Join(t.TempDir(), "ctrl-tok")
	if err := os.WriteFile(tokFile, []byte(h.token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	var stderr bytes.Buffer

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	exitCh := make(chan int, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		exitCh <- runMain(ctx, []string{
			"-gateway", h.gwSrv.URL,
			"-token-file", tokFile,
			"-sandbox-wait-timeout", "5s",
			"--", h.exe, "stdio-bridge", "/tmp/unused.sock",
		}, func(k string) string {
			switch k {
			case "SORTIE_ISSUE_IDENTIFIER":
				return "ONS-55"
			case "SORTIE_ATTEMPT":
				return "1" // -> attempt 2
			case "SORTIE_DISPATCH_ID":
				return "disp-normal"
			default:
				return os.Getenv(k)
			}
		}, inR, outW, &stderr)
	}()

	br := bufio.NewReader(outR)
	writeRPC := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = inW.Write(append(b, '\n'))
	}
	readRPC := func() map[string]any {
		line, rerr := br.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read stdout: %v (stderr=%s)", rerr, stderr.String())
		}
		var m map[string]any
		if uerr := json.Unmarshal(bytes.TrimSpace(line), &m); uerr != nil {
			t.Fatalf("decode %q: %v", line, uerr)
		}
		return m
	}

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	initResp := readRPC()
	if initResp["error"] != nil {
		t.Fatalf("initialize error: %v", initResp)
	}

	writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd": "/workspace",
			"mcpServers": []map[string]any{{
				"type": "http",
				"name": "sortie-tools",
				"url":  "http://127.0.0.1:47800/mcp",
			}},
		},
	})
	newResp := readRPC()
	sid := newResp["result"].(map[string]any)["sessionId"].(string)

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": sid, "text": "hello"}})
	var text strings.Builder
	for {
		m := readRPC()
		if m["method"] == "session/update" {
			upd := m["params"].(map[string]any)["update"].(map[string]any)
			text.WriteString(upd["content"].(map[string]any)["text"].(string))
			continue
		}
		if m["id"] != nil {
			break
		}
	}
	if !strings.Contains(text.String(), "SANDBOX_MCP_OK") || !strings.Contains(text.String(), "SORTIE_MCP_OK") {
		t.Fatalf("unexpected relayed response: %q", text.String())
	}

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": sid}})
	_ = readRPC()
	_ = inW.Close()

	if code := <-exitCh; code != 0 {
		t.Fatalf("relay exit code = %d, stderr=%s", code, stderr.String())
	}
	markerBytes, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("child marker missing: %v", err)
	}
	if got := string(markerBytes); got != "bytes=0 err=nil" {
		t.Fatalf("child stdio-bridge state = %q, want bytes=0 err=nil", got)
	}
}

func TestRelayFallbackReplayOnQuotaExceededAndOpenBreaker(t *testing.T) {
	h := startRelayGatewayHarness(t, "quota_second_turn")
	const sandboxTok = "relay-quota-sandbox-tok"
	mcpSrv := startRelaySandboxServer(t, sandboxTok)
	defer mcpSrv.Close()

	registerSandboxDelayed(t, h.gwSrv.URL, h.token, "disp-quota-1", "ONS-56", 1, mcpSrv.URL, sandboxTok, 0)

	marker := filepath.Join(t.TempDir(), "fallback1.marker")
	t.Setenv(testChildEnv, "stdio-bridge-fallback")
	t.Setenv("FAKE_CHILD_MARKER_FILE", marker)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	var stderr bytes.Buffer

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	exitCh := make(chan int, 1)
	go func() {
		defer func() { _ = outW.Close() }()
		exitCh <- runMain(ctx, []string{
			"-gateway", h.gwSrv.URL,
			"-token", h.token,
			"-sandbox-wait-timeout", "5s",
			"--", h.exe, "stdio-bridge", "/tmp/unused.sock",
		}, func(k string) string {
			switch k {
			case "SORTIE_ISSUE_IDENTIFIER":
				return "ONS-56"
			case "SORTIE_DISPATCH_ID":
				return "disp-quota-1"
			default:
				return os.Getenv(k)
			}
		}, inR, outW, &stderr)
	}()

	br := bufio.NewReader(outR)
	writeRPC := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = inW.Write(append(b, '\n'))
	}
	readRPC := func() map[string]any {
		line, rerr := br.ReadBytes('\n')
		if rerr != nil {
			t.Fatalf("read stdout: %v (stderr=%s)", rerr, stderr.String())
		}
		var m map[string]any
		if uerr := json.Unmarshal(bytes.TrimSpace(line), &m); uerr != nil {
			t.Fatalf("decode %q: %v", line, uerr)
		}
		if m["method"] == "gateway/fallback" {
			t.Fatalf("gateway/fallback leaked to Sortie stdout: %s", line)
		}
		if errObj, ok := m["error"].(map[string]any); ok {
			if msg, _ := errObj["message"].(string); strings.Contains(msg, "acp fallback required") {
				t.Fatalf("-32000 fallback error leaked to Sortie stdout: %s", line)
			}
		}
		return m
	}

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	_ = readRPC()
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/workspace"}})
	newResp := readRPC()
	sid := newResp["result"].(map[string]any)["sessionId"].(string)
	if sid != "agy-sess-1" {
		t.Fatalf("sessionId = %q, want agy-sess-1", sid)
	}

	// Turn 1 succeeds normally on agy-sess-1.
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": map[string]any{"sessionId": sid, "text": "turn one"}})
	var turn1 strings.Builder
	for {
		m := readRPC()
		if m["method"] == "session/update" {
			upd := m["params"].(map[string]any)["update"].(map[string]any)
			turn1.WriteString(upd["content"].(map[string]any)["text"].(string))
			continue
		}
		if m["id"] != nil {
			break
		}
	}
	if !strings.HasPrefix(turn1.String(), "AGY_TURN:1") {
		t.Fatalf("turn1 = %q", turn1.String())
	}

	// Turn 2 triggers 429 RESOURCE_EXHAUSTED -> acp-gateway-relay transparently replays
	// initialize + session/new + pending prompt onto fallback child and maps sessionId!
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/prompt", "params": map[string]any{"sessionId": sid, "text": "turn two after 429"}})
	var turn2 strings.Builder
	for {
		m := readRPC()
		if m["method"] == "session/update" {
			p := m["params"].(map[string]any)
			if p["sessionId"] != sid {
				t.Fatalf("session/update leaked fallback sessionId %v, want rewritten %q", p["sessionId"], sid)
			}
			upd := p["update"].(map[string]any)
			turn2.WriteString(upd["content"].(map[string]any)["text"].(string))
			continue
		}
		if m["id"] != nil {
			if m["error"] != nil {
				t.Fatalf("unexpected fallback turn2 error: %v", m)
			}
			break
		}
	}
	if turn2.String() != "OPENCODE_FALLBACK_REPLY:opencode-sess-99:turn two after 429" {
		t.Fatalf("turn2 = %q", turn2.String())
	}

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/close", "params": map[string]any{"sessionId": sid}})
	_ = readRPC()
	_ = inW.Close()

	if code := <-exitCh; code != 0 {
		t.Fatalf("relay exit code = %d, stderr=%s", code, stderr.String())
	}
	recBytes, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	// Verify child received fallback initialize, fallback session/new, ONLY turn 2 (NOT turn 1!), and rewritten sessionId!
	rec := string(recBytes)
	if strings.Contains(rec, "turn one") {
		t.Fatalf("already settled turn 1 should NOT replay onto fallback: %s", rec)
	}
	if !strings.Contains(rec, "__relay_init") || !strings.Contains(rec, "__relay_new") || !strings.Contains(rec, "opencode-sess-99") {
		t.Fatalf("missing expected replayed sequence: %s", rec)
	}

	// Second session while central breaker is open (503) immediately replays from offset 0!
	registerSandboxDelayed(t, h.gwSrv.URL, h.token, "disp-quota-2", "ONS-57", 1, mcpSrv.URL, sandboxTok, 0)
	var inBuf bytes.Buffer
	inBuf.WriteString(`{"jsonrpc":"2.0","id":10,"method":"initialize","params":{"protocolVersion":1}}` + "\n")
	inBuf.WriteString(`{"jsonrpc":"2.0","id":11,"method":"session/new","params":{"cwd":"/workspace"}}` + "\n")
	inBuf.WriteString(`{"jsonrpc":"2.0","id":12,"method":"session/prompt","params":{"sessionId":"opencode-sess-99","text":"fast-fail fallback"}}` + "\n")
	var outBuf, errBuf bytes.Buffer
	code2 := runMain(ctx, []string{
		"-gateway", h.gwSrv.URL,
		"-token", h.token,
		"-dispatch-id", "disp-quota-2",
		"-job-id", "ONS-57",
		"-attempt", "1",
		"--", h.exe, "stdio-bridge", "/tmp/unused.sock",
	}, os.Getenv, &inBuf, &outBuf, &errBuf)
	if code2 != 0 {
		t.Fatalf("503 breaker fallback exit code = %d, stderr=%s", code2, errBuf.String())
	}
	if !strings.Contains(outBuf.String(), "OPENCODE_FALLBACK_REPLY:opencode-sess-99:fast-fail fallback") {
		t.Fatalf("expected 503 immediate fallback output, got %s", outBuf.String())
	}
}

func TestRelayAuthFallbackDuringNewSessionAndCredentialCheckAndBadToken(t *testing.T) {
	h := startRelayGatewayHarness(t, "auth_on_new")
	const sandboxTok = "relay-auth-sandbox-tok"
	mcpSrv := startRelaySandboxServer(t, sandboxTok)
	defer mcpSrv.Close()

	registerSandboxDelayed(t, h.gwSrv.URL, h.token, "disp-auth-1", "ONS-58", 1, mcpSrv.URL, sandboxTok, 0)
	t.Setenv(testChildEnv, "stdio-bridge-fallback")

	var inBuf bytes.Buffer
	inBuf.WriteString(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}` + "\n")
	inBuf.WriteString(`{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/workspace"}}` + "\n")
	inBuf.WriteString(`{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"opencode-sess-99","text":"after auth 401"}}` + "\n")

	var outBuf, errBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Auth failure during session/new (after initialize already answered!) must replay initialize cleanly and forward session/new to fallback child.
	code := runMain(ctx, []string{
		"-gateway", h.gwSrv.URL,
		"-token", h.token,
		"-dispatch-id", "disp-auth-1",
		"-job-id", "ONS-58",
		"-attempt", "1",
		"--", h.exe, "stdio-bridge", "/tmp/unused.sock",
	}, os.Getenv, &inBuf, &outBuf, &errBuf)
	if code != 0 {
		t.Fatalf("auth fallback exit code = %d, stderr=%s", code, errBuf.String())
	}
	outStr := outBuf.String()
	if strings.Count(outStr, `"id":1`) != 1 || strings.Count(outStr, `"id":2`) != 1 {
		t.Fatalf("expected exactly one initialize and one session/new response, got:\n%s", outStr)
	}
	if strings.Contains(outStr, "gateway/fallback") || strings.Contains(outStr, "acp fallback required") {
		t.Fatalf("fallback signaling leaked into stdout:\n%s", outStr)
	}
	if !strings.Contains(outStr, "OPENCODE_FALLBACK_REPLY:opencode-sess-99:after auth 401") {
		t.Fatalf("missing fallback output:\n%s", outStr)
	}

	// Wrong control token -> fail closed exit 1 without falling back.
	registerSandboxDelayed(t, h.gwSrv.URL, h.token, "disp-bad-tok", "ONS-59", 1, mcpSrv.URL, sandboxTok, 0)
	codeBad := runMain(ctx, []string{
		"-gateway", h.gwSrv.URL,
		"-token", "wrong-token",
		"-dispatch-id", "disp-bad-tok",
		"-job-id", "ONS-59",
		"-attempt", "1",
		"--", h.exe, "stdio-bridge", "/tmp/unused.sock",
	}, os.Getenv, strings.NewReader(""), io.Discard, &errBuf)
	if codeBad == 0 {
		t.Fatal("expected non-zero exit on 401 unauthorized control token")
	}

	// SORTIE_SESSION_PURPOSE=credential-check -> direct passthrough.
	t.Setenv(testChildEnv, "credential-check")
	var passOut bytes.Buffer
	codeCheck := runMain(ctx, []string{"--", h.exe, "stdio-bridge", "/tmp/unused.sock"}, func(k string) string {
		if k == "SORTIE_SESSION_PURPOSE" {
			return "credential-check"
		}
		return os.Getenv(k)
	}, strings.NewReader("PING"), &passOut, io.Discard)
	if codeCheck != 7 || passOut.String() != "PASSTHROUGH:PING" {
		t.Fatalf("credential-check passthrough = (%d, %q), want (7, PASSTHROUGH:PING)", codeCheck, passOut.String())
	}
}

var (
	_ = net.ErrClosed
	_ = errors.New
)
