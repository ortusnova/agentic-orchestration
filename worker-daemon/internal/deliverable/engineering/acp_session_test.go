package engineering

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

type fakeEngGateway struct {
	srv         *httptest.Server
	token       string
	mu          sync.Mutex
	tunnels     map[string]*flows.TunnelMux
	httpReg     map[string]struct{ url, tok string }
	deregisters int
	onPrompt    func(t *testing.T, client *http.Client, endpointURL, sandboxToken string) (updates []string, fallbackCause string)
	breakerStop string
}

func startFakeEngGateway(t *testing.T, controlToken string) *fakeEngGateway {
	t.Helper()
	g := &fakeEngGateway{
		token:   controlToken,
		tunnels: map[string]*flows.TunnelMux{},
		httpReg: map[string]struct{ url, tok string }{},
	}
	g.srv = httptest.NewServer(http.HandlerFunc(g.serve))
	t.Cleanup(func() {
		g.mu.Lock()
		for _, m := range g.tunnels {
			_ = m.Close()
		}
		g.mu.Unlock()
		g.srv.Close()
	})
	return g
}

func (g *fakeEngGateway) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+g.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case protocol.SandboxTunnelPath:
		q := r.URL.Query()
		k := q.Get("dispatch_id") + ":" + q.Get("job_id") + ":" + q.Get("attempt")
		sbTok := r.Header.Get(protocol.OrtusSandboxTokenHeader)
		mux, err := flows.AcceptSandboxTunnel(w, r, nil)
		if err != nil {
			return
		}
		g.mu.Lock()
		g.tunnels[k] = mux
		g.httpReg[k] = struct{ url, tok string }{url: "http://tunnel.local/mcp", tok: sbTok}
		g.mu.Unlock()
		<-mux.Done()
		g.mu.Lock()
		delete(g.tunnels, k)
		delete(g.httpReg, k)
		g.mu.Unlock()
	case protocol.SandboxRegisterPath:
		switch r.Method {
		case http.MethodPost:
			var req struct {
				DispatchID   string `json:"dispatch_id"`
				JobID        string `json:"job_id"`
				Attempt      uint64 `json:"attempt"`
				EndpointURL  string `json:"endpoint_url"`
				SandboxToken string `json:"sandbox_token"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			k := fmt.Sprintf("%s:%s:%d", req.DispatchID, req.JobID, req.Attempt)
			g.mu.Lock()
			g.httpReg[k] = struct{ url, tok string }{url: req.EndpointURL, tok: req.SandboxToken}
			g.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodDelete:
			q := r.URL.Query()
			k := q.Get("dispatch_id") + ":" + q.Get("job_id") + ":" + q.Get("attempt")
			g.mu.Lock()
			delete(g.httpReg, k)
			g.deregisters++
			g.mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}
	case acpSessionPath:
		g.mu.Lock()
		stop := g.breakerStop
		g.mu.Unlock()
		if stop != "" {
			w.Header().Set(headerStopCause, stop)
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"stop_cause": stop})
			return
		}
		q := r.URL.Query()
		k := q.Get("dispatch_id") + ":" + q.Get("job_id") + ":" + q.Get("attempt")
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: acp-gateway-stdio/1\r\n\r\n")
		_ = rw.Flush()
		defer func() { _ = conn.Close() }()

		br := bufio.NewReader(rw.Reader)
		send := func(v any) {
			b, _ := json.Marshal(v)
			_, _ = conn.Write(append(b, '\n'))
		}
		for {
			line, rerr := br.ReadBytes('\n')
			if rerr != nil {
				return
			}
			var msg struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
			}
			if json.Unmarshal(line, &msg) != nil {
				continue
			}
			switch msg.Method {
			case "initialize":
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"protocolVersion": 1}})
			case "session/new":
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"sessionId": "gw-sess-1"}})
			case "session/prompt":
				g.mu.Lock()
				mux := g.tunnels[k]
				reg := g.httpReg[k]
				fn := g.onPrompt
				g.mu.Unlock()
				var client *http.Client
				if mux != nil {
					client = &http.Client{Transport: &http.Transport{
						DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
							return mux.OpenStream(ctx)
						},
					}}
				} else {
					client = &http.Client{}
				}
				var updates []string
				var fbCause string
				if fn != nil {
					updates, fbCause = fn(nil, client, reg.url, reg.tok)
				}
				for _, u := range updates {
					send(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "gw-sess-1",
							"update":    map[string]any{"content": map[string]any{"text": u}},
						},
					})
				}
				if fbCause != "" {
					send(map[string]any{
						"jsonrpc": "2.0",
						"method":  "gateway/fallback",
						"params":  map[string]any{"stop_cause": fbCause, "fallback_harness": "opencode"},
					})
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"error": map[string]any{
							"code":    -32000,
							"message": "acp fallback required: " + fbCause,
							"data":    map[string]any{"stop_cause": fbCause},
						},
					})
					return
				}
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
			case "session/close":
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
				return
			}
		}
	default:
		http.NotFound(w, r)
	}
}

func callSandboxWrite(client *http.Client, endpointURL, sandboxToken, path, content string) error {
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "write_file",
			"arguments": map[string]any{"path": path, "content": content},
		},
	})
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpointURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+sandboxToken)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		return fmt.Errorf("sandboxmcp HTTP %d: %s", resp.StatusCode, raw)
	}
	return nil
}

func prepareStoryRepo(t *testing.T) (deliverable.WorkstreamContext, StorySpec, deliverable.Workspace) {
	t.Helper()
	root := t.TempDir()
	git(t, root, "init", "--quiet", "-b", "main")
	writeFile(t, filepath.Join(root, "README.md"), "base\n")
	git(t, root, "add", "-A")
	git(t, root, "commit", "--quiet", "-m", "base")
	git(t, root, "checkout", "--quiet", "-b", "sortie/ONS-77")
	git(t, root, "config", "user.name", "test")
	git(t, root, "config", "user.email", "test@example.com")

	spec := StorySpec{
		StoryID:    "ONS-77",
		Repository: "ortusnova/agentic-orchestration",
		BaseBranch: "main",
		Branch:     "sortie/ONS-77",
		Title:      "Wire Hatchet ACP gateway",
	}
	raw, _ := json.Marshal(spec)
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-77",
		RunID:        "run-77",
		Deliverable:  Kind,
		DeployEnv:    "prod",
		WorkerID:     "worker-gpu-1",
		Attempt:      1,
		Input:        raw,
	}
	return ws, spec, deliverable.Workspace{RootDir: root}
}

func TestACPGatewayExecutorTunnelAndHTTPEndToEnd(t *testing.T) {
	for _, mode := range []string{protocol.SandboxTunnelModeTunnel, protocol.SandboxTunnelModeHTTP} {
		t.Run(mode, func(t *testing.T) {
			gw := startFakeEngGateway(t, "ctl-secret")
			var capturedEndpoint, capturedToken string
			gw.onPrompt = func(_ *testing.T, client *http.Client, endpointURL, sandboxToken string) ([]string, string) {
				capturedEndpoint = endpointURL
				capturedToken = sandboxToken
				if err := callSandboxWrite(client, endpointURL, sandboxToken, "feature.txt", "implemented via "+mode+"\n"); err != nil {
					t.Errorf("write_file: %v", err)
				}
				if err := callSandboxWrite(client, endpointURL, sandboxToken, "../escape.txt", "nope"); err == nil {
					t.Error("expected workspace escape write to fail")
				}
				if err := callSandboxWrite(client, endpointURL, sandboxToken, ".sortie/status", "done\n"); err != nil {
					t.Errorf("write status: %v", err)
				}
				return []string{"wrote feature.txt"}, ""
			}

			tokFile := filepath.Join(t.TempDir(), "token")
			writeFile(t, tokFile, "ctl-secret\n")

			exec := &ACPGatewayExecutor{
				GatewayURL:  gw.srv.URL,
				TokenFile:   tokFile,
				WorkerID:    "worker-gpu-1",
				Policy:      "build",
				SandboxMode: mode,
			}
			if mode == protocol.SandboxTunnelModeHTTP {
				exec.ListenAddr = "127.0.0.1:0"
				exec.AdvertiseHost = "127.0.0.1"
			}

			ws, spec, space := prepareStoryRepo(t)
			out, err := exec.RunSession(context.Background(), ws, spec, space)
			if err != nil {
				t.Fatalf("RunSession(%s): %v", mode, err)
			}
			if out.SessionID != "gw-sess-1" || out.HeadSHA == "" || !strings.Contains(out.Transcript, "wrote feature.txt") {
				t.Fatalf("unexpected output = %+v", out)
			}
			if got, err := os.ReadFile(filepath.Join(space.RootDir, "feature.txt")); err != nil || string(got) != "implemented via "+mode+"\n" {
				t.Fatalf("workspace file = %q, %v", got, err)
			}
			if mode == protocol.SandboxTunnelModeHTTP {
				if gw.deregisters != 1 {
					t.Errorf("deregisters = %d, want 1", gw.deregisters)
				}
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, capturedEndpoint, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
				req.Header.Set("Authorization", "Bearer "+capturedToken)
				if resp, rerr := http.DefaultClient.Do(req); rerr == nil {
					_ = resp.Body.Close()
					t.Fatalf("expected HTTP sandboxmcp endpoint closed after RunSession, got %d", resp.StatusCode)
				}
			}
		})
	}
}

func TestACPGatewayExecutorQuotaFallbackAndCommandReplay(t *testing.T) {
	t.Run("mid_session_fallback_to_command_in_same_workspace", func(t *testing.T) {
		gw := startFakeEngGateway(t, "ctl-fb")
		gw.onPrompt = func(_ *testing.T, client *http.Client, endpointURL, sandboxToken string) ([]string, string) {
			if err := callSandboxWrite(client, endpointURL, sandboxToken, "before-fallback.txt", "partial work\n"); err != nil {
				t.Errorf("pre-fallback write failed: %v", err)
			}
			return []string{"started"}, protocol.StopQuotaExceeded
		}

		// Fake fallback ACP executable reading initialize -> session/new -> session/prompt
		// over stdin and writing completed.txt + .sortie/status in the same workspace.
		fbScript := filepath.Join(t.TempDir(), "fake-agent-acp")
		writeFile(t, fbScript, `#!/bin/sh
set -eu
while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*) printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}' ;;
    *'"session/new"'*) printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"opencode-fb-1"}}' ;;
    *'"session/prompt"'*)
      echo "continued in opencode fallback" > after-fallback.txt
      mkdir -p .sortie
      echo "done" > .sortie/status
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      exit 0 ;;
  esac
done
`)
		if err := os.Chmod(fbScript, 0o755); err != nil { // #nosec G302
			t.Fatal(err)
		}

		exec := &ACPGatewayExecutor{
			GatewayURL:      gw.srv.URL,
			ControlToken:    "ctl-fb",
			WorkerID:        "p1",
			SandboxMode:     protocol.SandboxTunnelModeHTTP,
			ListenAddr:      "127.0.0.1:0",
			AdvertiseHost:   "127.0.0.1",
			FallbackCommand: []string{fbScript},
		}
		ws, spec, space := prepareStoryRepo(t)
		out, err := exec.RunSession(context.Background(), ws, spec, space)
		if err != nil {
			t.Fatalf("RunSession fallback: %v", err)
		}
		if out.SessionID != "opencode-fb-1" || out.HeadSHA == "" || !strings.Contains(out.Summary, protocol.StopQuotaExceeded) {
			t.Fatalf("fallback output = %+v", out)
		}
		for _, want := range []string{"before-fallback.txt", "after-fallback.txt"} {
			if _, err := os.Stat(filepath.Join(space.RootDir, want)); err != nil {
				t.Errorf("missing %s after same-workspace fallback: %v", want, err)
			}
		}
	})

	t.Run("breaker_503_without_fallback_returns_ErrQuotaStopped", func(t *testing.T) {
		gw := startFakeEngGateway(t, "ctl-503")
		gw.mu.Lock()
		gw.breakerStop = protocol.StopQuotaExceeded
		gw.mu.Unlock()

		exec := &ACPGatewayExecutor{
			GatewayURL:    gw.srv.URL,
			ControlToken:  "ctl-503",
			WorkerID:      "p1",
			SandboxMode:   protocol.SandboxTunnelModeHTTP,
			ListenAddr:    "127.0.0.1:0",
			AdvertiseHost: "127.0.0.1",
		}
		adapter := &Adapter{
			Workspaces: &GitWorkspaces{Root: t.TempDir()},
			Sessions:   exec,
		}
		ws, _, space := prepareStoryRepo(t)
		_, err := adapter.ExecuteSession(context.Background(), ws, space)
		if !errors.Is(err, deliverable.ErrQuotaStopped) {
			t.Fatalf("err = %v, want deliverable.ErrQuotaStopped", err)
		}
	})
}
