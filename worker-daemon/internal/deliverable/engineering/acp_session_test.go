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

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

type fakeEngGateway struct {
	t              *testing.T
	srv            *httptest.Server
	token          string
	mu             sync.Mutex
	tunnels        map[string]*flows.TunnelMux
	pendingTunnels map[string]chan struct{}
	httpReg        map[string]struct{ url, tok string }
	deregisters    int
	sessionHeaders []http.Header
	onPrompt       func(t *testing.T, client *http.Client, endpointURL, sandboxToken string) (updates []string, fallbackCause string)
	breakerStop    string
}

func startFakeEngGateway(t *testing.T, controlToken string) *fakeEngGateway {
	t.Helper()
	g := &fakeEngGateway{
		t:              t,
		token:          controlToken,
		tunnels:        map[string]*flows.TunnelMux{},
		pendingTunnels: map[string]chan struct{}{},
		httpReg:        map[string]struct{ url, tok string }{},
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
		// Publish the pending marker before AcceptSandboxTunnel flushes HTTP 101
		// so an immediate session/prompt on the client cannot race ahead of the
		// server's post-upgrade map registration.
		ready := make(chan struct{})
		g.mu.Lock()
		g.pendingTunnels[k] = ready
		g.mu.Unlock()
		mux, err := flows.AcceptSandboxTunnel(w, r, nil)
		if err != nil {
			g.mu.Lock()
			if g.pendingTunnels[k] == ready {
				delete(g.pendingTunnels, k)
			}
			g.mu.Unlock()
			close(ready)
			return
		}
		g.mu.Lock()
		g.tunnels[k] = mux
		g.httpReg[k] = struct{ url, tok string }{url: "http://tunnel.local/mcp", tok: sbTok}
		if g.pendingTunnels[k] == ready {
			delete(g.pendingTunnels, k)
		}
		g.mu.Unlock()
		close(ready)
		<-mux.Done()
		g.mu.Lock()
		if g.tunnels[k] == mux {
			delete(g.tunnels, k)
			delete(g.httpReg, k)
		}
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
		g.sessionHeaders = append(g.sessionHeaders, r.Header.Clone())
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
				pending := g.pendingTunnels[k]
				g.mu.Unlock()
				if pending != nil {
					<-pending
				}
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
					updates, fbCause = fn(g.t, client, reg.url, reg.tok)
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

func callSandboxTool(client *http.Client, endpointURL, sandboxToken, toolName string, args map[string]any) (string, error) {
	payload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": args,
		},
	})
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, endpointURL, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+sandboxToken)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		return "", fmt.Errorf("sandboxmcp %s HTTP %d: %s", toolName, resp.StatusCode, raw)
	}
	return string(raw), nil
}

func prepareStoryRepo(t *testing.T) (deliverable.WorkstreamContext, StorySpec, deliverable.Workspace) {
	t.Helper()
	root := t.TempDir()
	git(t, root, "init", "--quiet", "-b", "main")
	writeFile(t, filepath.Join(root, "README.md"), "base\n")
	git(t, root, "add", "-A")
	git(t, root, "commit", "--quiet", "-m", "base")
	git(t, root, "checkout", "--quiet", "-b", "ao/ONS-77")
	git(t, root, "config", "user.name", "test")
	git(t, root, "config", "user.email", "test@example.com")

	spec := StorySpec{
		StoryID:    "ONS-77",
		Repository: "ortusnova/agentic-orchestration",
		BaseBranch: "main",
		Branch:     "ao/ONS-77",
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
				if err := callSandboxWrite(client, endpointURL, sandboxToken, ".ao/status", "done\n"); err != nil {
					t.Errorf("write status: %v", err)
				}
				return []string{"wrote feature.txt"}, ""
			}

			tokFile := filepath.Join(t.TempDir(), "token")
			writeFile(t, tokFile, "ctl-secret\n")

			fb := &fakemachine.Backend{Dir: t.TempDir()}
			exec := &ACPGatewayExecutor{
				GatewayURL:  gw.srv.URL,
				TokenFile:   tokFile,
				WorkerID:    "worker-gpu-1",
				Policy:      "build",
				SandboxMode: mode,
				MachineFactory: func(ctx context.Context, _ deliverable.WorkstreamContext, spec StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
					m, err := fb.Create(ctx, machine.Spec{Name: "test-" + spec.StoryID + "-" + mode})
					if err != nil {
						return nil, nil, err
					}
					return m, func() {
						cleanCtx := context.WithoutCancel(ctx)
						_ = m.Stop(cleanCtx)
						_ = m.Delete(cleanCtx)
					}, nil
				},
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
		// over stdin and writing completed.txt + .ao/status in the same workspace.
		fbScript := filepath.Join(t.TempDir(), "fake-agent-acp")
		writeFile(t, fbScript, `#!/bin/sh
set -eu
while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*) printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}' ;;
    *'"session/new"'*) printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"opencode-fb-1"}}' ;;
    *'"session/prompt"'*)
      echo "continued in opencode fallback" > after-fallback.txt
      mkdir -p .ao
      echo "done" > .ao/status
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      exit 0 ;;
  esac
done
`)
		if err := os.Chmod(fbScript, 0o755); err != nil { // #nosec G302
			t.Fatal(err)
		}

		fb := &fakemachine.Backend{Dir: t.TempDir()}
		exec := &ACPGatewayExecutor{
			GatewayURL:      gw.srv.URL,
			ControlToken:    secret.New("ctl-fb"),
			WorkerID:        "worker-1",
			SandboxMode:     protocol.SandboxTunnelModeHTTP,
			ListenAddr:      "127.0.0.1:0",
			AdvertiseHost:   "127.0.0.1",
			FallbackCommand: []string{fbScript},
			MachineFactory: func(ctx context.Context, _ deliverable.WorkstreamContext, spec StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
				m, err := fb.Create(ctx, machine.Spec{Name: "fb-" + spec.StoryID})
				if err != nil {
					return nil, nil, err
				}
				return m, func() {
					cleanCtx := context.WithoutCancel(ctx)
					_ = m.Stop(cleanCtx)
					_ = m.Delete(cleanCtx)
				}, nil
			},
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

		fb := &fakemachine.Backend{Dir: t.TempDir()}
		exec := &ACPGatewayExecutor{
			GatewayURL:    gw.srv.URL,
			ControlToken:  secret.New("ctl-503"),
			WorkerID:      "worker-1",
			SandboxMode:   protocol.SandboxTunnelModeHTTP,
			ListenAddr:    "127.0.0.1:0",
			AdvertiseHost: "127.0.0.1",
			MachineFactory: func(ctx context.Context, _ deliverable.WorkstreamContext, spec StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
				m, err := fb.Create(ctx, machine.Spec{Name: "breaker-" + spec.StoryID})
				if err != nil {
					return nil, nil, err
				}
				return m, func() {
					cleanCtx := context.WithoutCancel(ctx)
					_ = m.Stop(cleanCtx)
					_ = m.Delete(cleanCtx)
				}, nil
			},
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

func TestACPGatewayExecutorIsolatedSandboxHydratesAndSyncsWorkspace(t *testing.T) {
	newFactory := func(t *testing.T) func(context.Context, deliverable.WorkstreamContext, StorySpec, deliverable.Workspace) (machine.Machine, func(), error) {
		t.Helper()
		fb := &fakemachine.Backend{Dir: t.TempDir()}
		seq := 0
		return func(ctx context.Context, _ deliverable.WorkstreamContext, spec StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
			seq++
			m, err := fb.Create(ctx, machine.Spec{Name: fmt.Sprintf("iso-%s-%d", spec.StoryID, seq)})
			if err != nil {
				return nil, nil, err
			}
			return m, func() {
				cleanCtx := context.WithoutCancel(ctx)
				_ = m.Stop(cleanCtx)
				_ = m.Delete(cleanCtx)
			}, nil
		}
	}

	t.Run("read_only_sees_seeded_repo_and_git_status", func(t *testing.T) {
		gw := startFakeEngGateway(t, "ctl-iso-ro")
		gw.onPrompt = func(_ *testing.T, client *http.Client, endpointURL, sandboxToken string) ([]string, string) {
			readme, err := callSandboxTool(client, endpointURL, sandboxToken, "read_file", map[string]any{"path": "README.md"})
			if err != nil {
				t.Errorf("read_file README.md inside isolated sandbox failed: %v", err)
			} else if !strings.Contains(readme, "base") {
				t.Errorf("read_file README.md = %q, want base content", readme)
			}
			gitStatus, err := callSandboxTool(client, endpointURL, sandboxToken, "run_command", map[string]any{"command": "git status --short --branch"})
			if err != nil {
				t.Errorf("git status inside isolated sandbox failed: %v", err)
			} else if !strings.Contains(gitStatus, "ao/ONS-77") {
				t.Errorf("git status = %q, want branch ao/ONS-77", gitStatus)
			}
			return []string{"inspected README.md"}, ""
		}

		ws, spec, space := prepareStoryRepo(t)
		baseSHA := strings.TrimSpace(git(t, space.RootDir, "rev-parse", "HEAD"))
		exec := &ACPGatewayExecutor{
			GatewayURL:     gw.srv.URL,
			ControlToken:   secret.New("ctl-iso-ro"),
			WorkerID:       "agent-sandbox-worker",
			SandboxMode:    protocol.SandboxTunnelModeHTTP,
			ListenAddr:     "127.0.0.1:0",
			AdvertiseHost:  "127.0.0.1",
			MachineFactory: newFactory(t),
		}
		out, err := exec.RunSession(context.Background(), ws, spec, space)
		if err != nil {
			t.Fatalf("RunSession(read_only): %v", err)
		}
		if out.HeadSHA != baseSHA {
			t.Fatalf("HeadSHA = %q, want unchanged baseSHA %q", out.HeadSHA, baseSHA)
		}
	})

	t.Run("edits_and_status_sync_back_to_host_workspace", func(t *testing.T) {
		gw := startFakeEngGateway(t, "ctl-iso-rw")
		gw.onPrompt = func(_ *testing.T, client *http.Client, endpointURL, sandboxToken string) ([]string, string) {
			readme, err := callSandboxTool(client, endpointURL, sandboxToken, "read_file", map[string]any{"path": "README.md"})
			if err != nil || !strings.Contains(readme, "base") {
				t.Errorf("read_file README.md = %q, err=%v", readme, err)
			}
			if err := callSandboxWrite(client, endpointURL, sandboxToken, "sandbox-feature.txt", "from isolated gvisor pod\n"); err != nil {
				t.Errorf("write_file sandbox-feature.txt: %v", err)
			}
			if err := callSandboxWrite(client, endpointURL, sandboxToken, ".ao/status", "done\n"); err != nil {
				t.Errorf("write_file .ao/status: %v", err)
			}
			return []string{"wrote sandbox-feature.txt"}, ""
		}

		ws, spec, space := prepareStoryRepo(t)
		baseSHA := strings.TrimSpace(git(t, space.RootDir, "rev-parse", "HEAD"))
		exec := &ACPGatewayExecutor{
			GatewayURL:     gw.srv.URL,
			ControlToken:   secret.New("ctl-iso-rw"),
			WorkerID:       "agent-sandbox-worker",
			SandboxMode:    protocol.SandboxTunnelModeHTTP,
			ListenAddr:     "127.0.0.1:0",
			AdvertiseHost:  "127.0.0.1",
			MachineFactory: newFactory(t),
		}
		out, err := exec.RunSession(context.Background(), ws, spec, space)
		if err != nil {
			t.Fatalf("RunSession(edits): %v", err)
		}
		if out.HeadSHA == "" || out.HeadSHA == baseSHA {
			t.Fatalf("HeadSHA = %q, want new commit distinct from baseSHA %q", out.HeadSHA, baseSHA)
		}
		got, err := os.ReadFile(filepath.Join(space.RootDir, "sandbox-feature.txt"))
		if err != nil || string(got) != "from isolated gvisor pod\n" {
			t.Fatalf("synced host file = %q, err=%v", got, err)
		}
		if tracked := strings.TrimSpace(git(t, space.RootDir, "ls-files", ".ao/status")); tracked != "" {
			t.Fatalf(".ao/status must not be tracked in git, got %q", tracked)
		}
		diff, err := InspectLocalGitDiff(context.Background(), "", space.RootDir, baseSHA, out.HeadSHA, defaultMaxPRPatchBytes)
		if err != nil {
			t.Fatalf("InspectLocalGitDiff: %v", err)
		}
		if len(diff.Files) != 1 || diff.Files[0].Path != "sandbox-feature.txt" {
			t.Fatalf("unexpected synced diff files: %+v", diff.Files)
		}
	})

	t.Run("sync_uses_safe_directory_and_surfaces_stderr_on_exec_error", func(t *testing.T) {
		_, spec, space := prepareStoryRepo(t)
		fb := &fakemachine.Backend{Dir: t.TempDir()}
		baseMachine, err := fb.Create(context.Background(), machine.Spec{Name: "iso-stderr-test"})
		if err != nil {
			t.Fatalf("create fakemachine: %v", err)
		}
		defer func() {
			_ = baseMachine.Stop(context.Background())
			_ = baseMachine.Delete(context.Background())
		}()
		var capturedScripts []string
		m := &execInterceptMachine{
			Machine: baseMachine,
			onExec: func(_ context.Context, call machine.Exec) (int, error) {
				if len(call.Argv) >= 3 && call.Argv[0] == "sh" && call.Argv[1] == "-c" {
					capturedScripts = append(capturedScripts, call.Argv[2])
					if strings.Contains(call.Argv[2], "rev-parse HEAD") {
						if call.Stderr != nil {
							_, _ = io.WriteString(call.Stderr, "fatal: simulated git error\n")
						}
						return 128, errors.New("k8s-sandbox: exec failed: command terminated with exit code 128")
					}
				}
				return 0, nil
			},
		}
		err = syncWorkspaceFromMachine(context.Background(), m, spec, space.RootDir, "")
		if err == nil {
			t.Fatal("expected syncWorkspaceFromMachine to fail on guest commit exec error")
		}
		if !strings.Contains(err.Error(), "fatal: simulated git error") {
			t.Fatalf("syncWorkspaceFromMachine error must surface guest stderr, got: %v", err)
		}
		if len(capturedScripts) == 0 || !strings.Contains(capturedScripts[len(capturedScripts)-1], "safe.directory='*'") {
			t.Fatalf("guest commit script must pass -c safe.directory='*', got: %q", capturedScripts)
		}
	})
}

type execInterceptMachine struct {
	machine.Machine
	onExec func(context.Context, machine.Exec) (int, error)
}

func (m *execInterceptMachine) Exec(ctx context.Context, call machine.Exec) (int, error) {
	return m.onExec(ctx, call)
}

func TestACPGatewayExecutorForwardsSubagentProviderModelAndDelegation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		provider  string
		model     string
		acpPolicy string
	}{
		{name: "antigravity_acp_sub", provider: "antigravity", model: "gemini-4-neon-high", acpPolicy: "review"},
		{name: "anthropic_pi_http", provider: "anthropic", model: "claude-opus-5-5", acpPolicy: "build"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := startFakeEngGateway(t, "test-control-token")
			gw.onPrompt = func(t *testing.T, client *http.Client, endpointURL, sandboxToken string) ([]string, string) {
				if err := callSandboxWrite(client, endpointURL, sandboxToken, ".ao/status", "done\n"); err != nil {
					t.Errorf("write status: %v", err)
				}
				return []string{"subagent completed on " + tc.provider}, ""
			}

			_, spec, space := prepareStoryRepo(t)
			spec.Provider = tc.provider
			spec.Model = tc.model
			spec.ACPPolicy = tc.acpPolicy
			spec.Principal = "bot:rtask-subagent-1"
			spec.DelegatedBy = "user:alice"
			spec.PrincipalGroups = []string{"engineering", "ops"}
			spec.Prompt = "Review the workspace and summarize findings."

			fb := &fakemachine.Backend{Dir: t.TempDir()}
			exec := &ACPGatewayExecutor{
				GatewayURL:   gw.srv.URL,
				ControlToken: secret.New("test-control-token"),
				SandboxMode:  "tunnel",
				MachineFactory: func(ctx context.Context, _ deliverable.WorkstreamContext, _ StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
					m, err := fb.Create(ctx, machine.Spec{Name: "subagent-" + tc.name})
					if err != nil {
						return nil, nil, err
					}
					return m, func() {
						cleanCtx := context.WithoutCancel(ctx)
						_ = m.Stop(cleanCtx)
						_ = m.Delete(cleanCtx)
					}, nil
				},
			}

			out, err := exec.RunSession(context.Background(), deliverable.WorkstreamContext{
				TenantID:     "tenant-a",
				WorkstreamID: "rtask-subagent-1",
				Attempt:      1,
			}, spec, space)
			if err != nil {
				t.Fatalf("RunSession(%s): %v", tc.name, err)
			}
			if !strings.Contains(out.Transcript, "subagent completed on "+tc.provider) {
				t.Fatalf("unexpected transcript: %q", out.Transcript)
			}

			gw.mu.Lock()
			hdrs := append([]http.Header(nil), gw.sessionHeaders...)
			gw.mu.Unlock()
			if len(hdrs) != 1 {
				t.Fatalf("expected 1 session dial, got %d", len(hdrs))
			}
			h := hdrs[0]
			checks := map[string]string{
				headerProvider:        tc.provider,
				headerModelRequest:    tc.model,
				headerPolicy:          tc.acpPolicy,
				headerPrincipal:       "bot:rtask-subagent-1",
				headerDelegatedBy:     "user:alice",
				headerPrincipalGroups: "engineering,ops",
				headerSessionMode:     "autonomous",
			}
			for k, want := range checks {
				if got := h.Get(k); got != want {
					t.Errorf("header %s = %q, want %q", k, got, want)
				}
			}
		})
	}
}
