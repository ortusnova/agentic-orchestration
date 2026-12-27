package hatchet_test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

var (
	hatchetACPGatewayOnce sync.Once
	hatchetACPGatewayDir  string
	hatchetACPGatewayErr  error
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "acp":
			os.Exit(runHatchetFakeAgy())
		case "fake-fallback":
			os.Exit(runHatchetFakeFallback())
		}
	}
	code := m.Run()
	if hatchetACPGatewayDir != "" {
		_ = os.RemoveAll(hatchetACPGatewayDir)
	}
	os.Exit(code)
}

func buildHatchetACPGatewayBin(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("skipped in -short: builds and runs acp-gateway binary")
	}
	hatchetACPGatewayOnce.Do(func() {
		root, err := filepath.Abs("../../..")
		if err != nil {
			hatchetACPGatewayErr = err
			return
		}
		dir, err := os.MkdirTemp("", "wd-hatchet-gw-bin-")
		if err != nil {
			hatchetACPGatewayErr = err
			return
		}
		hatchetACPGatewayDir = dir
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, "ao-control"), "./cmd/ao-control")
		cmd.Dir = filepath.Join(root, "control-plane")
		cmd.Env = append(os.Environ(), "GOWORK=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			hatchetACPGatewayErr = fmt.Errorf("building ao-control: %w: %s", err, out)
		}
	})
	if hatchetACPGatewayErr != nil {
		t.Fatal(hatchetACPGatewayErr)
	}
	return filepath.Join(hatchetACPGatewayDir, "ao-control")
}

type hatchetFakeAgyTrace struct {
	Mode  string `json:"mode"`
	Model string `json:"model"`
}

func writeHatchetTrace(path string, tr hatchetFakeAgyTrace) {
	if path == "" {
		return
	}
	b, _ := json.Marshal(tr)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
	_ = f.Close()
}

func runHatchetFakeAgy() int {
	want := []string{"acp", "--stdio", "--process-per-session", "--include-default-customizations=false", "--disable-telemetry"}
	for _, f := range want {
		if !slices.Contains(os.Args[1:], f) {
			fmt.Fprintf(os.Stderr, "hatchet fake-agy: missing flag %s\n", f)
			return 2
		}
	}
	mode := cmp.Or(os.Getenv("WD_HATCHET_AGY_MODE"), "normal")
	traceFile := os.Getenv("WD_HATCHET_AGY_TRACE_FILE")

	var (
		writeMu      sync.Mutex
		sandboxURL   string
		appliedModel string
	)
	send := func(v any) {
		b, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(b, '\n'))
		writeMu.Unlock()
	}
	callSandbox := func(tool string, args map[string]any) error {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": tool, "arguments": args},
		})
		resp, err := http.Post(sandboxURL, "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("sandboxmcp HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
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
							"agentInfo":       map[string]any{"name": "fake-agy", "version": "1"},
							"agentCapabilities": map[string]any{
								"mcpCapabilities": map[string]any{"http": true},
							},
						},
					})
				case "session/new":
					var p struct {
						MCPServers []struct {
							Name string `json:"name"`
							URL  string `json:"url"`
						} `json:"mcpServers"`
					}
					_ = json.Unmarshal(msg.Params, &p)
					for _, s := range p.MCPServers {
						if s.Name == "sandbox" {
							sandboxURL = s.URL
						}
					}
					send(map[string]any{
						"jsonrpc": "2.0",
						"id":      msg.ID,
						"result":  map[string]any{"sessionId": "agy-hatchet-1"},
					})
				case "session/set_model":
					var p struct {
						ModelID string `json:"modelId"`
					}
					_ = json.Unmarshal(msg.Params, &p)
					appliedModel = p.ModelID
					send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
				case "session/prompt":
					if mode == "quota_after_write" {
						if sandboxURL != "" {
							_ = callSandbox("write_file", map[string]any{
								"path":    "hatchet-pre-fallback.txt",
								"content": "partial hatchet work before fallback\n",
							})
						}
						writeHatchetTrace(traceFile, hatchetFakeAgyTrace{Mode: mode, Model: appliedModel})
						send(map[string]any{
							"jsonrpc": "2.0",
							"id":      msg.ID,
							"error":   map[string]any{"code": 429, "message": "RESOURCE_EXHAUSTED: hatchet quota exceeded"},
						})
						continue
					}
					if err := callSandbox("write_file", map[string]any{
						"path":    "hatchet-feature.txt",
						"content": "model=" + appliedModel + "\n",
					}); err != nil {
						send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
						continue
					}
					if err := callSandbox("run_command", map[string]any{
						"command": `mkdir -p .ao && printf 'done\n' > .ao/status && git add hatchet-feature.txt && git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "hatchet acp-gateway work"`,
					}); err != nil {
						send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
						continue
					}
					writeHatchetTrace(traceFile, hatchetFakeAgyTrace{Mode: mode, Model: appliedModel})
					send(map[string]any{
						"jsonrpc": "2.0",
						"method":  "session/update",
						"params": map[string]any{
							"sessionId": "agy-hatchet-1",
							"update": map[string]any{
								"sessionUpdate": "agent_message_chunk",
								"content":       map[string]any{"type": "text", "text": "hatchet acp-gateway model=" + appliedModel},
							},
						},
					})
					send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
				case "session/close", "session/delete":
					send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
				}
			}
		}
		if err != nil {
			return 0
		}
	}
}

func runHatchetFakeFallback() int {
	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(in.Bytes(), &msg) != nil || msg.Method == "" {
			continue
		}
		switch msg.Method {
		case "initialize":
			_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"protocolVersion": 1}})
		case "session/new":
			_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"sessionId": "hatchet-fallback-1"}})
		case "session/prompt":
			if err := os.WriteFile("hatchet-fallback.txt", []byte("fallback completed\n"), 0o600); err != nil {
				_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
				continue
			}
			_ = os.MkdirAll(".ao", 0o700)
			_ = os.WriteFile(".ao/status", []byte("done\n"), 0o600)
			for _, args := range [][]string{
				{"add", "-A"},
				{"-c", "user.name=agent", "-c", "user.email=agent@example.invalid", "commit", "-q", "-m", "hatchet fallback work"},
			} {
				if err := exec.Command("git", args...).Run(); err != nil {
					_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": -32603, "message": err.Error()}})
					continue
				}
			}
			_ = out.Encode(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": "hatchet-fallback-1",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content":       map[string]any{"type": "text", "text": "hatchet fallback completed"},
					},
				},
			})
			_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
		case "session/close", "session/delete":
			_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		}
	}
	return 0
}

func TestHatchetACPGatewayDeliverableE2E(t *testing.T) {
	gwBin := buildHatchetACPGatewayBin(t)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "gw-token")
	if err := os.WriteFile(tokFile, []byte("hatchet-gw-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "acp-gateway.json")
	traceFile := filepath.Join(dir, "trace.jsonl")

	writePolicy := func(model, agyMode string) {
		doc := map[string]any{
			"default_policy": "build",
			"agents": map[string]any{
				"agy": map[string]any{
					"driver": "agy",
					"binary": self,
					"env": map[string]string{
						"WD_HATCHET_AGY_MODE":       agyMode,
						"WD_HATCHET_AGY_TRACE_FILE": traceFile,
					},
					"request_timeout": "20s",
					"prompt_timeout":  "20s",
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
		b, _ := json.MarshalIndent(doc, "", "  ")
		tmp := cfgFile + ".tmp"
		if err := os.WriteFile(tmp, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, cfgFile); err != nil {
			t.Fatal(err)
		}
	}
	writePolicy("gemini-hatchet-v1", "normal")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gwAddr := ln.Addr().String()
	_ = ln.Close()
	gwURL := "http://" + gwAddr

	ctx, cancelGW := context.WithCancel(context.Background())
	gwCmd := exec.CommandContext(ctx, gwBin,
		"-role=acp",
		"-acp-listen", gwAddr,
		"-acp-gateway-config", cfgFile,
		"-control-token-file", tokFile,
		"-control-plane", "http://127.0.0.1:1",
		"-acp-work-dir", t.TempDir(),
		"-identity-header", protocol.DefaultIdentityHeader,
		"-allow-loopback-sandbox",
	)
	var gwOut bytes.Buffer
	gwCmd.Stdout, gwCmd.Stderr = &gwOut, &gwOut
	if err := gwCmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancelGW()
		_ = gwCmd.Wait()
		if t.Failed() {
			t.Logf("acp-gateway output:\n%s", gwOut.String())
		}
	})
	hatchet.ExportWaitFor(t, "hatchet acp-gateway healthz", func() bool {
		resp, err := http.Get(gwURL + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	f, e := hatchet.ExportNewFixtures(t, "worker-gpu-1-hatchet")
	e.SetDeployEnv("prod")
	cfg := f.Config(e)

	fb := &fakemachine.Backend{Dir: t.TempDir()}
	var mseq int
	scm := &realSCM{}
	adapter := &engineering.Adapter{
		Workspaces: &engineering.GitWorkspaces{Root: t.TempDir(), Bundles: seedBundle(t)},
		Sessions: &engineering.ACPGatewayExecutor{
			GatewayURL:      gwURL,
			TokenFile:       tokFile,
			TenantID:        "tenant-a",
			WorkerID:        "worker-gpu-1-hatchet",
			Policy:          "build",
			SandboxMode:     "tunnel",
			FallbackCommand: []string{self, "fake-fallback"},
			MachineFactory: func(ctx context.Context, _ deliverable.WorkstreamContext, spec engineering.StorySpec, _ deliverable.Workspace) (machine.Machine, func(), error) {
				mseq++
				m, merr := fb.Create(ctx, machine.Spec{Name: fmt.Sprintf("hatchet-acp-%s-%d", spec.StoryID, mseq)})
				if merr != nil {
					return nil, nil, merr
				}
				return m, func() {
					_ = m.Stop(context.Background())
					_ = m.Delete(context.Background())
				}, nil
			},
		},
		Gates: passingGate{},
		SCM:   scm,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config:      cfg,
		Registry:    hatchet.ExportMustRegistry(t, steps...),
		Probe:       hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()),
		Log:         hatchet.ExportDiscardLogger(),
		TLS:         f.TLSConfig(t),
		DialOptions: f.DialFor(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchet.ExportBackoffShort(t)
	stop := hatchet.ExportRunWorker(t, w)
	hatchet.ExportWaitFor(t, "hatchet worker registration", func() bool { return w.WorkerID() != "" })

	readTraces := func() []hatchetFakeAgyTrace {
		b, rerr := os.ReadFile(traceFile)
		if errors.Is(rerr, os.ErrNotExist) {
			return nil
		}
		if rerr != nil {
			t.Fatal(rerr)
		}
		var out []hatchetFakeAgyTrace
		for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
			if line == "" {
				continue
			}
			var tr hatchetFakeAgyTrace
			if err := json.Unmarshal([]byte(line), &tr); err != nil {
				t.Fatal(err)
			}
			out = append(out, tr)
		}
		return out
	}

	readGWStatus := func() (version int64, model, breaker string) {
		req, rerr := http.NewRequestWithContext(context.Background(), http.MethodGet, gwURL+"/v1/acp/status", nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Authorization", "Bearer hatchet-gw-secret")
		req.Header.Set("X-Ortus-Tenant-ID", "tenant-a")
		resp, gerr := http.DefaultClient.Do(req)
		if gerr != nil {
			t.Fatal(gerr)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/acp/status = %d, want 200", resp.StatusCode)
		}
		var payload struct {
			Policy struct {
				Version  int64 `json:"version"`
				Policies map[string]struct {
					Model string `json:"model"`
				} `json:"policies"`
			} `json:"policy"`
			Breaker struct {
				State string `json:"state"`
			} `json:"breaker"`
			ScopedBreakers map[string]struct {
				State string `json:"state"`
			} `json:"scoped_breakers"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
			t.Fatal(err)
		}
		state := payload.Breaker.State
		for _, sb := range payload.ScopedBreakers {
			if sb.State == "open" {
				state = sb.State
				break
			}
		}
		return payload.Policy.Version, payload.Policy.Policies["build"].Model, state
	}

	waitStep := func(idx int, label string, wantCompleted int) {
		t.Helper()
		hatchet.ExportWaitFor(t, fmt.Sprintf("%s#%d", label, idx), func() bool {
			if failed := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); len(failed) != 0 {
				t.Fatalf("%s#%d failed: %s", label, idx, failed[0].GetEventPayload())
			}
			return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) >= wantCompleted
		})
	}

	runFourSteps := func(idx int, workstreamID, title string) (spaceRoot string) {
		t.Helper()
		baseCompleted := len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED))
		baseInput := fmt.Sprintf(`{"deploy_env":"prod","tenant_id":"tenant-a","workstream_id":%q,"story_id":"ONS-501","repository":"ortusnova/agentic-orchestration","base_branch":"main","branch":"sortie/ONS-501","title":%q,"require_ci":true,"auto_merge":true,"approval":{"approved_by":"reviewer@example.com","roles":["approver"],"auth_method":"oidc","audit_id":"audit-501","status":"approved"}}`, workstreamID, title)

		p1 := `{"input":` + baseInput + `,"parents":{}}`
		e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepPrepareWorkspace), p1))
		waitStep(idx, "prepare_workspace", baseCompleted+1)
		space := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[baseCompleted].GetEventPayload()
		var wsOut deliverable.Workspace
		_ = json.Unmarshal([]byte(space), &wsOut)

		p2 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `}}`
		e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepExecuteSession), p2))
		waitStep(idx, "execute_session", baseCompleted+2)
		session := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[baseCompleted+1].GetEventPayload()

		p3 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `,"execute_session":` + session + `}}`
		e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepVerifyGate), p3))
		waitStep(idx, "verify_gate", baseCompleted+3)
		gate := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[baseCompleted+2].GetEventPayload()

		p4 := `{"input":` + baseInput + `,"parents":{"prepare_workspace":` + space + `,"execute_session":` + session + `,"verify_gate":` + gate + `}}`
		e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepShipDeliverable), p4))
		waitStep(idx, "ship_deliverable", baseCompleted+4)
		return wsOut.RootDir
	}

	// 1. Run ONS-501 cleanly through centralized acp-gateway (`gemini-hatchet-v1`).
	root1 := runFourSteps(1, "ws-hatchet-1", "Hatchet Gateway V1")
	if _, err := os.Stat(filepath.Join(root1, "hatchet-feature.txt")); err != nil {
		t.Fatalf("expected hatchet-feature.txt in workspace: %v", err)
	}
	traces := readTraces()
	if len(traces) != 1 || traces[0].Model != "gemini-hatchet-v1" {
		t.Fatalf("trace 1 = %+v, want model gemini-hatchet-v1", traces)
	}

	// 2. SIGHUP reload changes model live with zero worker rebuild.
	writePolicy("gemini-hatchet-v2", "normal")
	if err := gwCmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatalf("SIGHUP acp-gateway: %v", err)
	}
	hatchet.ExportWaitFor(t, "hatchet acp-gateway model swap", func() bool {
		ver, m, _ := readGWStatus()
		return ver >= 2 && m == "gemini-hatchet-v2"
	})
	_ = runFourSteps(2, "ws-hatchet-2", "Hatchet Gateway V2")
	traces = readTraces()
	if len(traces) != 2 || traces[1].Model != "gemini-hatchet-v2" {
		t.Fatalf("trace 2 = %+v, want model gemini-hatchet-v2", traces)
	}

	// 3. Forced 429 quota exhaustion trips central breaker and transparently
	// falls back to FallbackCommand in the SAME workspace without losing partial edits.
	writePolicy("gemini-hatchet-v2", "quota_after_write")
	if err := gwCmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatalf("SIGHUP acp-gateway: %v", err)
	}
	root3 := ""
	hatchet.ExportWaitFor(t, "hatchet acp-gateway ready before quota test", func() bool {
		ver, m, _ := readGWStatus()
		return ver >= 3 && m == "gemini-hatchet-v2"
	})
	root3 = runFourSteps(3, "ws-hatchet-3", "Hatchet Gateway Fallback")
	if _, err := os.Stat(filepath.Join(root3, "hatchet-pre-fallback.txt")); err != nil {
		t.Fatalf("expected hatchet-pre-fallback.txt preserved in workspace: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root3, "hatchet-fallback.txt")); err != nil {
		t.Fatalf("expected hatchet-fallback.txt in workspace: %v", err)
	}
	_, _, breakerState := readGWStatus()
	if breakerState != "open" {
		t.Fatalf("breaker state = %q, want open", breakerState)
	}
	if len(readTraces()) != 3 {
		t.Fatalf("expected 3 agy traces before 503 fast fail, got %d", len(readTraces()))
	}

	// 4. Subsequent run with open breaker fails fast (503) straight to fallback
	// without spawning agy.
	root4 := runFourSteps(4, "ws-hatchet-4", "Hatchet Open Breaker")
	if _, err := os.Stat(filepath.Join(root4, "hatchet-fallback.txt")); err != nil {
		t.Fatalf("expected hatchet-fallback.txt on open-breaker run: %v", err)
	}
	if len(readTraces()) != 3 {
		t.Fatalf("expected agy NOT to execute on open breaker, got %d traces", len(readTraces()))
	}

	scm.mu.Lock()
	opened, merged := scm.opened, scm.merged
	scm.mu.Unlock()
	if opened != 4 || merged != 4 {
		t.Fatalf("opened=%d merged=%d, want 4/4", opened, merged)
	}
	if err := stop(); err != nil {
		t.Fatalf("worker clean shutdown: %v", err)
	}
}
