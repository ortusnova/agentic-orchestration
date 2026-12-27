package interactive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
)

type recordingMachine struct {
	name    string
	mu      sync.Mutex
	execs   []machine.Exec
	stopped bool
	deleted bool
	execCh  chan struct{}
}

func (m *recordingMachine) Name() string { return m.name }

func (m *recordingMachine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	m.mu.Lock()
	m.execs = append(m.execs, e)
	ch := m.execCh
	m.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	<-ctx.Done()
	return 0, ctx.Err()
}

func (m *recordingMachine) GuestAddr(string) string { return "" }

func (m *recordingMachine) Stop(context.Context) error {
	m.mu.Lock()
	m.stopped = true
	m.mu.Unlock()
	return nil
}

func (m *recordingMachine) Delete(context.Context) error {
	m.mu.Lock()
	m.deleted = true
	m.mu.Unlock()
	return nil
}

type recordingBackend struct {
	name    string
	mu      sync.Mutex
	created []machine.Spec
	last    *recordingMachine
}

func (b *recordingBackend) Name() string                    { return b.name }
func (b *recordingBackend) Available(context.Context) error { return nil }

func (b *recordingBackend) Create(_ context.Context, spec machine.Spec) (machine.Machine, error) {
	m := &recordingMachine{name: spec.Name, execCh: make(chan struct{}, 1)}
	b.mu.Lock()
	b.created = append(b.created, spec)
	b.last = m
	b.mu.Unlock()
	return m, nil
}

func TestBackendSandboxLeaserAndACPBrokerStarter(t *testing.T) {
	t.Parallel()

	backend := &recordingBackend{name: "smolvm"}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:     backend,
		WorkerID:    "worker-a",
		DefaultPack: "/packs/agent.smolmachine",
		User:        "agent",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}

	ctx := context.Background()
	sb, err := leaser.Acquire(ctx, SandboxSpec{
		SessionID:    "sess-77",
		Principal:    "operator@example.com",
		Profile:      "coding",
		Nested:       true,
		WorkspaceDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if sb.Backend != "smolvm" || sb.Warm || !strings.Contains(sb.ID, "sess-77") {
		t.Fatalf("unexpected SandboxHandle: %+v", sb)
	}
	if _, ok := leaser.Machine(sb.ID); !ok {
		t.Fatalf("expected live machine lookup for %q", sb.ID)
	}

	starter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup:   leaser.Machine,
		ControlPlaneURL: "https://control.example",
		BearerToken:     secret.New("sess-tok-1234"),
		ListenAddr:      "127.0.0.1:7701",
		PublicBaseURL:   "https://viewer.example",
	})
	handle, err := starter.Start(ctx, BrokerSpec{
		SessionID:   "sess-77",
		Sandbox:     sb,
		SessionMode: SessionModeInteractive,
		Workspace:   "/workspace",
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if handle.URL != "https://viewer.example/sessions/sess-77" {
		t.Fatalf("BrokerHandle.URL = %q", handle.URL)
	}

	select {
	case <-backend.last.execCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for acp-broker exec")
	}

	backend.last.mu.Lock()
	if len(backend.last.execs) != 1 {
		backend.last.mu.Unlock()
		t.Fatalf("expected 1 exec, got %d", len(backend.last.execs))
	}
	ex := backend.last.execs[0]
	backend.last.mu.Unlock()
	if !slices.Contains(ex.Argv, "-session-mode=interactive") || !slices.Contains(ex.Argv, "-headless") || !slices.Contains(ex.Argv, "-viewer-token-file") {
		t.Fatalf("unexpected acp-broker argv: %v", ex.Argv)
	}
	if ex.Stdin == nil {
		t.Fatal("expected ephemeral viewer token delivered via stdin when ViewerTokenFile is unset")
	}
	stdinBytes, err := io.ReadAll(ex.Stdin)
	if err != nil {
		t.Fatalf("read stdin viewer token: %v", err)
	}
	viewerTok := strings.TrimSpace(string(stdinBytes))
	if len(viewerTok) != 64 {
		t.Fatalf("expected 64-char hex viewer token on stdin, got len=%d", len(viewerTok))
	}
	for _, arg := range ex.Argv {
		if strings.Contains(arg, viewerTok) {
			t.Fatal("viewer token must never appear in argv")
		}
	}
	for _, env := range ex.Env {
		if strings.Contains(env, viewerTok) {
			t.Fatal("viewer token must never appear in env")
		}
	}
	for _, wantEnv := range []string{
		"AO_SESSION_ID=sess-77",
		"AO_CONTROL_URL=https://control.example",
		"AO_SESSION_TOKEN=sess-tok-1234",
	} {
		if !slices.Contains(ex.Env, wantEnv) {
			t.Errorf("exec env missing %q: %v", wantEnv, ex.Env)
		}
	}

	stopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := handle.Stop(stopCtx); err != nil {
		t.Fatalf("BrokerHandle.Stop: %v", err)
	}
	if err := leaser.Release(ctx, sb); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, ok := leaser.Machine(sb.ID); ok {
		t.Fatal("released machine should be removed from lookup")
	}
	backend.last.mu.Lock()
	stopped, deleted := backend.last.stopped, backend.last.deleted
	backend.last.mu.Unlock()
	if !stopped || !deleted {
		t.Fatalf("expected machine stopped and deleted on Release: stopped=%v deleted=%v", stopped, deleted)
	}
}

func TestControlPlaneCallbacks_BrokerAndEscalateEndpoints(t *testing.T) {
	t.Parallel()

	type call struct {
		path, auth, workerID string
		body                 map[string]any
	}
	var (
		mu    sync.Mutex
		calls []call
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		calls = append(calls, call{
			path:     r.URL.Path,
			auth:     r.Header.Get("Authorization"),
			workerID: r.Header.Get("X-Worker-ID"),
			body:     body,
		})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cb := NewControlPlaneCallbacks(ControlPlaneCallbacksConfig{
		BaseURL:        srv.URL,
		HTTP:           srv.Client(),
		BearerToken:    secret.New("cb-tok-1"),
		IdentityHeader: "X-Worker-ID",
		WorkerID:       "worker-b",
	})
	ctx := context.Background()
	cb.OnLeaseStarted(ctx, LeaseStatus{
		SessionID: "sess-88",
		State:     LeaseStateRunning,
		Backend:   "smolvm",
		SandboxID: "sb-1",
		BrokerURL: "https://viewer.example/sessions/sess-88",
	})
	cb.OnLeaseCheckpointed(ctx, "sess-88", "ckpt-abc")
	cb.OnLeaseEnded(ctx, LeaseResult{
		SessionID: "sess-88",
		State:     LeaseStateFailed,
		Backend:   "smolvm",
		SandboxID: "sb-1",
		BrokerURL: "https://viewer.example/sessions/sess-88",
		Reason:    "checkpoint upload failed",
	})

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 4 {
		t.Fatalf("expected 4 callbacks (started, checkpointed, ended, escalate), got %d: %+v", len(calls), calls)
	}
	if calls[0].path != "/api/v1/sessions/sess-88/broker" || calls[0].auth != "Bearer cb-tok-1" || calls[0].workerID != "worker-b" {
		t.Fatalf("unexpected started callback: %+v", calls[0])
	}
	if calls[1].path != "/api/v1/sessions/sess-88/broker" || calls[1].body["checkpoint_ref"] != "ckpt-abc" {
		t.Fatalf("unexpected checkpoint callback: %+v", calls[1])
	}
	if calls[2].path != "/api/v1/sessions/sess-88/broker" || calls[2].body["state"] != string(LeaseStateFailed) {
		t.Fatalf("unexpected ended callback: %+v", calls[2])
	}
	if calls[3].path != "/api/v1/sessions/sess-88/escalate" || calls[3].body["kind"] != "lease_failed" || calls[3].body["category"] != "runtime" {
		t.Fatalf("unexpected escalate callback: %+v", calls[3])
	}
}

func TestACPBrokerStarterWritesEphemeralViewerTokenFileMode0600(t *testing.T) {
	t.Parallel()

	fb := &fakemachine.Backend{Dir: t.TempDir()}
	leaser, err := NewBackendSandboxLeaser(BackendLeaserConfig{
		Backend:  fb,
		WorkerID: "worker-gvisor",
	})
	if err != nil {
		t.Fatalf("NewBackendSandboxLeaser: %v", err)
	}
	ctx := context.Background()
	sb, err := leaser.Acquire(ctx, SandboxSpec{
		SessionID: "sess-tok-check",
		Principal: "operator@example.com",
	})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer func() { _ = leaser.Release(ctx, sb) }()

	outDir := t.TempDir()
	capturePath := filepath.Join(outDir, "captured.txt")
	fakeBroker := filepath.Join(outDir, "fake-acp-broker")
	script := `#!/bin/sh
set -eu
tokfile=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    -viewer-token-file) tokfile="$2"; shift 2 ;;
    *) shift ;;
  esac
done
test -n "$tokfile"
test -f "$tokfile"
mode="$(stat -c '%a' "$tokfile" 2>/dev/null || stat -f '%Lp' "$tokfile")"
printf '%s %s\n' "$mode" "$(cat "$tokfile")" > ` + capturePath + `
rm -f "$tokfile"
trap 'exit 0' TERM INT
while :; do sleep 1; done
`
	if err := os.WriteFile(fakeBroker, []byte(script), 0o700); err != nil { // #nosec G306 -- test executable script
		t.Fatal(err)
	}

	starter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup: leaser.Machine,
		Binary:        fakeBroker,
		ListenAddr:    "127.0.0.1:7705",
	})
	handle, err := starter.Start(ctx, BrokerSpec{
		SessionID:   "sess-tok-check",
		Sandbox:     sb,
		SessionMode: SessionModeInteractive,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_ = handle.Stop(stopCtx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	var captured string
	for time.Now().Before(deadline) {
		if raw, rerr := os.ReadFile(capturePath); rerr == nil && strings.TrimSpace(string(raw)) != "" { // #nosec G304 -- test temp path
			captured = strings.TrimSpace(string(raw))
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if captured == "" {
		t.Fatal("timed out waiting for fake acp-broker to read ephemeral viewer token file")
	}
	mode, tok, ok := strings.Cut(captured, " ")
	if !ok || mode != "600" || len(tok) != 64 {
		t.Fatalf("unexpected captured viewer token file info %q (want mode 600 and 64-char hex token)", captured)
	}
	if handle.ViewerToken.Expose() != tok {
		t.Fatalf("handle.ViewerToken = %q, want %q", handle.ViewerToken.Expose(), tok)
	}
}

type podIPRecordingMachine struct {
	*recordingMachine
	podIP string
}

func (m *podIPRecordingMachine) PodIP(_ context.Context) (string, error) {
	return m.podIP, nil
}

func TestACPBrokerStarterBindsAllInterfacesAndAdvertisesPodIP(t *testing.T) {
	t.Parallel()

	rec := &recordingMachine{name: "sb-pod-1", execCh: make(chan struct{}, 2)}
	podMach := &podIPRecordingMachine{recordingMachine: rec, podIP: "10.244.0.42"}

	starter := NewACPBrokerStarter(ACPBrokerConfig{
		MachineLookup: func(id string) (machine.Machine, bool) {
			if id == "sb-pod-1" {
				return podMach, true
			}
			return nil, false
		},
		ControlPlaneURL: "http://ao-control:8793",
		BearerToken:     secret.New("scoped-session-tok"),
		EgressURL:       "http://ao-egress:7691",
		ACPURL:          "http://ao-acp:7692",
	})

	handle, err := starter.Start(context.Background(), BrokerSpec{
		SessionID:   "sess-pod-ip",
		Sandbox:     SandboxHandle{ID: "sb-pod-1", Backend: "k8s-sandbox"},
		SessionMode: SessionModeInteractive,
		Model:       "claude-sonnet",
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = handle.Stop(stopCtx)
	}()

	if handle.URL != "http://10.244.0.42:7700" {
		t.Fatalf("BrokerHandle.URL = %q, want http://10.244.0.42:7700", handle.URL)
	}
	if len(handle.ViewerToken.Expose()) != 64 {
		t.Fatalf("BrokerHandle.ViewerToken len = %d, want 64", len(handle.ViewerToken.Expose()))
	}

	select {
	case <-rec.execCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for machine.Exec")
	}
	rec.mu.Lock()
	execSpec := rec.execs[0]
	rec.mu.Unlock()
	if !slices.Contains(execSpec.Argv, "0.0.0.0:7700") {
		t.Fatalf("argv = %v, want 0.0.0.0:7700 bind for cross-pod reachability", execSpec.Argv)
	}
	for _, wantEnv := range []string{
		"AO_EGRESS_URL=http://ao-egress:7691",
		"AO_ACP_URL=http://ao-acp:7692",
		"AO_MODEL=claude-sonnet",
	} {
		if !slices.Contains(execSpec.Env, wantEnv) {
			t.Fatalf("env = %v, missing %q", execSpec.Env, wantEnv)
		}
	}
}
