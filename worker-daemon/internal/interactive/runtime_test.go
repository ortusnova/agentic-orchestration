package interactive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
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
		BearerToken:     "sess-tok-1234",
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
	if !slices.Contains(ex.Argv, "-session-mode=interactive") || !slices.Contains(ex.Argv, "-headless") {
		t.Fatalf("unexpected acp-broker argv: %v", ex.Argv)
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
		BearerToken:    "cb-tok-1",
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
