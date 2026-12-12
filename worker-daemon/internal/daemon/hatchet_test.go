package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
)

func (e *hatchetEngine) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.registers++
	e.mu.Unlock()
	return &dispatcher.WorkerRegisterResponse{TenantId: "tenant-prod", WorkerId: "w-" + req.GetWorkerName()}, nil
}

func (e *hatchetEngine) ListenV2(req *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	if err := e.auth(stream.Context()); err != nil {
		return err
	}
	if req.GetWorkerId() == "" {
		return status.Error(codes.InvalidArgument, "invalid worker ID format: empty")
	}
	<-stream.Context().Done()
	return nil
}

func (e *hatchetEngine) Heartbeat(ctx context.Context, _ *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	if err := e.auth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.beats++
	e.mu.Unlock()
	return &dispatcher.HeartbeatResponse{}, nil
}

func (e *hatchetEngine) Unsubscribe(context.Context, *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	return &dispatcher.WorkerUnsubscribeResponse{}, nil
}

// auth requires the Pomerium client certificate and the tenant's token.
func (e *hatchetEngine) auth(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "no peer")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 {
		return status.Error(codes.Unauthenticated, "a client certificate is required")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+e.token {
		return status.Error(codes.Unauthenticated, "the token is required")
	}
	e.mu.Lock()
	e.sans = append(e.sans, info.State.PeerCertificates[0].Subject.CommonName)
	e.mu.Unlock()
	return nil
}

func (e *hatchetEngine) counts() (int, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.registers, e.beats
}

// parseConfig parses a test's configuration document.
func parseConfig(t *testing.T, doc map[string]any) config.Config {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// waitFor polls cond until it holds or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// gateStub passes every gate.
type gateStub struct{}

func (gateStub) Evaluate(context.Context, deliverable.WorkstreamContext, engineering.StorySpec, string) (engineering.GateEvidence, error) {
	return engineering.GateEvidence{CIStatus: "passed", CriteriaPassed: true}, nil
}

// scmStub opens and merges a pull request.
type scmStub struct{}

func (scmStub) EnsurePullRequest(_ context.Context, spec engineering.StorySpec, headSHA, _ string) (engineering.PullRequest, error) {
	return engineering.PullRequest{Number: 1, URL: "https://github.com/" + spec.Repository + "/pull/1", HeadSHA: headSHA}, nil
}

func (scmStub) MergePullRequest(context.Context, engineering.StorySpec, engineering.PullRequest, string) (string, error) {
	return "merge-sha", nil
}

// TestDaemonRunsHatchetWorkerWhenConfigured starts the daemon with a Hatchet
// block: it registers over Pomerium mTLS with the bearer token, heartbeats,
// and wires the four engineering steps onto the worker beside Sortie
// polling.
func TestDaemonRunsHatchetWorkerWhenConfigured(t *testing.T) {
	engine := newHatchetEngine(t)
	dir := t.TempDir()
	cfg := parseConfig(t, hatchetConfig(engine, dir))

	var built int
	d, err := New(Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     quietLog(),
		HatchetRuntimeFactory: func(c config.Config) (*HatchetRuntime, error) {
			built++
			return NewHatchetRuntimeWith(c, EngineeringOptions{
				PlanStore:     &engineering.PlanStore{Dir: t.TempDir(), Signer: approveAll},
				WorkspaceRoot: filepath.Join(c.StateDir, "workspaces"),
				Gates:         gateStub{},
				SCM:           scmStub{},
			}, HatchetWorkerOptions{
				Probe: &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
				Log:   quietLog(),
			})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	waitFor(t, 20*time.Second, "the worker to register", func() bool {
		registers, _ := engine.counts()
		return registers == 1
	})
	waitFor(t, 20*time.Second, "a heartbeat", func() bool {
		_, beats := engine.counts()
		return beats > 0
	})
	if built != 1 {
		t.Fatalf("the daemon built the runtime once, built %d", built)
	}
	r := d.HatchetRuntime()
	if r == nil || r.Worker == nil {
		t.Fatal("the daemon records the runtime it started")
	}
	if got := r.Worker.Actions(); len(got) != 5 {
		t.Fatalf("the four engineering steps plus interactive:sandbox-lease are wired: %v", got)
	}
	if r.Worker.WorkerID() != "w-taichi" {
		t.Fatalf("the worker is registered: %q", r.Worker.WorkerID())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.sans) == 0 || engine.sans[0] != "taichi" {
		t.Fatalf("every RPC carries the client certificate: %v", engine.sans)
	}
}

func quietLog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// approveAll is the host's `git verify-commit`: this test's decisions are
// signed.
func approveAll(context.Context, string, string) (string, bool) { return "sk-ssh-ed25519:test", true }

// fakeProbe is a host with fixed figures.
type fakeProbe struct{ s hostinfo.Snapshot }

func (p *fakeProbe) Snapshot(string) (hostinfo.Snapshot, error) { return p.s, nil }

// hatchetConfig is a prod worker whose Hatchet block reaches the engine
// through Pomerium mTLS with the token file beside its files.
func hatchetConfig(e *hatchetEngine, dir string) map[string]any {
	return map[string]any{
		"worker_id": "taichi",
		"control_plane": map[string]any{
			"url": "https://" + e.addr,
			"tls": map[string]any{"cert_file": e.certFile, "key_file": e.keyFile, "ca_file": e.caFile, "server_name": "pomerium.test"},
		},
		"run_slots":  1,
		"reserve":    map[string]any{"mem_gib": 16},
		"floor":      map[string]any{"disk_gib": 10},
		"state_dir":  dir,
		"log_level":  "debug",
		"deploy_env": "prod",
		"smolvm":     map[string]any{"packs": map[string]string{"ghcr.io/example/agent:1": "/packs/agent.smolmachine"}},
		"hatchet":    map[string]any{"url": "https://" + e.addr, "token_file": e.tokenFile, "tenant_id": "tenant-prod", "sticky": true},
	}
}

// TestDaemonLeavesSortiePollingAloneWhenHatchetIsUnset starts a daemon whose
// configuration names no Hatchet: it decides no runtime, and its Sortie
// check-in runs exactly as before.
func TestDaemonLeavesSortiePollingAloneWhenHatchetIsUnset(t *testing.T) {
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	cfg := parseConfig(t, map[string]any{
		"worker_id":     "taichi",
		"control_plane": map[string]any{"url": fake.URL()},
		"run_slots":     1,
		"reserve":       map[string]any{"mem_gib": 16},
		"floor":         map[string]any{"disk_gib": 10},
		"state_dir":     t.TempDir(),
		"deploy_env":    "dev",
		"smolvm":        map[string]any{"packs": map[string]string{"ghcr.io/example/agent:1": "/packs/agent.smolmachine"}},
	})
	var built int
	d, err := New(Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     quietLog(),
		HatchetRuntimeFactory: func(config.Config) (*HatchetRuntime, error) {
			built++
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	waitFor(t, 20*time.Second, "the Sortie check-in", func() bool { return fake.Count("checkin", "", 0) > 0 })
	if built != 0 {
		t.Fatal("a daemon without Hatchet builds no Hatchet runtime")
	}
	if d.HatchetRuntime() != nil {
		t.Fatal("a daemon without Hatchet has no Hatchet worker")
	}
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
}

type noopFleetSCM struct{}

func (noopFleetSCM) GetCurrentPins(context.Context, string, string, []string) (map[string]releasesteward.DigestPin, error) {
	return nil, nil
}
func (noopFleetSCM) UpsertPromotionPR(context.Context, releasesteward.PromotionPRRequest) (releasesteward.PullRequestInfo, error) {
	return releasesteward.PullRequestInfo{}, nil
}
func (noopFleetSCM) GetPullRequest(context.Context, string, int) (releasesteward.PullRequestInfo, error) {
	return releasesteward.PullRequestInfo{}, nil
}
func (noopFleetSCM) OpenRollbackPR(context.Context, releasesteward.RollbackPRRequest) (releasesteward.PullRequestInfo, error) {
	return releasesteward.PullRequestInfo{}, nil
}

// TestNewHatchetRuntimeRegistersReleaseStewardSteps verifies that supplying a
// release-steward workflow registers its four Hatchet actions alongside the
// four engineering actions without altering the unconfigured default.
func TestNewHatchetRuntimeRegistersReleaseStewardSteps(t *testing.T) {
	engine := newHatchetEngine(t)
	cfg := parseConfig(t, hatchetConfig(engine, t.TempDir()))

	wf, err := releasesteward.New(releasesteward.Config{
		DeployEnv:         "prod",
		TargetEnvironment: "metal-prod",
		Fleet:             releasesteward.FleetConfig{Repository: "acme/fleet"},
	}, releasesteward.Dependencies{
		FactoryState: releasesteward.NewMCPFactoryStateClient(releasesteward.MCPEndpoint{URL: "https://fs.example/mcp"}, nil),
		Zot:          releasesteward.NewHTTPZotClient(releasesteward.ZotConfig{BaseURL: "https://zot.example"}, nil),
		OpenObserve:  releasesteward.NewMCPOpenObserveClient(releasesteward.MCPEndpoint{URL: "https://oo.example/mcp"}, nil),
		FleetSCM:     noopFleetSCM{},
		Log:          quietLog(),
	})
	if err != nil {
		t.Fatalf("releasesteward.New: %v", err)
	}

	r, err := NewHatchetRuntimeWith(cfg, EngineeringOptions{
		PlanStore:     &engineering.PlanStore{Dir: t.TempDir(), Signer: approveAll},
		WorkspaceRoot: filepath.Join(cfg.StateDir, "workspaces"),
		Gates:         gateStub{},
		SCM:           scmStub{},
	}, HatchetWorkerOptions{
		Probe:          &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Log:            quietLog(),
		ReleaseSteward: wf,
	})
	if err != nil {
		t.Fatalf("NewHatchetRuntimeWith: %v", err)
	}
	if r.ReleaseSteward != wf {
		t.Fatal("runtime did not record ReleaseSteward workflow")
	}
	if got := r.Worker.Actions(); len(got) != 9 {
		t.Fatalf("expected 9 actions (4 engineering + 1 interactive + 4 release-steward), got %d: %v", len(got), got)
	}
}

// TestNewDefaultHatchetRuntimeLoadsReleaseStewardConfig verifies that setting
// hatchet.release_steward_config wires the live release-steward workflow into
// NewDefaultHatchetRuntime and refuses deploy_env mismatches fail-closed.
func TestNewDefaultHatchetRuntimeLoadsReleaseStewardConfig(t *testing.T) {
	engine := newHatchetEngine(t)
	dir := t.TempDir()
	rsPath := filepath.Join(dir, "release-steward.json")
	rsJSON := `{
		"deploy_env": "prod",
		"target_environment": "metal-prod",
		"fleet": {"repository": "acme/fleet", "scm": {"url": "https://scm.example/mcp"}},
		"zot": {"base_url": "https://zot.example"},
		"factory_state": {"url": "https://fs.example/mcp"},
		"openobserve": {"url": "https://oo.example/mcp"}
	}`
	if err := os.WriteFile(rsPath, []byte(rsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := parseConfig(t, hatchetConfig(engine, dir))
	cfg.Hatchet.ReleaseStewardConfig = rsPath

	r, err := NewDefaultHatchetRuntime(cfg, nil, quietLog())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntime with release_steward_config: %v", err)
	}
	if r == nil || r.ReleaseSteward == nil {
		t.Fatal("expected ReleaseSteward workflow loaded from config file")
	}
	if got := r.Worker.Actions(); len(got) != 9 {
		t.Fatalf("expected 9 actions (4 engineering + 1 interactive + 4 release-steward), got %d: %v", len(got), got)
	}

	// Mismatched deploy_env in release_steward_config must fail closed.
	badPath := filepath.Join(dir, "release-steward-dev.json")
	if err := os.WriteFile(badPath, []byte(strings.Replace(rsJSON, `"deploy_env": "prod"`, `"deploy_env": "dev"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Hatchet.ReleaseStewardConfig = badPath
	if _, err := NewDefaultHatchetRuntime(cfg, nil, quietLog()); err == nil {
		t.Fatal("expected deploy_env mismatch between worker and release_steward_config to fail closed")
	}
}
