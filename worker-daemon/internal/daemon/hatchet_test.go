package daemon

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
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
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/steward"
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
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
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
	t.Parallel()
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
	waitFor(t, "the worker to register", func() bool {
		registers, _ := engine.counts()
		return registers == 1
	})
	waitFor(t, "a heartbeat", func() bool {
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
		t.Fatalf("expected 4 engineering steps plus interactive:sandbox-lease (no unconfigured empty shells), got %d: %v", len(got), got)
	}
	if r.Worker.WorkerID() != "w-worker-gpu-1" {
		t.Fatalf("the worker is registered: %q", r.Worker.WorkerID())
	}
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if len(engine.sans) == 0 || engine.sans[0] != "worker-gpu-1" {
		t.Fatalf("every RPC carries the client certificate: %v", engine.sans)
	}
}

func quietLog() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// fakeProbe is a host with fixed figures.
type fakeProbe struct{ s hostinfo.Snapshot }

func (p *fakeProbe) Snapshot(string) (hostinfo.Snapshot, error) { return p.s, nil }

// hatchetConfig is a prod worker whose Hatchet block reaches the engine
// through Pomerium mTLS with the token file beside its files.
func hatchetConfig(e *hatchetEngine, dir string) map[string]any {
	return map[string]any{
		"worker_id": "worker-gpu-1",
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
// configuration names no Hatchet and explicitly enables legacy Sortie polling:
// it builds no Hatchet runtime, and its Sortie check-in runs as opted in.
func TestDaemonLeavesSortiePollingAloneWhenHatchetIsUnset(t *testing.T) {
	t.Parallel()
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	cfg := parseConfig(t, map[string]any{
		"worker_id":             "worker-legacy",
		"control_plane":         map[string]any{"url": fake.URL()},
		"run_slots":             1,
		"reserve":               map[string]any{"mem_gib": 16},
		"floor":                 map[string]any{"disk_gib": 10},
		"state_dir":             t.TempDir(),
		"deploy_env":            "dev",
		"smolvm":                map[string]any{"packs": map[string]string{"ghcr.io/example/agent:1": "/packs/agent.smolmachine"}},
		"enable_sortie_polling": true,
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
	waitFor(t, "the Sortie check-in", func() bool { return fake.Count("checkin", "", 0) > 0 })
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

// TestDaemonDisablesSortiePollingByDefaultWithHatchet proves that default
// worker-daemon mode runs Hatchet as the single orchestrator and issues zero
// legacy Sortie /api/v1/workers/checkin or /api/v1/workers/poll calls.
func TestDaemonDisablesSortiePollingByDefaultWithHatchet(t *testing.T) {
	t.Parallel()
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	engine := newHatchetEngine(t)
	dir := t.TempDir()

	// Point control_plane.url at fakecp (recording any legacy Sortie check-in or
	// poll requests) while hatchet.url points at the in-process Hatchet engine.
	doc := map[string]any{
		"worker_id": "worker-hatchet",
		"control_plane": map[string]any{
			"url": fake.URL(),
		},
		"run_slots":  1,
		"reserve":    map[string]any{"mem_gib": 16},
		"floor":      map[string]any{"disk_gib": 10},
		"state_dir":  dir,
		"log_level":  "debug",
		"deploy_env": "prod",
		"smolvm":     map[string]any{"packs": map[string]string{"ghcr.io/example/agent:1": "/packs/agent.smolmachine"}},
		"hatchet":    map[string]any{"url": "https://" + engine.addr, "token_file": engine.tokenFile, "tenant_id": "tenant-prod", "sticky": true},
	}
	cfg := parseConfig(t, doc)
	if cfg.EnableSortiePolling {
		t.Fatal("default config unexpectedly enabled legacy Sortie polling")
	}
	mtlsCfg, err := New(Options{
		Config:  parseConfig(t, hatchetConfig(engine, t.TempDir())),
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     quietLog(),
	})
	if err != nil {
		t.Fatal(err)
	}

	d, err := New(Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     quietLog(),
		HatchetRuntimeFactory: func(c config.Config) (*HatchetRuntime, error) {
			return NewHatchetRuntimeWith(c, EngineeringOptions{
				WorkspaceRoot: filepath.Join(c.StateDir, "workspaces"),
				Gates:         gateStub{},
				SCM:           scmStub{},
			}, HatchetWorkerOptions{
				Probe: &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
				TLS:   mtlsCfg.tls,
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

	waitFor(t, "hatchet registration", func() bool {
		registers, _ := engine.counts()
		return registers == 1
	})
	waitFor(t, "hatchet heartbeat", func() bool {
		_, beats := engine.counts()
		return beats > 0
	})
	if got := fake.Count("checkin", "", 0); got != 0 {
		t.Fatalf("default mode issued %d legacy Sortie check-in(s), want 0", got)
	}
	if got := fake.Count("poll", "", 0); got != 0 {
		t.Fatalf("default mode issued %d legacy Sortie poll(s), want 0", got)
	}
}

// TestDaemonDisablesSortiePollingByDefaultWithoutHatchet verifies that even
// when Hatchet is omitted, default mode does not poll Sortie unless
// enable_sortie_polling is explicitly enabled.
func TestDaemonDisablesSortiePollingByDefaultWithoutHatchet(t *testing.T) {
	t.Parallel()
	fake := fakecp.New()
	t.Cleanup(fake.Close)
	cfg := parseConfig(t, map[string]any{
		"worker_id":     "worker-idle",
		"control_plane": map[string]any{"url": fake.URL()},
		"run_slots":     1,
		"reserve":       map[string]any{"mem_gib": 16},
		"floor":         map[string]any{"disk_gib": 10},
		"state_dir":     t.TempDir(),
		"deploy_env":    "dev",
		"smolvm":        map[string]any{"packs": map[string]string{"ghcr.io/example/agent:1": "/packs/agent.smolmachine"}},
	})
	d, err := New(Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     quietLog(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	time.Sleep(150 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := fake.Count("checkin", "", 0); got != 0 {
		t.Fatalf("default mode without Hatchet issued %d Sortie check-in(s), want 0", got)
	}
	if got := fake.Count("poll", "", 0); got != 0 {
		t.Fatalf("default mode without Hatchet issued %d Sortie poll(s), want 0", got)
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

// TestNewHatchetRuntimeRegistersStewardSteps verifies that supplying a
// steward.Runner registers its Hatchet actions alongside the engineering and
// interactive actions without altering the unconfigured default.
func TestNewHatchetRuntimeRegistersStewardSteps(t *testing.T) {
	t.Parallel()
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
	enabled := true
	stRunner, err := steward.NewRunner(steward.RunnerConfig{
		Workflows: steward.WorkflowsFileConfig{
			DeployEnv: "prod",
			WorkerID:  cfg.WorkerID,
			StateDir:  cfg.StateDir,
			Workflows: map[string]steward.WorkflowToggle{
				steward.WorkflowReleaseSteward: {Enabled: &enabled},
			},
		},
	}, steward.RunnerDependencies{
		ReleaseSteward: wf,
		Log:            quietLog(),
		SkipWorkerInit: true,
	})
	if err != nil {
		t.Fatalf("steward.NewRunner: %v", err)
	}

	r, err := NewHatchetRuntimeWith(cfg, EngineeringOptions{
		WorkspaceRoot: filepath.Join(cfg.StateDir, "workspaces"),
		Gates:         gateStub{},
		SCM:           scmStub{},
	}, HatchetWorkerOptions{
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Log:     quietLog(),
		Steward: stRunner,
	})
	if err != nil {
		t.Fatalf("NewHatchetRuntimeWith: %v", err)
	}
	if r.Steward != stRunner || r.Steward.ReleaseSteward() != wf {
		t.Fatal("runtime did not record Steward runner")
	}
	if got := r.Worker.Actions(); !slices.Contains(got, "release-steward:collect_and_verify") || !slices.Contains(got, "engineering:execute_session") || !slices.Contains(got, "interactive:sandbox-lease") {
		t.Fatalf("expected engineering, interactive, and release-steward actions, got %d: %v", len(got), got)
	}
}

// TestNewDefaultHatchetRuntimeLoadsReleaseStewardConfig verifies that setting
// hatchet.release_steward_config wires release-steward through the unified
// steward.Runner in NewDefaultHatchetRuntime and refuses deploy_env mismatches
// fail-closed.
func TestNewDefaultHatchetRuntimeLoadsReleaseStewardConfig(t *testing.T) {
	t.Parallel()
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
	if r == nil || r.Steward == nil || r.Steward.ReleaseSteward() == nil {
		t.Fatal("expected Steward runner with ReleaseSteward loaded from config file")
	}
	if got := r.Worker.Actions(); !slices.Contains(got, "ci-rehearsal:run_rehearsal") || !slices.Contains(got, "release-steward:stage_promotion") || !slices.Contains(got, "engineering:execute_session") {
		t.Fatalf("expected engineering, interactive, ci-rehearsal, and release-steward actions, got %d: %v", len(got), got)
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

// TestNewDefaultHatchetRuntimeLoadsStewardWorkflowsAndRoles verifies that
// hatchet.steward_workflows_config registers all 5 steward workflows on the
// unified worker-daemon Hatchet worker, supports capability/role filtering via
// hatchet.steward_roles, and rejects deploy_env mismatches fail-closed.
func TestNewDefaultHatchetRuntimeLoadsStewardWorkflowsAndRoles(t *testing.T) {
	t.Parallel()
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
	wfPath := filepath.Join(dir, "steward-workflows.yaml")
	wfYAML := `version: v1
deploy_env: prod
dry_run: true
workflows:
  ops-triage:
    enabled: true
  ops-repair:
    enabled: true
  release-steward:
    enabled: true
  spec-steward:
    enabled: true
  planner-steward:
    enabled: true
`
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := parseConfig(t, hatchetConfig(engine, dir))
	cfg.Hatchet.StewardWorkflowsConfig = wfPath
	cfg.Hatchet.ReleaseStewardConfig = rsPath
	cfg.Hatchet.StewardDryRun = true

	r, err := NewDefaultHatchetRuntime(cfg, nil, quietLog())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntime with steward_workflows_config: %v", err)
	}
	if r == nil || r.Steward == nil {
		t.Fatal("expected Steward runner loaded on unified runtime")
	}
	for _, wf := range steward.AllWorkflowNames() {
		if !slices.Contains(r.Steward.Workflows(), wf) {
			t.Fatalf("missing steward workflow %q in %v", wf, r.Steward.Workflows())
		}
	}
	if len(r.Worker.Actions()) <= 9 {
		t.Fatalf("expected all 5 steward workflows plus engineering+interactive actions, got %v", r.Worker.Actions())
	}

	// Restrict via steward_roles to ops-triage + planner-steward only.
	cfg.Hatchet.StewardRoles = []string{steward.WorkflowOpsTriage, steward.WorkflowPlannerSteward}
	rFiltered, err := NewDefaultHatchetRuntime(cfg, nil, quietLog())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntime with steward_roles: %v", err)
	}
	if got := rFiltered.Steward.Workflows(); !slices.Equal(got, []string{steward.WorkflowOpsTriage, steward.WorkflowPlannerSteward}) {
		t.Fatalf("filtered workflows = %v, want [ops-triage planner-steward]", got)
	}

	// Mismatched deploy_env in steward-workflows.yaml fails closed.
	badWF := filepath.Join(dir, "steward-dev.yaml")
	if err := os.WriteFile(badWF, []byte(strings.Replace(wfYAML, "deploy_env: prod", "deploy_env: dev", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Hatchet.StewardWorkflowsConfig = badWF
	if _, err := NewDefaultHatchetRuntime(cfg, nil, quietLog()); err == nil {
		t.Fatal("expected deploy_env mismatch between worker and steward_workflows_config to fail closed")
	}
}

func TestNewDefaultHatchetRuntimeRegistersCIRehearsalSteps(t *testing.T) {
	t.Parallel()
	engine := newHatchetEngine(t)
	dir := t.TempDir()
	cfg := parseConfig(t, hatchetConfig(engine, dir))

	r, err := NewDefaultHatchetRuntimeWithBackend(cfg, &fakemachine.Backend{Dir: t.TempDir()}, nil, quietLog())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntimeWithBackend: %v", err)
	}
	if r == nil || r.CIRehearsal == nil {
		t.Fatal("expected CIRehearsal runner registered on smolvm Hatchet runtime")
	}
	wantAction := cirehearsal.ActionName(cirehearsal.StepRunRehearsal)
	if !slices.Contains(r.Worker.Actions(), wantAction) {
		t.Fatalf("worker actions = %v, want %q", r.Worker.Actions(), wantAction)
	}

	// Starting the Hatchet runtime must publish EVERY core workflow definition
	// whose actions are registered on the worker (engineering, interactive:sandbox-lease,
	// and ci-rehearsal) via v1.AdminService.PutWorkflow so triggers never fail
	// with "workflow name not found".
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	wantWorkflows := []string{
		hatchet.EngineeringWorkflowName,
		hatchet.ResearchWorkflowName,
		interactive.WorkflowNamespace,
		cirehearsal.WorkflowName,
	}
	waitFor(t, "core workflows and worker registration", func() bool {
		regs, listens := engine.counts()
		if regs == 0 || listens == 0 {
			return false
		}
		got := engine.registeredWorkflowNames()
		for _, wf := range wantWorkflows {
			if !slices.Contains(got, wf) {
				return false
			}
		}
		return true
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("HatchetRuntime.Run: %v", err)
	}
	got := engine.registeredWorkflowNames()
	for _, wf := range wantWorkflows {
		if !slices.Contains(got, wf) {
			t.Fatalf("registered workflows = %v, missing %q", got, wf)
		}
	}

	// Contract: every action advertised by the worker MUST belong to a workflow
	// published via PutWorkflow during startup.
	registeredActions := map[string]bool{}
	engine.mu.Lock()
	for _, wf := range engine.putWorkflow {
		for _, task := range wf.GetTasks() {
			registeredActions[task.GetAction()] = true
		}
	}
	engine.mu.Unlock()
	for _, act := range r.Worker.Actions() {
		if !registeredActions[act] {
			t.Fatalf("worker advertised action %q, but HatchetRuntime.Run never published a workflow containing it (published=%v)", act, registeredActions)
		}
	}
}

func TestBuildHatchetSCMDefaultEgressVsDirectForge(t *testing.T) {
	t.Parallel()
	baseCfg := config.Config{
		WorkerID:  "w-forge",
		DeployEnv: "dev",
		StateDir:  t.TempDir(),
		ControlPlane: config.ControlPlane{
			URL:            "http://ao-control:8793",
			IdentityHeader: protocol.DefaultIdentityHeader,
		},
		Hatchet: &config.Hatchet{
			URL:       "http://hatchet:7077",
			TokenFile: filepath.Join(t.TempDir(), "hatchet-tok"),
			EgressURL: "http://ao-egress:7691",
		},
	}

	ctrlTok := baseCfg.Hatchet.TokenFile
	// Default production config stays egress-routed against api.github.com / github.com.
	prodSCM, err := buildHatchetSCM(baseCfg, nil, &http.Client{}, baseCfg.StateDir, ctrlTok)
	if err != nil {
		t.Fatalf("buildHatchetSCM(default): %v", err)
	}
	if !prodSCM.EgressRouted || prodSCM.EgressProxyURL != "http://ao-egress:7691" || prodSCM.AllowAnonymous {
		t.Fatalf("default SCM = %+v, want EgressRouted=true with proxy and AllowAnonymous=false", prodSCM)
	}

	// Missing ControlPlane.URL or control token MUST fail closed (never fall back to raw TokenFile).
	noCPCfg := baseCfg
	noCPCfg.ControlPlane.URL = ""
	if _, err := buildHatchetSCM(noCPCfg, nil, &http.Client{}, baseCfg.StateDir, ctrlTok); err == nil {
		t.Fatal("expected buildHatchetSCM without ControlPlane.URL to fail closed")
	}
	if _, err := buildHatchetSCM(baseCfg, nil, &http.Client{}, baseCfg.StateDir, ""); err == nil {
		t.Fatal("expected buildHatchetSCM without control token to fail closed")
	}

	// Explicit api.github.com still stays egress-routed.
	ghCfg := baseCfg
	hGH := *baseCfg.Hatchet
	hGH.ForgeAPIURL = "https://api.github.com"
	hGH.ForgeGitURL = "https://github.com"
	ghCfg.Hatchet = &hGH
	ghSCM, err := buildHatchetSCM(ghCfg, nil, &http.Client{}, baseCfg.StateDir, ctrlTok)
	if err != nil {
		t.Fatalf("buildHatchetSCM(github.com): %v", err)
	}
	if !ghSCM.EgressRouted {
		t.Fatalf("github.com SCM set EgressRouted=false, want true")
	}

	// Custom in-cluster http://fake-git switches to direct mode without CONNECT proxy.
	localCfg := baseCfg
	hLocal := *baseCfg.Hatchet
	hLocal.ForgeAPIURL = "http://fake-git:8091"
	hLocal.ForgeGitURL = "http://fake-git:8091"
	localCfg.Hatchet = &hLocal
	localSCM, err := buildHatchetSCM(localCfg, nil, &http.Client{}, baseCfg.StateDir, "")
	if err != nil {
		t.Fatalf("buildHatchetSCM(fake-git): %v", err)
	}
	if localSCM.EgressRouted || !localSCM.AllowAnonymous || localSCM.API != "http://fake-git:8091" || localSCM.Remote == nil || localSCM.Remote("demo/sample-app") != "http://fake-git:8091/demo/sample-app.git" {
		t.Fatalf("local fake-git SCM = %+v, want direct anonymous mode targeting http://fake-git:8091", localSCM)
	}

	// Self-hosted https:// forge MUST stay egress-routed (no raw worker bypass).
	httpsCfg := baseCfg
	hHTTPS := *baseCfg.Hatchet
	hHTTPS.ForgeAPIURL = "https://git.example.test/api/v1"
	hHTTPS.ForgeGitURL = "https://git.example.test"
	httpsCfg.Hatchet = &hHTTPS
	httpsSCM, err := buildHatchetSCM(httpsCfg, nil, &http.Client{}, baseCfg.StateDir, ctrlTok)
	if err != nil {
		t.Fatalf("buildHatchetSCM(https custom): %v", err)
	}
	if !httpsSCM.EgressRouted || httpsSCM.EgressProxyURL != "http://ao-egress:7691" || httpsSCM.AllowAnonymous {
		t.Fatalf("https custom SCM = %+v, want EgressRouted=true via egress proxy and AllowAnonymous=false", httpsSCM)
	}
	if httpsSCM.Remote == nil || httpsSCM.Remote("org/repo") != "https://git.example.test/org/repo.git" {
		t.Fatalf("https custom Remote nil=%v, want https://git.example.test/org/repo.git", httpsSCM.Remote == nil)
	}

	// Raw worker ForgeTokenFile is rejected fail-closed for both HTTPS and local forges.
	rawTokCfg := httpsCfg
	hRaw := *httpsCfg.Hatchet
	hRaw.ForgeTokenFile = filepath.Join(t.TempDir(), "raw-forge-pat")
	rawTokCfg.Hatchet = &hRaw
	if _, err := buildHatchetSCM(rawTokCfg, nil, &http.Client{}, baseCfg.StateDir, ctrlTok); err == nil {
		t.Fatal("expected buildHatchetSCM to reject raw hatchet.forge_token_file fail-closed")
	}
}
