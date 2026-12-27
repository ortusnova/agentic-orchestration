package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/content"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/support"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

type meteredFakeMachine struct {
	name  string
	stats machine.ResourceStats
}

func (m *meteredFakeMachine) Name() string                                    { return m.name }
func (m *meteredFakeMachine) Exec(context.Context, machine.Exec) (int, error) { return 0, nil }
func (m *meteredFakeMachine) GuestAddr(string) string                         { return "" }
func (m *meteredFakeMachine) Stop(context.Context) error                      { return nil }
func (m *meteredFakeMachine) Delete(context.Context) error                    { return nil }
func (m *meteredFakeMachine) ResourceStats(context.Context) (machine.ResourceStats, error) {
	return m.stats, nil
}

func TestDefaultWebDAVProviderWiresControlPlaneTokenSource(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		mintHits int
		gotReq   cp.TokenMintRequest
		gotAuth  string
	)
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case cp.TokenMintPath:
			var req cp.TokenMintRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			mintHits++
			gotReq = req
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "webdav-scoped-tok-1",
				"expires_at": time.Now().UTC().Add(15 * time.Minute),
			})
		default:
			mu.Lock()
			gotAuth = r.Header.Get("Authorization")
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>/dav/spaces/docs/</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>`))
		}
	}))
	defer cpSrv.Close()

	tokFile := filepath.Join(t.TempDir(), "ctrl-tok")
	if err := os.WriteFile(tokFile, []byte("worker-ctrl-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		WorkerID:  "worker-webdav",
		DeployEnv: "prod",
		StateDir:  t.TempDir(),
		ControlPlane: config.ControlPlane{
			URL:            cpSrv.URL,
			IdentityHeader: protocol.DefaultIdentityHeader,
		},
		Hatchet: &config.Hatchet{
			URL:              cpSrv.URL,
			TokenFile:        tokFile,
			ControlTokenFile: tokFile,
			TenantID:         "tenant-files",
			WebDAVURL:        cpSrv.URL,
		},
	}

	mgr, err := defaultInteractiveLeaseManager(cfg, nil, &workspace.DirCheckpointStore{Dir: t.TempDir()}, cpSrv.Client(), quietLog())
	if err != nil {
		t.Fatalf("defaultInteractiveLeaseManager: %v", err)
	}
	binding := workspace.Binding{
		URI:       "files://docs",
		Mode:      workspace.ModeReadOnly,
		TenantID:  "tenant-files",
		Principal: "user:alice",
		SessionID: "sess-webdav-7",
	}
	// Production wiring must NOT fail Validate with ErrMissingCredentials!
	if err := mgr.Workspaces().Validate(binding); err != nil {
		t.Fatalf("files:// Validate failed (TokenSource not wired?): %v", err)
	}
	ws, err := mgr.Workspaces().Materialize(context.Background(), binding, filepath.Join(t.TempDir(), "ws"))
	if err != nil {
		t.Fatalf("files:// Materialize failed: %v", err)
	}
	defer func() { _ = mgr.Workspaces().Cleanup(context.Background(), ws) }()

	mu.Lock()
	defer mu.Unlock()
	if mintHits != 1 || gotReq.Flow != "webdav" || gotReq.TenantID != "tenant-files" || gotReq.SessionMode != "ro" || gotReq.Principal != "user:alice" || gotReq.SessionID != "sess-webdav-7" {
		t.Fatalf("unexpected WebDAV token mint: hits=%d req=%+v", mintHits, gotReq)
	}
	if gotAuth != "Bearer webdav-scoped-tok-1" {
		t.Fatalf("WebDAV request auth = %q, want Bearer webdav-scoped-tok-1", gotAuth)
	}
}

func TestDefaultCheckpointStoreFailsClosedWithoutSilentLocalDowngrade(t *testing.T) {
	t.Parallel()

	// Distributed URL configured without token MUST fail closed.
	cfgNoTok := config.Config{
		WorkerID: "w1",
		StateDir: t.TempDir(),
		ControlPlane: config.ControlPlane{
			URL: "https://control.example",
		},
	}
	if _, err := defaultCheckpointStore(cfgNoTok, &http.Client{}, quietLog()); err == nil {
		t.Fatal("expected fail-closed error when distributed URL is set without control token")
	}

	// Token configured without distributed URL MUST fail closed.
	cfgNoURL := config.Config{
		WorkerID: "w1",
		StateDir: t.TempDir(),
		Hatchet: &config.Hatchet{
			TokenFile: "/run/worker/token",
		},
	}
	if _, err := defaultCheckpointStore(cfgNoURL, &http.Client{}, quietLog()); err == nil {
		t.Fatal("expected fail-closed error when control token is set without distributed URL")
	}

	// Explicit single-node local mode (neither URL nor token) uses DirCheckpointStore.
	cfgLocal := config.Config{
		WorkerID: "w1",
		StateDir: t.TempDir(),
	}
	store, err := defaultCheckpointStore(cfgLocal, &http.Client{}, quietLog())
	if err != nil {
		t.Fatalf("local mode defaultCheckpointStore: %v", err)
	}
	if _, ok := store.(*workspace.DirCheckpointStore); !ok {
		t.Fatalf("expected *workspace.DirCheckpointStore in explicit local mode, got %T", store)
	}
}

func TestHatchetPSIHysteresisLiveResourceMeterAndPressureYield(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 24, 20, 0, 0, 0, time.UTC)
	gate := hostinfo.NewPressureGate(hostinfo.PressureConfig{
		HighPct:     20,
		RecoveryPct: 10,
		YieldAfter:  10 * time.Second,
	}, func() time.Time { return now })

	tracker := newHatchetMachineTracker()
	tracker.Track("sb-live-1", &meteredFakeMachine{
		name: "sb-live-1",
		stats: machine.ResourceStats{
			CPUUsage:  4.0,
			RSSBytes:  2 * hostinfo.GiB,
			DiskBytes: 5 * hostinfo.GiB,
		},
	}, 4, 12*1024, 30)

	memRes, diskFloor := 4.0, 10.0
	cfg := config.Config{
		WorkerID:  "worker-hatchet-psi",
		DeployEnv: "prod",
		Reserve:   &config.Reserve{CPU: 2, MemGiB: &memRes},
		Floor:     &config.Floor{DiskGiB: &diskFloor},
		Hatchet:   &config.Hatchet{URL: "http://127.0.0.1:7077", TokenFile: "/tmp/t"},
	}

	snap := hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  40,
		DiskTotalGiB:     200,
		DiskAvailableGiB: 100,
		PSIAvailable:     true,
		CPU:              hostinfo.Pressure{Some10: 5},
		Memory:           hostinfo.Pressure{Some10: 5},
		IO:               hostinfo.Pressure{Some10: 5},
	}

	baseCap := hatchet.BuildCapabilityLabels(cfg, snap)
	running := tracker.RunningJobs(context.Background())

	// 1. Live ResourceMeter stats deduct 4 CPU, 8 GiB RAM, 20 GiB Disk (on top of reserves).
	lblNoRunning := hatchet.ApplyHeadroom(baseCap, cfg, snap)
	lblWithRunning, pstate := hatchet.ApplyHeadroomWithRunning(baseCap, cfg, snap, running, gate, now)
	if !pstate.Open || !lblWithRunning.PressureGateOpen {
		t.Fatalf("expected open gate at 5%% PSI, got %+v", pstate)
	}
	if lblWithRunning.CPU >= lblNoRunning.CPU || lblWithRunning.MemGiB >= lblNoRunning.MemGiB || lblWithRunning.DiskGiB >= lblNoRunning.DiskGiB {
		t.Fatalf("expected live ResourceMeter deduction: withRunning=(cpu=%d mem=%d disk=%d) noRunning=(cpu=%d mem=%d disk=%d)",
			lblWithRunning.CPU, lblWithRunning.MemGiB, lblWithRunning.DiskGiB,
			lblNoRunning.CPU, lblNoRunning.MemGiB, lblNoRunning.DiskGiB)
	}

	// 2. PSI breaches HighPct (25% >= 20%): gate closes immediately, ShouldYield=false initially.
	snap.Memory.Some10 = 25
	lblHigh, pstateHigh := hatchet.ApplyHeadroomWithRunning(baseCap, cfg, snap, running, gate, now)
	if lblHigh.PressureGateOpen || pstateHigh.Open || lblHigh.DeferralReason != hostinfo.DeferralPSIMem || pstateHigh.ShouldYield {
		t.Fatalf("expected closed gate with psi_mem and ShouldYield=false at t=0, got lbl=%+v state=%+v", lblHigh, pstateHigh)
	}

	// 3. Sustained pressure for 12s >= YieldAfter(10s): ShouldYield=true!
	now = now.Add(12 * time.Second)
	_, pstateYield := hatchet.ApplyHeadroomWithRunning(baseCap, cfg, snap, running, gate, now)
	if !pstateYield.ShouldYield {
		t.Fatalf("expected ShouldYield=true after 12s sustained pressure, got %+v", pstateYield)
	}
	gate.MarkYielded()

	// 4. Hysteresis: pressure drops to 15% (between RecoveryPct=10% and HighPct=20%) -> MUST stay closed!
	snap.Memory.Some10 = 15
	now = now.Add(2 * time.Second)
	lblHyst, pstateHyst := hatchet.ApplyHeadroomWithRunning(baseCap, cfg, snap, running, gate, now)
	if lblHyst.PressureGateOpen || pstateHyst.Open {
		t.Fatalf("hysteresis violated: gate reopened at 15%% before falling below RecoveryPct 10%%")
	}

	// 5. Pressure falls below RecoveryPct (6% < 10%) -> gate reopens cleanly.
	snap.Memory.Some10 = 6
	now = now.Add(2 * time.Second)
	lblOK, pstateOK := hatchet.ApplyHeadroomWithRunning(baseCap, cfg, snap, running, gate, now)
	if !lblOK.PressureGateOpen || !pstateOK.Open || lblOK.DeferralReason != "" {
		t.Fatalf("expected gate to reopen below RecoveryPct, got lbl=%+v state=%+v", lblOK, pstateOK)
	}
}

func TestFabricWiringAllFiveAdaptersAndACPGatewayFailsClosedWithoutMachineFactory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(tokFile, []byte("hatchet-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		WorkerID:  "worker-fabric-1",
		DeployEnv: "prod",
		StateDir:  dir,
		ControlPlane: config.ControlPlane{
			URL:            "https://control.example",
			IdentityHeader: protocol.DefaultIdentityHeader,
		},
		SmallestJob: config.Size{CPU: 3, MemGiB: 4, DiskGiB: 30},
		Smolvm:      config.Smolvm{Packs: map[string]string{"agent": "/packs/agent.smolmachine"}},
		Hatchet: &config.Hatchet{
			URL:              "https://hatchet.example",
			TokenFile:        tokFile,
			ControlTokenFile: tokFile,
		},
	}

	fb := &fakemachine.Backend{Dir: filepath.Join(dir, "machines")}
	probe := &fakeProbe{s: hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		CPUs:             16,
		MemTotalGiB:      64,
		MemAvailableGiB:  48,
		DiskTotalGiB:     500,
		DiskAvailableGiB: 250,
	}}
	// 1. Default runtime must NOT register unconfigured empty content/support/ops shells
	//    and must NOT point an unauthenticated L2 cache at nonexistent /api/v1/cas.
	rtDefault, err := NewHatchetRuntimeWith(cfg, EngineeringOptions{
		WorkspaceRoot: filepath.Join(dir, "ws"),
	}, HatchetWorkerOptions{
		Probe:   probe,
		Backend: fb,
		Log:     quietLog(),
	})
	if err != nil {
		t.Fatalf("NewHatchetRuntimeWith default: %v", err)
	}
	if rtDefault.FabricRegistry == nil || rtDefault.FabricCache == nil || rtDefault.FabricJobs == nil || rtDefault.FabricExecutor == nil {
		t.Fatalf("expected Track 4 FabricRegistry, FabricCache, FabricJobs, and FabricExecutor wired: reg=%v cache=%v jobs=%v exec=%v",
			rtDefault.FabricRegistry != nil, rtDefault.FabricCache != nil, rtDefault.FabricJobs != nil, rtDefault.FabricExecutor != nil)
	}
	if rtDefault.FabricCache.L2 != nil {
		t.Fatalf("expected L2 cache nil when hatchet.cas_cache_url is unset, got %T", rtDefault.FabricCache.L2)
	}
	for _, kind := range []string{content.Kind, support.Kind, ops.Kind} {
		if _, err := rtDefault.Deliverables.Get(kind); err == nil {
			t.Errorf("unconfigured empty deliverable shell %q should not be auto-registered", kind)
		}
	}

	// 2. Explicitly configured content/support/ops adapters ARE registered cleanly,
	//    and explicit hatchet.cas_cache_url wires an authenticated L2 HTTPCache.
	var casAuth string
	casSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		casAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer casSrv.Close()
	cfgWithCAS := cfg
	hCopy := *cfg.Hatchet
	hCopy.CASCacheURL = casSrv.URL
	cfgWithCAS.Hatchet = &hCopy

	rt, err := NewHatchetRuntimeWith(cfgWithCAS, EngineeringOptions{
		WorkspaceRoot: filepath.Join(dir, "ws2"),
	}, HatchetWorkerOptions{
		Probe:   probe,
		Backend: fb,
		Content: &content.Adapter{Config: content.Config{WorkspaceRoot: filepath.Join(dir, "content-ws")}},
		Support: &support.Adapter{Config: support.Config{WorkspaceRoot: filepath.Join(dir, "support-ws")}},
		Ops:     &ops.Adapter{},
		Log:     quietLog(),
	})
	if err != nil {
		t.Fatalf("NewHatchetRuntimeWith configured adapters: %v", err)
	}
	for _, kind := range []string{engineering.Kind, content.Kind, support.Kind, ops.Kind} {
		if _, err := rt.Deliverables.Get(kind); err != nil {
			t.Errorf("deliverable adapter %q not registered: %v", kind, err)
		}
	}
	if rt.CIRehearsal == nil {
		t.Error("expected CIRehearsal runner wired on smolvm backend")
	}
	if rt.FabricCache.L2 == nil {
		t.Fatal("expected L2 HTTPCache wired when hatchet.cas_cache_url is set")
	}
	_, _ = rt.FabricCache.L2.Get(context.Background(), fabric.CacheKey{Namespace: "bundles", Name: "probe"}, &strings.Builder{})
	if casAuth != "Bearer hatchet-tok" {
		t.Fatalf("L2 CAS auth header = %q, want %q", casAuth, "Bearer hatchet-tok")
	}

	// 3. Live Track 4 FabricRegistry provisioning + unified trackingBackend across
	//    engineering, interactive, and ci-rehearsal sandboxes.
	tracker := newHatchetMachineTracker()
	trackedFB := wrapTrackingBackend(fb, tracker)
	fabricReg, err := machine.NewDefaultRuntimeRegistry(trackedFB, nil, true)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry: %v", err)
	}
	factory := defaultHatchetMachineFactory(cfg, trackedFB, fabricReg, probe, tracker)
	m, cleanup, err := factory(context.Background(), deliverable.WorkstreamContext{
		TenantID:     "tenant-size",
		WorkstreamID: "ws-sized",
		Labels:       map[string]string{"cpu": "6", "mem_gib": "12", "disk_gib": "50"},
	}, engineering.StorySpec{StoryID: "ST-1"}, deliverable.Workspace{RootDir: t.TempDir()})
	if err != nil {
		t.Fatalf("defaultHatchetMachineFactory via FabricRegistry: %v", err)
	}
	tm, ok := m.(*trackedMachine)
	if !ok {
		t.Fatalf("expected *trackedMachine unwrapped from fabric handle, got %T", m)
	}
	fm, ok := tm.inner.(*fakemachine.Machine)
	if !ok {
		t.Fatalf("expected inner *fakemachine.Machine, got %T", tm.inner)
	}
	spec := fm.Spec()
	if spec.CPUs != 6 || spec.MemMiB != 12*1024 || spec.DiskGiB != 50 || spec.Labels["ao.tenant_id"] != "tenant-size" {
		t.Fatalf("unexpected sized machine spec: cpus=%d mem=%d disk=%d labels=%v", spec.CPUs, spec.MemMiB, spec.DiskGiB, spec.Labels)
	}
	if running := tracker.RunningJobs(context.Background()); len(running) != 1 {
		t.Fatalf("expected 1 tracked running machine, got %d", len(running))
	}
	// Simulate an interactive or ci-rehearsal sandbox created directly on trackedFB:
	extraM, err := trackedFB.Create(context.Background(), machine.Spec{
		Name: "interactive-sess-1", Pack: "/packs/agent.smolmachine", CPUs: 2, MemMiB: 2048, DiskGiB: 10,
	})
	if err != nil {
		t.Fatalf("trackedFB.Create interactive: %v", err)
	}
	if running := tracker.RunningJobs(context.Background()); len(running) != 2 {
		t.Fatalf("expected 2 tracked running machines (engineering + interactive), got %d", len(running))
	}
	_ = extraM.Delete(context.Background())
	cleanup()
	if running := tracker.RunningJobs(context.Background()); len(running) != 0 {
		t.Fatalf("expected 0 tracked running machines after cleanup, got %d", len(running))
	}

	// 4. ACPGatewayExecutor MUST fail closed when MachineFactory == nil (no host OS execution fallback!).
	exec := &engineering.ACPGatewayExecutor{
		GatewayURL:   "https://acp.example",
		ControlToken: secret.New("tok"),
		WorkerID:     "w1",
	}
	_, err = exec.RunSession(context.Background(), deliverable.WorkstreamContext{
		WorkstreamID: "ws-no-factory",
	}, engineering.StorySpec{StoryID: "ST-2", Branch: "ao/st-2"}, deliverable.Workspace{RootDir: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "MachineFactory") {
		t.Fatalf("expected fail-closed MachineFactory error, got %v", err)
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected context error: %v", err)
	}
}

func TestGitEgressTokenFuncIncludesScopedForgeRepoGrant(t *testing.T) {
	t.Parallel()

	var (
		mu     sync.Mutex
		gotReq cp.TokenMintRequest
	)
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != cp.TokenMintPath {
			http.NotFound(w, r)
			return
		}
		var req cp.TokenMintRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		gotReq = req
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      "egress-forge-tok",
			"expires_at": time.Now().UTC().Add(15 * time.Minute),
		})
	}))
	defer cpSrv.Close()

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "ctrl")
	if err := os.WriteFile(tokFile, []byte("ctrl-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		WorkerID:  "worker-git-forge",
		DeployEnv: "prod",
		StateDir:  dir,
		ControlPlane: config.ControlPlane{
			URL:            cpSrv.URL,
			IdentityHeader: protocol.DefaultIdentityHeader,
		},
		Hatchet: &config.Hatchet{
			URL:              cpSrv.URL,
			TokenFile:        tokFile,
			ControlTokenFile: tokFile,
			EgressURL:        "http://127.0.0.1:1", // unreachable proxy; token mint happens before clone
			TenantID:         "tenant-forge",
		},
	}
	mgr, err := defaultInteractiveLeaseManager(cfg, nil, &workspace.DirCheckpointStore{Dir: t.TempDir()}, cpSrv.Client(), quietLog())
	if err != nil {
		t.Fatalf("defaultInteractiveLeaseManager: %v", err)
	}
	// Materializing git:// triggers EgressTokenFunc before contacting the proxy.
	_, _ = mgr.Workspaces().Materialize(context.Background(), workspace.Binding{
		URI:       "git://github.com/acme/service@main",
		Mode:      workspace.ModeReadWrite,
		Principal: "user:dev",
		SessionID: "sess-git-1",
		TenantID:  "tenant-forge",
	}, filepath.Join(dir, "ws-git"))

	mu.Lock()
	defer mu.Unlock()
	if gotReq.Flow != "egress" || gotReq.Forge == nil || len(gotReq.Forge.Repositories) != 1 {
		t.Fatalf("expected forge repo grant in mint request, got %+v", gotReq)
	}
	repo := gotReq.Forge.Repositories[0]
	if repo.Repository != "acme/service" || repo.Access != "write" || repo.Permissions["contents"] != "write" {
		t.Fatalf("unexpected forge repo grant: %+v", repo)
	}
}

func TestDefaultHatchetMachineFactoryK8sSandboxTemplateModeAllowsEmptyPackOrImage(t *testing.T) {
	t.Parallel()

	// Mirrors deploy/kind/manifests/worker-daemon.yaml: backend=k8s-sandbox
	// with template+warm_pool set and image="" (supplied by SandboxTemplate).
	cfg := config.Config{
		WorkerID:  "ao-dev-worker",
		DeployEnv: "dev",
		Backend:   config.BackendK8sSandbox,
		StateDir:  t.TempDir(),
		K8sSandbox: &config.K8sSandbox{
			Namespace:     "agent-sandboxes",
			Template:      "ao-sandbox-dev",
			WarmPool:      "ao-sandbox-warm",
			ContainerName: "sandbox",
		},
		SmallestJob: config.Size{CPU: 0.25, MemGiB: 0.25, DiskGiB: 0.25},
	}
	fb := &fakemachine.Backend{Dir: t.TempDir()}
	tracker := newHatchetMachineTracker()
	tracked := wrapTrackingBackend(fb, tracker)
	fabricReg, err := machine.NewDefaultRuntimeRegistry(nil, tracked, false)
	if err != nil {
		t.Fatalf("NewDefaultRuntimeRegistry(k8s-sandbox): %v", err)
	}
	probe := &fakeProbe{s: hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 4, MemTotalGiB: 16, MemAvailableGiB: 12, DiskTotalGiB: 100, DiskAvailableGiB: 80,
	}}
	factory := defaultHatchetMachineFactory(cfg, tracked, fabricReg, probe, tracker)
	m, cleanup, err := factory(context.Background(), deliverable.WorkstreamContext{
		WorkstreamID: "ws-kind-1",
		TenantID:     "tenant-dev",
	}, engineering.StorySpec{StoryID: "story-kind-1"}, deliverable.Workspace{RootDir: t.TempDir()})
	if err != nil {
		t.Fatalf("defaultHatchetMachineFactory(k8s-sandbox template mode): %v", err)
	}
	defer cleanup()
	if m == nil || m.Name() == "" {
		t.Fatalf("expected provisioned k8s-sandbox machine, got %+v", m)
	}
	if running := tracker.RunningJobs(context.Background()); len(running) != 1 {
		t.Fatalf("expected 1 tracked k8s-sandbox machine, got %d", len(running))
	}
}
