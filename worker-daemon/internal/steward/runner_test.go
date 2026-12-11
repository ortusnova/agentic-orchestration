package steward

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
)

type fakeAdminClient struct {
	v1.AdminServiceClient
	registered []*v1.CreateWorkflowVersionRequest
}

func (f *fakeAdminClient) PutWorkflow(_ context.Context, in *v1.CreateWorkflowVersionRequest, _ ...grpc.CallOption) (*v1.CreateWorkflowVersionResponse, error) {
	f.registered = append(f.registered, in)
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + in.Name}, nil
}

type fakeProbe struct{}

func (fakeProbe) Snapshot(_ string) (hostinfo.Snapshot, error) {
	return hostinfo.Snapshot{
		CPUs:             4,
		MemTotalGiB:      16,
		MemAvailableGiB:  12,
		DiskTotalGiB:     100,
		DiskAvailableGiB: 40,
		OS:               "linux",
		Arch:             "amd64",
	}, nil
}

type stubOpsOO struct{}

func (stubOpsOO) QueryAlerts(context.Context, ops.AlertQuery) ([]ops.AlertRecord, error) {
	return nil, nil
}
func (stubOpsOO) QueryLogs(context.Context, ops.LogQuery) ([]ops.LogEntry, error) {
	return []ops.LogEntry{{Service: "acp-gateway", Level: "ERROR", Message: "acp-gateway session: initialize failed"}}, nil
}
func (stubOpsOO) QueryTraces(context.Context, ops.TraceQuery) ([]ops.TraceSpan, error) {
	return nil, nil
}

type stubOpsCluster struct{}

func (stubOpsCluster) ListPodEvents(context.Context, ops.ClusterQuery) ([]ops.PodEvent, error) {
	return nil, nil
}
func (stubOpsCluster) ListFluxEvents(context.Context, ops.ClusterQuery) ([]ops.FluxEvent, error) {
	return nil, nil
}
func (stubOpsCluster) RecentCommits(context.Context, ops.CommitQuery) ([]ops.CommitRef, error) {
	return []ops.CommitRef{{SHA: "abc1234567890", Repository: "ortusnova/agentic-orchestration", Subject: "fix", Files: []string{"control-plane/internal/acpgateway/session.go"}}}, nil
}

type spyOpsSpawner struct {
	calls int
}

func (s *spyOpsSpawner) SpawnWorkstream(_ context.Context, _ ops.SpawnWorkstreamRequest) (ops.SpawnWorkstreamResponse, error) {
	s.calls++
	return ops.SpawnWorkstreamResponse{WorkstreamID: "ws-spawned"}, nil
}

func writeTestStewardConfigFiles(t *testing.T, dryRun bool) (wfPath, rsPath, wcPath string) {
	t.Helper()
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(tokPath, []byte("test-hatchet-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rsPath = filepath.Join(dir, "release-steward.json")
	rsJSON := `{
		"deploy_env": "prod",
		"target_environment": "metal-prod",
		"fleet": {"repository": "ortusnova/homelab-estate"},
		"canary_auto_promote": {
			"enabled": false,
			"allowed_components": ["workbench"],
			"cooldown": "15m"
		}
	}`
	if err := os.WriteFile(rsPath, []byte(rsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	wcPath = filepath.Join(dir, "workclasses.json")
	wcJSON := `{
		"version": "v1",
		"node": "metal-prod",
		"protected_paths": ["deploy/custom-locked/**"],
		"planning_store": {
			"repo": "ortusnova/ortus-nova-specs",
			"branch": "main",
			"specs_path": "openspec"
		},
		"workclasses": {
			"ops-repair": {
				"scope": {
					"add_protected_paths": ["manifests/restricted/**"]
				}
			}
		}
	}`
	if err := os.WriteFile(wcPath, []byte(wcJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	dryRunStr := "false"
	if dryRun {
		dryRunStr = "true"
	}
	wfPath = filepath.Join(dir, "steward-workflows.yaml")
	wfYAML := `version: v1
deploy_env: prod
worker_id: steward-worker-prod-test
state_dir: ` + filepath.Join(dir, "state") + `
dry_run: ` + dryRunStr + `
hatchet:
  url: https://hatchet.example.internal:7077
  token_file: ` + tokPath + `
  slots: 4
bounded_remediation:
  enabled: false
  cooldown: 15m
  anti_thrash_window: 1h
  max_attempts_per_window: 2
workflows:
  ops-triage:
    enabled: true
    dry_run: ` + dryRunStr + `
  ops-repair:
    enabled: true
    dry_run: ` + dryRunStr + `
    verification_env: dev
    env_mode: vm
  release-steward:
    enabled: true
    dry_run: ` + dryRunStr + `
    config_file: release-steward.json
  spec-steward:
    enabled: true
    dry_run: ` + dryRunStr + `
    cron: "0 */6 * * *"
  planner-steward:
    enabled: true
    dry_run: ` + dryRunStr + `
    cron: "*/15 * * * *"
`
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return wfPath, rsPath, wcPath
}

func TestStewardRunnerRegistersAllFiveWorkflowsAndHonorsDryRun(t *testing.T) {
	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, true)

	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, false)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles failed: %v", err)
	}

	spawner := &spyOpsSpawner{}
	runner, err := NewRunner(cfg, RunnerDependencies{
		Probe:          fakeProbe{},
		OpsOpenObserve: stubOpsOO{},
		OpsCluster:     stubOpsCluster{},
		OpsSpawner:     spawner,
	})
	if err != nil {
		t.Fatalf("NewRunner failed: %v", err)
	}

	wantWorkflows := []string{
		WorkflowOpsTriage,
		WorkflowOpsRepair,
		WorkflowReleaseSteward,
		WorkflowSpecSteward,
		WorkflowPlannerSteward,
	}
	if !slices.Equal(runner.Workflows(), wantWorkflows) {
		t.Fatalf("Workflows() = %v, want %v", runner.Workflows(), wantWorkflows)
	}
	if runner.Worker() == nil {
		t.Fatal("expected Hatchet worker to be constructed when hatchet.url and token_file are configured")
	}

	// Verify all 5 workflow definitions register cleanly via Hatchet v1 AdminService.
	admin := &fakeAdminClient{}
	regNames, err := runner.RegisterWorkflows(context.Background(), admin)
	if err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if !slices.Equal(regNames, wantWorkflows) {
		t.Fatalf("registered workflow names = %v, want %v", regNames, wantWorkflows)
	}
	if len(admin.registered) != 5 {
		t.Fatalf("expected 5 PutWorkflow calls, got %d", len(admin.registered))
	}

	// Verify all expected Hatchet step actions are registered on the registry.
	actions := runner.ActionNames()
	for _, wantAction := range []string{
		"ops-triage:prepare_workspace",
		"ops-triage:execute_session",
		"ops-triage:verify_gate",
		"ops-triage:ship_deliverable",
		"ops-repair:prepare_workspace",
		"ops-repair:execute_session",
		"ops-repair:verify_gate",
		"ops-repair:ship_deliverable",
		"release-steward:collect_and_verify",
		"release-steward:stage_promotion",
		"release-steward:human_approval_gate",
		"release-steward:soak_watch",
		"spec-steward:inspect_store",
		"spec-steward:compute_hygiene",
		"spec-steward:open_hygiene_pr",
		"planner-steward:load_context",
		"planner-steward:plan_slices",
		"planner-steward:dispatch",
	} {
		if !slices.Contains(actions, wantAction) {
			t.Fatalf("missing expected Hatchet action %q in %v", wantAction, actions)
		}
	}

	// Verify workclasses.json protected_paths propagated into ops policy evaluator and release-steward!
	for _, p := range []string{"deploy/custom-locked/a.yaml", "manifests/restricted/b.yaml", "BOUNDARIES.md", "workclasses.json", "k8s/dev/NetworkPolicy.yaml"} {
		res, cerr := runner.OpsAdapter().Policy.CheckPaths(context.Background(), ops.WorkClassOpsRepair, []string{p})
		if cerr != nil || res.Allowed {
			t.Fatalf("path %q must be blocked by workclasses.json + security boundaries: res=%+v err=%v", p, res, cerr)
		}
	}
	rsProtected := runner.ReleaseSteward().Config().CanaryAutoPromote.ProtectedPaths
	if !slices.Contains(rsProtected, "deploy/custom-locked/**") || !slices.Contains(rsProtected, "manifests/restricted/**") {
		t.Fatalf("workclasses.json protected_paths missing from release-steward config: %v", rsProtected)
	}

	// Verify dry_run: true across all 5 workflows prevents mutations even if input passes dry_run: false!
	for _, wf := range wantWorkflows {
		if !runner.DryRun(wf) {
			t.Fatalf("expected DryRun(%q) == true", wf)
		}
	}

	// Execute release-steward:stage_promotion step in dry_run mode -> must skip without touching SCM.
	rsStageStep, ok := runner.Registry().Get("release-steward:stage_promotion")
	if !ok {
		t.Fatal("release-steward:stage_promotion not found")
	}
	stageOutAny, err := rsStageStep.Run(context.Background(), hatchet.StepInput{})
	if err != nil {
		t.Fatalf("dry-run stage_promotion failed: %v", err)
	}
	stageOut, ok := stageOutAny.(releasesteward.StagePromotionOutput)
	if !ok || !stageOut.Skipped {
		t.Fatalf("expected dry-run stage_promotion to be skipped, got %#v", stageOutAny)
	}

	// Execute ops-triage steps with dry_run: false in input -> adapter Config.DryRun forces dry_run: true and never spawns!
	triageInput, _ := json.Marshal(ops.OpsSpec{
		Workflow:   ops.WorkflowTriage,
		DryRun:     false,
		Repository: "ortusnova/agentic-orchestration",
		Alert: &ops.AlertInput{
			AlertName: "ACPGatewayCgroupMemoryStall",
			Service:   "acp-gateway",
			Namespace: "factory",
			Summary:   "acp-gateway memory.events max > 0 and initialize failed",
			FiredAt:   time.Now().UTC(),
		},
	})
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-dryrun-test",
		RunID:        "run-dry-1",
		Deliverable:  ops.Kind,
		DeployEnv:    "prod",
		Input:        triageInput,
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(runner.OpsAdapter())
	runRes, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil {
		t.Fatalf("ops-triage dry_run execution failed: %v", err)
	}
	if runRes.Ship.Metadata["dry_run"] != "true" || runRes.Ship.Metadata["repair_spawned"] != "false" || spawner.calls != 0 {
		t.Fatalf("dry_run ops-triage must never spawn repair: ship=%+v spawner.calls=%d", runRes.Ship, spawner.calls)
	}
	if runner.SpecSteward().Config.BaseBranch != "main" || runner.SpecSteward().Config.OpenSpecDir != "openspec" {
		t.Fatalf("workclasses.json planning_store metadata not propagated to SpecSteward: %+v", runner.SpecSteward().Config)
	}
}

type mockHatchetAdminServer struct {
	v1.UnimplementedAdminServiceServer
	mu         sync.Mutex
	registered []string
	auths      []string
	workerIDs  []string
	deployEnvs []string
}

func (m *mockHatchetAdminServer) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registered = append(m.registered, req.GetName())
	if vals := md.Get("authorization"); len(vals) > 0 {
		m.auths = append(m.auths, vals[0])
	}
	if vals := md.Get(hatchet.IdentityHeaderKey); len(vals) > 0 {
		m.workerIDs = append(m.workerIDs, vals[0])
	}
	if vals := md.Get(hatchet.DeployEnvHeaderKey); len(vals) > 0 {
		m.deployEnvs = append(m.deployEnvs, vals[0])
	}
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + req.GetName()}, nil
}

type mockHatchetDispatcherServer struct {
	dispatcher.UnimplementedDispatcherServer
	onRegister func()
}

func (m *mockHatchetDispatcherServer) Register(_ context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if m.onRegister != nil {
		m.onRegister()
	}
	return &dispatcher.WorkerRegisterResponse{
		TenantId:   "tenant-1",
		WorkerId:   "worker-1",
		WorkerName: req.GetWorkerName(),
	}, nil
}

func (m *mockHatchetDispatcherServer) ListenV2(_ *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (m *mockHatchetDispatcherServer) Heartbeat(context.Context, *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	return &dispatcher.HeartbeatResponse{}, nil
}

func (m *mockHatchetDispatcherServer) Unsubscribe(context.Context, *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	return &dispatcher.WorkerUnsubscribeResponse{TenantId: "tenant-1", WorkerId: "worker-1"}, nil
}

func TestStewardRunnerRegisterOnStartInvokesAdminPutWorkflow(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	adminSrv := &mockHatchetAdminServer{}
	dispSrv := &mockHatchetDispatcherServer{onRegister: cancel}
	v1.RegisterAdminServiceServer(srv, adminSrv)
	dispatcher.RegisterDispatcherServer(srv, dispSrv)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, true)
	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, true)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	cfg.Workflows.RegisterOnStart = true
	cfg.Workflows.Hatchet.URL = "http://" + lis.Addr().String()

	runner, err := NewRunner(cfg, RunnerDependencies{
		Probe: fakeProbe{},
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
		t.Fatalf("runner.Run failed: %v", err)
	}

	adminSrv.mu.Lock()
	got := slices.Clone(adminSrv.registered)
	adminSrv.mu.Unlock()
	want := []string{
		WorkflowOpsTriage,
		WorkflowOpsRepair,
		WorkflowReleaseSteward,
		WorkflowSpecSteward,
		WorkflowPlannerSteward,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("RegisterOnStart registered workflows = %v, want %v", got, want)
	}
}

func TestStewardRunnerPlaintextLoopbackRegistersWithoutDialOverride(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	adminSrv := &mockHatchetAdminServer{}
	dispSrv := &mockHatchetDispatcherServer{onRegister: cancel}
	v1.RegisterAdminServiceServer(srv, adminSrv)
	dispatcher.RegisterDispatcherServer(srv, dispSrv)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, true)
	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, true)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	cfg.Workflows.RegisterOnStart = true
	cfg.Workflows.Hatchet.URL = "http://" + lis.Addr().String()

	// No DialOptions override: steward-worker production dial path must handle
	// plaintext h2c and send BearerCredentials over insecure transport.
	runner, err := NewRunner(cfg, RunnerDependencies{
		Probe: fakeProbe{},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
		t.Fatalf("runner.Run failed: %v", err)
	}

	adminSrv.mu.Lock()
	got := slices.Clone(adminSrv.registered)
	auths := slices.Clone(adminSrv.auths)
	workerIDs := slices.Clone(adminSrv.workerIDs)
	deployEnvs := slices.Clone(adminSrv.deployEnvs)
	adminSrv.mu.Unlock()

	want := []string{
		WorkflowOpsTriage,
		WorkflowOpsRepair,
		WorkflowReleaseSteward,
		WorkflowSpecSteward,
		WorkflowPlannerSteward,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("RegisterOnStart registered workflows = %v, want %v", got, want)
	}
	if len(auths) != len(want) || auths[0] != "Bearer test-hatchet-token" {
		t.Fatalf("unexpected authorization metadata on plaintext h2c RPCs: %v", auths)
	}
	if len(workerIDs) != len(want) || workerIDs[0] != "steward-worker-prod-test" {
		t.Fatalf("unexpected x-worker-id metadata: %v", workerIDs)
	}
	if len(deployEnvs) != len(want) || deployEnvs[0] != "prod" {
		t.Fatalf("unexpected x-hatchet-deploy-env metadata: %v", deployEnvs)
	}
}
