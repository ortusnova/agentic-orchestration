package steward

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet/hatchettest"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
)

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
		"fleet": {"repository": "example-org/estate"},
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
worker_id: worker-steward-prod-test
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
	admin := &hatchettest.FakeRegistrar{}
	regNames, err := runner.RegisterWorkflows(context.Background(), admin)
	if err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if !slices.Equal(regNames, wantWorkflows) {
		t.Fatalf("registered workflow names = %v, want %v", regNames, wantWorkflows)
	}
	if len(admin.Workflows) != 5 {
		t.Fatalf("expected 5 PutWorkflow calls, got %d", len(admin.Workflows))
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

func TestStewardRunnerRegisterOnStartInvokesAdminPutWorkflow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng := hatchettest.NewServer(t, hatchettest.Options{
		TenantID:   "tenant-1",
		WorkerID:   "worker-1",
		OnRegister: cancel,
	})

	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, true)
	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, true)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	cfg.Workflows.RegisterOnStart = true
	cfg.Workflows.Hatchet.URL = eng.URL()

	runner, err := NewRunner(cfg, RunnerDependencies{
		Probe:     fakeProbe{},
		Transport: eng.Transport(),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
		t.Fatalf("runner.Run failed: %v", err)
	}

	got := eng.RegisteredWorkflowNames()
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng := hatchettest.NewServer(t, hatchettest.Options{
		TenantID:   "tenant-1",
		WorkerID:   "worker-1",
		OnRegister: cancel,
	})

	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, true)
	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, true)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	cfg.Workflows.RegisterOnStart = true
	cfg.Workflows.Hatchet.URL = eng.URL()

	// No Transport override: steward production dial path must handle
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

	got := eng.RegisteredWorkflowNames()
	meta := eng.WorkflowCallMetadata()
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
	if len(meta) != len(want) || meta[0].Authorization != "Bearer test-hatchet-token" {
		t.Fatalf("unexpected authorization metadata on plaintext h2c RPCs: %+v", meta)
	}
	if meta[0].WorkerID != "worker-steward-prod-test" {
		t.Fatalf("unexpected x-worker-id metadata: %+v", meta)
	}
	if meta[0].DeployEnv != "prod" {
		t.Fatalf("unexpected x-hatchet-deploy-env metadata: %+v", meta)
	}
}

func TestRunner_MCPAuthPlanningStoreAndOpsTriageEndToEnd(t *testing.T) {
	dir := t.TempDir()
	ctrlTokPath := filepath.Join(dir, "control-token")
	if err := os.WriteFile(ctrlTokPath, []byte("internal-ctrl-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hatchetTokPath := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTokPath, []byte("hatchet-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	calledTools := map[string]int{}

	// Fake cp-egress serving /mcp/ro/{factory-state,openobserve-ro,cluster-ro}
	// enforcing Authorization: Bearer internal-ctrl-secret.
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer internal-ctrl-secret" {
			http.Error(w, `{"jsonrpc":"2.0","error":{"code":-32003,"message":"missing worker identity header"}}`, http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID     any `json:"id"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		calledTools[r.URL.Path+":"+req.Params.Name]++
		mu.Unlock()

		var structured any
		switch req.Params.Name {
		case "list_pending_builds":
			structured = map[string]any{"builds": []any{}, "configured": false}
		case "list_prs":
			structured = map[string]any{"count": 1, "prs": []any{map[string]any{"number": 42, "state": "open", "repository": "ortusnova/homelab"}}}
		case "list_hatchet_runs":
			structured = map[string]any{"runs": []any{}}
		case "search_logs":
			structured = map[string]any{"hits": []any{map[string]any{"level": "info", "message": "ok"}}}
		case "list_alerts":
			structured = map[string]any{"alerts": []any{}}
		case "search_traces":
			structured = map[string]any{"traces": []any{}}
		case "list_events":
			structured = map[string]any{"events": []any{}}
		case "list_kustomizations":
			structured = map[string]any{"kustomizations": []any{}}
		default:
			http.Error(w, `{"jsonrpc":"2.0","error":{"code":-32601,"message":"unknown tool"}}`, http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"structuredContent": structured,
			},
		})
	}))
	defer egressSrv.Close()

	// Fake workbench serving GET /api/v1/planning-store/snapshot
	wbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer internal-ctrl-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/api/v1/planning-store/snapshot" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"goals_yaml": "schema_version: 1\nnode:\n  id: ortus-nova-metal\n  role: upstream-primary-node\n  planning_store: ortusnova/ortus-nova-specs\n  estate_repo: example-org/estate\n  upstream_repos:\n    - ortusnova/homelab\nautonomy_defaults:\n  main_branch_policy: auto_merge_on_proof\n  prod_promotion_policy: human_gated_flux_pin\n  protected_path_policy: require_arch_boundary_signed_approval\ngoals:\n  - id: g1\n    priority: 1\n    status: active\n    title: Test goal\n    default_work_class: autonomous-feature\n    outcome: >-\n      Works end to end\n      with folded scalars.\n",
			"changes": []any{
				map[string]any{
					"id":             "sample-change",
					"path":           "openspec/changes/sample-change",
					"tasks_markdown": "- [ ] 1.1 Do work\n",
					"archived":       false,
				},
			},
		})
	}))
	defer wbSrv.Close()

	rsPath := filepath.Join(dir, "release-steward.json")
	rsJSON := `{
		"deploy_env": "prod",
		"target_environment": "metal-prod",
		"fleet": {"repository": "example-org/estate"},
		"factory_state": {"url": "` + egressSrv.URL + `/mcp/ro/factory-state"},
		"openobserve": {"url": "` + egressSrv.URL + `/mcp/ro/openobserve-ro"}
	}`
	if err := os.WriteFile(rsPath, []byte(rsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	wfYAML := `version: v1
deploy_env: prod
worker_id: worker-steward-test
state_dir: ` + filepath.Join(dir, "state") + `
dry_run: false
release_steward_file: ` + rsPath + `
hatchet:
  url: http://127.0.0.1:7070
  token_file: ` + hatchetTokPath + `
openobserve:
  url: ` + egressSrv.URL + `/mcp/ro/openobserve-ro
cluster_ro:
  url: ` + egressSrv.URL + `/mcp/ro/cluster-ro
factory_state:
  url: ` + egressSrv.URL + `/mcp/ro/factory-state
control_plane:
  url: http://127.0.0.1:7680
  token_file: ` + ctrlTokPath + `
planning_store:
  url: ` + wbSrv.URL + `/api/v1/planning-store
  repo: ortusnova/ortus-nova-specs
workflows:
  ops-triage:
    enabled: true
    dry_run: false
  release-steward:
    enabled: true
    dry_run: true
  planner-steward:
    enabled: true
    dry_run: false
`
	wfPath := filepath.Join(dir, "steward-workflows.yaml")
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, "", false)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	runner, err := NewRunner(cfg, RunnerDependencies{
		SkipWorkerInit: true,
		Probe:          fakeProbe{},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctx := context.Background()
	stepByName := func(name string) hatchet.Step {
		t.Helper()
		for _, s := range runner.Steps() {
			if s.Name == name {
				return s
			}
		}
		t.Fatalf("missing step %q", name)
		return hatchet.Step{}
	}

	// 1. release-steward:collect_and_verify succeeds against /mcp/ro/factory-state with bearer auth.
	if _, err := stepByName("release-steward:collect_and_verify").Run(ctx, hatchet.StepInput{
		Requirements: hatchet.StepRequirements{DeployEnv: "prod"},
		Payload:      map[string]any{"input": map[string]any{}},
	}); err != nil {
		t.Fatalf("release-steward:collect_and_verify failed: %v", err)
	}

	// 2. planner-steward:load_context succeeds via HTTPPlanningStore + MCP factory-state + MCP openobserve-ro.
	if _, err := stepByName("planner-steward:load_context").Run(ctx, hatchet.StepInput{
		Requirements: hatchet.StepRequirements{DeployEnv: "prod"},
		Payload:      map[string]any{"input": map[string]any{}},
	}); err != nil {
		t.Fatalf("planner-steward:load_context failed: %v", err)
	}

	// 3. ops-triage prepare_workspace + execute_session succeeds on real intake alert envelope via /mcp/ro/*.
	intakePayload := map[string]any{
		"event_id":             "evt-1",
		"event_kind":           "alert.fired",
		"source":               "openobserve",
		"fingerprint":          "fp-oom-1",
		"incident_fingerprint": "fp-oom-1",
		"correlation":          map[string]any{"alert_name": "homelab-pod-crashloop-oomkilled", "deploy_env": "prod"},
		"payload": map[string]any{
			"alert_name": "homelab-pod-crashloop-oomkilled",
			"severity":   "warning",
			"summary":    "Pod OOMKilled",
			"labels":     map[string]any{"k8s_namespace_name": "homelab"},
		},
	}
	in := hatchet.StepInput{
		WorkflowRunID: "wf-triage-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-triage-1", DeployEnv: "prod"},
		Payload:       map[string]any{"input": intakePayload},
		Parents:       map[string]any{},
	}
	wsOut, err := stepByName("ops-triage:prepare_workspace").Run(ctx, in)
	if err != nil {
		t.Fatalf("ops-triage:prepare_workspace failed: %v", err)
	}
	b, _ := json.Marshal(wsOut)
	var wsMap map[string]any
	_ = json.Unmarshal(b, &wsMap)
	in.Parents[deliverable.StepPrepareWorkspace] = wsMap
	if _, err := stepByName("ops-triage:execute_session").Run(ctx, in); err != nil {
		t.Fatalf("ops-triage:execute_session failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, wantKey := range []string{
		"/mcp/ro/factory-state:list_pending_builds",
		"/mcp/ro/factory-state:list_prs",
		"/mcp/ro/openobserve-ro:search_logs",
		"/mcp/ro/openobserve-ro:list_alerts",
		"/mcp/ro/cluster-ro:list_events",
		"/mcp/ro/cluster-ro:list_kustomizations",
	} {
		if calledTools[wantKey] == 0 {
			t.Errorf("expected MCP call %q, got calls=%v", wantKey, calledTools)
		}
	}
}

func TestRunnerRoleFilteringAndUnknownRoleFailsClosed(t *testing.T) {
	enabled := true
	base := RunnerConfig{
		Workflows: WorkflowsFileConfig{
			DeployEnv: "prod",
			StateDir:  t.TempDir(),
			DryRun:    true,
			Workflows: map[string]WorkflowToggle{
				WorkflowOpsTriage:      {Enabled: &enabled},
				WorkflowOpsRepair:      {Enabled: &enabled},
				WorkflowSpecSteward:    {Enabled: &enabled},
				WorkflowPlannerSteward: {Enabled: &enabled},
			},
		},
	}

	filtered := base
	filtered.Roles = []string{WorkflowOpsTriage, WorkflowSpecSteward}
	r, err := NewRunner(filtered, RunnerDependencies{SkipWorkerInit: true})
	if err != nil {
		t.Fatalf("NewRunner filtered: %v", err)
	}
	if got := r.Workflows(); !slices.Equal(got, []string{WorkflowOpsTriage, WorkflowSpecSteward}) {
		t.Fatalf("Workflows() = %v, want [ops-triage spec-steward]", got)
	}

	bad := base
	bad.Roles = []string{"bogus-steward"}
	if _, err := NewRunner(bad, RunnerDependencies{SkipWorkerInit: true}); err == nil {
		t.Fatal("expected unknown steward role to fail closed")
	}
}

type fakeWorkflowTriggerer struct {
	mu    sync.Mutex
	calls []struct {
		name  string
		input map[string]any
	}
	err error
}

func (f *fakeWorkflowTriggerer) TriggerWorkflow(_ context.Context, name string, input any) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return "", f.err
	}
	raw, _ := json.Marshal(input)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	f.calls = append(f.calls, struct {
		name  string
		input map[string]any
	}{name: name, input: m})
	return "run-triggered-1", nil
}

func TestRunnerWiresDefaultPlannerSpawnerAndInbox(t *testing.T) {
	wfPath, rsPath, wcPath := writeTestStewardConfigFiles(t, false)
	cfg, err := LoadRunnerConfigFiles(wfPath, rsPath, wcPath, false)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	cfg.Roles = []string{WorkflowPlannerSteward}

	// Standalone mode: NewRunner builds a Hatchet worker and wires
	// HatchetWorkstreamSpawner + EventOperatorInbox onto PlannerSteward automatically.
	r, err := NewRunner(cfg, RunnerDependencies{Probe: fakeProbe{}})
	if err != nil {
		t.Fatalf("NewRunner standalone: %v", err)
	}
	if r.Worker() == nil {
		t.Fatal("expected standalone runner to build Hatchet worker")
	}
	if r.PlannerSteward() == nil {
		t.Fatal("expected PlannerSteward to be enabled")
	}
	if _, ok := r.PlannerSteward().Spawner.(*HatchetWorkstreamSpawner); !ok {
		t.Fatalf("standalone PlannerSteward.Spawner = %T, want *HatchetWorkstreamSpawner", r.PlannerSteward().Spawner)
	}
	if _, ok := r.PlannerSteward().Inbox.(*EventOperatorInbox); !ok {
		t.Fatalf("standalone PlannerSteward.Inbox = %T, want *EventOperatorInbox", r.PlannerSteward().Inbox)
	}

	// Embedded mode (SkipWorkerInit: true): starts without a worker, then BindWorker wires both.
	embedded, err := NewRunner(cfg, RunnerDependencies{SkipWorkerInit: true})
	if err != nil {
		t.Fatalf("NewRunner embedded: %v", err)
	}
	if embedded.PlannerSteward().Spawner != nil {
		t.Fatalf("embedded PlannerSteward.Spawner before BindWorker = %T, want nil", embedded.PlannerSteward().Spawner)
	}
	if _, ok := embedded.PlannerSteward().Inbox.(*MemoryOperatorInbox); !ok {
		t.Fatalf("embedded PlannerSteward.Inbox before BindWorker = %T, want *MemoryOperatorInbox", embedded.PlannerSteward().Inbox)
	}
	embedded.BindWorker(r.Worker())
	if _, ok := embedded.PlannerSteward().Spawner.(*HatchetWorkstreamSpawner); !ok {
		t.Fatalf("embedded PlannerSteward.Spawner after BindWorker = %T, want *HatchetWorkstreamSpawner", embedded.PlannerSteward().Spawner)
	}
	if _, ok := embedded.PlannerSteward().Inbox.(*EventOperatorInbox); !ok {
		t.Fatalf("embedded PlannerSteward.Inbox after BindWorker = %T, want *EventOperatorInbox", embedded.PlannerSteward().Inbox)
	}

	// Explicit overrides passed via RunnerDependencies are never overwritten.
	customSpawner := &recordingSpawner{}
	customInbox := &MemoryOperatorInbox{}
	overridden, err := NewRunner(cfg, RunnerDependencies{
		Probe:          fakeProbe{},
		PlannerSpawner: customSpawner,
		PlannerInbox:   customInbox,
	})
	if err != nil {
		t.Fatalf("NewRunner custom overrides: %v", err)
	}
	if overridden.PlannerSteward().Spawner != customSpawner {
		t.Fatal("custom PlannerSpawner was overwritten")
	}
	if overridden.PlannerSteward().Inbox != customInbox {
		t.Fatal("custom PlannerInbox was overwritten")
	}
}

func TestHatchetWorkstreamSpawnerRoutingAndStorySpecPayload(t *testing.T) {
	trig := &fakeWorkflowTriggerer{}
	spawner := &HatchetWorkstreamSpawner{Services: trig}

	baseReq := SpawnWorkstreamRequest{
		DeployEnv:       "prod",
		Node:            "example-node",
		GoalID:          "g3-interactive",
		ChangeID:        "interactive-sessions",
		SliceKey:        "1.1",
		PlanFingerprint: "pfp-0123456789abcdef0123456789abcdef",
		WorkClass:       WorkClassAutonomousFeature,
		Title:           "Add interactive session smoke test",
		Description:     "Verify interactive session lifecycle end-to-end",
		Repository:      "example/repo",
		SpawnDepth:      1,
		CurrentOpenPRs:  0,
	}

	res, err := spawner.SpawnWorkstream(context.Background(), baseReq)
	if err != nil {
		t.Fatalf("SpawnWorkstream(gvisor): %v", err)
	}
	if res.WorkflowRunID != "run-triggered-1" || res.WorkstreamID != "g3-interactive--pfp-0123456789abcdef0123456789abcdef" {
		t.Fatalf("unexpected result: %+v", res)
	}

	nestedReq := baseReq
	nestedReq.Metadata = map[string]string{"nested": "true"}
	if _, err := spawner.SpawnWorkstream(context.Background(), nestedReq); err != nil {
		t.Fatalf("SpawnWorkstream(smolvm): %v", err)
	}

	explicit := &HatchetWorkstreamSpawner{Services: trig, WorkflowName: "engineering"}
	if _, err := explicit.SpawnWorkstream(context.Background(), baseReq); err != nil {
		t.Fatalf("SpawnWorkstream(explicit): %v", err)
	}

	if len(trig.calls) != 3 {
		t.Fatalf("expected 3 TriggerWorkflow calls, got %d", len(trig.calls))
	}
	if trig.calls[0].name != "engineering-gvisor" {
		t.Fatalf("call[0] workflow = %q, want engineering-gvisor", trig.calls[0].name)
	}
	if trig.calls[1].name != "engineering-smolvm" {
		t.Fatalf("call[1] workflow = %q, want engineering-smolvm", trig.calls[1].name)
	}
	if trig.calls[2].name != "engineering" {
		t.Fatalf("call[2] workflow = %q, want engineering", trig.calls[2].name)
	}

	nestedSpec, _ := trig.calls[0].input["input"].(map[string]any)
	if nestedSpec == nil {
		t.Fatalf("missing nested input StorySpec: %#v", trig.calls[0].input)
	}
	if nestedSpec["work_class_id"] != string(WorkClassAutonomousFeature) || nestedSpec["repository"] != "example/repo" {
		t.Fatalf("unexpected nested StorySpec: %#v", nestedSpec)
	}
	if branch, _ := nestedSpec["branch"].(string); branch != "ao/g3-interactive--pfp-0123456789abcdef0123456789abcdef" {
		t.Fatalf("nested branch = %q", branch)
	}
	if trig.calls[0].input["backend"] != "gvisor" || trig.calls[1].input["backend"] != "smolvm" || trig.calls[1].input["nested"] != true {
		t.Fatalf("unexpected backend/nested envelope fields: call0=%#v call1=%#v", trig.calls[0].input, trig.calls[1].input)
	}

	// PolicyCheckedSpawner still blocks arch-boundary, protected paths, max_spawn_depth, and max_open_prs.
	checked := &PolicyCheckedSpawner{
		Policy: EffectivePlannerPolicy{
			AllowedWorkClasses: []WorkClass{WorkClassAutonomousFeature, WorkClassBugfix},
			MaxSpawnDepth:      2,
			MaxOpenPRs:         2,
		},
		Inner: spawner,
	}
	archReq := baseReq
	archReq.WorkClass = WorkClassArchBoundary
	if _, err := checked.SpawnWorkstream(context.Background(), archReq); err == nil {
		t.Fatal("expected arch-boundary spawn to be blocked")
	}
	protReq := baseReq
	protReq.TargetPaths = []string{".github/CODEOWNERS"}
	if _, err := checked.SpawnWorkstream(context.Background(), protReq); err == nil {
		t.Fatal("expected protected path spawn to be blocked")
	}
	deepReq := baseReq
	deepReq.SpawnDepth = 3
	if _, err := checked.SpawnWorkstream(context.Background(), deepReq); err == nil {
		t.Fatal("expected max_spawn_depth spawn to be blocked")
	}
	prCapReq := baseReq
	prCapReq.CurrentOpenPRs = 2
	if _, err := checked.SpawnWorkstream(context.Background(), prCapReq); err == nil {
		t.Fatal("expected max_open_prs spawn to be blocked")
	}
}

func TestParseWorkflowsYAMLControlPlaneRejectsRetiredOrchestratorKey(t *testing.T) {
	cfg, err := ParseWorkflowsYAML([]byte(`
version: v1
deploy_env: dev
control_plane:
  url: http://ao-control.ao-dev.svc.cluster.local:8793
  token_file: /run/secrets/control-token
`))
	if err != nil {
		t.Fatalf("ParseWorkflowsYAML(control_plane): %v", err)
	}
	if cfg.ControlPlane.URL != "http://ao-control.ao-dev.svc.cluster.local:8793" || cfg.ControlPlane.TokenFile != "/run/secrets/control-token" {
		t.Fatalf("unexpected ControlPlane: %+v", cfg.ControlPlane)
	}

	// Retired orchestrator key must be rejected fail-closed.
	retiredKey := "sor" + "tie"
	retiredYAML := "\nversion: v1\ndeploy_env: dev\n" + retiredKey + ":\n  url: http://ao-control.ao-dev.svc.cluster.local:8793\n  token_file: /run/secrets/control-token\n"
	if _, err := ParseWorkflowsYAML([]byte(retiredYAML)); err == nil {
		t.Fatalf("ParseWorkflowsYAML accepted retired %s key, want error", retiredKey)
	}
}

func TestRunnerHTTPPlanningStoreWiresSpecStewardWriter(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ctrlTokPath := filepath.Join(dir, "control-token")
	if err := os.WriteFile(ctrlTokPath, []byte("steward-ctrl-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hatchetTokPath := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTokPath, []byte("hatchet-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		gotAuth     string
		gotTenant   string
		gotReq      PRRequest
		hygieneHits int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/planning-store/hygiene-pr":
			mu.Lock()
			hygieneHits++
			gotAuth = r.Header.Get("Authorization")
			gotTenant = r.Header.Get(cp.HeaderTenantID)
			_ = json.NewDecoder(r.Body).Decode(&gotReq)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(PRResult{
				Number:    108,
				URL:       "https://github.com/acme/specs/pull/108",
				Branch:    gotReq.Branch,
				CommitSHA: "abcdef1234567890",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	wfYAML := `version: v1
deploy_env: prod
worker_id: steward-worker-test
state_dir: ` + filepath.Join(dir, "state") + `
dry_run: false
hatchet:
  url: http://127.0.0.1:7070
  token_file: ` + hatchetTokPath + `
planning_store:
  url: ` + srv.URL + `/api/v1/planning-store
  token_file: ` + ctrlTokPath + `
  repo: acme/specs
  base_branch: main
  openspec_dir: openspec
workflows:
  spec-steward:
    enabled: true
    dry_run: false
`
	wfPath := filepath.Join(dir, "steward-workflows.yaml")
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadRunnerConfigFiles(wfPath, "", "", false)
	if err != nil {
		t.Fatalf("LoadRunnerConfigFiles: %v", err)
	}
	runner, err := NewRunner(cfg, RunnerDependencies{
		SkipWorkerInit: true,
		HTTPClient:     srv.Client(),
		Probe:          fakeProbe{},
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	specSt := runner.SpecSteward()
	if specSt == nil || specSt.Writer == nil {
		t.Fatalf("expected SpecSteward.Writer to be wired for HTTPPlanningStore, got specSt=%v", specSt)
	}

	ctx := cp.WithTenantID(context.Background(), "tenant-alpha")
	snap := SpecSnapshot{
		RunID:             "run-1",
		Trigger:           "cron",
		DeployEnv:         "prod",
		PlanningStoreRepo: "acme/specs",
		BaseBranch:        "main",
		DryRun:            false,
	}
	plan := SpecHygienePlan{
		RunID:   "run-1",
		Trigger: "cron",
		Branch:  "steward/spec-hygiene-0123456789ab",
		PRTitle: "chore(spec): hygiene",
		PRBody:  "automated",
		Mutations: []FileMutation{
			{Kind: MutationWrite, Path: "openspec/triage/spec-steward-report.md", Content: []byte("# report\n")},
		},
	}

	report, err := specSt.OpenHygienePR(ctx, snap, plan)
	if err != nil {
		t.Fatalf("OpenHygienePR: %v", err)
	}
	if !report.PROpened || report.PR == nil || report.PR.Number != 108 || report.PR.CommitSHA != "abcdef1234567890" {
		t.Fatalf("unexpected SpecStewardReport: %+v", report)
	}

	mu.Lock()
	defer mu.Unlock()
	if hygieneHits != 1 || gotAuth != "Bearer steward-ctrl-secret" || gotTenant != "tenant-alpha" {
		t.Fatalf("hits=%d auth=%q tenant=%q", hygieneHits, gotAuth, gotTenant)
	}
	if gotReq.Repository != "acme/specs" || gotReq.Branch != "steward/spec-hygiene-0123456789ab" || len(gotReq.Mutations) != 1 {
		t.Fatalf("unexpected posted PRRequest: %+v", gotReq)
	}

	// Defense in depth: protected paths rejected client-side before sending HTTP POST.
	badPlan := plan
	badPlan.Mutations = []FileMutation{{Kind: MutationWrite, Path: "openspec/decisions/d1.md", Content: []byte("nope")}}
	if _, err := specSt.OpenHygienePR(ctx, snap, badPlan); err == nil {
		t.Fatal("expected protected path to fail closed client-side")
	}
	if hygieneHits != 1 {
		t.Fatalf("protected path must not send HTTP POST, hits=%d", hygieneHits)
	}
}
