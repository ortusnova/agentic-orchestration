package steward

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet/hatchettest"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

type staticHostProbe struct{}

func (staticHostProbe) Snapshot(string) (hostinfo.Snapshot, error) {
	return hostinfo.Snapshot{
		OS:               "linux",
		Arch:             "amd64",
		CPUs:             8,
		MemTotalGiB:      32,
		MemAvailableGiB:  24,
		DiskAvailableGiB: 100,
	}, nil
}

func cronInputStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func TestWorkflowDefinitionsMetadata(t *testing.T) {
	opts := WorkflowOptions{DeployEnv: "prod"}
	pDef := PlannerWorkflowDefinition(opts)
	if pDef.Name != WorkflowPlannerSteward {
		t.Fatalf("planner workflow name = %q", pDef.Name)
	}
	if !slices.Equal(pDef.EventTriggers, []string{EventGoalUpdated, EventMilestoneCompleted}) {
		t.Fatalf("planner event triggers = %v", pDef.EventTriggers)
	}
	if len(pDef.CronTriggers) != 1 || pDef.CronTriggers[0] != DefaultPlannerCron {
		t.Fatalf("planner cron triggers = %v", pDef.CronTriggers)
	}
	var pCron map[string]string
	if err := json.Unmarshal([]byte(cronInputStr(pDef.CronInput)), &pCron); err != nil || pCron["deploy_env"] != "prod" || pCron["trigger"] != "schedule" {
		t.Fatalf("planner cron input = %q (%v), want deploy_env=prod trigger=schedule", cronInputStr(pDef.CronInput), err)
	}
	if len(pDef.Tasks) != 3 {
		t.Fatalf("planner tasks = %d, want 3", len(pDef.Tasks))
	}
	if !slices.Equal(pDef.Tasks[2].Parents, []string{StepPlannerLoadContext, StepPlannerPlanSlices}) {
		t.Fatalf("planner dispatch parents = %v", pDef.Tasks[2].Parents)
	}

	sDef := SpecWorkflowDefinition(opts)
	if sDef.Name != WorkflowSpecSteward {
		t.Fatalf("spec workflow name = %q", sDef.Name)
	}
	if !slices.Equal(sDef.EventTriggers, []string{EventPRMerged, EventReleasePromoted}) {
		t.Fatalf("spec event triggers = %v", sDef.EventTriggers)
	}
	if len(sDef.CronTriggers) != 1 || sDef.CronTriggers[0] != DefaultSpecCron {
		t.Fatalf("spec cron triggers = %v", sDef.CronTriggers)
	}
	var sCron map[string]string
	if err := json.Unmarshal([]byte(cronInputStr(sDef.CronInput)), &sCron); err != nil || sCron["deploy_env"] != "prod" || sCron["trigger"] != "schedule" {
		t.Fatalf("spec cron input = %q (%v), want deploy_env=prod trigger=schedule", cronInputStr(sDef.CronInput), err)
	}
	if len(sDef.Tasks) != 3 {
		t.Fatalf("spec tasks = %d, want 3", len(sDef.Tasks))
	}
	if !slices.Equal(sDef.Tasks[2].Parents, []string{StepSpecInspectStore, StepSpecComputeHygiene}) {
		t.Fatalf("spec open_hygiene_pr parents = %v", sDef.Tasks[2].Parents)
	}
}

func TestHatchetPlannerAndSpecStewardWorkflowsEndToEnd(t *testing.T) {
	eng := hatchettest.NewServer(t, hatchettest.Options{
		TenantID: "tenant-prod",
		WorkerID: "worker-steward-test",
	})
	now := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)

	tokFile := filepath.Join(t.TempDir(), "hatchet-token")
	if err := os.WriteFile(tokFile, []byte("hatchet-prod-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	decisionJSON := `{"story_id":"story-1","state":"approved","signed_by":"operator"}` + "\n"
	keysYAML := "signers:\n  - name: operator\n    key: ssh-ed25519 CCCC\n"
	goalsYAML := `
schema_version: 1
node: ortus-nova
autonomy_defaults:
  default_work_class: bugfix
  allowed_work_classes: [bugfix, maintenance, spec-hygiene]
  max_spawns_per_tick: 2
  max_open_prs: 5
  max_spawn_depth: 2
  failure_cooldown: 1h
goals:
  - id: g-paused
    priority: 1
    status: paused
    default_work_class: bugfix
    outcome: Must stay paused
    linked_changes: [paused-change]
  - id: g-active
    priority: 2
    status: active
    default_work_class: bugfix
    outcome: Deliver active steward work
    linked_changes: [active-change]
    repository: ortusnova/agentic-orchestration
  - id: g-arch
    priority: 3
    status: active
    default_work_class: arch-boundary
    outcome: Propose cross-repo signing schema
    linked_changes: [arch-change]
`

	repoDir := initTestPlanningRepo(t, map[string]string{
		"goals.yaml": goalsYAML,
		"keys.yaml":  keysYAML,
		"openspec/decisions/story-1/decision.json":   decisionJSON,
		"openspec/changes/paused-change/proposal.md": "# Paused\n",
		"openspec/changes/paused-change/tasks.md":    "- [ ] P.1 Never run\n",
		"openspec/changes/active-change/proposal.md": "# Active Change\n",
		"openspec/changes/active-change/tasks.md": strings.Join([]string{
			"- [ ] 1.1 Deliver story (active-change--story-1)",
			"- [ ] 1.2 Second autonomous slice",
			"",
		}, "\n"),
		"openspec/changes/arch-change/proposal.md": "# Arch Change\n",
		"openspec/changes/arch-change/tasks.md":    "- [ ] A.1 Change trust boundary\n",
		"openspec/changes/legacy-old/proposal.md":  "# Legacy\nSuperseded by: active-change\n",
		"openspec/changes/legacy-old/tasks.md":     "- [ ] L.1 Old task\n",
	}, nil)
	decHash := sha256.Sum256([]byte(decisionJSON))
	keysHash := sha256.Sum256([]byte(keysYAML))

	prCreator := &recordingPRCreator{}
	gitStore := &GitPlanningStore{Dir: repoDir, PRCreator: prCreator}

	services := eng.Services(t)

	// Register both workflows via WorkflowRegistrar.
	if err := RegisterWorkflows(context.Background(), services, WorkflowOptions{DeployEnv: "prod"}); err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if got := len(eng.RegisteredWorkflows()); got != 2 {
		t.Fatalf("expected 2 PutWorkflow registrations, got %d", got)
	}

	planner := &PlannerSteward{
		Config: PlannerConfig{
			DeployEnv:         "prod",
			PlanningStoreName: "ortus-nova-specs",
			Clock:             func() time.Time { return now },
			Logger:            discardSlog(),
		},
		Store:        gitStore,
		FactoryState: fakeFactoryState{state: FactoryState{OpenPRCount: 1}},
		OpenObserve:  fakeOpenObserve{snap: ObservabilitySnapshot{}},
		Spawner:      &HatchetWorkstreamSpawner{Services: services, WorkflowName: "engineering"},
		Inbox:        &EventOperatorInbox{Events: services},
	}
	specSteward := &SpecSteward{
		Config: SpecStewardConfig{
			DeployEnv:         "prod",
			PlanningStoreName: "ortus-nova-specs",
			PlanningStoreRepo: "ortusnova/ortus-nova-specs",
			Clock:             func() time.Time { return now },
			Logger:            discardSlog(),
		},
		Store:        gitStore,
		Writer:       gitStore,
		FactoryState: fakeFactoryState{state: FactoryState{}},
	}

	reg := hatchet.NewRegistry()
	if err := RegisterSteps(reg, planner, specSteward); err != nil {
		t.Fatalf("RegisterSteps failed: %v", err)
	}

	oldHB := hatchet.HeartbeatInterval
	hatchet.HeartbeatInterval = 50 * time.Millisecond
	t.Cleanup(func() { hatchet.HeartbeatInterval = oldHB })

	worker, err := hatchet.NewWorker(hatchet.Options{
		Config: config.Config{
			WorkerID:  "worker-steward-1",
			DeployEnv: "prod",
			DiskPath:  t.TempDir(),
			Hatchet: &config.Hatchet{
				URL:       eng.URL(),
				TokenFile: tokFile,
				TenantID:  "tenant-prod",
			},
		},
		Registry:  reg,
		Probe:     staticHostProbe{},
		Log:       discardSlog(),
		Transport: eng.Transport(),
	})
	if err != nil {
		t.Fatalf("hatchet.NewWorker failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if runErr := <-done; runErr != nil {
			t.Errorf("worker.Run returned error on shutdown: %v", runErr)
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	for worker.WorkerID() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if worker.WorkerID() == "" {
		t.Fatal("worker did not register with test Hatchet engine")
	}

	// 1. Execute planner-steward 3-step DAG over the real Hatchet worker.
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionPlannerLoadContext,
		TaskName:          StepPlannerLoadContext,
		TaskRunExternalID: "plan-step-1",
		WorkflowRunID:     "wf-plan-1",
		Payload:           `{"deploy_env":"prod","input":{"trigger":"goal.updated"}}`,
	})
	ev1 := eng.WaitStepEvent(t, "plan-step-1", hatchettest.StepEventCompleted)

	var snapObj any
	if err := json.Unmarshal([]byte(ev1.Payload), &snapObj); err != nil {
		t.Fatalf("decode step 1 output: %v", err)
	}
	step2Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]any{StepPlannerLoadContext: snapObj},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionPlannerPlanSlices,
		TaskName:          StepPlannerPlanSlices,
		TaskRunExternalID: "plan-step-2",
		WorkflowRunID:     "wf-plan-1",
		Payload:           string(step2Payload),
	})
	ev2 := eng.WaitStepEvent(t, "plan-step-2", hatchettest.StepEventCompleted)

	var planObj any
	if err := json.Unmarshal([]byte(ev2.Payload), &planObj); err != nil {
		t.Fatalf("decode step 2 output: %v", err)
	}
	step3Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents": map[string]any{
			StepPlannerLoadContext: snapObj,
			StepPlannerPlanSlices:  planObj,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionPlannerDispatch,
		TaskName:          StepPlannerDispatch,
		TaskRunExternalID: "plan-step-3",
		WorkflowRunID:     "wf-plan-1",
		Payload:           string(step3Payload),
	})
	ev3 := eng.WaitStepEvent(t, "plan-step-3", hatchettest.StepEventCompleted)

	var plannerReport PlannerReport
	if err := json.Unmarshal([]byte(ev3.Payload), &plannerReport); err != nil {
		t.Fatalf("decode planner report: %v", err)
	}
	if len(plannerReport.Spawned) != 2 {
		t.Fatalf("expected 2 spawned child workstreams, got %+v", plannerReport.Spawned)
	}
	if len(plannerReport.ArchBoundaryProposals) != 1 || plannerReport.InboxReceipt == nil || plannerReport.InboxReceipt.Accepted != 1 {
		t.Fatalf("expected 1 batched arch-boundary proposal, got %+v", plannerReport)
	}

	if got := len(eng.TriggeredWorkflows()); got != 2 {
		t.Fatalf("expected 2 Hatchet TriggerWorkflow calls, got %d", got)
	}
	pushed := eng.PushedEvents()
	if len(pushed) != 1 || pushed[0].Key != "operator.inbox.proposal_batch" {
		t.Fatalf("expected 1 operator inbox event push, got %+v", pushed)
	}

	// 2. Execute spec-steward 3-step DAG over the real Hatchet worker reacting
	// to pr.merged.
	specIn, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"input": SpecStewardInput{
			Trigger: TriggerPRMerged,
			MergedPR: &MergedPR{
				Repository: "ortusnova/agentic-orchestration",
				Number:     301,
				MergeSHA:   "deadbeef1234",
				ChangeID:   "active-change",
				StoryID:    "active-change--story-1",
				Verified:   true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionSpecInspectStore,
		TaskName:          StepSpecInspectStore,
		TaskRunExternalID: "spec-step-1",
		WorkflowRunID:     "wf-spec-1",
		Payload:           string(specIn),
	})
	sev1 := eng.WaitStepEvent(t, "spec-step-1", hatchettest.StepEventCompleted)

	var specSnapObj any
	if err := json.Unmarshal([]byte(sev1.Payload), &specSnapObj); err != nil {
		t.Fatal(err)
	}
	specStep2Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]any{StepSpecInspectStore: specSnapObj},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionSpecComputeHygiene,
		TaskName:          StepSpecComputeHygiene,
		TaskRunExternalID: "spec-step-2",
		WorkflowRunID:     "wf-spec-1",
		Payload:           string(specStep2Payload),
	})
	sev2 := eng.WaitStepEvent(t, "spec-step-2", hatchettest.StepEventCompleted)

	var specPlanObj any
	if err := json.Unmarshal([]byte(sev2.Payload), &specPlanObj); err != nil {
		t.Fatal(err)
	}
	specStep3Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents": map[string]any{
			StepSpecInspectStore:   specSnapObj,
			StepSpecComputeHygiene: specPlanObj,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionSpecOpenHygienePR,
		TaskName:          StepSpecOpenHygienePR,
		TaskRunExternalID: "spec-step-3",
		WorkflowRunID:     "wf-spec-1",
		Payload:           string(specStep3Payload),
	})
	sev3 := eng.WaitStepEvent(t, "spec-step-3", hatchettest.StepEventCompleted)

	var specReport SpecStewardReport
	if err := json.Unmarshal([]byte(sev3.Payload), &specReport); err != nil {
		t.Fatalf("decode spec report: %v", err)
	}
	if !specReport.PROpened || specReport.PR == nil {
		t.Fatalf("expected spec-steward to open hygiene PR: %+v", specReport)
	}
	if len(specReport.TickedTasks) != 1 || specReport.Triage.SupersededCount != 1 {
		t.Fatalf("unexpected spec-steward output: %+v", specReport)
	}
	assertZeroProtectedDiff(t, repoDir, specReport.PR.Branch, decHash, keysHash)

	// 2b. Hatchet CronTriggers deliver V1StepRunData wrapping CronInput without a top-level deploy_env.
	// Both planner-steward and spec-steward must accept their CronInput without deploy_env refusal.
	pCronDef := PlannerWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"})
	sCronDef := SpecWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"})
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionPlannerLoadContext,
		TaskName:          StepPlannerLoadContext,
		TaskRunExternalID: "plan-cron-1",
		WorkflowRunID:     "wf-plan-cron",
		Payload:           `{"input":` + cronInputStr(pCronDef.CronInput) + `,"parents":{}}`,
	})
	_ = eng.WaitStepEvent(t, "plan-cron-1", hatchettest.StepEventCompleted)
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionSpecInspectStore,
		TaskName:          StepSpecInspectStore,
		TaskRunExternalID: "spec-cron-1",
		WorkflowRunID:     "wf-spec-cron",
		Payload:           `{"input":` + cronInputStr(sCronDef.CronInput) + `,"parents":{}}`,
	})
	_ = eng.WaitStepEvent(t, "spec-cron-1", hatchettest.StepEventCompleted)

	// 3. Invalid goals.yaml must report FAILED with should_not_retry = true.
	if err := os.WriteFile(filepath.Join(repoDir, "goals.yaml"), []byte("schema_version: 99\nnode: bad\ngoals: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	eng.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionPlannerRun,
		TaskName:          StepPlannerRun,
		TaskRunExternalID: "plan-bad-goals",
		WorkflowRunID:     "wf-plan-bad",
		Payload:           `{"deploy_env":"prod","input":{"trigger":"schedule"}}`,
	})
	failEv := eng.WaitStepEvent(t, "plan-bad-goals", hatchettest.StepEventFailed)
	if !failEv.ShouldNotRetry {
		t.Fatalf("invalid goals.yaml must not be retried: %+v", failEv)
	}
}

func TestStewardWorkflowDefinitionsRequireOpenPressureGate(t *testing.T) {
	t.Parallel()
	for _, def := range []hatchet.WorkflowSpec{
		PlannerWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"}),
		SpecWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"}),
	} {
		for _, task := range def.Tasks {
			lbl, ok := task.WorkerLabels["pressure_gate_open"]
			if !ok || lbl.StringVal() != "true" || !lbl.Required {
				t.Fatalf("%s/%s must require pressure_gate_open=true, got %+v", def.Name, task.ReadableID, lbl)
			}
			envLbl, ok := task.WorkerLabels["deploy_env"]
			if !ok || envLbl.StringVal() != "prod" || !envLbl.Required {
				t.Fatalf("%s/%s must require deploy_env=prod, got %+v", def.Name, task.ReadableID, envLbl)
			}
		}
	}
}

func TestHTTPPlanningStorePropagatesTenantHeader(t *testing.T) {
	t.Parallel()
	var gotTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTenant = r.Header.Get(cp.HeaderTenantID)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"goals_yaml":"schema_version: 1\nnode: test\ngoals: []\n","changes":[]}`))
	}))
	defer srv.Close()

	store := &HTTPPlanningStore{BaseURL: srv.URL, Token: secret.New("tok-1"), HTTP: srv.Client()}
	ctx := cp.WithTenantID(context.Background(), "tenant-alpha")
	if _, err := store.ReadGoals(ctx); err != nil {
		t.Fatalf("ReadGoals: %v", err)
	}
	if gotTenant != "tenant-alpha" {
		t.Fatalf("X-Tenant-ID = %q, want %q", gotTenant, "tenant-alpha")
	}
}

func TestStewardWorkflowDefinitionsIncludeTenantIDInCronInput(t *testing.T) {
	t.Parallel()
	opts := WorkflowOptions{DeployEnv: "prod", TenantID: "default"}
	for _, def := range []hatchet.WorkflowSpec{
		PlannerWorkflowDefinition(opts),
		SpecWorkflowDefinition(opts),
	} {
		if def.CronInput == nil {
			t.Fatalf("%s: CronInput is nil", def.Name)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(*def.CronInput), &payload); err != nil {
			t.Fatalf("%s: unmarshal CronInput: %v", def.Name, err)
		}
		if payload["tenant_id"] != "default" {
			t.Fatalf("%s: CronInput tenant_id = %v, want default", def.Name, payload["tenant_id"])
		}
		if payload["deploy_env"] != "prod" {
			t.Fatalf("%s: CronInput deploy_env = %v, want prod", def.Name, payload["deploy_env"])
		}
	}

	parsed, err := ParseWorkflowsYAML([]byte("version: v1\ndeploy_env: prod\ntenant_id: tenant-acme\nhatchet:\n  url: http://hatchet:7070\n  token_file: /tmp/tok\n"))
	if err != nil {
		t.Fatalf("ParseWorkflowsYAML: %v", err)
	}
	if parsed.TenantID != "tenant-acme" {
		t.Fatalf("parsed.TenantID = %q, want tenant-acme", parsed.TenantID)
	}
}
