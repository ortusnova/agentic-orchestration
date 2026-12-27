package steward

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	workflows "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/workflows/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

type stewardTestEngine struct {
	dispatcher.UnimplementedDispatcherServer
	events.UnimplementedEventsServiceServer

	mu         sync.Mutex
	addr       string
	server     *grpc.Server
	queue      chan *dispatcher.AssignedAction
	events     []*dispatcher.StepActionEvent
	registered []*v1.CreateWorkflowVersionRequest
	triggered  []*v1.TriggerWorkflowRequest
	pushed     []*events.PushEventRequest
}

type stewardWorkflowServer struct {
	workflows.UnimplementedWorkflowServiceServer
	eng *stewardTestEngine
}

func (s stewardWorkflowServer) TriggerWorkflow(_ context.Context, req *v1.TriggerWorkflowRequest) (*workflows.TriggerWorkflowResponse, error) {
	s.eng.mu.Lock()
	s.eng.triggered = append(s.eng.triggered, req)
	id := fmt.Sprintf("run-%s-%d", req.GetName(), len(s.eng.triggered))
	s.eng.mu.Unlock()
	return &workflows.TriggerWorkflowResponse{WorkflowRunId: id}, nil
}

type stewardAdminServer struct {
	v1.UnimplementedAdminServiceServer
	eng *stewardTestEngine
}

func (s stewardAdminServer) PutWorkflow(_ context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	s.eng.mu.Lock()
	s.eng.registered = append(s.eng.registered, req)
	s.eng.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{Id: "ver-" + req.GetName(), WorkflowId: "wf-" + req.GetName()}, nil
}

func startStewardTestEngine(t *testing.T) *stewardTestEngine {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &stewardTestEngine{
		addr:   lis.Addr().String(),
		server: grpc.NewServer(),
		queue:  make(chan *dispatcher.AssignedAction, 32),
	}
	dispatcher.RegisterDispatcherServer(e.server, e)
	workflows.RegisterWorkflowServiceServer(e.server, stewardWorkflowServer{eng: e})
	events.RegisterEventsServiceServer(e.server, e)
	v1.RegisterAdminServiceServer(e.server, stewardAdminServer{eng: e})
	go func() { _ = e.server.Serve(lis) }()
	t.Cleanup(func() {
		e.server.GracefulStop()
		_ = lis.Close()
	})
	return e
}

func (e *stewardTestEngine) Register(_ context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	return &dispatcher.WorkerRegisterResponse{
		TenantId:   "tenant-prod",
		WorkerId:   "worker-steward-test",
		WorkerName: req.GetWorkerName(),
	}, nil
}

func (e *stewardTestEngine) ListenV2(_ *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case a := <-e.queue:
			if err := stream.Send(a); err != nil {
				return err
			}
		}
	}
}

func (e *stewardTestEngine) Heartbeat(context.Context, *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	return &dispatcher.HeartbeatResponse{}, nil
}

func (e *stewardTestEngine) Unsubscribe(_ context.Context, req *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	return &dispatcher.WorkerUnsubscribeResponse{TenantId: "tenant-prod", WorkerId: req.GetWorkerId()}, nil
}

func (e *stewardTestEngine) SendStepActionEvent(_ context.Context, ev *dispatcher.StepActionEvent) (*dispatcher.ActionEventResponse, error) {
	e.mu.Lock()
	e.events = append(e.events, ev)
	e.mu.Unlock()
	return &dispatcher.ActionEventResponse{TenantId: "tenant-prod", WorkerId: ev.GetWorkerId()}, nil
}

func (e *stewardTestEngine) Push(_ context.Context, req *events.PushEventRequest) (*events.Event, error) {
	e.mu.Lock()
	e.pushed = append(e.pushed, req)
	e.mu.Unlock()
	return &events.Event{Key: req.GetKey(), Payload: req.GetPayload()}, nil
}

func (e *stewardTestEngine) waitEvent(t *testing.T, taskRunID string, typ dispatcher.StepActionEventType) *dispatcher.StepActionEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		for _, ev := range e.events {
			if ev.GetTaskRunExternalId() == taskRunID && ev.GetEventType() == typ {
				e.mu.Unlock()
				return ev
			}
		}
		e.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for event %s on task_run %s", typ, taskRunID)
	return nil
}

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

func TestWorkflowDefinitionsMetadata(t *testing.T) {
	opts := WorkflowOptions{DeployEnv: "prod"}
	pDef := PlannerWorkflowDefinition(opts)
	if pDef.GetName() != WorkflowPlannerSteward {
		t.Fatalf("planner workflow name = %q", pDef.GetName())
	}
	if !slices.Equal(pDef.GetEventTriggers(), []string{EventGoalUpdated, EventMilestoneCompleted}) {
		t.Fatalf("planner event triggers = %v", pDef.GetEventTriggers())
	}
	if len(pDef.GetCronTriggers()) != 1 || pDef.GetCronTriggers()[0] != DefaultPlannerCron {
		t.Fatalf("planner cron triggers = %v", pDef.GetCronTriggers())
	}
	var pCron map[string]string
	if err := json.Unmarshal([]byte(pDef.GetCronInput()), &pCron); err != nil || pCron["deploy_env"] != "prod" || pCron["trigger"] != "schedule" {
		t.Fatalf("planner cron input = %q (%v), want deploy_env=prod trigger=schedule", pDef.GetCronInput(), err)
	}
	if len(pDef.GetTasks()) != 3 {
		t.Fatalf("planner tasks = %d, want 3", len(pDef.GetTasks()))
	}
	if !slices.Equal(pDef.GetTasks()[2].GetParents(), []string{StepPlannerLoadContext, StepPlannerPlanSlices}) {
		t.Fatalf("planner dispatch parents = %v", pDef.GetTasks()[2].GetParents())
	}

	sDef := SpecWorkflowDefinition(opts)
	if sDef.GetName() != WorkflowSpecSteward {
		t.Fatalf("spec workflow name = %q", sDef.GetName())
	}
	if !slices.Equal(sDef.GetEventTriggers(), []string{EventPRMerged, EventReleasePromoted}) {
		t.Fatalf("spec event triggers = %v", sDef.GetEventTriggers())
	}
	if len(sDef.GetCronTriggers()) != 1 || sDef.GetCronTriggers()[0] != DefaultSpecCron {
		t.Fatalf("spec cron triggers = %v", sDef.GetCronTriggers())
	}
	var sCron map[string]string
	if err := json.Unmarshal([]byte(sDef.GetCronInput()), &sCron); err != nil || sCron["deploy_env"] != "prod" || sCron["trigger"] != "schedule" {
		t.Fatalf("spec cron input = %q (%v), want deploy_env=prod trigger=schedule", sDef.GetCronInput(), err)
	}
	if len(sDef.GetTasks()) != 3 {
		t.Fatalf("spec tasks = %d, want 3", len(sDef.GetTasks()))
	}
	if !slices.Equal(sDef.GetTasks()[2].GetParents(), []string{StepSpecInspectStore, StepSpecComputeHygiene}) {
		t.Fatalf("spec open_hygiene_pr parents = %v", sDef.GetTasks()[2].GetParents())
	}
}

func TestHatchetPlannerAndSpecStewardWorkflowsEndToEnd(t *testing.T) {
	eng := startStewardTestEngine(t)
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

	// Build a standalone gRPC client connection to our test engine for
	// HatchetWorkstreamSpawner and EventOperatorInbox.
	svcConn, err := grpc.NewClient(eng.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svcConn.Close() })
	services := hatchet.FromConn(svcConn)

	// Register both workflows via v1.AdminService.PutWorkflow.
	if err := RegisterWorkflows(context.Background(), services, WorkflowOptions{DeployEnv: "prod"}); err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	eng.mu.Lock()
	if len(eng.registered) != 2 {
		eng.mu.Unlock()
		t.Fatalf("expected 2 PutWorkflow registrations, got %d", len(eng.registered))
	}
	eng.mu.Unlock()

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
				URL:       "http://" + eng.addr,
				TokenFile: tokFile,
				TenantID:  "tenant-prod",
			},
		},
		Registry:    reg,
		Probe:       staticHostProbe{},
		Log:         discardSlog(),
		DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
		Dial: func(_ string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			return grpc.NewClient(eng.addr, opts...)
		},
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
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionPlannerLoadContext,
		TaskName:          StepPlannerLoadContext,
		TaskRunExternalId: "plan-step-1",
		WorkflowRunId:     "wf-plan-1",
		ActionPayload:     `{"deploy_env":"prod","input":{"trigger":"goal.updated"}}`,
	}
	ev1 := eng.waitEvent(t, "plan-step-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var snapObj any
	if err := json.Unmarshal([]byte(ev1.GetEventPayload()), &snapObj); err != nil {
		t.Fatalf("decode step 1 output: %v", err)
	}
	step2Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]any{StepPlannerLoadContext: snapObj},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionPlannerPlanSlices,
		TaskName:          StepPlannerPlanSlices,
		TaskRunExternalId: "plan-step-2",
		WorkflowRunId:     "wf-plan-1",
		ActionPayload:     string(step2Payload),
	}
	ev2 := eng.waitEvent(t, "plan-step-2", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var planObj any
	if err := json.Unmarshal([]byte(ev2.GetEventPayload()), &planObj); err != nil {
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
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionPlannerDispatch,
		TaskName:          StepPlannerDispatch,
		TaskRunExternalId: "plan-step-3",
		WorkflowRunId:     "wf-plan-1",
		ActionPayload:     string(step3Payload),
	}
	ev3 := eng.waitEvent(t, "plan-step-3", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var plannerReport PlannerReport
	if err := json.Unmarshal([]byte(ev3.GetEventPayload()), &plannerReport); err != nil {
		t.Fatalf("decode planner report: %v", err)
	}
	if len(plannerReport.Spawned) != 2 {
		t.Fatalf("expected 2 spawned child workstreams, got %+v", plannerReport.Spawned)
	}
	if len(plannerReport.ArchBoundaryProposals) != 1 || plannerReport.InboxReceipt == nil || plannerReport.InboxReceipt.Accepted != 1 {
		t.Fatalf("expected 1 batched arch-boundary proposal, got %+v", plannerReport)
	}

	eng.mu.Lock()
	if len(eng.triggered) != 2 {
		eng.mu.Unlock()
		t.Fatalf("expected 2 Hatchet TriggerWorkflow calls, got %d", len(eng.triggered))
	}
	if len(eng.pushed) != 1 || eng.pushed[0].GetKey() != "operator.inbox.proposal_batch" {
		eng.mu.Unlock()
		t.Fatalf("expected 1 operator inbox event push, got %+v", eng.pushed)
	}
	eng.mu.Unlock()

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
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionSpecInspectStore,
		TaskName:          StepSpecInspectStore,
		TaskRunExternalId: "spec-step-1",
		WorkflowRunId:     "wf-spec-1",
		ActionPayload:     string(specIn),
	}
	sev1 := eng.waitEvent(t, "spec-step-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var specSnapObj any
	if err := json.Unmarshal([]byte(sev1.GetEventPayload()), &specSnapObj); err != nil {
		t.Fatal(err)
	}
	specStep2Payload, err := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]any{StepSpecInspectStore: specSnapObj},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionSpecComputeHygiene,
		TaskName:          StepSpecComputeHygiene,
		TaskRunExternalId: "spec-step-2",
		WorkflowRunId:     "wf-spec-1",
		ActionPayload:     string(specStep2Payload),
	}
	sev2 := eng.waitEvent(t, "spec-step-2", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var specPlanObj any
	if err := json.Unmarshal([]byte(sev2.GetEventPayload()), &specPlanObj); err != nil {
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
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionSpecOpenHygienePR,
		TaskName:          StepSpecOpenHygienePR,
		TaskRunExternalId: "spec-step-3",
		WorkflowRunId:     "wf-spec-1",
		ActionPayload:     string(specStep3Payload),
	}
	sev3 := eng.waitEvent(t, "spec-step-3", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	var specReport SpecStewardReport
	if err := json.Unmarshal([]byte(sev3.GetEventPayload()), &specReport); err != nil {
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
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionPlannerLoadContext,
		TaskName:          StepPlannerLoadContext,
		TaskRunExternalId: "plan-cron-1",
		WorkflowRunId:     "wf-plan-cron",
		ActionPayload:     `{"input":` + pCronDef.GetCronInput() + `,"parents":{}}`,
	}
	_ = eng.waitEvent(t, "plan-cron-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionSpecInspectStore,
		TaskName:          StepSpecInspectStore,
		TaskRunExternalId: "spec-cron-1",
		WorkflowRunId:     "wf-spec-cron",
		ActionPayload:     `{"input":` + sCronDef.GetCronInput() + `,"parents":{}}`,
	}
	_ = eng.waitEvent(t, "spec-cron-1", dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)

	// 3. Invalid goals.yaml must report FAILED with should_not_retry = true.
	if err := os.WriteFile(filepath.Join(repoDir, "goals.yaml"), []byte("schema_version: 99\nnode: bad\ngoals: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	eng.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionPlannerRun,
		TaskName:          StepPlannerRun,
		TaskRunExternalId: "plan-bad-goals",
		WorkflowRunId:     "wf-plan-bad",
		ActionPayload:     `{"deploy_env":"prod","input":{"trigger":"schedule"}}`,
	}
	failEv := eng.waitEvent(t, "plan-bad-goals", dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)
	if !failEv.GetShouldNotRetry() {
		t.Fatalf("invalid goals.yaml must not be retried: %+v", failEv)
	}
}

func TestStewardWorkflowDefinitionsRequireOpenPressureGate(t *testing.T) {
	t.Parallel()
	for _, def := range []*v1.CreateWorkflowVersionRequest{
		PlannerWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"}),
		SpecWorkflowDefinition(WorkflowOptions{DeployEnv: "prod"}),
	} {
		for _, task := range def.GetTasks() {
			lbl := task.GetWorkerLabels()["pressure_gate_open"]
			if lbl == nil || lbl.GetStrValue() != "true" || !lbl.GetRequired() {
				t.Fatalf("%s/%s must require pressure_gate_open=true, got %+v", def.GetName(), task.GetReadableId(), lbl)
			}
			envLbl := task.GetWorkerLabels()["deploy_env"]
			if envLbl == nil || envLbl.GetStrValue() != "prod" || !envLbl.GetRequired() {
				t.Fatalf("%s/%s must require deploy_env=prod, got %+v", def.GetName(), task.GetReadableId(), envLbl)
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

	store := &HTTPPlanningStore{BaseURL: srv.URL, Token: "tok-1", HTTP: srv.Client()}
	ctx := cp.WithTenantID(context.Background(), "tenant-alpha")
	if _, err := store.ReadGoals(ctx); err != nil {
		t.Fatalf("ReadGoals: %v", err)
	}
	if gotTenant != "tenant-alpha" {
		t.Fatalf("X-Tenant-ID = %q, want %q", gotTenant, "tenant-alpha")
	}
}
