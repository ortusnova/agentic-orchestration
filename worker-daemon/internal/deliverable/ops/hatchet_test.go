package ops

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"google.golang.org/grpc"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

type mockAdminService struct {
	v1.AdminServiceClient
	workflows []*v1.CreateWorkflowVersionRequest
}

func (m *mockAdminService) PutWorkflow(_ context.Context, in *v1.CreateWorkflowVersionRequest, _ ...grpc.CallOption) (*v1.CreateWorkflowVersionResponse, error) {
	m.workflows = append(m.workflows, in)
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + in.GetName()}, nil
}

func TestHatchetWorkflowDefinitionsAndRegistration(t *testing.T) {
	admin := &mockAdminService{}
	if err := RegisterWorkflows(context.Background(), admin); err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if len(admin.workflows) != 2 {
		t.Fatalf("registered workflows = %d, want 2", len(admin.workflows))
	}

	triage := admin.workflows[0]
	if triage.GetName() != WorkflowTriage {
		t.Fatalf("first workflow = %q, want %q", triage.GetName(), WorkflowTriage)
	}
	if !slices.Equal(triage.GetEventTriggers(), []string{EventAlertFired, EventCIFailed}) {
		t.Fatalf("ops-triage triggers = %v, want [%s %s]", triage.GetEventTriggers(), EventAlertFired, EventCIFailed)
	}
	if len(triage.GetConcurrencyArr()) != 1 || triage.GetConcurrencyArr()[0].GetExpression() != "input.incident_fingerprint" {
		t.Fatalf("ops-triage must deduplicate concurrency by incident_fingerprint: %+v", triage.GetConcurrencyArr())
	}
	if len(triage.GetTasks()) != 4 || !triage.GetTasks()[2].GetIsDurable() {
		t.Fatalf("ops-triage must have 4 lifecycle tasks with durable verify_gate: %+v", triage.GetTasks())
	}

	repair := admin.workflows[1]
	if repair.GetName() != WorkflowRepair {
		t.Fatalf("second workflow = %q, want %q", repair.GetName(), WorkflowRepair)
	}
	if !slices.Equal(repair.GetEventTriggers(), []string{EventRepairRequested}) {
		t.Fatalf("ops-repair triggers = %v, want [%s]", repair.GetEventTriggers(), EventRepairRequested)
	}
	if len(repair.GetTasks()) != 4 || !repair.GetTasks()[2].GetIsDurable() {
		t.Fatalf("ops-repair must have 4 lifecycle tasks with durable verify_gate: %+v", repair.GetTasks())
	}
}

func TestHatchetStepsExecuteTriageAndRepairAlongsideEngineering(t *testing.T) {
	oo, cl := sampleObservabilityEvidence()
	spawner := &mockSpawner{}
	scm := &mockSCM{}
	inbox := &mockInbox{}
	repairExec := &mockRepairExecutor{
		out: RepairOutput{
			SessionID:    "acp-repair-hatchet-1",
			HeadSHA:      "cafebabe12345678",
			Branch:       "ops-repair/inc-hatchet-1",
			ChangedPaths: []string{"worker-daemon/internal/flows/forward.go"},
			DiffSummary:  "Patched nil header map",
			Plan: RemediationPlan{
				Summary:         "Fix nil header map",
				ActionKind:      ActionCodeFix,
				Repository:      "ortusnova/agentic-orchestration",
				BaseBranch:      "main",
				TargetPaths:     []string{"worker-daemon/internal/flows/forward.go"},
				VerificationEnv: "dev",
				EnvMode:         "vm",
			},
		},
	}
	verifier := &mockDevVerifier{
		res: VerificationResult{Passed: true, Environment: "dev", EnvMode: "vm", Summary: "passed"},
	}

	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(&engineering.Adapter{}); err != nil {
		t.Fatal(err)
	}
	if err := deliverables.Register(&Adapter{
		OpenObserve: oo,
		Cluster:     cl,
		Policy:      DefaultPolicyEvaluator(),
		Spawner:     spawner,
		Repair:      repairExec,
		Verifier:    verifier,
		SCM:         scm,
		Inbox:       inbox,
	}); err != nil {
		t.Fatal(err)
	}

	engSteps, err := hatchet.EngineerSteps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	opsSteps, err := Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}

	stepReg := hatchet.NewRegistry()
	if err := stepReg.Register(engSteps...); err != nil {
		t.Fatalf("register engineering steps: %v", err)
	}
	if err := stepReg.Register(opsSteps...); err != nil {
		t.Fatalf("register ops steps alongside engineering: %v", err)
	}

	ctx := context.Background()

	// 1. Run ops-triage through the registered Hatchet steps (with workflow omitted in payload to verify automatic ops-triage injection).
	triageInput := map[string]any{
		"event_kind": EventAlertFired,
		"repository": "ortusnova/agentic-orchestration",
		"alert": map[string]any{
			"alert_name": "WorkerFlowProxy5xx",
			"service":    "worker-daemon",
			"namespace":  "factory",
			"summary":    "5xx spike",
		},
	}
	baseIn := hatchet.StepInput{
		WorkerID:      "taichi-prod",
		WorkflowRunID: "wf-run-triage-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-hatchet-triage", DeployEnv: "prod"},
		Payload:       map[string]any{"input": triageInput},
		Parents:       map[string]any{},
	}

	runStep := func(action string, in hatchet.StepInput) any {
		t.Helper()
		st, ok := stepReg.Get(action)
		if !ok {
			t.Fatalf("missing step %q", action)
		}
		out, serr := st.Run(ctx, in)
		if serr != nil {
			t.Fatalf("step %s failed: %v", action, serr)
		}
		return out
	}

	wsOut := runStep(hatchet.Action(WorkflowTriage, deliverable.StepPrepareWorkspace), baseIn)
	baseIn.Parents[deliverable.StepPrepareWorkspace] = toGenericMap(t, wsOut)
	sessOut := runStep(hatchet.Action(WorkflowTriage, deliverable.StepExecuteSession), baseIn)
	baseIn.Parents[deliverable.StepExecuteSession] = toGenericMap(t, sessOut)
	gateOut := runStep(hatchet.Action(WorkflowTriage, deliverable.StepVerifyGate), baseIn)
	baseIn.Parents[deliverable.StepVerifyGate] = toGenericMap(t, gateOut)
	shipOut := runStep(hatchet.Action(WorkflowTriage, deliverable.StepShipDeliverable), baseIn)

	shipMap := toGenericMap(t, shipOut)
	if shipMap["shipped"] != true || len(spawner.reqs) != 1 {
		t.Fatalf("expected ops-triage Hatchet flow to spawn repair: ship=%+v spawns=%d", shipMap, len(spawner.reqs))
	}

	// 2. Run ops-repair through the registered Hatchet steps using the spawned request.
	spawned := spawner.reqs[0]
	repairPayload := map[string]any{
		"incident_fingerprint": spawned.IncidentFingerprint,
		"repository":           spawned.Repository,
		"base_branch":          spawned.BaseBranch,
		"branch":               spawned.Branch,
		"target_paths":         spawned.TargetPaths,
		"verification_env":     spawned.VerificationEnv,
		"env_mode":             spawned.EnvMode,
		"incident_brief":       spawned.Brief,
	}
	repairIn := hatchet.StepInput{
		WorkerID:      "taichi-dev",
		WorkflowRunID: "wf-run-repair-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-hatchet-repair", DeployEnv: "dev"},
		Payload:       map[string]any{"input": repairPayload},
		Parents:       map[string]any{},
	}

	rWS := runStep(hatchet.Action(WorkflowRepair, deliverable.StepPrepareWorkspace), repairIn)
	repairIn.Parents[deliverable.StepPrepareWorkspace] = toGenericMap(t, rWS)
	rSess := runStep(hatchet.Action(WorkflowRepair, deliverable.StepExecuteSession), repairIn)
	repairIn.Parents[deliverable.StepExecuteSession] = toGenericMap(t, rSess)
	rGate := runStep(hatchet.Action(WorkflowRepair, deliverable.StepVerifyGate), repairIn)
	repairIn.Parents[deliverable.StepVerifyGate] = toGenericMap(t, rGate)
	rShip := runStep(hatchet.Action(WorkflowRepair, deliverable.StepShipDeliverable), repairIn)

	rShipMap := toGenericMap(t, rShip)
	if rShipMap["shipped"] != true || len(scm.reqs) != 1 {
		t.Fatalf("expected ops-repair Hatchet flow to draft PR: ship=%+v prs=%d", rShipMap, len(scm.reqs))
	}
}

func toGenericMap(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}
