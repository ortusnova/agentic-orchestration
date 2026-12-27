package ops

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet/hatchettest"
)

func TestHatchetWorkflowDefinitionsAndRegistration(t *testing.T) {
	admin := &hatchettest.FakeRegistrar{}
	if err := RegisterWorkflows(context.Background(), admin); err != nil {
		t.Fatalf("RegisterWorkflows failed: %v", err)
	}
	if len(admin.Workflows) != 2 {
		t.Fatalf("registered workflows = %d, want 2", len(admin.Workflows))
	}

	triage := admin.Workflows[0]
	if triage.Name != WorkflowTriage {
		t.Fatalf("first workflow = %q, want %q", triage.Name, WorkflowTriage)
	}
	if !slices.Equal(triage.EventTriggers, []string{EventAlertFired, EventCIFailed}) {
		t.Fatalf("ops-triage triggers = %v, want [%s %s]", triage.EventTriggers, EventAlertFired, EventCIFailed)
	}
	if len(triage.Concurrency) != 1 || triage.Concurrency[0].Expression != "input.incident_fingerprint" {
		t.Fatalf("ops-triage must deduplicate concurrency by incident_fingerprint: %+v", triage.Concurrency)
	}
	if len(triage.Tasks) != 4 || !triage.Tasks[2].IsDurable {
		t.Fatalf("ops-triage must have 4 lifecycle tasks with durable verify_gate: %+v", triage.Tasks)
	}
	if !slices.Equal(triage.Tasks[2].Parents, []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession}) {
		t.Fatalf("ops-triage verify_gate parents = %v, want [prepare_workspace execute_session]", triage.Tasks[2].Parents)
	}
	if !slices.Equal(triage.Tasks[3].Parents, []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate}) {
		t.Fatalf("ops-triage ship_deliverable parents = %v, want [prepare_workspace execute_session verify_gate]", triage.Tasks[3].Parents)
	}

	repair := admin.Workflows[1]
	if repair.Name != WorkflowRepair {
		t.Fatalf("second workflow = %q, want %q", repair.Name, WorkflowRepair)
	}
	if !slices.Equal(repair.EventTriggers, []string{EventRepairRequested}) {
		t.Fatalf("ops-repair triggers = %v, want [%s]", repair.EventTriggers, EventRepairRequested)
	}
	if len(repair.Tasks) != 4 || !repair.Tasks[2].IsDurable {
		t.Fatalf("ops-repair must have 4 lifecycle tasks with durable verify_gate: %+v", repair.Tasks)
	}
	if !slices.Equal(repair.Tasks[2].Parents, []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession}) {
		t.Fatalf("ops-repair verify_gate parents = %v, want [prepare_workspace execute_session]", repair.Tasks[2].Parents)
	}
	if !slices.Equal(repair.Tasks[3].Parents, []string{deliverable.StepPrepareWorkspace, deliverable.StepExecuteSession, deliverable.StepVerifyGate}) {
		t.Fatalf("ops-repair ship_deliverable parents = %v, want [prepare_workspace execute_session verify_gate]", repair.Tasks[3].Parents)
	}
}

func TestHatchetStepsEnforceWorkflowIsolationAndHumanWait(t *testing.T) {
	deliverables := deliverable.NewRegistry()
	inbox := &mockInbox{}
	oo, cl := sampleObservabilityEvidence()
	if err := deliverables.Register(&Adapter{
		OpenObserve: oo,
		Cluster:     cl,
		Policy:      DefaultPolicyEvaluator(),
		Inbox:       inbox,
	}); err != nil {
		t.Fatal(err)
	}
	opsSteps, err := Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	stepReg := hatchet.NewRegistry()
	if err := stepReg.Register(opsSteps...); err != nil {
		t.Fatal(err)
	}

	// Crafted ops-repair payload sent to read-only ops-triage step must be rejected.
	triagePrepare, ok := stepReg.Get(hatchet.Action(WorkflowTriage, deliverable.StepPrepareWorkspace))
	if !ok {
		t.Fatal("missing ops-triage:prepare_workspace step")
	}
	_, err = triagePrepare.Run(context.Background(), hatchet.StepInput{
		WorkerID:      "worker-gpu-1-prod",
		WorkflowRunID: "run-spoof-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-spoof-1", DeployEnv: "prod"},
		Payload: map[string]any{
			"input": map[string]any{
				"workflow":   WorkflowRepair,
				"repository": "ortusnova/agentic-orchestration",
			},
		},
	})
	if !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("workflow spoofing on ops-triage step must return ErrNotAuthorized, got %v", err)
	}

	// Protected-path ops-repair preflight through Hatchet step pauses on ErrHumanWait (non-retryable).
	repairPrepare, ok := stepReg.Get(hatchet.Action(WorkflowRepair, deliverable.StepPrepareWorkspace))
	if !ok {
		t.Fatal("missing ops-repair:prepare_workspace step")
	}
	_, err = repairPrepare.Run(context.Background(), hatchet.StepInput{
		WorkerID:      "worker-gpu-1-dev",
		WorkflowRunID: "run-prot-1",
		Requirements:  hatchet.StepRequirements{WorkstreamID: "ws-prot-1", DeployEnv: "dev"},
		Payload: map[string]any{
			"input": map[string]any{
				"repository":       "ortusnova/agentic-orchestration",
				"target_paths":     []string{"deploy/environments/prod.yml"},
				"verification_env": "dev",
				"env_mode":         "vm",
			},
		},
	})
	if !errors.Is(err, deliverable.ErrHumanWait) {
		t.Fatalf("protected path on ops-repair:prepare_workspace must return ErrHumanWait, got %v", err)
	}
	if kind := hatchet.Classify(err); kind != hatchet.ErrorKindHumanWait || !hatchet.ShouldNotRetry(kind) {
		t.Fatalf("hatchet classification = %q (shouldNotRetry=%t), want human_wait/true", kind, hatchet.ShouldNotRetry(kind))
	}
	if len(inbox.items) != 1 || inbox.items[0].EscalationKind != EscalationProtectedPaths {
		t.Fatalf("expected protected_paths inbox escalation, got %+v", inbox.items)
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

	engSteps, err := engineering.Steps(deliverables)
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
		WorkerID:      "worker-gpu-1-prod",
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
		WorkerID:      "worker-gpu-1-dev",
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

func TestParseSpec_IntakeOpenObserveEnvelope(t *testing.T) {
	raw := json.RawMessage(`{
		"event_id": "evt-abc123",
		"event_kind": "alert.fired",
		"source": "openobserve",
		"fingerprint": "fd364336263e100eac78a93b",
		"incident_fingerprint": "fd364336263e100eac78a93b",
		"trigger": "alert",
		"occurred_at": "2026-12-13T07:00:04Z",
		"correlation": {
			"alert_name": "homelab-pod-crashloop-oomkilled",
			"correlation_id": "corr-123",
			"deploy_env": "prod",
			"fingerprint": "fd364336263e100eac78a93b"
		},
		"payload": {
			"alert_name": "homelab-pod-crashloop-oomkilled",
			"severity": "warning",
			"stream": "default",
			"summary": "Pod OOMKilled in homelab",
			"labels": {
				"alertname": "homelab-pod-crashloop-oomkilled",
				"k8s_namespace_name": "homelab"
			}
		}
	}`)
	spec, err := parseSpec(raw)
	if err != nil {
		t.Fatalf("parseSpec: %v", err)
	}
	if spec.Workflow != WorkflowTriage {
		t.Fatalf("workflow = %q, want %q", spec.Workflow, WorkflowTriage)
	}
	if spec.EventKind != EventAlertFired {
		t.Fatalf("event_kind = %q, want %q", spec.EventKind, EventAlertFired)
	}
	if spec.IncidentFingerprint != "fd364336263e100eac78a93b" {
		t.Fatalf("incident_fingerprint = %q, want fd364336263e100eac78a93b", spec.IncidentFingerprint)
	}
	if spec.Alert == nil {
		t.Fatal("expected Alert to be populated from intake payload")
	}
	if spec.Alert.AlertName != "homelab-pod-crashloop-oomkilled" {
		t.Fatalf("alert_name = %q, want homelab-pod-crashloop-oomkilled", spec.Alert.AlertName)
	}
	if spec.Alert.Namespace != "homelab" {
		t.Fatalf("namespace = %q, want homelab", spec.Alert.Namespace)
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

func TestOpsWorkflowDefinitionsRequireOpenPressureGateAndPrepareRetries(t *testing.T) {
	t.Parallel()
	for _, def := range []struct {
		name string
		spec hatchet.WorkflowSpec
	}{
		{WorkflowTriage, TriageWorkflowDefinition()},
		{WorkflowRepair, RepairWorkflowDefinition()},
	} {
		for _, task := range def.spec.Tasks {
			lbl, ok := task.WorkerLabels["pressure_gate_open"]
			if !ok || lbl.StringVal() != "true" || !lbl.Required {
				t.Fatalf("%s/%s must require pressure_gate_open=true, got %+v", def.name, task.ReadableID, lbl)
			}
			if task.ReadableID == deliverable.StepPrepareWorkspace && task.Retries < 2 {
				t.Fatalf("%s/%s retries = %d, want >= 2", def.name, task.ReadableID, task.Retries)
			}
		}
	}
}
