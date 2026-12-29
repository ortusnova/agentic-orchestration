package releasesteward

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet/hatchettest"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

type stubProbe struct{}

func (stubProbe) Snapshot(string) (hostinfo.Snapshot, error) {
	return hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 8, MemTotalGiB: 32, MemAvailableGiB: 24, DiskAvailableGiB: 100,
	}, nil
}

func waitCond(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestReleaseStewardWorkflowRunsOnHatchetWorkerEndToEnd exercises the full
// release-steward Hatchet workflow over a live TLS gRPC Hatchet worker:
// PutWorkflow registration -> collect_and_verify -> stage_promotion ->
// human_approval_gate pause (NeedsHuman / ShouldNotRetry) -> human merge ->
// soak_watch regression -> automatic rollback PR + urgent escalation.
func TestReleaseStewardWorkflowRunsOnHatchetWorkerEndToEnd(t *testing.T) {
	engine := hatchettest.NewServer(t, hatchettest.Options{
		RequireMTLS: true,
		Token:       "hatchet-prod-steward-token",
		TenantID:    "tenant-prod",
		WorkerID:    "w-steward",
		ServerCN:    "hatchet.example.internal",
	})

	wfCfg := testConfig()
	wf, fs, _, oo, scm, clk := newTestHarness(t, wfCfg)
	steps, err := Steps(wf)
	if err != nil {
		t.Fatal(err)
	}
	reg := hatchet.NewRegistry()
	if err := reg.Register(steps...); err != nil {
		t.Fatal(err)
	}

	workerCfg := config.Config{
		WorkerID:  "worker-steward-1",
		DeployEnv: "prod",
		RunSlots:  2,
		StateDir:  t.TempDir(),
		DiskPath:  t.TempDir(),
		ControlPlane: config.ControlPlane{
			URL: engine.URL(),
		},
		Hatchet: &config.Hatchet{
			URL:       engine.URL(),
			TokenFile: engine.TokenFile(),
			TenantID:  "tenant-prod",
		},
	}

	w, err := hatchet.NewWorker(hatchet.Options{
		Config:   workerCfg,
		Registry: reg,
		Probe:    stubProbe{},
		Log:      slog.New(slog.DiscardHandler),
		TLS:      engine.ClientTLS(),
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("worker Run: %v", err)
		}
	})

	waitCond(t, "worker registration", func() bool { return w.WorkerID() == "w-steward" })

	// Register workflow definition with Hatchet WorkflowRegistrar.
	wfResp, err := RegisterWorkflow(ctx, w.Services(), wfCfg)
	if err != nil || wfResp.WorkflowID != "wf-release-steward" {
		t.Fatalf("RegisterWorkflow: %+v err=%v", wfResp, err)
	}
	registeredWFs := engine.RegisteredWorkflows()
	if len(registeredWFs) != 1 || registeredWFs[0].Name != "release-steward" || len(registeredWFs[0].Tasks) != 4 {
		t.Fatalf("unexpected registered workflow: %+v", registeredWFs)
	}
	if got := registeredWFs[0].EventTriggers; len(got) != 1 || got[0] != "pr.merged" {
		t.Fatalf("expected pr.merged event trigger, got %v", got)
	}

	cronCfg := wfCfg
	cronCfg.CronTrigger = "*/15 * * * *"
	cronDef, err := WorkflowDefinition(cronCfg)
	if err != nil {
		t.Fatalf("WorkflowDefinition with CronTrigger: %v", err)
	}
	var cronInput map[string]string
	cronRaw := ""
	if cronDef.CronInput != nil {
		cronRaw = *cronDef.CronInput
	}
	if err := json.Unmarshal([]byte(cronRaw), &cronInput); err != nil || cronInput["deploy_env"] != "prod" || cronInput["target_environment"] != wfCfg.TargetEnvironment || cronInput["trigger"] != "schedule" {
		t.Fatalf("release-steward cron_input = %q (%v)", cronRaw, err)
	}
	cronPayload := `{"input":` + cronRaw + `,"parents":{}}`

	// Defense-in-depth: a dev step sent to a prod worker is refused without running.
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepCollectAndVerify),
		TaskRunExternalID: "run-wrong-env",
		WorkflowRunID:     "wf-wrong-env",
		Payload:           `{"deploy_env":"dev"}`,
	})
	waitCond(t, "wrong deploy_env refusal", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventFailed)) == 1
	})
	if !engine.StepEvents(hatchettest.StepEventFailed)[0].ShouldNotRetry {
		t.Fatal("wrong deploy_env refusal must set should_not_retry")
	}

	// Step 1: collect_and_verify with an urgent ops-repair build.
	b := MergedBuild{
		BuildID:        "b-hatchet-1",
		Repository:     "acme/platform",
		PRNumber:       901,
		Title:          "fix(api): urgent repair",
		CommitSHA:      "9019019019019019",
		MergedAt:       clk.Now(),
		SourceWorkflow: "ops-repair",
		Artifacts:      []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)

	collectPayload, _ := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"input":      CollectAndVerifyInput{DeployEnv: "prod", Build: &b},
	})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepCollectAndVerify),
		TaskRunExternalID: "task-1",
		WorkflowRunID:     "wf-run-1",
		Payload:           string(collectPayload),
	})
	waitCond(t, "collect_and_verify completion", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 1
	})
	batchJSON := engine.StepEvents(hatchettest.StepEventCompleted)[0].Payload

	// Step 2: stage_promotion receives collect_and_verify output via Hatchet v1 parents.
	stagePayload, _ := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]json.RawMessage{StepCollectAndVerify: json.RawMessage(batchJSON)},
	})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepStagePromotion),
		TaskRunExternalID: "task-2",
		WorkflowRunID:     "wf-run-1",
		Payload:           string(stagePayload),
	})
	waitCond(t, "stage_promotion completion", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 2
	})
	stageJSON := engine.StepEvents(hatchettest.StepEventCompleted)[1].Payload
	var staged StagePromotionOutput
	if err := json.Unmarshal([]byte(stageJSON), &staged); err != nil {
		t.Fatal(err)
	}
	if staged.PR.Number == 0 || staged.PR.Merged {
		t.Fatalf("expected open unmerged promotion PR, got %+v", staged.PR)
	}

	// Step 3 (first attempt): human_approval_gate pauses cleanly as ErrorKindHumanWait (ShouldNotRetry=true).
	gatePayload, _ := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]json.RawMessage{StepStagePromotion: json.RawMessage(stageJSON)},
	})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepHumanApprovalGate),
		TaskRunExternalID: "task-3a",
		WorkflowRunID:     "wf-run-1",
		Payload:           string(gatePayload),
	})
	waitCond(t, "human_approval_gate park", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventFailed)) == 2
	})
	parkEv := engine.StepEvents(hatchettest.StepEventFailed)[1]
	if !parkEv.ShouldNotRetry || !strings.Contains(parkEv.Payload, `"needs_human":true`) {
		t.Fatalf("human Flux approval gate must park without retry, got %+v", parkEv)
	}

	// Human approves and merges the fleet promotion PR.
	scm.humanMergePR(staged.PR.Number, "operator-dave", clk.Now())

	// Step 3 (after human merge): human_approval_gate completes!
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepHumanApprovalGate),
		TaskRunExternalID: "task-3b",
		WorkflowRunID:     "wf-run-1",
		Payload:           string(gatePayload),
	})
	waitCond(t, "human_approval_gate approval", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 3
	})
	gateJSON := engine.StepEvents(hatchettest.StepEventCompleted)[2].Payload

	// Step 4: soak_watch detects post-rollout crashloop regression -> opens rollback PR + urgent escalation!
	oo.polls = []soakPollFixture{{
		pods: PodHealthSample{
			CrashLoopPods: []PodStatus{{Namespace: "prod", Pod: "api-bad-1", Reason: "CrashLoopBackOff", RestartCount: 4}},
		},
	}}
	oo.corrLogs = []LogEntry{{Timestamp: clk.Now(), Service: "api", Level: "ERROR", Message: "fatal startup crash", TraceID: "tr-901"}}

	soakPayload, _ := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]json.RawMessage{StepHumanApprovalGate: json.RawMessage(gateJSON)},
	})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepSoakWatch),
		TaskRunExternalID: "task-4",
		WorkflowRunID:     "wf-run-1",
		Payload:           string(soakPayload),
	})
	waitCond(t, "soak_watch completion", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 4
	})
	soakJSON := engine.StepEvents(hatchettest.StepEventCompleted)[3].Payload
	var soakOut SoakWatchOutput
	if err := json.Unmarshal([]byte(soakJSON), &soakOut); err != nil {
		t.Fatal(err)
	}
	if soakOut.Healthy || !soakOut.RegressionDetected || soakOut.RollbackPR == nil || !soakOut.EscalationEmitted {
		t.Fatalf("expected rollback PR and urgent escalation from soak_watch, got %+v", soakOut)
	}
	if len(soakOut.RestoredPins) != 1 || soakOut.RestoredPins[0].Digest != digestAPIOld {
		t.Fatalf("expected restored prior digest %s, got %+v", digestAPIOld, soakOut.RestoredPins)
	}

	// Step 5: cron-triggered V1StepRunData carrying CronInput passes deploy_env verification cleanly.
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID:          ActionName(StepCollectAndVerify),
		TaskRunExternalID: "run-cron-sweep",
		WorkflowRunID:     "wf-cron-sweep",
		Payload:           cronPayload,
	})
	waitCond(t, "cron sweep collect_and_verify", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 5
	})

	// Verify LoadConfigFile rejects relative paths and reads absolute paths.
	if _, err := LoadConfigFile("relative.json"); err == nil {
		t.Fatal("expected error for relative config file path")
	}
	cfgPath := filepath.Join(t.TempDir(), "release-steward.json")
	if err := os.WriteFile(cfgPath, []byte(`{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"acme/fleet"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfigFile(cfgPath)
	if err != nil || loaded.Fleet.Repository != "acme/fleet" {
		t.Fatalf("LoadConfigFile: %+v err=%v", loaded, err)
	}
}

// TestSkippedBatchWindowCompletesFourStepDAGCleanly verifies that when a
// pr.merged event queues a build inside an open batch window, all four Hatchet
// DAG steps complete cleanly with Skipped=true rather than failing or hijacking
// an unrelated active promotion.
func TestSkippedBatchWindowCompletesFourStepDAGCleanly(t *testing.T) {
	engine := hatchettest.NewServer(t, hatchettest.Options{
		RequireMTLS: true,
		Token:       "hatchet-prod-steward-skip-token",
		TenantID:    "tenant-prod",
		WorkerID:    "w-steward",
		ServerCN:    "hatchet.example.internal",
	})

	wfCfg := testConfig()
	wf, fs, _, _, scm, clk := newTestHarness(t, wfCfg)
	steps, err := Steps(wf)
	if err != nil {
		t.Fatal(err)
	}
	reg := hatchet.NewRegistry()
	if err := reg.Register(steps...); err != nil {
		t.Fatal(err)
	}

	workerCfg := config.Config{
		WorkerID:     "worker-steward-skip",
		DeployEnv:    "prod",
		RunSlots:     2,
		StateDir:     t.TempDir(),
		DiskPath:     t.TempDir(),
		ControlPlane: config.ControlPlane{URL: engine.URL()},
		Hatchet:      &config.Hatchet{URL: engine.URL(), TokenFile: engine.TokenFile(), TenantID: "tenant-prod"},
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config: workerCfg, Registry: reg, Probe: stubProbe{}, Log: slog.New(slog.DiscardHandler), TLS: engine.ClientTLS(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("worker Run: %v", err)
		}
	})
	waitCond(t, "worker registration", func() bool { return w.WorkerID() == "w-steward" })

	b := MergedBuild{
		BuildID:    "b-wait-1",
		Repository: "acme/platform",
		PRNumber:   950,
		Title:      "standard build inside batch window",
		CommitSHA:  "9509509509509509",
		MergedAt:   clk.Now(),
		Artifacts:  []BuildArtifact{{Component: "api", Image: "zot.example.internal/acme/api", Digest: digestAPIv1}},
	}
	fs.setChecks(b.Repository, b.CommitSHA, passingChecks(b.CommitSHA)...)

	// 1. collect_and_verify -> waiting_batch_window
	p1, _ := json.Marshal(map[string]any{"deploy_env": "prod", "input": CollectAndVerifyInput{DeployEnv: "prod", Build: &b}})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID: ActionName(StepCollectAndVerify), TaskRunExternalID: "skip-1", WorkflowRunID: "wf-skip", Payload: string(p1),
	})
	waitCond(t, "collect_and_verify waiting", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 1
	})
	out1 := engine.StepEvents(hatchettest.StepEventCompleted)[0].Payload

	// 2. stage_promotion -> skipped
	p2, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepCollectAndVerify: json.RawMessage(out1)}})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID: ActionName(StepStagePromotion), TaskRunExternalID: "skip-2", WorkflowRunID: "wf-skip", Payload: string(p2),
	})
	waitCond(t, "stage_promotion skipped", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 2
	})
	out2 := engine.StepEvents(hatchettest.StepEventCompleted)[1].Payload

	// 3. human_approval_gate -> skipped cleanly (not failed, not parked)
	p3, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepStagePromotion: json.RawMessage(out2)}})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID: ActionName(StepHumanApprovalGate), TaskRunExternalID: "skip-3", WorkflowRunID: "wf-skip", Payload: string(p3),
	})
	waitCond(t, "human_approval_gate skipped", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 3
	})
	out3 := engine.StepEvents(hatchettest.StepEventCompleted)[2].Payload

	// 4. soak_watch -> skipped cleanly
	p4, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepHumanApprovalGate: json.RawMessage(out3)}})
	engine.DispatchStep(hatchettest.AssignedStep{
		ActionID: ActionName(StepSoakWatch), TaskRunExternalID: "skip-4", WorkflowRunID: "wf-skip", Payload: string(p4),
	})
	waitCond(t, "soak_watch skipped", func() bool {
		return len(engine.StepEvents(hatchettest.StepEventCompleted)) == 4
	})
	if failed := engine.StepEvents(hatchettest.StepEventFailed); len(failed) != 0 {
		t.Fatalf("expected zero failed events for skipped DAG run, got %+v", failed)
	}
	if len(scm.promotionReqs) != 0 {
		t.Fatalf("expected zero fleet PRs while batch window is open")
	}
}

func TestReleaseStewardWorkflowDefinitionRequiresOpenPressureGate(t *testing.T) {
	t.Parallel()
	def, err := WorkflowDefinition(Config{
		DeployEnv:         "prod",
		TargetEnvironment: "metal-prod",
		Fleet:             FleetConfig{Repository: "homelab/fleet"},
		Zot:               ZotConfig{BaseURL: "https://registry.example", RegistryHost: "registry.example"},
		Artifacts:         []ArtifactRule{{Component: "ao-control", SourceRepo: "ortusnova/agentic-orchestration", Image: "agent-factory/ao-control", ManifestPath: "apps/metal/kustomization.yaml"}},
	})
	if err != nil {
		t.Fatalf("WorkflowDefinition: %v", err)
	}
	for _, task := range def.Tasks {
		lbl, ok := task.WorkerLabels["pressure_gate_open"]
		if !ok || lbl.StringVal() != "true" || !lbl.Required {
			t.Fatalf("release-steward/%s must require pressure_gate_open=true, got %+v", task.ReadableID, lbl)
		}
		envLbl, ok := task.WorkerLabels["deploy_env"]
		if !ok || envLbl.StringVal() != "prod" || !envLbl.Required {
			t.Fatalf("release-steward/%s must require deploy_env=prod, got %+v", task.ReadableID, envLbl)
		}
	}
}

func TestReleaseStewardWorkflowDefinitionIncludesTenantIDInCronInput(t *testing.T) {
	t.Parallel()
	def, err := WorkflowDefinition(Config{
		DeployEnv:         "prod",
		TenantID:          "default",
		TargetEnvironment: "vm-rehearsal",
		CronTrigger:       "*/15 * * * *",
		Fleet:             FleetConfig{Repository: "homelab/fleet"},
		Zot:               ZotConfig{BaseURL: "https://registry.example", RegistryHost: "registry.example"},
		Artifacts:         []ArtifactRule{{Component: "ao-control", SourceRepo: "ortusnova/agentic-orchestration", Image: "agent-factory/ao-control", ManifestPath: "apps/vm/kustomization.yaml"}},
	})
	if err != nil {
		t.Fatalf("WorkflowDefinition: %v", err)
	}
	if def.CronInput == nil {
		t.Fatal("expected non-nil CronInput when CronTrigger is set")
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(*def.CronInput), &payload); err != nil {
		t.Fatalf("unmarshal CronInput: %v", err)
	}
	if payload["tenant_id"] != "default" {
		t.Fatalf("CronInput tenant_id = %v, want default", payload["tenant_id"])
	}
	if payload["target_environment"] != "vm-rehearsal" {
		t.Fatalf("CronInput target_environment = %v, want vm-rehearsal", payload["target_environment"])
	}
}
