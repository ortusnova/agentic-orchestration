package releasesteward

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

type stubProbe struct{}

func (stubProbe) Snapshot(string) (hostinfo.Snapshot, error) {
	return hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 8, MemTotalGiB: 32, MemAvailableGiB: 24, DiskAvailableGiB: 100,
	}, nil
}

type fakeHatchetEngine struct {
	dispatcher.UnimplementedDispatcherServer
	v1.UnimplementedAdminServiceServer

	token string

	mu         sync.Mutex
	actions    []string
	workflows  []*v1.CreateWorkflowVersionRequest
	stepEvents []*dispatcher.StepActionEvent
	queue      chan *dispatcher.AssignedAction
}

func newFakeHatchetEngine(token string) *fakeHatchetEngine {
	return &fakeHatchetEngine{
		token: token,
		queue: make(chan *dispatcher.AssignedAction, 16),
	}
}

func (e *fakeHatchetEngine) checkAuth(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+e.token {
		return status.Error(codes.Unauthenticated, "missing or invalid token")
	}
	return nil
}

func (e *fakeHatchetEngine) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if err := e.checkAuth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.actions = append([]string(nil), req.GetActions()...)
	e.mu.Unlock()
	return &dispatcher.WorkerRegisterResponse{TenantId: "tenant-prod", WorkerId: "w-steward"}, nil
}

func (e *fakeHatchetEngine) ListenV2(_ *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	if err := e.checkAuth(stream.Context()); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case act := <-e.queue:
			if err := stream.Send(act); err != nil {
				return err
			}
		}
	}
}

func (e *fakeHatchetEngine) Heartbeat(ctx context.Context, _ *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	if err := e.checkAuth(ctx); err != nil {
		return nil, err
	}
	return &dispatcher.HeartbeatResponse{}, nil
}

func (e *fakeHatchetEngine) SendStepActionEvent(ctx context.Context, ev *dispatcher.StepActionEvent) (*dispatcher.ActionEventResponse, error) {
	if err := e.checkAuth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.stepEvents = append(e.stepEvents, ev)
	e.mu.Unlock()
	return &dispatcher.ActionEventResponse{TenantId: "tenant-prod", WorkerId: ev.GetWorkerId()}, nil
}

func (e *fakeHatchetEngine) Unsubscribe(ctx context.Context, _ *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	if err := e.checkAuth(ctx); err != nil {
		return nil, err
	}
	return &dispatcher.WorkerUnsubscribeResponse{TenantId: "tenant-prod", WorkerId: "w-steward"}, nil
}

func (e *fakeHatchetEngine) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	if err := e.checkAuth(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.workflows = append(e.workflows, req)
	e.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{Id: "wf-v1", WorkflowId: "wf-release-steward"}, nil
}

func (e *fakeHatchetEngine) events(typ dispatcher.StepActionEventType) []*dispatcher.StepActionEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []*dispatcher.StepActionEvent
	for _, ev := range e.stepEvents {
		if ev.GetEventType() == typ {
			out = append(out, ev)
		}
	}
	return out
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

func selfSignedTLS(t *testing.T, dnsName string) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{dnsName},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	srvTLS := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	cliTLS := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: dnsName,
	}
	return srvTLS, cliTLS
}

// TestReleaseStewardWorkflowRunsOnHatchetWorkerEndToEnd exercises the full
// release-steward Hatchet workflow over a live TLS gRPC Hatchet worker:
// PutWorkflow registration -> collect_and_verify -> stage_promotion ->
// human_approval_gate pause (NeedsHuman / ShouldNotRetry) -> human merge ->
// soak_watch regression -> automatic rollback PR + urgent escalation.
func TestReleaseStewardWorkflowRunsOnHatchetWorkerEndToEnd(t *testing.T) {
	token := "hatchet-prod-steward-token"
	tokenFile := writeTempToken(t, token)

	srvTLS, cliTLS := selfSignedTLS(t, "hatchet.example.internal")
	engine := newFakeHatchetEngine(token)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(srvTLS)))
	dispatcher.RegisterDispatcherServer(srv, engine)
	v1.RegisterAdminServiceServer(srv, engine)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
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
			URL: "https://" + lis.Addr().String(),
		},
		Hatchet: &config.Hatchet{
			URL:       "https://" + lis.Addr().String(),
			TokenFile: tokenFile,
			TenantID:  "tenant-prod",
		},
	}

	w, err := hatchet.NewWorker(hatchet.Options{
		Config:   workerCfg,
		Registry: reg,
		Probe:    stubProbe{},
		Log:      slog.New(slog.DiscardHandler),
		TLS:      cliTLS,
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

	// Register workflow definition with Hatchet v1 AdminService.PutWorkflow.
	wfResp, err := RegisterWorkflow(ctx, w.Services(), wfCfg)
	if err != nil || wfResp.GetWorkflowId() != "wf-release-steward" {
		t.Fatalf("RegisterWorkflow: %+v err=%v", wfResp, err)
	}
	engine.mu.Lock()
	if len(engine.workflows) != 1 || engine.workflows[0].GetName() != "release-steward" || len(engine.workflows[0].GetTasks()) != 4 {
		t.Fatalf("unexpected registered workflow: %+v", engine.workflows)
	}
	if got := engine.workflows[0].GetEventTriggers(); len(got) != 1 || got[0] != "pr.merged" {
		t.Fatalf("expected pr.merged event trigger, got %v", got)
	}
	engine.mu.Unlock()

	cronCfg := wfCfg
	cronCfg.CronTrigger = "*/15 * * * *"
	cronDef, err := WorkflowDefinition(cronCfg)
	if err != nil {
		t.Fatalf("WorkflowDefinition with CronTrigger: %v", err)
	}
	var cronInput map[string]string
	if err := json.Unmarshal([]byte(cronDef.GetCronInput()), &cronInput); err != nil || cronInput["deploy_env"] != "prod" || cronInput["target_environment"] != wfCfg.TargetEnvironment || cronInput["trigger"] != "schedule" {
		t.Fatalf("release-steward cron_input = %q (%v)", cronDef.GetCronInput(), err)
	}
	cronPayload := `{"input":` + cronDef.GetCronInput() + `,"parents":{}}`

	// Defense-in-depth: a dev step sent to a prod worker is refused without running.
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepCollectAndVerify),
		TaskRunExternalId: "run-wrong-env",
		WorkflowRunId:     "wf-wrong-env",
		ActionPayload:     `{"deploy_env":"dev"}`,
	}
	waitCond(t, "wrong deploy_env refusal", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	if !engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0].GetShouldNotRetry() {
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
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepCollectAndVerify),
		TaskRunExternalId: "task-1",
		WorkflowRunId:     "wf-run-1",
		ActionPayload:     string(collectPayload),
	}
	waitCond(t, "collect_and_verify completion", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	batchJSON := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[0].GetEventPayload()

	// Step 2: stage_promotion receives collect_and_verify output via Hatchet v1 parents.
	stagePayload, _ := json.Marshal(map[string]any{
		"deploy_env": "prod",
		"parents":    map[string]json.RawMessage{StepCollectAndVerify: json.RawMessage(batchJSON)},
	})
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepStagePromotion),
		TaskRunExternalId: "task-2",
		WorkflowRunId:     "wf-run-1",
		ActionPayload:     string(stagePayload),
	}
	waitCond(t, "stage_promotion completion", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2
	})
	stageJSON := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[1].GetEventPayload()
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
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepHumanApprovalGate),
		TaskRunExternalId: "task-3a",
		WorkflowRunId:     "wf-run-1",
		ActionPayload:     string(gatePayload),
	}
	waitCond(t, "human_approval_gate park", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 2
	})
	parkEv := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[1]
	if !parkEv.GetShouldNotRetry() || !strings.Contains(parkEv.GetEventPayload(), `"needs_human":true`) {
		t.Fatalf("human Flux approval gate must park without retry, got %+v", parkEv)
	}

	// Human approves and merges the fleet promotion PR.
	scm.humanMergePR(staged.PR.Number, "operator-dave", clk.Now())

	// Step 3 (after human merge): human_approval_gate completes!
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepHumanApprovalGate),
		TaskRunExternalId: "task-3b",
		WorkflowRunId:     "wf-run-1",
		ActionPayload:     string(gatePayload),
	}
	waitCond(t, "human_approval_gate approval", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3
	})
	gateJSON := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[2].GetEventPayload()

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
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepSoakWatch),
		TaskRunExternalId: "task-4",
		WorkflowRunId:     "wf-run-1",
		ActionPayload:     string(soakPayload),
	}
	waitCond(t, "soak_watch completion", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4
	})
	soakJSON := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[3].GetEventPayload()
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
	engine.queue <- &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          ActionName(StepCollectAndVerify),
		TaskRunExternalId: "run-cron-sweep",
		WorkflowRunId:     "wf-cron-sweep",
		ActionPayload:     cronPayload,
	}
	waitCond(t, "cron sweep collect_and_verify", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 5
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
	token := "hatchet-prod-steward-skip-token"
	tokenFile := writeTempToken(t, token)

	srvTLS, cliTLS := selfSignedTLS(t, "hatchet.example.internal")
	engine := newFakeHatchetEngine(token)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(srvTLS)))
	dispatcher.RegisterDispatcherServer(srv, engine)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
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
		ControlPlane: config.ControlPlane{URL: "https://" + lis.Addr().String()},
		Hatchet:      &config.Hatchet{URL: "https://" + lis.Addr().String(), TokenFile: tokenFile, TenantID: "tenant-prod"},
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config: workerCfg, Registry: reg, Probe: stubProbe{}, Log: slog.New(slog.DiscardHandler), TLS: cliTLS,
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
	engine.queue <- &dispatcher.AssignedAction{
		ActionType: dispatcher.ActionType_START_STEP_RUN, ActionId: ActionName(StepCollectAndVerify),
		TaskRunExternalId: "skip-1", WorkflowRunId: "wf-skip", ActionPayload: string(p1),
	}
	waitCond(t, "collect_and_verify waiting", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	out1 := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[0].GetEventPayload()

	// 2. stage_promotion -> skipped
	p2, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepCollectAndVerify: json.RawMessage(out1)}})
	engine.queue <- &dispatcher.AssignedAction{
		ActionType: dispatcher.ActionType_START_STEP_RUN, ActionId: ActionName(StepStagePromotion),
		TaskRunExternalId: "skip-2", WorkflowRunId: "wf-skip", ActionPayload: string(p2),
	}
	waitCond(t, "stage_promotion skipped", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2
	})
	out2 := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[1].GetEventPayload()

	// 3. human_approval_gate -> skipped cleanly (not failed, not parked)
	p3, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepStagePromotion: json.RawMessage(out2)}})
	engine.queue <- &dispatcher.AssignedAction{
		ActionType: dispatcher.ActionType_START_STEP_RUN, ActionId: ActionName(StepHumanApprovalGate),
		TaskRunExternalId: "skip-3", WorkflowRunId: "wf-skip", ActionPayload: string(p3),
	}
	waitCond(t, "human_approval_gate skipped", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3
	})
	out3 := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[2].GetEventPayload()

	// 4. soak_watch -> skipped cleanly
	p4, _ := json.Marshal(map[string]any{"deploy_env": "prod", "parents": map[string]json.RawMessage{StepHumanApprovalGate: json.RawMessage(out3)}})
	engine.queue <- &dispatcher.AssignedAction{
		ActionType: dispatcher.ActionType_START_STEP_RUN, ActionId: ActionName(StepSoakWatch),
		TaskRunExternalId: "skip-4", WorkflowRunId: "wf-skip", ActionPayload: string(p4),
	}
	waitCond(t, "soak_watch skipped", func() bool {
		return len(engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4
	})
	if failed := engine.events(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); len(failed) != 0 {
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
	for _, task := range def.GetTasks() {
		lbl := task.GetWorkerLabels()["pressure_gate_open"]
		if lbl == nil || lbl.GetStrValue() != "true" || !lbl.GetRequired() {
			t.Fatalf("release-steward/%s must require pressure_gate_open=true, got %+v", task.GetReadableId(), lbl)
		}
		envLbl := task.GetWorkerLabels()["deploy_env"]
		if envLbl == nil || envLbl.GetStrValue() != "prod" || !envLbl.GetRequired() {
			t.Fatalf("release-steward/%s must require deploy_env=prod, got %+v", task.GetReadableId(), envLbl)
		}
	}
}
