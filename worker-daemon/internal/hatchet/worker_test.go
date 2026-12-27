package hatchet

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// countingSteps are four steps that count how often they run.
func countingSteps(runs *map[string]int) []Step {
	var out []Step
	for _, name := range StepActions {
		step := name
		out = append(out, Step{
			Name:        Action(EngKind, step),
			Deliverable: EngKind,
			Step:        step,
			Run: func(context.Context, StepInput) (any, error) {
				(*runs)[step]++
				return map[string]string{"step": step}, nil
			},
		})
	}
	return out
}

func assignedStep(action, payload string) *dispatcher.AssignedAction {
	return &dispatcher.AssignedAction{
		WorkflowRunId:     "run-1",
		JobId:             "job-1",
		JobRunId:          "job-run-1",
		TaskId:            "task-1",
		TaskRunExternalId: "step-run-1",
		ActionId:          action,
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionPayload:     payload,
		TaskName:          action,
	}
}

func envelope(t *testing.T, deployEnv string) string {
	t.Helper()
	s, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID: "ws-1",
		DeployEnv:    deployEnv,
		Input:        []byte(`{"story_id":"ONS-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestEnvelopeReadsWrapperAndBarePayloads(t *testing.T) {
	wrapped := `{"workstream_id":"ws-9","deploy_env":"prod","nested":true,"input":{"story_id":"ONS-9","branch":"feat/x"}}`
	req, err := decodeRequirements(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if req.DeployEnv != "prod" || !req.Nested || req.WorkstreamID != "ws-9" {
		t.Fatalf("wrapped envelope read wrong: %+v", req)
	}
	if req.Raw["story_id"] != "ONS-9" {
		t.Fatalf("the handler reads the run's input: %+v", req.Raw)
	}
	bare := `{"workstream_id":"ws-9","deploy_env":"dev","story_id":"ONS-9","branch":"feat/x"}`
	req, err = decodeRequirements(bare)
	if err != nil {
		t.Fatal(err)
	}
	if req.DeployEnv != "dev" || req.Raw["story_id"] != "ONS-9" || req.WorkstreamID != "ws-9" {
		t.Fatalf("bare payload read wrong: %+v raw=%+v", req, req.Raw)
	}
	if _, err := decodeRequirements(""); err == nil {
		t.Fatal("a step without a payload declares no deploy_env and must not run")
	}
}

func TestWorkerRunsOnlyMatchingStepsOverMTLSWithBearer(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	runs := map[string]int{}
	w := testWorker(t, cfg, f, countingSteps(&runs)...)
	stop := runWorker(t, w)

	waitFor(t, "the action listener", func() bool { return w.ListenStarted() > 0 })
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// A dev step must never run on the prod worker: it is refused, and the
	// engine is told not to retry it here.
	e.step(assignedStep(Action(EngKind, testStepPrepareWorkspace), envelope(t, "dev")))
	waitFor(t, "the refusal", func() bool { return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1 })
	if runs[testStepPrepareWorkspace] != 0 {
		t.Fatal("a dev step must never run on a prod worker")
	}

	// A prod step runs.
	e.step(assignedStep(Action(EngKind, testStepPrepareWorkspace), envelope(t, "prod")))
	waitFor(t, "the step's output", func() bool { return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1 })
	if runs[testStepPrepareWorkspace] != 1 {
		t.Fatalf("the prod step ran %d times", runs[testStepPrepareWorkspace])
	}

	// Every RPC carried the Pomerium client certificate and the bearer
	// token, never in the config, only in the token file.
	e.mu.Lock()
	if len(e.clientSANs) == 0 || e.clientSANs[0] != "worker-gpu-1-prod" {
		t.Fatalf("the engine must see the Pomerium client certificate, saw %v", e.clientSANs)
	}
	for _, tok := range e.tokens {
		if tok != "hatchet-prod-token" {
			t.Fatalf("the engine saw token %q", tok)
		}
	}
	reg := e.registered[0]
	e.mu.Unlock()
	if reg.GetWorkerName() != "worker-gpu-1-prod" {
		t.Fatalf("registration names the worker: %+v", reg)
	}
	if reg.GetSlotConfig()["default"] <= 0 {
		t.Fatalf("registration must advertise slot_config: %+v", reg.GetSlotConfig())
	}
	if reg.GetLabels()["deploy_env"].GetStrValue() != "prod" || reg.GetLabels()["nested"].GetStrValue() != "true" ||
		reg.GetLabels()["sticky"].GetStrValue() != "true" || reg.GetLabels()["cpu"].GetIntValue() <= 0 ||
		reg.GetLabels()["mem_gib"].GetIntValue() <= 0 || reg.GetLabels()["disk_gib"].GetIntValue() <= 0 {
		t.Fatalf("registration must advertise capability string and int labels: %+v", reg.GetLabels())
	}
	if len(reg.GetActions()) != 4 {
		t.Fatalf("registration advertises the four lifecycle actions: %v", reg.GetActions())
	}

	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.unscribed) != 1 || e.unscribed[0] != "w-worker-gpu-1-prod" {
		t.Fatalf("the worker deregisters on shutdown: %v", e.unscribed)
	}
}

func TestWorkerRefusesNonProdTenantAndUntrustedCertificate(t *testing.T) {
	backoffShort(t)
	f, e := newFixtures(t, "worker-gpu-1-dev")
	e.deployEn = "prod"
	devCfg := f.config(e)
	devCfg.WorkerID = "worker-gpu-1-dev"
	devCfg.DeployEnv = "dev"
	// The dev worker's own labels say dev, but the prod tenant refuses it:
	// the worker must surface that refusal, not start.
	probe := staticProbe{snapOn(32, 96)}
	runs := map[string]int{}
	w, err := NewWorker(Options{Config: devCfg, Registry: mustRegistry(t, countingSteps(&runs)...), Probe: probe, TLS: f.tlsConfig(t), DialOptions: dialFor(t, f)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = w.Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "not the tenant") {
		t.Fatalf("a dev worker must not register with the prod tenant, got %v", err)
	}

	// A worker whose certificate another CA signed fails the handshake.
	otherPKI := newTestPKI(t)
	certFile, keyFile := otherPKI.issueWorker(t, "rogue")
	rogue := f
	rogue.certFile, rogue.keyFile = certFile, keyFile
	rogueCfg := rogue.config(e)
	runs2 := map[string]int{}
	rw, err := NewWorker(Options{Config: rogueCfg, Registry: mustRegistry(t, countingSteps(&runs2)...), Probe: staticProbe{snap}, TLS: f.tlsConfig(t), DialOptions: dialFor(t, rogue)})
	if err != nil {
		t.Fatal(err)
	}
	if err := rw.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rw.Run(ctx); err == nil {
		t.Fatal("a worker whose certificate Pomerium does not trust must not start")
	}
}

// backoffShort makes registration and listener retries fast.
func backoffShort(t *testing.T) {
	t.Helper()
	oldReg, oldMin, oldMax := RegisterBackoffMax, ListenReconnectMin, ListenReconnectMax
	oldBeat := HeartbeatInterval
	HeartbeatInterval = 20 * time.Millisecond
	RegisterBackoffMax, ListenReconnectMin, ListenReconnectMax = 20*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() {
		RegisterBackoffMax, ListenReconnectMin, ListenReconnectMax = oldReg, oldMin, oldMax
		HeartbeatInterval = oldBeat
	})
}

// TestProductionDialBuildsMTLSAndBearerFromConfig checks the worker's real
// dial path: a configuration with no test dial options dials the engine with
// cp.TLSConfig's client certificate and the bearer token read from
// config.Hatchet.TokenFile, so it registers against Pomerium downstream_mtls.
func TestProductionDialBuildsMTLSAndBearerFromConfig(t *testing.T) {
	backoffShort(t)
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	// No TLS override and no DialOptions: the worker builds both from the
	// configuration, exactly as a deployed host does.
	w, err := NewWorker(Options{
		Config:   cfg,
		Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe:    staticProbe{snap},
		Log:      discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "registration over the production dial path", func() bool { return w.WorkerID() != "" })
	e.mu.Lock()
	sans, tokens := append([]string(nil), e.clientSANs...), append([]string(nil), e.tokens...)
	envs, wids := append([]string(nil), e.deployEnvs...), append([]string(nil), e.workerIDs...)
	e.mu.Unlock()
	if len(sans) == 0 || sans[0] != "worker-gpu-1-prod" {
		t.Fatalf("the engine sees the configuration's client certificate, saw %v", sans)
	}
	if len(envs) == 0 || envs[0] != "prod" || len(wids) == 0 || wids[0] != "worker-gpu-1-prod" {
		t.Fatalf("the engine must see x-hatchet-deploy-env and x-worker-id metadata, saw envs=%v wids=%v", envs, wids)
	}
	for _, tok := range tokens {
		if tok != "hatchet-prod-token" {
			t.Fatalf("the engine saw token %q", tok)
		}
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

func TestRPCWithoutBearerTokenIsRefused(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	// Drop the bearer interceptor: the client certificate alone is not
	// enough.
	conn, err := newClient(f, e, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	cl := dispatcher.NewDispatcherClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := cl.Register(ctx, &dispatcher.WorkerRegisterRequest{WorkerName: "worker-gpu-1-prod"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("a call without the bearer token must be refused, got %v", err)
	}
}

func TestClassifyMapsDeliverableSentinelErrors(t *testing.T) {
	cases := map[string]struct {
		err  error
		kind ErrorKind
	}{
		"quota":                {stubClassifiedError{msg: "quota", kind: string(ErrorKindQuota)}, ErrorKindQuota},
		"human wait":           {stubClassifiedError{msg: "human wait", kind: string(ErrorKindHumanWait)}, ErrorKindHumanWait},
		"not authorized":       {stubClassifiedError{msg: "not authorized", kind: string(ErrorKindNotAuthorized)}, ErrorKindNotAuthorized},
		"refused":              {ErrStepRefused, ErrorKindRefused},
		"capacity unavailable": {ErrCapacityUnavailable, ErrorKindRetry},
		"non-retryable":        {ErrNonRetryable, ErrorKindFail},
		"gate":                 {stubClassifiedError{msg: "gate failed", kind: string(ErrorKindFail)}, ErrorKindFail},
		"transient":            {errors.New("provider hiccup"), ErrorKindRetry},
	}
	for name, c := range cases {
		wrapped := errorf("execute_session: %w", c.err)
		if got := Classify(wrapped); got != c.kind {
			t.Fatalf("%s: Classify = %q, want %q", name, got, c.kind)
		}
	}
	if ShouldNotRetry(ErrorKindRetry) {
		t.Fatal("a transient failure is retried")
	}
	for _, k := range []ErrorKind{ErrorKindQuota, ErrorKindHumanWait, ErrorKindNotAuthorized, ErrorKindRefused, ErrorKindFail, ErrorKindCancel} {
		if !ShouldNotRetry(k) {
			t.Fatalf("%q must not be retried", k)
		}
	}
}

func TestFailurePayloadCarriesNoCredential(t *testing.T) {
	payload := failurePayload(ErrorKindQuota, "execute_session", "ws-1", errorf("cp-egress: stopped: Authorization: Bearer sk-live-SECRET123 quota exceeded"))
	if strings.Contains(payload, "SECRET123") {
		t.Fatalf("the engine never receives a token: %s", payload)
	}
	var ev StepErrorEvent
	if err := jsonUnmarshal(payload, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Kind != ErrorKindQuota || ev.Retryable || ev.Step != "execute_session" {
		t.Fatalf("unexpected failure event: %+v", ev)
	}
}

func TestWorkerBouncesTransientCapacityRefusalBackToHatchet(t *testing.T) {
	f, e := newFixtures(t, "worker-busy-prod")
	e.deployEn = "prod"
	cfg := f.config(e)

	busySnap := snap
	busySnap.MemAvailableGiB = 1
	busySnap.PSIAvailable = true
	busySnap.Memory.Some10 = 95

	runs := map[string]int{}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&runs)...),
		Probe: staticProbe{busySnap}, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// Matching deploy_env/capabilities but host pressure gate is closed: worker
	// must NOT execute locally and must bounce back to Hatchet as retryable
	// (ShouldNotRetry=false, RetryAfterMs>0) so Hatchet routes elsewhere.
	e.step(assignedStep(Action(EngKind, testStepPrepareWorkspace), envelope(t, "prod")))
	waitFor(t, "capacity bounce event", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	bounce := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if bounce.GetShouldNotRetry() {
		t.Fatalf("transient pressure/capacity refusal must set ShouldNotRetry=false so Hatchet re-routes: %+v", bounce)
	}
	if bounce.GetRetryAfterMs() <= 0 {
		t.Fatalf("transient pressure/capacity refusal must set RetryAfterMs>0, got %d", bounce.GetRetryAfterMs())
	}
	if !strings.Contains(bounce.GetEventPayload(), `"kind":"retry"`) || !strings.Contains(bounce.GetEventPayload(), `"retryable":true`) {
		t.Fatalf("unexpected bounce payload: %s", bounce.GetEventPayload())
	}
	if runs[testStepPrepareWorkspace] != 0 {
		t.Fatal("worker with closed pressure gate must not run step locally")
	}

	// Cross-env capability mismatch still refuses permanently (ShouldNotRetry=true).
	e.step(assignedStep(Action(EngKind, testStepPrepareWorkspace), envelope(t, "dev")))
	waitFor(t, "capability refusal event", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 2
	})
	refusal := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[1]
	if !refusal.GetShouldNotRetry() || !strings.Contains(refusal.GetEventPayload(), `"kind":"refused"`) {
		t.Fatalf("capability mismatch must still set ShouldNotRetry=true: %+v", refusal)
	}

	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

// TestWorkerServesV1ServicesAcrossPomerium calls the engine's other v1
// services over the worker's own Pomerium connection: WorkflowService,
// EventsService, v1.AdminService and v1.V1Dispatcher.
func TestWorkerServesV1ServicesAcrossPomerium(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	w := testWorker(t, cfg, f, countingSteps(&map[string]int{})...)
	if err := w.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Conn().Close() }()
	svc := w.Services()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ev, err := svc.PushEvent(ctx, "workstream.approved", map[string]string{"workstream_id": "ws-1"})
	if err != nil || ev.GetKey() != "workstream.approved" {
		t.Fatalf("EventsService.Push: %v %v", ev, err)
	}
	run, err := svc.TriggerWorkflow(ctx, "engineering", map[string]string{"story_id": "ONS-1"})
	if err != nil || run != "run-engineering" {
		t.Fatalf("WorkflowService.TriggerWorkflow: %q %v", run, err)
	}
	details, err := svc.RunStatus(ctx, "run-engineering")
	if err != nil || details.GetStatus() != v1.RunStatus_COMPLETED {
		t.Fatalf("v1.AdminService.GetRunDetails: %v %v", details, err)
	}
	admin, err := svc.AdminService()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.PutWorkflow(ctx, &v1.CreateWorkflowVersionRequest{Name: "engineering", Tasks: []*v1.CreateTaskOpts{{ReadableId: "execute_session"}}}); err != nil {
		t.Fatalf("v1.AdminService.PutWorkflow: %v", err)
	}
	v1d, err := svc.V1Dispatcher()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1d.RegisterDurableEvent(ctx, &v1.RegisterDurableEventRequest{}); err != nil {
		t.Fatalf("v1.V1Dispatcher.RegisterDurableEvent: %v", err)
	}
	wf, err := svc.WorkflowService()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wf.TriggerWorkflow(ctx, &v1.TriggerWorkflowRequest{Name: "engineering"}); err != nil {
		t.Fatalf("WorkflowService client: %v", err)
	}
	es, err := svc.EventsService()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := es.Push(ctx, &events.PushEventRequest{Key: "again", Payload: "{}"}); err != nil {
		t.Fatalf("EventsService client: %v", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.published) != 2 || len(e.workflows) != 1 {
		t.Fatalf("the engine saw published=%d workflows=%d", len(e.published), len(e.workflows))
	}
	for _, tok := range e.tokens {
		if tok != "hatchet-prod-token" {
			t.Fatalf("every service call carries the tenant token, saw %q", tok)
		}
	}
}
