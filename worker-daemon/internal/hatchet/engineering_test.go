package hatchet

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// story is an engineering workstream's input, as the durable wrapper hands
// it to every step's envelope.
const story = `{"story_id":"ONS-501", "repository":"ortusnova/agentic-orchestration","base_branch":"main","branch":"sortie/ONS-501","title":"Ship the durable layer","review_mode":"criteria","require_ci":true,"auto_merge":true}`
const humanStory = `{"story_id":"ONS-501","repository":"ortusnova/agentic-orchestration","base_branch":"main","branch":"sortie/ONS-501","title":"Ship the durable layer","review_mode":"human","require_ci":true,"auto_merge":true}`

// TestEngineeringDeliverableRunsEndToEnd starts a worker on the in-process
// mTLS engine, hands it a story's four steps as one workflow, and checks
// that the engineering adapter prepared the workspace, ran the session,
// verified the gates and shipped the pull request.
func TestEngineeringDeliverableRunsEndToEnd(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)

	scm := &fakeSCM{}
	adapter := &engineeringAdapterForTest{
		scm: scm,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := EngineerSteps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(Options{
		Config:       cfg,
		Registry:     mustRegistry(t, steps...),
		Deliverables: deliverables,
		Probe:        staticProbe{snap},
		Log:          discardLogger(),
		TLS:          f.tlsConfig(t),
		DialOptions:  dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	backoffShort(t)
	old := HeartbeatInterval
	HeartbeatInterval = 50 * time.Millisecond
	t.Cleanup(func() { HeartbeatInterval = old })
	stop := runWorker(t, w)
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// The steps run in order, each handed what the one before produced, as
	// the durable wrapper's DAG does. Waiting for each step's COMPLETED event
	// guarantees SendStepActionEvent has landed before the next assertion reads e.eventsOf.
	e.step(assignedStep(Action(EngKind, deliverable.StepPrepareWorkspace), envelopeF(t, story)))
	waitFor(t, "prepare_workspace", func() bool {
		return adapter.done(0) && len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	space := adapter.output(0)

	e.step(assignedStep(Action(EngKind, deliverable.StepExecuteSession), envelopeF(t, withKey(story, "workspace", space))))
	waitFor(t, "execute_session", func() bool {
		return adapter.done(1) && len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2
	})
	session := adapter.output(1)

	e.step(assignedStep(Action(EngKind, deliverable.StepVerifyGate), envelopeF(t, withKey(withKey(story, "workspace", space), "session", session))))
	waitFor(t, "verify_gate", func() bool {
		return adapter.done(2) && len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3
	})
	gate := adapter.output(2)

	e.step(assignedStep(Action(EngKind, deliverable.StepShipDeliverable), envelopeF(t, withKey(withKey(withKey(story, "workspace", space), "session", session), "gate", gate))))
	waitFor(t, "ship_deliverable", func() bool {
		return adapter.done(3) &&
			len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_STARTED)) == 4 &&
			len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4
	})

	completed := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)
	started := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_STARTED)
	if len(completed) != 4 || len(started) != 4 {
		t.Fatalf("every step reports its start and its output: started=%d completed=%d", len(started), len(completed))
	}
	if got := adapter.order; strings.Join(got, ",") != strings.Join(deliverableSteps(), ",") {
		t.Fatalf("the adapter ran %v, want %v", got, deliverableSteps())
	}
	scm.mu.Lock()
	defer scm.mu.Unlock()
	if len(scm.opened) != 1 || len(scm.merged) != 1 || !strings.HasPrefix(scm.opened[0], "ONS-501@head-sha-1") {
		t.Fatalf("the adapter shipped the story: opened=%v merged=%v", scm.opened, scm.merged)
	}
	if !strings.Contains(completed[3].GetEventPayload(), "merge-sha-999") {
		t.Fatalf("the shipped output names the merge: %s", completed[3].GetEventPayload())
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

// TestEngineeringQuotaAndHumanWaitStopWithoutRetry hands the worker the two
// stops the durable wrapper must park on.
func TestEngineeringQuotaAndHumanWaitStopWithoutRetry(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	adapter := &engineeringAdapterForTest{
		scm: &fakeSCM{},
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := EngineerSteps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, steps...), Deliverables: deliverables,
		Probe: staticProbe{snap}, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	backoffShort(t)
	stop := runWorker(t, w)
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// cp-egress's quota stopped the session: no gate runs, and the engine
	// is told this step is not retried in place.
	space := `{"root_dir":"/work/ONS-501"}`
	e.step(assignedStep(Action(EngKind, deliverable.StepExecuteSession), envelopeF(t, withKey(withKey(story, "workspace", space), "input", withKey(story, "quota", "true")))))
	waitFor(t, "the quota stop", func() bool { return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1 })
	failed := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !failed.GetShouldNotRetry() || !strings.Contains(failed.GetEventPayload(), `"kind":"quota_stopped"`) {
		t.Fatalf("a quota stop must not be retried: %+v", failed)
	}

	// A human-review gate is a durable wait, never a blind retry.
	adapter.mu.Lock()
	adapter.human = true
	adapter.mu.Unlock()
	session := `{"session_id":"s-1","metadata":{"head_sha":"head-sha-1"}}`
	e.step(assignedStep(Action(EngKind, deliverable.StepVerifyGate), envelopeF(t, withKey(withKey(withKey(humanStory, "session", session), "workspace", space), "input", humanStory))))
	waitFor(t, "the human wait", func() bool {
		// A gate that needs a person parks the task: the worker reports the
		// gate's verdict as a failure the engine does not retry.
		for _, ev := range e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED) {
			if strings.Contains(ev.GetEventPayload(), `"needs_human":true`) {
				if !ev.GetShouldNotRetry() {
					t.Fatal("a human wait must not be retried in place")
				}
				return true
			}
		}
		return false
	})
	if adapter.shipped {
		t.Fatal("a human-gated story must not ship")
	}
	for _, ev := range e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED) {
		if strings.Contains(ev.GetEventPayload(), `"needs_human":true`) {
			t.Fatalf("a human wait is reported as parked, not completed: %s", ev.GetEventPayload())
		}
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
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
