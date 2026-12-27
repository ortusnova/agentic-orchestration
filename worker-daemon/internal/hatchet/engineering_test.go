package hatchet_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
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
	f, e := hatchet.ExportNewFixtures(t, "worker-gpu-1-prod")
	e.SetDeployEnv("prod")
	cfg := f.Config(e)

	scm := &fakeSCM{}
	adapter := &engineeringAdapterForTest{
		scm: scm,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config:      cfg,
		Registry:    hatchet.ExportMustRegistry(t, steps...),
		Probe:       hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()),
		Log:         hatchet.ExportDiscardLogger(),
		TLS:         f.TLSConfig(t),
		DialOptions: f.DialFor(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchet.ExportBackoffShort(t)
	old := hatchet.HeartbeatInterval
	hatchet.HeartbeatInterval = 50 * time.Millisecond
	t.Cleanup(func() { hatchet.HeartbeatInterval = old })
	stop := hatchet.ExportRunWorker(t, w)
	hatchet.ExportWaitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// The steps run in order, each handed what the one before produced, as
	// Hatchet's durable wrapper hands one step's output to the next.
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepPrepareWorkspace), envelopeF(t, story)))
	hatchet.ExportWaitFor(t, "prepare_workspace", func() bool {
		return adapter.done(0) && len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	space := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[0].GetEventPayload()

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepExecuteSession), envelopeF(t, withKey(story, "workspace", space))))
	hatchet.ExportWaitFor(t, "execute_session", func() bool {
		return adapter.done(1) && len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 2
	})
	session := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[1].GetEventPayload()

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepVerifyGate), envelopeF(t, withKey(withKey(story, "workspace", space), "session", session))))
	hatchet.ExportWaitFor(t, "verify_gate", func() bool {
		return adapter.done(2) && len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 3
	})
	gate := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)[2].GetEventPayload()

	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepShipDeliverable), envelopeF(t, withKey(withKey(withKey(story, "workspace", space), "session", session), "gate", gate))))
	hatchet.ExportWaitFor(t, "ship_deliverable", func() bool {
		return adapter.done(3) && len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 4
	})

	if failed := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED); len(failed) != 0 {
		t.Fatalf("unexpected step failures: %+v", failed)
	}
	if !adapter.shipped || len(scm.opened) != 1 || len(scm.merged) != 1 {
		t.Fatalf("the story did not ship cleanly: shipped=%t opened=%v merged=%v", adapter.shipped, scm.opened, scm.merged)
	}
	if got, want := strings.Join(adapter.order, ","), strings.Join(deliverableSteps(), ","); got != want {
		t.Fatalf("step order = %s, want %s", got, want)
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

// TestEngineeringQuotaAndHumanWaitStopWithoutRetry hands the worker the two
// stops the durable wrapper must park on.
func TestEngineeringQuotaAndHumanWaitStopWithoutRetry(t *testing.T) {
	f, e := hatchet.ExportNewFixtures(t, "worker-gpu-1-prod")
	e.SetDeployEnv("prod")
	cfg := f.Config(e)
	adapter := &engineeringAdapterForTest{
		scm: &fakeSCM{},
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		t.Fatal(err)
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		t.Fatal(err)
	}
	w, err := hatchet.NewWorker(hatchet.Options{
		Config: cfg, Registry: hatchet.ExportMustRegistry(t, steps...),
		Probe: hatchet.ExportStaticProbe(hatchet.ExportDefaultSnap()), Log: hatchet.ExportDiscardLogger(), TLS: f.TLSConfig(t), DialOptions: f.DialFor(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hatchet.ExportBackoffShort(t)
	stop := hatchet.ExportRunWorker(t, w)
	hatchet.ExportWaitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// cp-egress's quota stopped the session: no gate runs, and the engine
	// is told this step is not retried in place.
	space := `{"root_dir":"/work/ONS-501"}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepExecuteSession), envelopeF(t, withKey(withKey(story, "workspace", space), "input", withKey(story, "quota", "true")))))
	hatchet.ExportWaitFor(t, "the quota stop", func() bool { return len(e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1 })
	failed := e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !failed.GetShouldNotRetry() || !strings.Contains(failed.GetEventPayload(), `"kind":"quota_stopped"`) {
		t.Fatalf("a quota stop must not be retried: %+v", failed)
	}

	// A human-review gate is a durable wait, never a blind retry.
	adapter.mu.Lock()
	adapter.human = true
	adapter.mu.Unlock()
	session := `{"session_id":"s-1","metadata":{"head_sha":"head-sha-1"}}`
	e.Step(hatchet.ExportAssignedStep(hatchet.Action(engineering.Kind, deliverable.StepVerifyGate), envelopeF(t, withKey(withKey(withKey(humanStory, "session", session), "workspace", space), "input", humanStory))))
	hatchet.ExportWaitFor(t, "the human wait", func() bool {
		// A gate that needs a person parks the task: the worker reports the
		// gate's verdict as a failure the engine does not retry.
		for _, ev := range e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED) {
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
	for _, ev := range e.EventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED) {
		if strings.Contains(ev.GetEventPayload(), `"needs_human":true`) {
			t.Fatalf("a human wait is reported as parked, not completed: %s", ev.GetEventPayload())
		}
	}
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}
