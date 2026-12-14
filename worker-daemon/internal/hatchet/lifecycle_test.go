package hatchet

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

// TestWorkerFallbacksAndReconnects covers the engine's older listener,
// heartbeat stream-inactive recovery, and step execution over fallback Listen.
func TestWorkerFallbacksAndReconnects(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	e.noListenV2 = true
	cfg := f.config(e)
	backoffShort(t)
	runs := map[string]int{}
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&runs)...),
		Probe: staticProbe{snap}, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "the worker to register", func() bool { return w.WorkerID() != "" })
	// The engine does not serve ListenV2: the worker must fall back to Listen
	// with its registered worker_id and actually execute steps on it.
	waitFor(t, "the older listener", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.listenCalls > 0 && e.lastWorkerID == w.WorkerID()
	})
	e.step(assignedStep(Action(EngKind, "prepare_workspace"), envelope(t, "prod")))
	waitFor(t, "fallback step completion", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED)) == 1
	})
	if runs["prepare_workspace"] != 1 {
		t.Fatalf("expected step to execute over fallback Listen, got %d", runs["prepare_workspace"])
	}

	// Simulate Hatchet Heartbeat FailedPrecondition (stale listener stream):
	// the worker must reset and re-establish its action listener stream.
	e.mu.Lock()
	beforeCalls := e.listenCalls
	e.rejectNextBeat = true
	e.mu.Unlock()
	waitFor(t, "listener reconnect after heartbeat FailedPrecondition", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.listenCalls > beforeCalls
	})
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

// TestCancelStepRunAndPayloadIsolation verifies CANCEL_STEP_RUN cancels an
// in-flight step and delivers STEP_EVENT_TYPE_CANCELLED, and conflicting
// deploy_env layers in V1StepRunData fail closed.
func TestCancelStepRunAndPayloadIsolation(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	backoffShort(t)

	started := make(chan struct{})
	cancelledStep := Step{
		Name:        Action(EngKind, "prepare_workspace"),
		Deliverable: EngKind,
		Step:        "prepare_workspace",
		Run: func(ctx context.Context, _ StepInput) (any, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	w := testWorker(t, cfg, f, cancelledStep)
	stop := runWorker(t, w)
	waitFor(t, "registration", func() bool { return w.WorkerID() != "" })

	// Real Hatchet V1StepRunData payload with deploy_env inside input.
	v1Payload := `{"input":{"deploy_env":"prod","workstream_id":"ws-v1","story_id":"ONS-99"},"parents":{}}`
	e.step(assignedStep(Action(EngKind, "prepare_workspace"), v1Payload))
	<-started

	cancelAction := assignedStep(Action(EngKind, "prepare_workspace"), "")
	cancelAction.ActionType = dispatcher.ActionType_CANCEL_STEP_RUN
	e.step(cancelAction)
	waitFor(t, "step cancelled event", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_CANCELLED)) == 1
	})

	// Conflicting deploy_env between user_data ("dev") and input ("prod") must
	// be refused fail-closed without executing the handler.
	conflictPayload := `{"user_data":{"deploy_env":"dev"},"input":{"deploy_env":"prod","workstream_id":"ws-bad"}}`
	conflictStep := assignedStep(Action(EngKind, "prepare_workspace"), conflictPayload)
	conflictStep.TaskRunExternalId = "step-conflict"
	e.step(conflictStep)
	waitFor(t, "conflict refusal", func() bool {
		return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1
	})
	failed := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !failed.GetShouldNotRetry() || !strings.Contains(failed.GetEventPayload(), `"kind":"refused"`) {
		t.Fatalf("conflicting deploy_env must be refused fail-closed: %+v", failed)
	}

	if err := stop(); err != nil {
		t.Fatalf("clean shutdown: %v", err)
	}
}

// TestDialOptionsFailsClosedOnBadTLS verifies missing TLS files fail dialOptions
// rather than silently degrading to nil TLS.
func TestDialOptionsFailsClosedOnBadTLS(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	cfg := f.config(e)
	cfg.ControlPlane.TLS.CertFile = "/nonexistent/worker.crt"
	if _, err := dialOptions(cfg, nil); err == nil {
		t.Fatal("dialOptions must fail closed when control_plane.tls cannot be read")
	}
	// Redact scrubs GitHub tokens, URL credentials, bearer tokens with '=', and null escapes.
	redacted := Redact("err Authorization: Bearer tok== ghp_SecretToken123 https://u:pass@host\x00!")
	for _, secret := range []string{"tok==", "ghp_SecretToken123", "pass"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("Redact leaked %q in %q", secret, redacted)
		}
	}
}

// TestEngineUnavailableIsRetried checks that a registration the engine
// answers Unavailable is retried until the worker stops.
func TestEngineUnavailableIsRetried(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	backoffShort(t)
	cfg := f.config(e)
	cfg.Hatchet.URL = "127.0.0.1:1"
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe: staticProbe{snap}, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := w.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("an unreachable engine keeps retrying until the context ends, got %v", err)
	}
}

// TestWorkerRefusesAnUnsignedStep checks that a step whose payload cannot be
// read or declares no deploy_env never runs.
func TestWorkerRefusesAnUnsignedStep(t *testing.T) {
	f, e := newFixtures(t, "worker-gpu-1-prod")
	e.deployEn = "prod"
	cfg := f.config(e)
	runs := map[string]int{}
	w := testWorker(t, cfg, f, countingSteps(&runs)...)
	stop := runWorker(t, w)
	waitFor(t, "the worker to register", func() bool { return w.WorkerID() != "" })
	client := dispatcher.NewDispatcherClient(w.Conn())

	a := assignedStep(Action(EngKind, "prepare_workspace"), "")
	w.dispatch(context.Background(), client, a)
	waitFor(t, "the refusal", func() bool { return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 1 })
	failed := e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)[0]
	if !failed.GetShouldNotRetry() || !strings.Contains(failed.GetEventPayload(), `"kind":"refused"`) {
		t.Fatalf("a step without deploy_env is refused: %+v", failed)
	}
	if runs["prepare_workspace"] != 0 {
		t.Fatal("an unverifiable step never runs")
	}

	// An action the worker does not register fails without running.
	w.dispatch(context.Background(), client, assignedStep("engineering:unknown", envelopeF(t, `{}`)))
	waitFor(t, "the unknown action's failure", func() bool { return len(e.eventsOf(dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED)) == 2 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

var (
	_ = fmt.Sprint
	_ = status.Error
	_ = codes.OK
)
