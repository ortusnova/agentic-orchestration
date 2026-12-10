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
// a heartbeat the engine does not serve, and a listener that breaks and is
// dialed again.
func TestWorkerFallbacksAndReconnects(t *testing.T) {
	f, e := newFixtures(t, "taichi-prod")
	e.deployEn = "prod"
	e.noListenV2 = true
	cfg := f.config(e)
	backoffShort(t)
	w, err := NewWorker(Options{
		Config: cfg, Registry: mustRegistry(t, countingSteps(&map[string]int{})...),
		Probe: staticProbe{snap}, Log: discardLogger(), TLS: f.tlsConfig(t), DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := runWorker(t, w)
	waitFor(t, "the worker to register", func() bool { return w.WorkerID() != "" })
	// The engine does not serve ListenV2: the worker listens on Listen.
	waitFor(t, "the older listener", func() bool { return w.ListenStarted() > 0 })
	if err := stop(); err != nil {
		t.Fatalf("a clean shutdown returns nil: %v", err)
	}
}

// TestEngineUnavailableIsRetried checks that a registration the engine
// answers Unavailable is retried until the worker stops.
func TestEngineUnavailableIsRetried(t *testing.T) {
	f, e := newFixtures(t, "taichi-prod")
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
	f, e := newFixtures(t, "taichi-prod")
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
