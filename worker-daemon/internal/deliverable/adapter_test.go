package deliverable

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type stubAdapter struct {
	kind    string
	steps   []string
	prepErr error
	execErr error
	gateRes GateResult
	gateErr error
	shipRes ShipResult
	shipErr error
}

func (s *stubAdapter) Kind() string { return s.kind }

func (s *stubAdapter) PrepareWorkspace(_ context.Context, ws WorkstreamContext) (Workspace, error) {
	s.steps = append(s.steps, StepPrepareWorkspace)
	if s.prepErr != nil {
		return Workspace{}, s.prepErr
	}
	return Workspace{RootDir: "/tmp/" + ws.WorkstreamID}, nil
}

func (s *stubAdapter) ExecuteSession(_ context.Context, ws WorkstreamContext, _ Workspace) (SessionResult, error) {
	s.steps = append(s.steps, StepExecuteSession)
	if s.execErr != nil {
		return SessionResult{}, s.execErr
	}
	return SessionResult{SessionID: "sess-" + ws.RunID, Summary: "done"}, nil
}

func (s *stubAdapter) VerifyGate(_ context.Context, _ WorkstreamContext, _ Workspace, _ SessionResult) (GateResult, error) {
	s.steps = append(s.steps, StepVerifyGate)
	return s.gateRes, s.gateErr
}

func (s *stubAdapter) ShipDeliverable(_ context.Context, _ WorkstreamContext, _ Workspace, _ SessionResult, _ GateResult) (ShipResult, error) {
	s.steps = append(s.steps, StepShipDeliverable)
	return s.shipRes, s.shipErr
}

type recordingObserver struct {
	events []string
}

func (o *recordingObserver) OnStepStart(_ context.Context, _ WorkstreamContext, step string) {
	o.events = append(o.events, "start:"+step)
}

func (o *recordingObserver) OnStepEnd(_ context.Context, _ WorkstreamContext, step string, err error) {
	if err != nil {
		o.events = append(o.events, "err:"+step)
		return
	}
	o.events = append(o.events, "ok:"+step)
}

func TestRegistryAndPipelineOrder(t *testing.T) {
	reg := NewRegistry()
	a := &stubAdapter{
		kind:    "engineering",
		gateRes: GateResult{Passed: true, GateName: "ci+criteria"},
		shipRes: ShipResult{Shipped: true, ArtifactURL: "https://github.com/ortusnova/homelab/pull/999"},
	}
	if err := reg.Register(a); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(a); err == nil {
		t.Fatalf("duplicate adapter registration must fail")
	}

	ws := WorkstreamContext{
		WorkstreamID: "ws-100",
		RunID:        "run-1",
		Deliverable:  "engineering",
		DeployEnv:    "prod",
		WorkerID:     "worker-gpu-1-prod",
		Attempt:      1,
	}
	obs := &recordingObserver{}
	out, err := Run(context.Background(), reg, ws, obs)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	wantSteps := []string{StepPrepareWorkspace, StepExecuteSession, StepVerifyGate, StepShipDeliverable}
	if !slices.Equal(a.steps, wantSteps) {
		t.Fatalf("steps = %v, want %v", a.steps, wantSteps)
	}
	if !out.Ship.Shipped || out.Session.SessionID != "sess-run-1" {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if len(obs.events) != 8 || obs.events[0] != "start:prepare_workspace" || obs.events[7] != "ok:ship_deliverable" {
		t.Fatalf("unexpected observer events: %v", obs.events)
	}
}

func TestPipelineHaltsOnHumanWaitAndGateFailure(t *testing.T) {
	t.Run("human_wait_never_ships", func(t *testing.T) {
		reg := NewRegistry()
		a := &stubAdapter{
			kind:    "engineering",
			gateRes: GateResult{Passed: false, NeedsHuman: true, GateName: "human-review", VerdictReason: "needs operator sign-off"},
		}
		_ = reg.Register(a)
		ws := WorkstreamContext{WorkstreamID: "ws-1", RunID: "r-1", Deliverable: "engineering", DeployEnv: "prod"}
		_, err := Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, ErrHumanWait) {
			t.Fatalf("err = %v, want ErrHumanWait", err)
		}
		if slices.Contains(a.steps, StepShipDeliverable) {
			t.Fatalf("ShipDeliverable must not run when gate needs human approval")
		}
	})

	t.Run("gate_failed_never_ships", func(t *testing.T) {
		reg := NewRegistry()
		a := &stubAdapter{
			kind:    "engineering",
			gateRes: GateResult{Passed: false, GateName: "ci", VerdictReason: "unit tests failed"},
		}
		_ = reg.Register(a)
		ws := WorkstreamContext{WorkstreamID: "ws-2", RunID: "r-2", Deliverable: "engineering", DeployEnv: "dev"}
		_, err := Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, ErrGateFailed) {
			t.Fatalf("err = %v, want ErrGateFailed", err)
		}
		if slices.Contains(a.steps, StepShipDeliverable) {
			t.Fatalf("ShipDeliverable must not run when gate failed")
		}
	})

	t.Run("quota_stop_halts_after_session", func(t *testing.T) {
		reg := NewRegistry()
		a := &stubAdapter{kind: "engineering", execErr: ErrQuotaStopped}
		_ = reg.Register(a)
		ws := WorkstreamContext{WorkstreamID: "ws-3", RunID: "r-3", Deliverable: "engineering", DeployEnv: "prod"}
		_, err := Run(context.Background(), reg, ws, nil)
		if !errors.Is(err, ErrQuotaStopped) {
			t.Fatalf("err = %v, want ErrQuotaStopped", err)
		}
		if slices.Contains(a.steps, StepVerifyGate) || slices.Contains(a.steps, StepShipDeliverable) {
			t.Fatalf("downstream steps must not run after quota stop: %v", a.steps)
		}
	})

	t.Run("unknown_adapter_and_invalid_context", func(t *testing.T) {
		reg := NewRegistry()
		if _, err := Run(context.Background(), reg, WorkstreamContext{WorkstreamID: "w", RunID: "r", Deliverable: "missing", DeployEnv: "dev"}, nil); !errors.Is(err, ErrUnknownAdapter) {
			t.Fatalf("want ErrUnknownAdapter, got %v", err)
		}
		if _, err := Run(context.Background(), reg, WorkstreamContext{}, nil); err == nil {
			t.Fatalf("empty WorkstreamContext must fail validation")
		}
	})
}
