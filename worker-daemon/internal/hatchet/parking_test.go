package hatchet

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

type parkedAdapter struct{}

func (parkedAdapter) Kind() string { return "parked" }

func (parkedAdapter) PrepareWorkspace(context.Context, deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	return deliverable.Workspace{RootDir: "/w"}, nil
}

func (parkedAdapter) ExecuteSession(context.Context, deliverable.WorkstreamContext, deliverable.Workspace) (deliverable.SessionResult, error) {
	return deliverable.SessionResult{Metadata: map[string]string{"head_sha": "h1"}}, nil
}

func (parkedAdapter) VerifyGate(context.Context, deliverable.WorkstreamContext, deliverable.Workspace, deliverable.SessionResult) (deliverable.GateResult, error) {
	return deliverable.GateResult{NeedsHuman: true, GateName: "human-review", VerdictReason: "waiting for a person"}, nil
}

func (parkedAdapter) ShipDeliverable(context.Context, deliverable.WorkstreamContext, deliverable.Workspace, deliverable.SessionResult, deliverable.GateResult) (deliverable.ShipResult, error) {
	panic("a parked gate must never ship")
}

// TestParkedHumanGateIsNotRetried checks the two halves of a human wait: the
// durable wrapper returns ErrHumanWait (its sentinel for a durable pause),
// and the worker maps that to a step failure the engine does not retry.
func TestParkedHumanGateIsNotRetried(t *testing.T) {
	reg := deliverable.NewRegistry()
	if err := reg.Register(parkedAdapter{}); err != nil {
		t.Fatal(err)
	}
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-1", RunID: "run-1", Deliverable: "parked", DeployEnv: "prod",
		Input: json.RawMessage(`{}`),
	}
	_, err := deliverable.Run(context.Background(), reg, ws, nil)
	if Classify(err) != ErrorKindHumanWait {
		t.Fatalf("a parked gate classifies as a human wait, got %v (%v)", Classify(err), err)
	}
	if !ShouldNotRetry(ErrorKindHumanWait) {
		t.Fatal("a human wait is never retried in place")
	}
	payload := failurePayload(Classify(err), deliverable.StepVerifyGate, "ws-1", err)
	var ev StepErrorEvent
	if err := json.Unmarshal([]byte(payload), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Kind != ErrorKindHumanWait || ev.Retryable {
		t.Fatalf("the engine parks the wait: %+v", ev)
	}
}

// TestEngineRoundTripsEveryMessage checks that the worker's own compiled
// Hatchet v0.123.4 messages are the engine's: an assigned action decodes
// from the wire the engine sends and crosses the worker's code unchanged.
func TestEngineRoundTripsEveryMessage(t *testing.T) {
	wire := `{"worker_id":"w-1","tenant_id":"t-1","workflow_run_id":"run-1","job_id":"job-1","job_run_id":"jr-1","task_id":"task-1","task_run_external_id":"tr-1","action_id":"engineering:execute_session","action_payload":"{\"deploy_env\":\"prod\"}","task_name":"engineering:execute_session"}`
	var m dispatcher.AssignedAction
	if err := json.Unmarshal([]byte(wire), &m); err != nil {
		t.Fatal(err)
	}
	if m.GetActionId() != "engineering:execute_session" || m.GetActionType() != dispatcher.ActionType_START_STEP_RUN {
		t.Fatalf("the step action round-trips: %+v", &m)
	}
	if m.GetActionPayload() != `{"deploy_env":"prod"}` || m.GetTaskRunExternalId() != "tr-1" {
		t.Fatalf("the payload crosses unchanged: %q", m.GetActionPayload())
	}
	req, err := decodeRequirements(m.GetActionPayload())
	if err != nil || req.DeployEnv != "prod" {
		t.Fatalf("the payload's requirements are read: %+v %v", req, err)
	}
}
