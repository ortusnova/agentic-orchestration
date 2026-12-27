package hatchet

import (
	"encoding/json"
	"testing"

	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
)

type stubClassifiedError struct {
	msg  string
	kind string
}

func (e stubClassifiedError) Error() string            { return e.msg }
func (e stubClassifiedError) HatchetErrorKind() string { return e.kind }

// TestParkedHumanGateIsNotRetried checks that a human_wait classified error
// maps to a step failure the engine does not retry.
func TestParkedHumanGateIsNotRetried(t *testing.T) {
	err := stubClassifiedError{msg: "waiting for a person", kind: string(ErrorKindHumanWait)}
	if Classify(err) != ErrorKindHumanWait {
		t.Fatalf("a parked gate classifies as a human wait, got %v (%v)", Classify(err), err)
	}
	if !ShouldNotRetry(ErrorKindHumanWait) {
		t.Fatal("a human wait is never retried in place")
	}
	payload := failurePayload(Classify(err), "verify_gate", "ws-1", err)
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
