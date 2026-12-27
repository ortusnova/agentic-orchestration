package deliverable

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestDeliverableErrorsClassifyWithoutHatchetCoupling(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		want hatchet.ErrorKind
	}{
		"quota":          {ErrQuotaStopped, hatchet.ErrorKindQuota},
		"human_wait":     {ErrHumanWait, hatchet.ErrorKindHumanWait},
		"not_authorized": {ErrNotAuthorized, hatchet.ErrorKindNotAuthorized},
		"gate_failed":    {ErrGateFailed, hatchet.ErrorKindFail},
		"unknown":        {ErrUnknownAdapter, hatchet.ErrorKindFail},
	}
	for name, tc := range cases {
		if got := hatchet.Classify(tc.err); got != tc.want {
			t.Errorf("%s: Classify = %q, want %q", name, got, tc.want)
		}
	}
	ra := &RetryAfterError{After: 7 * time.Second, Err: errors.New("busy")}
	if dur, ok := hatchet.RetryAfter(ra); !ok || dur != 7*time.Second {
		t.Fatalf("RetryAfter = (%v, %t), want (7s, true)", dur, ok)
	}
}

func TestStepInputPayloadPropagatesRepositoriesAndWorkstreamTenant(t *testing.T) {
	t.Parallel()
	req := hatchet.StepRequirements{
		WorkstreamID: "ws-tenant-9",
		TenantID:     "tenant-acme",
		DeployEnv:    "prod",
		Repositories: []protocol.RunRepository{
			{Repo: "example-org/estate", Ref: "main", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
			{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Mount: ".repos/homelab", Env: "HOMELAB_DIR"},
		},
	}
	in := hatchet.StepInput{
		WorkflowRunID: "run-9",
		WorkerID:      "worker-1",
		Requirements:  req,
		Payload: map[string]any{
			"input": map[string]any{
				"story_id":   "multi-1",
				"repository": "example-org/estate",
				"branch":     "ao/multi-1",
			},
		},
	}
	p := StepInputPayload(in)
	var decoded struct {
		Repositories []protocol.RunRepository `json:"repositories"`
	}
	if err := json.Unmarshal(p.Input, &decoded); err != nil {
		t.Fatalf("unmarshal input: %v", err)
	}
	if len(decoded.Repositories) != 2 {
		t.Fatalf("propagated repositories = %+v, want 2", decoded.Repositories)
	}
	ws, err := WorkstreamFrom(in, "engineering")
	if err != nil {
		t.Fatalf("WorkstreamFrom: %v", err)
	}
	if ws.TenantID != "tenant-acme" || ws.WorkstreamID != "ws-tenant-9" {
		t.Fatalf("unexpected WorkstreamContext: %+v", ws)
	}
}

type parkedTestAdapter struct{}

func (parkedTestAdapter) Kind() string { return "parked" }
func (parkedTestAdapter) PrepareWorkspace(context.Context, WorkstreamContext) (Workspace, error) {
	return Workspace{RootDir: "/w"}, nil
}
func (parkedTestAdapter) ExecuteSession(context.Context, WorkstreamContext, Workspace) (SessionResult, error) {
	return SessionResult{Metadata: map[string]string{"head_sha": "h1"}}, nil
}
func (parkedTestAdapter) VerifyGate(context.Context, WorkstreamContext, Workspace, SessionResult) (GateResult, error) {
	return GateResult{NeedsHuman: true, GateName: "human-review", VerdictReason: "waiting for a person"}, nil
}
func (parkedTestAdapter) ShipDeliverable(context.Context, WorkstreamContext, Workspace, SessionResult, GateResult) (ShipResult, error) {
	panic("a parked gate must never ship")
}

func TestParkedHumanGateClassifiesAsNonRetryableHumanWait(t *testing.T) {
	t.Parallel()
	reg := NewRegistry()
	if err := reg.Register(parkedTestAdapter{}); err != nil {
		t.Fatal(err)
	}
	ws := WorkstreamContext{
		WorkstreamID: "ws-1", RunID: "run-1", Deliverable: "parked", DeployEnv: "prod",
		Input: json.RawMessage(`{}`),
	}
	_, err := Run(context.Background(), reg, ws, nil)
	if !errors.Is(err, ErrHumanWait) {
		t.Fatalf("Run err = %v, want ErrHumanWait", err)
	}
	if got := hatchet.Classify(err); got != hatchet.ErrorKindHumanWait || !hatchet.ShouldNotRetry(got) {
		t.Fatalf("Classify = %q (shouldNotRetry=%t), want human_wait/true", got, hatchet.ShouldNotRetry(got))
	}
}
