package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
)

// engineeringSpec and engineeringPullRequest alias the engineering adapter's
// types so a test's stub SCM implements its interfaces.
type (
	engineeringSpec        = engineering.StorySpec
	engineeringPullRequest = engineering.PullRequest
)

// fakeSCM is a stub SCMClient that records what it was asked to deliver.
type fakeSCM struct {
	mu     sync.Mutex
	opened []string
	merged []string
}

func (f *fakeSCM) EnsurePullRequest(_ context.Context, spec engineeringSpec, headSHA, _ string) (engineeringPullRequest, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened = append(f.opened, spec.StoryID+"@"+headSHA)
	return engineeringPullRequest{Number: 42, URL: "https://github.com/" + spec.Repository + "/pull/42", HeadSHA: headSHA}, nil
}

func (f *fakeSCM) MergePullRequest(_ context.Context, _ engineeringSpec, pr engineeringPullRequest, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.merged = append(f.merged, pr.URL)
	return "merge-sha-999", nil
}

// engineeringAdapterForTest is a Deliverable Adapter over the engineering
// kind that records the order of its steps, the earlier steps' output, and
// the gate a test asks for.
type engineeringAdapterForTest struct {
	scm *fakeSCM

	mu      sync.Mutex
	order   []string
	outputs []string
	human   bool
	shipped bool
}

func (a *engineeringAdapterForTest) Kind() string { return engineering.Kind }

func (a *engineeringAdapterForTest) note(step string, out any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.order = append(a.order, step)
	b, _ := json.Marshal(out)
	a.outputs = append(a.outputs, string(b))
}

func (a *engineeringAdapterForTest) isHuman() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.human
}

func (a *engineeringAdapterForTest) done(i int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.order) > i
}

func (a *engineeringAdapterForTest) output(i int) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if i >= len(a.outputs) {
		return ""
	}
	return a.outputs[i]
}

// spec reads the step input a test sent.
func specOf(ws deliverable.WorkstreamContext) engineering.StorySpec {
	var spec engineering.StorySpec
	if err := json.Unmarshal(ws.Input, &spec); err != nil {
		panic(fmt.Sprintf("the adapter reads the story from the input: %q: %v", ws.Input, err))
	}
	return spec
}

func (a *engineeringAdapterForTest) PrepareWorkspace(_ context.Context, ws deliverable.WorkstreamContext) (deliverable.Workspace, error) {
	spec := specOf(ws)
	out := deliverable.Workspace{RootDir: "/work/" + spec.StoryID, Metadata: map[string]string{"story_id": spec.StoryID}}
	a.note(deliverable.StepPrepareWorkspace, out)
	return out, nil
}

func (a *engineeringAdapterForTest) ExecuteSession(_ context.Context, ws deliverable.WorkstreamContext, space deliverable.Workspace) (deliverable.SessionResult, error) {
	spec := specOf(ws)
	if space.RootDir == "" {
		return deliverable.SessionResult{}, errors.New("engineering: the workspace is not prepared")
	}
	if ws.DeployEnv != "prod" {
		return deliverable.SessionResult{}, fmt.Errorf("%w: %s", deliverable.ErrNotAuthorized, ws.DeployEnv)
	}
	if strings.Contains(string(ws.Input), `"quota":"true"`) || strings.Contains(string(ws.Input), `"quota":true`) {
		return deliverable.SessionResult{}, fmt.Errorf("%w: quota_exceeded", deliverable.ErrQuotaStopped)
	}
	out := deliverable.SessionResult{SessionID: "s-" + spec.StoryID, Metadata: map[string]string{"head_sha": "head-sha-1"}}
	a.note(deliverable.StepExecuteSession, out)
	return out, nil
}

func (a *engineeringAdapterForTest) VerifyGate(_ context.Context, _ deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult) (deliverable.GateResult, error) {
	if session.Metadata["head_sha"] == "" {
		return deliverable.GateResult{}, errors.New("engineering: no head")
	}
	if a.isHuman() {
		out := deliverable.GateResult{NeedsHuman: true, GateName: "human-review", VerdictReason: "waiting for operator review"}
		a.note(deliverable.StepVerifyGate, out)
		return out, nil
	}
	out := deliverable.GateResult{Passed: true, GateName: "engineering-gates"}
	a.note(deliverable.StepVerifyGate, out)
	return out, nil
}

func (a *engineeringAdapterForTest) ShipDeliverable(_ context.Context, ws deliverable.WorkstreamContext, _ deliverable.Workspace, session deliverable.SessionResult, gate deliverable.GateResult) (deliverable.ShipResult, error) {
	if !gate.Passed {
		return deliverable.ShipResult{}, fmt.Errorf("%w: %s", deliverable.ErrGateFailed, gate.GateName)
	}
	spec := specOf(ws)
	pr, err := a.scm.EnsurePullRequest(context.Background(), spec, session.Metadata["head_sha"], "summary")
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	merged, err := a.scm.MergePullRequest(context.Background(), spec, pr, "squash")
	if err != nil {
		return deliverable.ShipResult{}, err
	}
	a.mu.Lock()
	a.shipped = true
	a.mu.Unlock()
	out := deliverable.ShipResult{Shipped: true, ArtifactURL: pr.URL, CommitSHA: merged, Metadata: map[string]string{"merged": "true"}}
	a.note(deliverable.StepShipDeliverable, out)
	return out, nil
}

// testT is the subset of testing.TB a helper uses.
type testT interface {
	Helper()
	Fatalf(string, ...any)
}

func envelopeF(t testT, input string) string {
	t.Helper()
	s, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID: "ws-eng-99",
		DeployEnv:    "prod",
		Input:        json.RawMessage(input),
	})
	if err != nil {
		panic(err)
	}
	return s
}

// withKey sets a field of a story's input, as the wrapper threading one
// step's output into the next does. A string value is JSON when it parses,
// and a plain string otherwise.
func withKey(input, key string, value any) string {
	var m map[string]any
	if err := json.Unmarshal([]byte(input), &m); err != nil {
		panic(err)
	}
	var v any
	if raw, ok := value.(string); ok {
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			v = raw
		}
	} else {
		v = value
	}
	m[key] = v
	b, _ := json.Marshal(m)
	return string(b)
}

func deliverableSteps() []string { return StepActions }

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
