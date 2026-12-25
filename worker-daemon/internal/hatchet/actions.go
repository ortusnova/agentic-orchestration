package hatchet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
)

var errNilRegistry = errors.New("hatchet: a deliverable registry is required")

// StepActions are the four lifecycle steps of the engineering Deliverable
// Adapter, in the order the durable wrapper runs them.
var StepActions = []string{
	deliverable.StepPrepareWorkspace,
	deliverable.StepExecuteSession,
	deliverable.StepVerifyGate,
	deliverable.StepShipDeliverable,
}

// EngKind is the deliverable kind the engineering lifecycle runs under.
const EngKind = engineering.Kind

// Action is the Hatchet action name of a deliverable's lifecycle step, e.g.
// "engineering:execute_session".
func Action(deliverableKind, step string) string { return deliverableKind + ":" + step }

// StepFunc runs one step and returns its output, or an error whose type
// Hatchet uses to decide whether to retry.
type StepFunc func(ctx context.Context, in StepInput) (any, error)

// Step is one action a worker runs.
type Step struct {
	Name        string
	Deliverable string
	Step        string
	Run         StepFunc
}

// Registry maps action names to steps.
type Registry struct {
	mu    sync.RWMutex
	steps map[string]Step
}

// NewRegistry returns an empty step registry.
func NewRegistry() *Registry { return &Registry{steps: map[string]Step{}} }

// Register adds steps, refusing duplicates and nameless steps.
func (r *Registry) Register(steps ...Step) error {
	if r == nil {
		return errNilRegistry
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.steps == nil {
		r.steps = map[string]Step{}
	}
	for _, s := range steps {
		if s.Name == "" || s.Run == nil {
			return errors.New("hatchet: a step needs a name and a handler")
		}
		if _, dup := r.steps[s.Name]; dup {
			return fmt.Errorf("hatchet: step %q already registered", s.Name)
		}
		r.steps[s.Name] = s
	}
	return nil
}

// Get returns the step named name.
func (r *Registry) Get(name string) (Step, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.steps[name]
	return s, ok
}

// Names returns the registered action names, sorted.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.steps))
	for name := range r.steps {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// EngineerSteps returns the steps of an engineering Deliverable Adapter: the
// four lifecycle actions, each running its step of the adapter registered
// for EngKind. It fails when no such adapter is registered.
func EngineerSteps(reg *deliverable.Registry) ([]Step, error) {
	if reg == nil {
		return nil, errNilRegistry
	}
	if _, err := reg.Get(EngKind); err != nil {
		return nil, err
	}
	steps := make([]Step, 0, len(StepActions))
	for _, name := range StepActions {
		steps = append(steps, Step{
			Name:        Action(EngKind, name),
			Deliverable: EngKind,
			Step:        name,
			Run: func(ctx context.Context, in StepInput) (any, error) {
				return runStepAction(ctx, reg, name, in)
			},
		})
	}
	return steps, nil
}

// runStepAction runs one lifecycle step of the engineering adapter.
func runStepAction(ctx context.Context, reg *deliverable.Registry, step string, in StepInput) (any, error) {
	ws, err := WorkstreamFrom(in, EngKind)
	if err != nil {
		return nil, err
	}
	adapter, err := reg.Get(EngKind)
	if err != nil {
		return nil, err
	}
	p := StepInputPayload(in)
	if tok, ok := in.Payload["attempt_token"].(string); ok && tok != "" {
		ctx = engineering.WithEgressToken(ctx, tok)
	}
	switch step {
	case deliverable.StepPrepareWorkspace:
		return adapter.PrepareWorkspace(ctx, ws)
	case deliverable.StepExecuteSession:
		return adapter.ExecuteSession(ctx, ws, p.Workspace)
	case deliverable.StepVerifyGate:
		return adapter.VerifyGate(ctx, ws, p.Workspace, p.Session)
	case deliverable.StepShipDeliverable:
		return adapter.ShipDeliverable(ctx, ws, p.Workspace, p.Session, p.Gate)
	}
	return nil, errors.New("hatchet: unknown deliverable step " + step)
}

// InputPayload is what a durable wrapper hands a step: the run's input, and
// what the earlier lifecycle steps produced.
type InputPayload struct {
	Input     json.RawMessage           `json:"input,omitempty"`
	Workspace deliverable.Workspace     `json:"workspace"`
	Session   deliverable.SessionResult `json:"session"`
	Gate      deliverable.GateResult    `json:"gate"`
}

// StepInputPayload reads a step input: the run's input, and what an earlier
// lifecycle step produced when the input carries it.
func StepInputPayload(in StepInput) InputPayload {
	var p InputPayload
	if raw, ok := in.Payload["input"]; ok {
		if b, err := json.Marshal(raw); err == nil {
			p.Input = b
		}
	}
	if p.Input == nil {
		// A bare payload: the whole payload is the run's input.
		rest := make(map[string]any, len(in.Payload))
		for k, v := range in.Payload {
			switch k {
			case "workspace", "session", "gate", "deploy_env", "parents", "triggers", "triggered_by", "user_data", "step_run_errors", "additional_metadata":
			default:
				rest[k] = v
			}
		}
		if len(rest) > 0 {
			if b, err := json.Marshal(rest); err == nil {
				p.Input = b
			}
		}
	}
	for _, f := range []struct {
		parentKeys []string
		payloadKey string
		out        any
	}{
		{[]string{deliverable.StepPrepareWorkspace, "workspace"}, "workspace", &p.Workspace},
		{[]string{deliverable.StepExecuteSession, "session"}, "session", &p.Session},
		{[]string{deliverable.StepVerifyGate, "gate"}, "gate", &p.Gate},
	} {
		loaded := false
		for _, pk := range f.parentKeys {
			if raw, ok := in.Parents[pk]; ok && raw != nil {
				if remarshal(raw, f.out) == nil {
					loaded = true
					break
				}
			}
		}
		if !loaded {
			if raw, ok := in.Payload[f.payloadKey]; ok && raw != nil {
				_ = remarshal(raw, f.out)
			}
		}
	}
	if p.Session.Metadata["head_sha"] == "" && p.Gate.Evidence["head_sha"] != "" {
		if p.Session.Metadata == nil {
			p.Session.Metadata = map[string]string{}
		}
		p.Session.Metadata["head_sha"] = p.Gate.Evidence["head_sha"]
	}
	if len(in.Requirements.Repositories) > 0 && len(p.Input) > 0 {
		var obj map[string]json.RawMessage
		if json.Unmarshal(p.Input, &obj) == nil && obj != nil {
			if _, exists := obj["repositories"]; !exists {
				if rawRepos, err := json.Marshal(in.Requirements.Repositories); err == nil {
					obj["repositories"] = rawRepos
					if merged, err := json.Marshal(obj); err == nil {
						p.Input = merged
					}
				}
			}
		}
	}
	return p
}

// WorkstreamFrom builds the deliverable workstream a step runs for: the
// universal correlation ids the engine handed the step, and the run's input.
func WorkstreamFrom(in StepInput, kind string) (deliverable.WorkstreamContext, error) {
	p := StepInputPayload(in)
	ws := deliverable.WorkstreamContext{
		WorkstreamID: in.Requirements.WorkstreamID,
		TenantID:     in.Requirements.TenantID,
		RunID:        in.WorkflowRunID,
		Deliverable:  kind,
		DeployEnv:    in.Requirements.DeployEnv,
		WorkerID:     in.WorkerID,
		Attempt:      int(in.RetryCount) + 1,
		Input:        p.Input,
	}
	if ws.WorkstreamID == "" {
		ws.WorkstreamID = in.WorkflowRunID
	}
	if err := ws.Validate(); err != nil {
		return ws, err
	}
	return ws, nil
}

func remarshal(v any, out any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}
