package deliverable

import (
	"encoding/json"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
)

// StepActions are the four canonical lifecycle steps of a Deliverable Adapter,
// in the order the durable wrapper executes them.
var StepActions = []string{
	StepPrepareWorkspace,
	StepExecuteSession,
	StepVerifyGate,
	StepShipDeliverable,
}

// InputPayload is what a durable wrapper hands a step: the run's input, and
// what the earlier lifecycle steps produced.
type InputPayload struct {
	Input     json.RawMessage `json:"input,omitempty"`
	Workspace Workspace       `json:"workspace"`
	Session   SessionResult   `json:"session"`
	Gate      GateResult      `json:"gate"`
}

// StepInputPayload reads a Hatchet step input: the run's input, and what an
// earlier lifecycle step produced when the input carries it.
func StepInputPayload(in hatchet.StepInput) InputPayload {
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
		{[]string{StepPrepareWorkspace, "workspace"}, "workspace", &p.Workspace},
		{[]string{StepExecuteSession, "session"}, "session", &p.Session},
		{[]string{StepVerifyGate, "gate"}, "gate", &p.Gate},
	} {
		loaded := false
		for _, pk := range f.parentKeys {
			if raw, ok := in.Parents[pk]; ok && raw != nil {
				if remarshalStepPayload(raw, f.out) == nil {
					loaded = true
					break
				}
			}
		}
		if !loaded {
			if raw, ok := in.Payload[f.payloadKey]; ok && raw != nil {
				_ = remarshalStepPayload(raw, f.out)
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

// WorkstreamFrom builds the deliverable WorkstreamContext a step runs for: the
// universal correlation IDs the engine handed the step, and the run's input.
func WorkstreamFrom(in hatchet.StepInput, kind string) (WorkstreamContext, error) {
	p := StepInputPayload(in)
	ws := WorkstreamContext{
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

func remarshalStepPayload(v any, out any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}
