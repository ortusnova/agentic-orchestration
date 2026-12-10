package hatchet

import (
	"encoding/json"
	"fmt"
)

// StepEnvelope is the action payload the durable wrapper gives every step of
// its DAG: the run's input, and the scheduling requirements of the step that
// runs it. UnmarshalJSON also reads a bare payload whose input segments and
// requirements sit at the top.
type StepEnvelope struct {
	// WorkstreamID names the workstream, when the input carries one.
	WorkstreamID string `json:"workstream_id,omitempty"`
	// Branch names the workstream's branch, when the input carries one.
	Branch string `json:"branch,omitempty"`
	// Input is the run's input as given.
	Input json.RawMessage `json:"input,omitempty"`
	// DeployEnv, Nested, GPU and the resource minimums are the step's
	// scheduling requirements, matched against this worker's labels.
	DeployEnv         string            `json:"deploy_env"`
	Nested            bool              `json:"nested,omitempty"`
	GPU               string            `json:"gpu,omitempty"`
	MinCPU            int               `json:"min_cpu,omitempty"`
	MinMemGiB         int               `json:"min_mem_gib,omitempty"`
	MinDiskGiB        int               `json:"min_disk_gib,omitempty"`
	PreferredWorkerID string            `json:"preferred_worker_id,omitempty"`
	StickyRequired    bool              `json:"sticky_required,omitempty"`
	RequiredLabels    map[string]string `json:"required_labels,omitempty"`
}

// Requirements is the envelope's scheduling requirements.
func (e StepEnvelope) Requirements() StepRequirements {
	return StepRequirements{
		DeployEnv:         e.DeployEnv,
		WorkstreamID:      e.WorkstreamID,
		Nested:            e.Nested,
		GPU:               e.GPU,
		MinCPU:            e.MinCPU,
		MinMemGiB:         e.MinMemGiB,
		MinDiskGiB:        e.MinDiskGiB,
		PreferredWorkerID: e.PreferredWorkerID,
		StickyRequired:    e.StickyRequired,
		RequiredLabels:    e.RequiredLabels,
	}
}

// Payload is what a step's handler reads: the run's input as given, and the
// requirements the step declared.
type Payload struct {
	Input        json.RawMessage `json:"input,omitempty"`
	DeployEnv    string          `json:"deploy_env"`
	WorkstreamID string          `json:"workstream_id,omitempty"`
	Branch       string          `json:"branch,omitempty"`
}

// UnmarshalJSON reads both the wrapper's envelope, whose input is nested
// under "input", and a bare input whose fields sit at the top, so a step
// runs from either.
func (e *StepEnvelope) UnmarshalJSON(b []byte) error {
	type plain StepEnvelope
	var p plain
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		return err
	}
	if _, ok := top["input"]; !ok {
		p.Input = append(json.RawMessage(nil), b...)
	}
	if p.WorkstreamID == "" {
		for _, k := range []string{"workstream_id", "workstream"} {
			var s string
			if raw, ok := top[k]; ok && json.Unmarshal(raw, &s) == nil && s != "" {
				p.WorkstreamID = s
				break
			}
		}
	}
	*e = StepEnvelope(p)
	return nil
}

// unmarshalLoose reads a step's requirements and the loose payload it
// carries.
func unmarshalLoose(b []byte, req *StepRequirements) error {
	var env StepEnvelope
	if err := json.Unmarshal(b, &env); err != nil {
		return fmt.Errorf("hatchet: decode the step's payload: %w", err)
	}
	*req = env.Requirements()
	if len(env.Input) > 0 {
		raw := map[string]any{}
		if err := json.Unmarshal(env.Input, &raw); err == nil {
			req.Raw = raw
		}
	} else {
		raw := map[string]any{}
		if err := json.Unmarshal(b, &raw); err == nil {
			req.Raw = raw
		}
	}
	return nil
}

// EncodeEnvelope renders a step's action payload: the run's input, and the
// requirements of the step that runs it. It is what the durable wrapper puts
// in a task's inputs.
func EncodeEnvelope(env StepEnvelope) (string, error) {
	if env.DeployEnv == "" {
		return "", fmt.Errorf("hatchet: an envelope needs deploy_env")
	}
	b, err := json.Marshal(env)
	if err != nil {
		return "", fmt.Errorf("hatchet: encode envelope: %w", err)
	}
	return string(b), nil
}
