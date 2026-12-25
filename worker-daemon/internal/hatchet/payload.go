package hatchet

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// StepEnvelope is the action payload the durable wrapper gives every step of
// its DAG: the run's input, and the scheduling requirements of the step that
// runs it. UnmarshalJSON also reads a bare payload whose input segments and
// requirements sit at the top.
type StepEnvelope struct {
	// WorkstreamID names the workstream, when the input carries one.
	WorkstreamID string `json:"workstream_id,omitempty"`
	// TenantID scopes multi-tenant execution, checkpoints, tokens, and telemetry.
	TenantID string `json:"tenant_id,omitempty"`
	// Branch names the workstream's branch, when the input carries one.
	Branch string `json:"branch,omitempty"`
	// Input is the run's input as given.
	Input json.RawMessage `json:"input,omitempty"`
	// DeployEnv, Nested, GPU and the resource bounds are the step's
	// scheduling requirements, matched against this worker's labels.
	// Capability predicates (deploy_env, nested, gpu, gpu_vram_gib,
	// gpu_arch, os, arch, backend, required_labels) are hard eligibility
	// tests; the resource bounds are three independent {min, max} axes.
	// An axis may be the flat protocol 1 min_cpu, min_mem_gib or
	// min_disk_gib, a {min, max} object, or both.
	DeployEnv         string                   `json:"deploy_env"`
	Nested            bool                     `json:"nested,omitempty"`
	GPU               string                   `json:"gpu,omitempty"`
	GPUVRAMGiB        float64                  `json:"gpu_vram_gib,omitempty"`
	GPUArch           string                   `json:"gpu_arch,omitempty"`
	OS                string                   `json:"os,omitempty"`
	Arch              string                   `json:"arch,omitempty"`
	Backend           string                   `json:"backend,omitempty"`
	MinCPU            json.RawMessage          `json:"min_cpu,omitempty"`
	MaxCPU            int                      `json:"max_cpu,omitempty"`
	MinMemGiB         json.RawMessage          `json:"min_mem_gib,omitempty"`
	MaxMemGiB         int                      `json:"max_mem_gib,omitempty"`
	MinDiskGiB        json.RawMessage          `json:"min_disk_gib,omitempty"`
	MaxDiskGiB        int                      `json:"max_disk_gib,omitempty"`
	PreferredWorkerID string                   `json:"preferred_worker_id,omitempty"`
	StickyRequired    bool                     `json:"sticky_required,omitempty"`
	RequiredPacks     []string                 `json:"required_packs,omitempty"`
	RequiredBaselines []string                 `json:"required_baselines,omitempty"`
	RequiredLabels    map[string]string        `json:"required_labels,omitempty"`
	Repositories      []protocol.RunRepository `json:"repositories,omitempty"`
}

// Requirements is the envelope's scheduling requirements. If any axis
// fails to parse, that axis stays zero (failing closed on [RequirementsErr]).
func (e StepEnvelope) Requirements() StepRequirements {
	req, _ := e.RequirementsErr()
	return req
}

// RequirementsErr returns the envelope's scheduling requirements, failing on
// malformed bounds or conflicting min/max values.
func (e StepEnvelope) RequirementsErr() (StepRequirements, error) {
	req := StepRequirements{
		DeployEnv:         e.DeployEnv,
		WorkstreamID:      e.WorkstreamID,
		TenantID:          e.TenantID,
		Nested:            e.Nested,
		GPU:               e.GPU,
		GPUVRAMGiB:        e.GPUVRAMGiB,
		GPUArch:           e.GPUArch,
		OS:                e.OS,
		Arch:              e.Arch,
		Backend:           e.Backend,
		MaxCPU:            e.MaxCPU,
		MaxMemGiB:         e.MaxMemGiB,
		MaxDiskGiB:        e.MaxDiskGiB,
		PreferredWorkerID: e.PreferredWorkerID,
		StickyRequired:    e.StickyRequired,
		RequiredPacks:     slices.Clone(e.RequiredPacks),
		RequiredBaselines: slices.Clone(e.RequiredBaselines),
		RequiredLabels:    e.RequiredLabels,
		Repositories:      cloneRepositories(e.Repositories),
	}
	for _, a := range []struct {
		name string
		raw  json.RawMessage
		min  *int
		max  *int
	}{
		{"min_cpu", e.MinCPU, &req.MinCPU, &req.MaxCPU},
		{"min_mem_gib", e.MinMemGiB, &req.MinMemGiB, &req.MaxMemGiB},
		{"min_disk_gib", e.MinDiskGiB, &req.MinDiskGiB, &req.MaxDiskGiB},
	} {
		lo, hi, has, err := parseEnvelopeAxis(a.raw)
		if err != nil {
			return StepRequirements{}, fmt.Errorf("%s: %w", a.name, err)
		}
		if !has {
			continue
		}
		*a.min = lo
		if *a.max == 0 {
			*a.max = hi
		} else if hi > *a.min && *a.max != hi {
			return StepRequirements{}, fmt.Errorf("%s: conflicting max (%d vs %d)", a.name, hi, *a.max)
		}
	}
	if err := req.Validate(); err != nil {
		return StepRequirements{}, err
	}
	return req, nil
}

// parseEnvelopeAxis reads one envelope axis: a flat scalar min, a {min, max}
// object, or empty/null (has=false).
func parseEnvelopeAxis(raw json.RawMessage) (lo, hi int, has bool, err error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, 0, false, nil
	}
	lo, hi, isRange, err := parseAxisBounds(trimmed)
	if err != nil {
		return 0, 0, false, err
	}
	if isRange {
		return lo, hi, true, nil
	}
	return lo, lo, true, nil
}

// Payload is what a step's handler reads: the run's input as given, and the
// requirements the step declared.
type Payload struct {
	Input        json.RawMessage          `json:"input,omitempty"`
	DeployEnv    string                   `json:"deploy_env"`
	WorkstreamID string                   `json:"workstream_id,omitempty"`
	TenantID     string                   `json:"tenant_id,omitempty"`
	Branch       string                   `json:"branch,omitempty"`
	Repositories []protocol.RunRepository `json:"repositories,omitempty"`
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

// decodePayloadBytes reads a step's requirements and loose payload, supporting
// StepEnvelope, bare payloads, and Hatchet v1 V1StepRunData (input, parents,
// user_data, additional_metadata).
func decodePayloadBytes(b []byte, additionalMeta string) (StepRequirements, map[string]any, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		return StepRequirements{}, nil, fmt.Errorf("hatchet: decode the step's payload: %w", err)
	}

	var req StepRequirements
	if meta := strings.TrimSpace(additionalMeta); meta != "" {
		if err := mergeRequirementJSON([]byte(meta), &req); err != nil {
			return StepRequirements{}, nil, fmt.Errorf("hatchet: decode additional_metadata: %w", err)
		}
	}
	if rawMeta, ok := top["additional_metadata"]; ok {
		if metaBytes := unwrapObjectOrJSONString(rawMeta); len(metaBytes) > 0 {
			if err := mergeRequirementJSON(metaBytes, &req); err != nil {
				return StepRequirements{}, nil, fmt.Errorf("hatchet: decode payload additional_metadata: %w", err)
			}
		}
	}
	if rawUserData, ok := top["user_data"]; ok && isJSONObject(rawUserData) {
		if err := mergeRequirementJSON(rawUserData, &req); err != nil {
			return StepRequirements{}, nil, fmt.Errorf("hatchet: decode user_data: %w", err)
		}
	}
	if err := mergeRequirementJSON(b, &req); err != nil {
		return StepRequirements{}, nil, fmt.Errorf("hatchet: decode the step's payload: %w", err)
	}
	rawInput, hasInput := top["input"]
	if hasInput && isJSONObject(rawInput) {
		if err := mergeRequirementJSON(rawInput, &req); err != nil {
			return StepRequirements{}, nil, fmt.Errorf("hatchet: decode step input: %w", err)
		}
		raw := map[string]any{}
		if err := json.Unmarshal(rawInput, &raw); err == nil {
			req.Raw = raw
		}
	} else {
		raw := map[string]any{}
		if err := json.Unmarshal(b, &raw); err == nil {
			req.Raw = raw
		}
	}

	var parents map[string]any
	if rawParents, ok := top["parents"]; ok && isJSONObject(rawParents) {
		_ = json.Unmarshal(rawParents, &parents)
	}
	if err := req.Validate(); err != nil {
		return StepRequirements{}, nil, fmt.Errorf("hatchet: invalid step requirements: %w", err)
	}
	return req, parents, nil
}

func mergeRequirementJSON(b []byte, dst *StepRequirements) error {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil {
		return err
	}
	var layer StepRequirements
	if err := json.Unmarshal(b, &layer); err != nil {
		return err
	}
	if layer.WorkstreamID == "" {
		if raw, ok := obj["workstream"]; ok {
			var s string
			if json.Unmarshal(raw, &s) == nil && s != "" {
				layer.WorkstreamID = s
			}
		}
	}
	return mergeRequirements(dst, layer)
}

func mergeRequirements(dst *StepRequirements, layer StepRequirements) error {
	if layer.DeployEnv != "" {
		if dst.DeployEnv != "" && dst.DeployEnv != layer.DeployEnv {
			return fmt.Errorf("conflicting deploy_env (%q vs %q)", dst.DeployEnv, layer.DeployEnv)
		}
		dst.DeployEnv = layer.DeployEnv
	}
	if layer.WorkstreamID != "" {
		if dst.WorkstreamID != "" && dst.WorkstreamID != layer.WorkstreamID {
			return fmt.Errorf("conflicting workstream_id (%q vs %q)", dst.WorkstreamID, layer.WorkstreamID)
		}
		dst.WorkstreamID = layer.WorkstreamID
	}
	if layer.TenantID != "" {
		if dst.TenantID != "" && dst.TenantID != layer.TenantID {
			return fmt.Errorf("conflicting tenant_id (%q vs %q)", dst.TenantID, layer.TenantID)
		}
		dst.TenantID = layer.TenantID
	}
	if layer.GPU != "" {
		if dst.GPU != "" && dst.GPU != layer.GPU {
			return fmt.Errorf("conflicting gpu (%q vs %q)", dst.GPU, layer.GPU)
		}
		dst.GPU = layer.GPU
	}
	for _, s := range []struct {
		name     string
		dst, set *string
	}{
		{"gpu_arch", &dst.GPUArch, &layer.GPUArch},
		{"os", &dst.OS, &layer.OS},
		{"arch", &dst.Arch, &layer.Arch},
		{"backend", &dst.Backend, &layer.Backend},
	} {
		if *s.set == "" {
			continue
		}
		if *s.dst != "" && *s.dst != *s.set {
			return fmt.Errorf("conflicting %s (%q vs %q)", s.name, *s.dst, *s.set)
		}
		*s.dst = *s.set
	}
	if math.IsNaN(layer.GPUVRAMGiB) || math.IsInf(layer.GPUVRAMGiB, 0) || layer.GPUVRAMGiB < 0 {
		return fmt.Errorf("invalid gpu_vram_gib %g", layer.GPUVRAMGiB)
	}
	if layer.GPUVRAMGiB != 0 {
		if dst.GPUVRAMGiB != 0 && dst.GPUVRAMGiB != layer.GPUVRAMGiB {
			return fmt.Errorf("conflicting gpu_vram_gib (%g vs %g)", dst.GPUVRAMGiB, layer.GPUVRAMGiB)
		}
		dst.GPUVRAMGiB = layer.GPUVRAMGiB
	}
	if layer.PreferredWorkerID != "" {
		if dst.PreferredWorkerID != "" && dst.PreferredWorkerID != layer.PreferredWorkerID {
			return fmt.Errorf("conflicting preferred_worker_id (%q vs %q)", dst.PreferredWorkerID, layer.PreferredWorkerID)
		}
		dst.PreferredWorkerID = layer.PreferredWorkerID
	}
	dst.Nested = dst.Nested || layer.Nested
	dst.StickyRequired = dst.StickyRequired || layer.StickyRequired
	if layer.MinCPU < 0 || layer.MaxCPU < 0 || layer.MinMemGiB < 0 || layer.MaxMemGiB < 0 || layer.MinDiskGiB < 0 || layer.MaxDiskGiB < 0 {
		return errors.New("negative resource bound")
	}
	dst.MinCPU = max(dst.MinCPU, layer.MinCPU)
	dst.MinMemGiB = max(dst.MinMemGiB, layer.MinMemGiB)
	dst.MinDiskGiB = max(dst.MinDiskGiB, layer.MinDiskGiB)
	dst.MaxCPU = max(dst.MaxCPU, layer.MaxCPU)
	dst.MaxMemGiB = max(dst.MaxMemGiB, layer.MaxMemGiB)
	dst.MaxDiskGiB = max(dst.MaxDiskGiB, layer.MaxDiskGiB)
	for _, a := range []struct {
		name     string
		min, max int
	}{
		{"cpu", dst.MinCPU, dst.MaxCPU},
		{"mem_gib", dst.MinMemGiB, dst.MaxMemGiB},
		{"disk_gib", dst.MinDiskGiB, dst.MaxDiskGiB},
	} {
		if a.max != 0 && a.max < a.min {
			return fmt.Errorf("conflicting %s bounds: max %d is below min %d", a.name, a.max, a.min)
		}
	}
	if len(layer.RequiredPacks) > 0 {
		dst.RequiredPacks = sortedUniqueTrimmed(append(slices.Clone(dst.RequiredPacks), layer.RequiredPacks...))
	}
	if len(layer.RequiredBaselines) > 0 {
		merged, err := mergeBaselineRequirements(dst.RequiredBaselines, layer.RequiredBaselines)
		if err != nil {
			return err
		}
		dst.RequiredBaselines = merged
	}
	if len(layer.RequiredLabels) > 0 {
		if dst.RequiredLabels == nil {
			dst.RequiredLabels = make(map[string]string, len(layer.RequiredLabels))
		}
		for k, v := range layer.RequiredLabels {
			if prev, ok := dst.RequiredLabels[k]; ok && prev != v {
				return fmt.Errorf("conflicting required_labels[%q] (%q vs %q)", k, prev, v)
			}
		}
		maps.Copy(dst.RequiredLabels, layer.RequiredLabels)
	}
	if len(layer.Repositories) > 0 {
		if len(dst.Repositories) == 0 {
			dst.Repositories = cloneRepositories(layer.Repositories)
		} else if !slices.EqualFunc(dst.Repositories, layer.Repositories, func(a, b protocol.RunRepository) bool { return a.Equal(b) }) {
			return errors.New("conflicting repositories declarations across payload layers")
		}
	}
	return nil
}

func cloneRepositories(repos []protocol.RunRepository) []protocol.RunRepository {
	if len(repos) == 0 {
		return nil
	}
	out := make([]protocol.RunRepository, len(repos))
	for i, r := range repos {
		out[i] = r.Clone()
	}
	return out
}

func mergeBaselineRequirements(dst, layer []string) ([]string, error) {
	byName := make(map[string]string, len(dst)+len(layer))
	for _, spec := range append(slices.Clone(dst), layer...) {
		name, wantHash, ok := parseBaselineRequirement(spec)
		if !ok {
			return nil, fmt.Errorf("invalid required_baselines entry %q", spec)
		}
		prev, exists := byName[name]
		if !exists {
			byName[name] = wantHash
			continue
		}
		if wantHash != "" {
			if prev != "" && prev != wantHash {
				return nil, fmt.Errorf("conflicting required_baselines[%q] (%q vs %q)", name, prev, wantHash)
			}
			byName[name] = wantHash
		}
	}
	names := sortedKeys(byName)
	out := make([]string, 0, len(names))
	for _, name := range names {
		if h := byName[name]; h != "" {
			out = append(out, name+"="+h)
		} else {
			out = append(out, name)
		}
	}
	return out, nil
}

func isJSONObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && trimmed[0] == '{'
}

func unwrapObjectOrJSONString(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '{' {
		return trimmed
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, "{") {
			return []byte(s)
		}
	}
	return nil
}

// EncodeEnvelope renders a step's action payload: the run's input, and the
// requirements of the step that runs it. It is what the durable wrapper puts
// in a task's inputs.
func EncodeEnvelope(env StepEnvelope) (string, error) {
	if env.DeployEnv == "" {
		return "", errors.New("hatchet: an envelope needs deploy_env")
	}
	if err := protocol.ValidateRepositories(env.Repositories); err != nil {
		return "", fmt.Errorf("hatchet: invalid repositories: %w", err)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return "", fmt.Errorf("hatchet: encode envelope: %w", err)
	}
	return string(b), nil
}

// CronInput returns the JSON workflow input payload attached to scheduled
// Hatchet CronTriggers so cron runs carry the required deploy_env and
// trigger="schedule" fields through V1StepRunData validation. Returns nil
// when deployEnv is empty.
func CronInput(deployEnv string, extra ...map[string]any) *string {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil
	}
	payload := map[string]any{
		"deploy_env": env,
		"trigger":    "schedule",
	}
	for _, m := range extra {
		for k, v := range m {
			if k != "" && k != "deploy_env" && k != "trigger" && v != nil {
				payload[k] = v
			}
		}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	s := string(b)
	return &s
}
