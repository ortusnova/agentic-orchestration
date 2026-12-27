package hatchet

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// ConcurrencyStrategy controls how Hatchet handles concurrent runs matching a
// concurrency group expression.
type ConcurrencyStrategy string

const (
	ConcurrencyCancelInProgress ConcurrencyStrategy = "CANCEL_IN_PROGRESS"
	ConcurrencyCancelNewest     ConcurrencyStrategy = "CANCEL_NEWEST"
	ConcurrencyGroupRoundRobin  ConcurrencyStrategy = "GROUP_ROUND_ROBIN"
)

// LabelComparator compares a worker's advertised label against a desired value.
type LabelComparator string

const (
	LabelEqual              LabelComparator = "EQUAL"
	LabelNotEqual           LabelComparator = "NOT_EQUAL"
	LabelGreaterThan        LabelComparator = "GREATER_THAN"
	LabelGreaterThanOrEqual LabelComparator = "GREATER_THAN_OR_EQUAL"
	LabelLessThan           LabelComparator = "LESS_THAN"
	LabelLessThanOrEqual    LabelComparator = "LESS_THAN_OR_EQUAL"
)

// DesiredLabel describes a single worker label constraint on a task.
type DesiredLabel struct {
	StrValue   *string
	IntValue   *int32
	Required   bool
	Weight     int32
	Comparator LabelComparator
}

// StringVal returns the string constraint value or "".
func (d DesiredLabel) StringVal() string {
	if d.StrValue == nil {
		return ""
	}
	return *d.StrValue
}

// IntVal returns the int32 constraint value or 0.
func (d DesiredLabel) IntVal() int32 {
	if d.IntValue == nil {
		return 0
	}
	return *d.IntValue
}

// RequiredStringLabel builds a required EQUAL DesiredLabel for a string value.
func RequiredStringLabel(val string) DesiredLabel {
	v := val
	return DesiredLabel{
		StrValue:   &v,
		Required:   true,
		Comparator: LabelEqual,
	}
}

// DeployEnvLabels returns a DesiredLabel map constraining execution to
// deployEnv, or nil when deployEnv is empty.
func DeployEnvLabels(deployEnv string) map[string]DesiredLabel {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil
	}
	return map[string]DesiredLabel{
		"deploy_env": RequiredStringLabel(env),
	}
}

// StewardWorkerLabels returns a DesiredLabel map requiring
// pressure_gate_open=true (and deploy_env when non-empty) so Hatchet routes
// steward/ops tasks only to healthy workers whose PSI pressure gate is open.
func StewardWorkerLabels(deployEnv string) map[string]DesiredLabel {
	labels := map[string]DesiredLabel{
		"pressure_gate_open": RequiredStringLabel("true"),
	}
	if env := strings.TrimSpace(deployEnv); env != "" {
		labels["deploy_env"] = RequiredStringLabel(env)
	}
	return labels
}

// ConcurrencySpec configures workflow-level concurrency control.
type ConcurrencySpec struct {
	Expression    string
	MaxRuns       int32
	LimitStrategy ConcurrencyStrategy
}

// TaskSpec describes a single task (step) inside a WorkflowSpec DAG.
type TaskSpec struct {
	ReadableID        string
	Action            string
	Parents           []string
	Timeout           string
	ScheduleTimeout   string
	Retries           int32
	BackoffFactor     float32
	BackoffMaxSeconds int32
	IsDurable         bool
	WorkerLabels      map[string]DesiredLabel
}

// WorkflowSpec is the Hatchet-protobuf-free declaration of a durable workflow.
type WorkflowSpec struct {
	Name          string
	Description   string
	Version       string
	EventTriggers []string
	CronTriggers  []string
	CronInput     *string
	Concurrency   []ConcurrencySpec
	Tasks         []TaskSpec
}

// WorkflowVersion summarizes a registered workflow version returned by Hatchet.
type WorkflowVersion struct {
	ID         string
	WorkflowID string
	Version    string
}

// WorkflowRegistrar publishes durable workflow declarations to the orchestrator.
type WorkflowRegistrar interface {
	PutWorkflow(ctx context.Context, spec WorkflowSpec) (WorkflowVersion, error)
}

// DesiredLabels renders protobuf-free worker label constraints for every
// capability predicate, pack, warm baseline, pressure gate, and numeric
// headroom floor declared on r.
func (r StepRequirements) DesiredLabels() map[string]DesiredLabel {
	out := make(map[string]DesiredLabel)
	reqStr := func(key, val string, comp LabelComparator) {
		v := val
		out[key] = DesiredLabel{
			StrValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}
	reqInt := func(key string, val int32, comp LabelComparator) {
		v := val
		out[key] = DesiredLabel{
			IntValue:   &v,
			Required:   true,
			Comparator: comp,
		}
	}

	if r.DeployEnv != "" {
		reqStr("deploy_env", r.DeployEnv, LabelEqual)
	}
	reqStr("pressure_gate_open", "true", LabelEqual)
	if r.Nested {
		reqStr("nested", "true", LabelEqual)
	}
	if r.GPU != "" && r.GPU != "none" {
		if r.GPU == "any" {
			reqStr("gpu", "none", LabelNotEqual)
		} else {
			reqStr("gpu", r.GPU, LabelEqual)
		}
	}
	if r.GPUVRAMGiB > 0 {
		reqInt("gpu_vram_gib", ScaleNumericLabel(r.GPUVRAMGiB), LabelGreaterThanOrEqual)
	}
	if r.GPUArch != "" {
		reqStr("gpu_arch", r.GPUArch, LabelEqual)
	}
	if r.OS != "" {
		reqStr("os", r.OS, LabelEqual)
	}
	if r.Arch != "" {
		reqStr("arch", r.Arch, LabelEqual)
	}
	if r.Backend != "" {
		reqStr("backend", r.Backend, LabelEqual)
	}
	if r.MinCPU > 0 {
		reqInt("cpu", clampInt32(int64(r.MinCPU)), LabelGreaterThanOrEqual)
	}
	if r.MinMemGiB > 0 {
		reqInt("mem_gib", clampInt32(int64(r.MinMemGiB)), LabelGreaterThanOrEqual)
	}
	if r.MinDiskGiB > 0 {
		reqInt("disk_gib", clampInt32(int64(r.MinDiskGiB)), LabelGreaterThanOrEqual)
	}
	if r.PreferredWorkerID != "" {
		if r.StickyRequired {
			reqStr("worker_id", r.PreferredWorkerID, LabelEqual)
		} else {
			v := r.PreferredWorkerID
			out["worker_id"] = DesiredLabel{
				StrValue:   &v,
				Required:   false,
				Weight:     100,
				Comparator: LabelEqual,
			}
		}
	}
	for _, img := range sortedUniqueTrimmed(r.RequiredPacks) {
		if key := PackLabelKey(img); key != "" {
			reqStr(key, "true", LabelEqual)
		}
	}
	for _, spec := range sortedUniqueTrimmed(r.RequiredBaselines) {
		name, wantHash, ok := parseBaselineRequirement(spec)
		if !ok {
			continue
		}
		key := BaselineLabelKey(name)
		if wantHash != "" {
			reqStr(key, wantHash, LabelEqual)
		} else if _, exists := out[key]; !exists {
			reqStr(key, "", LabelNotEqual)
		}
		if wantState := strings.TrimSpace(r.RequiredBaselineState); wantState != "" {
			if stateKey := BaselineStateLabelKey(name); stateKey != "" {
				reqStr(stateKey, wantState, LabelEqual)
			}
		}
	}
	for _, k := range sortedKeys(r.RequiredLabels) {
		if k == "" {
			continue
		}
		if _, exists := out[k]; !exists {
			reqStr(k, r.RequiredLabels[k], LabelEqual)
		}
	}
	for _, pref := range r.PreferredIntLabels {
		key := strings.TrimSpace(pref.Key)
		if key == "" || pref.Value < 0 || pref.Weight <= 0 {
			continue
		}
		if _, exists := out[key]; exists {
			continue
		}
		v := pref.Value
		out[key] = DesiredLabel{
			IntValue:   &v,
			Required:   false,
			Weight:     pref.Weight,
			Comparator: LabelGreaterThanOrEqual,
		}
	}
	return out
}

// ToProtoWorkflow converts a protobuf-free WorkflowSpec into a Hatchet v1
// CreateWorkflowVersionRequest.
func ToProtoWorkflow(spec WorkflowSpec) *v1.CreateWorkflowVersionRequest {
	req := &v1.CreateWorkflowVersionRequest{
		Name:          spec.Name,
		Description:   spec.Description,
		Version:       spec.Version,
		EventTriggers: slices.Clone(spec.EventTriggers),
		CronTriggers:  slices.Clone(spec.CronTriggers),
		CronInput:     spec.CronInput,
	}
	if len(spec.Concurrency) > 0 {
		req.ConcurrencyArr = make([]*v1.Concurrency, 0, len(spec.Concurrency))
		for _, c := range spec.Concurrency {
			maxRuns := c.MaxRuns
			strategy := toProtoConcurrencyStrategy(c.LimitStrategy)
			req.ConcurrencyArr = append(req.ConcurrencyArr, &v1.Concurrency{
				Expression:    c.Expression,
				MaxRuns:       &maxRuns,
				LimitStrategy: &strategy,
			})
		}
	}
	if len(spec.Tasks) > 0 {
		req.Tasks = make([]*v1.CreateTaskOpts, 0, len(spec.Tasks))
		for _, t := range spec.Tasks {
			opt := &v1.CreateTaskOpts{
				ReadableId:   t.ReadableID,
				Action:       t.Action,
				Parents:      slices.Clone(t.Parents),
				Timeout:      t.Timeout,
				Retries:      t.Retries,
				IsDurable:    t.IsDurable,
				WorkerLabels: toProtoDesiredLabels(t.WorkerLabels),
			}
			if t.ScheduleTimeout != "" {
				st := t.ScheduleTimeout
				opt.ScheduleTimeout = &st
			}
			if t.BackoffFactor != 0 {
				bf := t.BackoffFactor
				opt.BackoffFactor = &bf
			}
			if t.BackoffMaxSeconds != 0 {
				bm := t.BackoffMaxSeconds
				opt.BackoffMaxSeconds = &bm
			}
			req.Tasks = append(req.Tasks, opt)
		}
	}
	return req
}

// FromProtoWorkflow converts a Hatchet v1 CreateWorkflowVersionRequest into a
// protobuf-free WorkflowSpec.
func FromProtoWorkflow(req *v1.CreateWorkflowVersionRequest) WorkflowSpec {
	if req == nil {
		return WorkflowSpec{}
	}
	spec := WorkflowSpec{
		Name:          req.GetName(),
		Description:   req.GetDescription(),
		Version:       req.GetVersion(),
		EventTriggers: slices.Clone(req.GetEventTriggers()),
		CronTriggers:  slices.Clone(req.GetCronTriggers()),
		CronInput:     req.CronInput,
	}
	if len(req.GetConcurrencyArr()) > 0 {
		spec.Concurrency = make([]ConcurrencySpec, 0, len(req.GetConcurrencyArr()))
		for _, c := range req.GetConcurrencyArr() {
			spec.Concurrency = append(spec.Concurrency, ConcurrencySpec{
				Expression:    c.GetExpression(),
				MaxRuns:       c.GetMaxRuns(),
				LimitStrategy: fromProtoConcurrencyStrategy(c.GetLimitStrategy()),
			})
		}
	}
	if len(req.GetTasks()) > 0 {
		spec.Tasks = make([]TaskSpec, 0, len(req.GetTasks()))
		for _, t := range req.GetTasks() {
			spec.Tasks = append(spec.Tasks, TaskSpec{
				ReadableID:        t.GetReadableId(),
				Action:            t.GetAction(),
				Parents:           slices.Clone(t.GetParents()),
				Timeout:           t.GetTimeout(),
				ScheduleTimeout:   t.GetScheduleTimeout(),
				Retries:           t.GetRetries(),
				BackoffFactor:     t.GetBackoffFactor(),
				BackoffMaxSeconds: t.GetBackoffMaxSeconds(),
				IsDurable:         t.GetIsDurable(),
				WorkerLabels:      fromProtoDesiredLabels(t.GetWorkerLabels()),
			})
		}
	}
	return spec
}

func toProtoDesiredLabels(in map[string]DesiredLabel) map[string]*v1.DesiredWorkerLabels {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*v1.DesiredWorkerLabels, len(in))
	for k, d := range in {
		req := d.Required
		comp := toProtoLabelComparator(d.Comparator)
		entry := &v1.DesiredWorkerLabels{
			Required:   &req,
			Comparator: &comp,
		}
		if d.StrValue != nil {
			v := *d.StrValue
			entry.StrValue = &v
		}
		if d.IntValue != nil {
			v := *d.IntValue
			entry.IntValue = &v
		}
		if d.Weight != 0 {
			w := d.Weight
			entry.Weight = &w
		}
		out[k] = entry
	}
	return out
}

func fromProtoDesiredLabels(in map[string]*v1.DesiredWorkerLabels) map[string]DesiredLabel {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]DesiredLabel, len(in))
	for k, p := range in {
		if p == nil {
			continue
		}
		d := DesiredLabel{
			Required:   p.GetRequired(),
			Weight:     p.GetWeight(),
			Comparator: fromProtoLabelComparator(p.GetComparator()),
		}
		if p.StrValue != nil {
			v := *p.StrValue
			d.StrValue = &v
		}
		if p.IntValue != nil {
			v := *p.IntValue
			d.IntValue = &v
		}
		out[k] = d
	}
	return out
}

func toProtoConcurrencyStrategy(s ConcurrencyStrategy) v1.ConcurrencyLimitStrategy {
	switch s {
	case ConcurrencyCancelInProgress:
		return v1.ConcurrencyLimitStrategy_CANCEL_IN_PROGRESS
	case ConcurrencyCancelNewest:
		return v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	case ConcurrencyGroupRoundRobin:
		return v1.ConcurrencyLimitStrategy_GROUP_ROUND_ROBIN
	default:
		return v1.ConcurrencyLimitStrategy_CANCEL_IN_PROGRESS
	}
}

func fromProtoConcurrencyStrategy(s v1.ConcurrencyLimitStrategy) ConcurrencyStrategy {
	switch s {
	case v1.ConcurrencyLimitStrategy_CANCEL_IN_PROGRESS:
		return ConcurrencyCancelInProgress
	case v1.ConcurrencyLimitStrategy_CANCEL_NEWEST:
		return ConcurrencyCancelNewest
	case v1.ConcurrencyLimitStrategy_GROUP_ROUND_ROBIN:
		return ConcurrencyGroupRoundRobin
	default:
		return ConcurrencyCancelInProgress
	}
}

func toProtoLabelComparator(c LabelComparator) v1.WorkerLabelComparator {
	switch c {
	case LabelEqual:
		return v1.WorkerLabelComparator_EQUAL
	case LabelNotEqual:
		return v1.WorkerLabelComparator_NOT_EQUAL
	case LabelGreaterThan:
		return v1.WorkerLabelComparator_GREATER_THAN
	case LabelGreaterThanOrEqual:
		return v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL
	case LabelLessThan:
		return v1.WorkerLabelComparator_LESS_THAN
	case LabelLessThanOrEqual:
		return v1.WorkerLabelComparator_LESS_THAN_OR_EQUAL
	default:
		return v1.WorkerLabelComparator_EQUAL
	}
}

func fromProtoLabelComparator(c v1.WorkerLabelComparator) LabelComparator {
	switch c {
	case v1.WorkerLabelComparator_EQUAL:
		return LabelEqual
	case v1.WorkerLabelComparator_NOT_EQUAL:
		return LabelNotEqual
	case v1.WorkerLabelComparator_GREATER_THAN:
		return LabelGreaterThan
	case v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL:
		return LabelGreaterThanOrEqual
	case v1.WorkerLabelComparator_LESS_THAN:
		return LabelLessThan
	case v1.WorkerLabelComparator_LESS_THAN_OR_EQUAL:
		return LabelLessThanOrEqual
	default:
		return LabelEqual
	}
}

// PutWorkflow publishes spec to Hatchet via v1.AdminService.PutWorkflow and
// returns a protobuf-free WorkflowVersion.
func (s *Services) PutWorkflow(ctx context.Context, spec WorkflowSpec) (WorkflowVersion, error) {
	admin, err := s.AdminService()
	if err != nil {
		return WorkflowVersion{}, err
	}
	cctx, cancel := callContext(ctx, 30*time.Second)
	defer cancel()
	resp, err := admin.PutWorkflow(cctx, ToProtoWorkflow(spec))
	if err != nil {
		return WorkflowVersion{}, fmt.Errorf("hatchet: put workflow %s: %w", spec.Name, err)
	}
	return WorkflowVersion{
		ID:         resp.GetId(),
		WorkflowID: resp.GetWorkflowId(),
	}, nil
}

// CloneDesiredLabels returns a defensive shallow copy of labels.
func CloneDesiredLabels(labels map[string]DesiredLabel) map[string]DesiredLabel {
	if len(labels) == 0 {
		return nil
	}
	return maps.Clone(labels)
}
