package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

// This file holds the resource half of a job's requirement
// (adaptive-resource-allocation). Capability predicates are hard
// eligibility tests and nothing more: they never couple to, or imply,
// a resource size. Each resource is an independent axis with its own
// bounds, and the solver grants every admitted job a share of the
// surplus above its minimum, never the whole of it.

// AxisBounds is the bound of one independent resource axis: the least a
// job needs to run, Min, and the most it can use, Max.
//
// On the wire it is either one flat scalar, such as "cpu": 4, or an
// object, {"min": 2, "max": 12}. A scalar v normalizes to {Min: v,
// Max: v}, and an object that omits max (or sends null) normalizes to
// {Min: min, Max: min}: the protocol 1 shape it had, a job that asks
// for exactly what it needs and scales no further. A Min below zero, a
// Max below Min, a NaN or an infinity are all invalid; validating reads
// reject them.
type AxisBounds struct {
	Min float64
	Max float64
}

// Axis names one resource axis. The names are the solver's: they appear
// in a [Shortfall]'s reason.
const (
	AxisCPU  = "cpu"
	AxisMem  = "mem_gib"
	AxisDisk = "disk_gib"
)

func isFinite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func normalizeZero(v float64) float64 {
	if v == 0 {
		return 0
	}
	return v
}

func finiteOrZero(v float64) float64 {
	if !isFinite(v) {
		return 0
	}
	return normalizeZero(v)
}

// scalarBounds reads b as a flat scalar, the protocol 1 shape.
func scalarBounds(b []byte) (AxisBounds, error) {
	if bytes.Equal(b, []byte("null")) {
		return AxisBounds{}, fmt.Errorf("resource bound %s is neither a number nor a {min, max} object", b)
	}
	var v float64
	if err := json.Unmarshal(b, &v); err != nil {
		return AxisBounds{}, fmt.Errorf("resource bound %s is neither a number nor a {min, max} object", b)
	}
	v = normalizeZero(v)
	return AxisBounds{Min: v, Max: v}, nil
}

// UnmarshalJSON reads a flat scalar or a {min, max} object. It keeps the
// bounds as read, so that [AxisBounds.Validate] can report what is
// wrong with them.
func (a *AxisBounds) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return errors.New("empty resource bound")
	}
	if b[0] != '{' {
		v, err := scalarBounds(b)
		if err != nil {
			return err
		}
		*a = v
		return nil
	}
	var obj struct {
		Min *float64 `json:"min"`
		Max *float64 `json:"max"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&obj); err != nil {
		return fmt.Errorf("resource bounds %s: %w", b, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("resource bounds %s: unexpected trailing token", b)
	}
	switch {
	case obj.Min != nil && obj.Max != nil:
		a.Min, a.Max = normalizeZero(*obj.Min), normalizeZero(*obj.Max)
	case obj.Min != nil:
		v := normalizeZero(*obj.Min)
		a.Min, a.Max = v, v
	case obj.Max != nil:
		v := normalizeZero(*obj.Max)
		a.Min, a.Max = v, v
	default:
		*a = AxisBounds{}
	}
	return nil
}

// MarshalJSON writes a {min, max} object when the axis scales, and the
// flat scalar min when it does not: an axis that asks for exactly one
// size, whatever shape it was read from, writes the protocol 1 scalar
// back. A reader of either protocol, and the workbench beside it, then
// reads a job that never scales exactly as it read it before.
func (a AxisBounds) MarshalJSON() ([]byte, error) {
	minV := normalizeZero(a.Min)
	maxV := normalizeZero(a.Max)
	if minV == maxV {
		return json.Marshal(minV)
	}
	type bounds struct {
		Min float64 `json:"min"`
		Max float64 `json:"max"`
	}
	return json.Marshal(bounds{Min: minV, Max: maxV})
}

// Valid reports whether a is a bound a job may ask for: finite, with
// 0 <= Min <= Max.
func (a AxisBounds) Valid() bool { return a.Validate() == nil }

// Validate reports why a is not a bound a job may ask for, or nil.
func (a AxisBounds) Validate() error {
	switch {
	case !isFinite(a.Min):
		return fmt.Errorf("min %g is not a finite number", a.Min)
	case !isFinite(a.Max):
		return fmt.Errorf("max %g is not a finite number", a.Max)
	case a.Min < 0:
		return fmt.Errorf("min %g is negative", a.Min)
	case a.Max < a.Min:
		return fmt.Errorf("max %g is below min %g", a.Max, a.Min)
	}
	return nil
}

// Min declares the least a job needs on the axis: a flat scalar, or the
// min of its bounds.
func Min(v float64) AxisBounds { return AxisBounds{Min: v, Max: v} }

// Range declares the bounds of an axis.
func Range(min, max float64) AxisBounds { return AxisBounds{Min: min, Max: max} }

// CapabilityPredicates are the structured capability predicates of a
// job: eligibility tests on the worker, never resource sizes. A nil
// pointer, or a zero value, is a predicate the job does not set. They
// sit beside the legacy [Requires.Capabilities] list, which they do not
// replace: a job may send both, and neither says anything about how
// much CPU, memory or disk the job needs.
type CapabilityPredicates struct {
	// Nested requires a host that runs nested virtual machines.
	Nested *bool `json:"nested,omitempty"`
	// GPU requires a host with a GPU.
	GPU *bool `json:"gpu,omitempty"`
	// GPUVRAMGiB requires a GPU with at least this much VRAM. It is an
	// eligibility floor of the GPU it needs, not a resource axis of the
	// job: the job's share of the GPU is not allocated per axis.
	GPUVRAMGiB *float64 `json:"gpu_vram_gib,omitempty"`
	// GPUArch requires a GPU of this architecture, such as "sm_90".
	GPUArch string `json:"gpu_arch,omitempty"`
	// OS requires a worker on this operating system.
	OS string `json:"os,omitempty"`
	// Arch requires a worker of this CPU architecture.
	Arch string `json:"arch,omitempty"`
	// DeployEnv requires a worker serving this deploy environment.
	DeployEnv string `json:"deploy_env,omitempty"`
}

// UnmarshalJSON decodes capability predicates while rejecting unknown
// fields so typos fail closed instead of silently matching any worker.
func (c *CapabilityPredicates) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 {
		return errors.New("empty capability predicates")
	}
	if b[0] != '{' {
		return fmt.Errorf("capability predicates %s must be a JSON object", b)
	}
	type plain CapabilityPredicates
	var out plain
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return fmt.Errorf("capability predicates %s: %w", b, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("capability predicates %s: unexpected trailing token", b)
	}
	*c = CapabilityPredicates(out)
	return nil
}

// Empty reports whether no predicate is set.
func (c CapabilityPredicates) Empty() bool {
	return c == CapabilityPredicates{}
}

// Matches reports whether a worker's declaration satisfies every
// predicate set. The legacy capability list is not checked here: it
// stays [Requires.Capabilities], matched as it always was.
func (c CapabilityPredicates) Matches(d Declaration) bool {
	switch {
	case c.Nested != nil && *c.Nested != d.Nested:
		return false
	case c.GPU != nil && *c.GPU:
		// A worker that reports no GPU either way does not have one.
		if d.GPU == nil || !*d.GPU {
			return false
		}
	case c.GPU != nil && d.GPU != nil && *c.GPU != *d.GPU:
		// The job may run without a GPU; a worker that has one cannot
		// give it none.
		return false
	}
	if c.GPUVRAMGiB != nil && !d.HasVRAM(*c.GPUVRAMGiB) {
		return false
	}
	if c.GPUArch != "" && (d.GPU == nil || !*d.GPU || d.GPUArch != c.GPUArch) {
		return false
	}
	if (c.OS != "" && d.OS != c.OS) ||
		(c.Arch != "" && d.Arch != c.Arch) ||
		(c.DeployEnv != "" && d.DeployEnv != c.DeployEnv) {
		return false
	}
	return true
}

// Validate reports why the predicates are not ones a job may ask for,
// or nil.
func (c CapabilityPredicates) Validate() error {
	if c.GPUVRAMGiB != nil && (*c.GPUVRAMGiB < 0 || !isFinite(*c.GPUVRAMGiB)) {
		return fmt.Errorf("gpu_vram_gib %g is not a size", *c.GPUVRAMGiB)
	}
	if c.GPU != nil && !*c.GPU {
		if (c.GPUVRAMGiB != nil && *c.GPUVRAMGiB > 0) || c.GPUArch != "" {
			return errors.New("gpu=false cannot be combined with gpu_vram_gib or gpu_arch")
		}
	}
	for _, f := range []struct {
		name, val string
	}{
		{"gpu_arch", c.GPUArch},
		{"os", c.OS},
		{"arch", c.Arch},
		{"deploy_env", c.DeployEnv},
	} {
		if f.val != "" && strings.TrimSpace(f.val) == "" {
			return fmt.Errorf("%s must not be blank whitespace", f.name)
		}
	}
	return nil
}

// Term is a headroom, or other amount, of each independent axis.
type Term struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// SurplusFraction is the default share of each axis's surplus above a
// job's min that an admitted job is granted, as long as it stays within
// its max. Holding back the rest keeps the next job from starving at
// admission and leaves the host steady under a burst of jobs.
const SurplusFraction = 0.5

// Deferral reasons the solver gives, one per failing axis, that a
// control plane can name in its decision to defer a job.
const (
	// ReasonReserveCPU defers a job the CPUs free above the host's
	// reserve cannot hold.
	ReasonReserveCPU = "reserve_cpu"
	// ReasonNonSandboxCPU defers a job the CPUs that can run a sandboxed
	// machine, once the host's non-sandbox CPUs are set aside, cannot
	// hold.
	ReasonNonSandboxCPU = "non_sandbox_cpu"
	// ReasonReserveMem defers a job the memory free above the host's
	// reserve cannot hold.
	ReasonReserveMem = "reserve_mem"
	// ReasonReserveDisk defers a job the disk free above the host's floor
	// cannot hold.
	ReasonReserveDisk = "reserve_disk"
	// ReasonInvalidRequires defers a job whose axes do not validate, such
	// as a negative min or a max below its min.
	ReasonInvalidRequires = "invalid_requires"
)

// Policy is what the solver may assume of a host beyond its headroom:
// whether the CPUs it counts on may run sandboxed machines, and what
// share of an axis's surplus a job may have.
//
// The zero value is the opportunistic policy an idle host runs: every
// CPU counts, and a job gets [SurplusFraction] of its surplus.
type Policy struct {
	// NonSandboxCPU is how many of the headroom's CPUs cannot run a
	// sandboxed machine, such as the reserved CPUs of a host with no
	// nested virtualisation. A job that runs in a sandbox cannot use
	// them, so they are no headroom to it.
	NonSandboxCPU float64
	// SurplusFraction overrides [SurplusFraction] when it is above zero
	// and at most one. One grants the whole surplus up to max, the
	// greedy policy; zero, or the zero value, is [SurplusFraction].
	SurplusFraction float64
}

// fraction is the share of surplus p grants, in (0, 1].
func (p Policy) fraction() float64 {
	if p.SurplusFraction > 0 && p.SurplusFraction <= 1 {
		return p.SurplusFraction
	}
	return SurplusFraction
}

// AllocationInput is what the solver reads.
type AllocationInput struct {
	// Requires are the job's resource axes, with their bounds.
	Requires Requires
	// Headroom is what the host has free above its own reserve and floor,
	// after what its running jobs were promised.
	Headroom Term
	// Policy may say less than the headroom: see [Policy].
	Policy Policy
}

// Allocation is the solver's decision. A job is admitted if and only if
// Deferred is empty.
type Allocation struct {
	// CPU, MemGiB and DiskGiB are the job's grant per axis, each between
	// the axis's min and max. They are zero when the job is deferred.
	CPU     float64
	MemGiB  float64
	DiskGiB float64
	// Deferred lists why the job cannot be admitted, one entry per
	// failing axis, in the order cpu, memory, disk.
	Deferred []Shortfall
}

// Shortfall is one axis on which a job cannot be admitted.
type Shortfall struct {
	// Reason is a typed deferral reason: one of the Reason constants.
	Reason string `json:"reason"`
	// Axis is the resource axis the reason names: [AxisCPU], [AxisMem]
	// or [AxisDisk]. It is empty for a malformed request.
	Axis string `json:"axis,omitempty"`
	// Need is the axis's min, and Have the headroom the job saw.
	Need float64 `json:"need"`
	Have float64 `json:"have"`
}

// String writes the shortfall as a line a log can hold.
func (s Shortfall) String() string {
	if s.Reason == ReasonInvalidRequires {
		if s.Axis == "" {
			return s.Reason
		}
		return fmt.Sprintf("%s: %s bounds (%g..%g) are invalid", s.Reason, s.Axis, s.Need, s.Have)
	}
	if s.Axis == "" {
		return s.Reason
	}
	return fmt.Sprintf("%s: needs %g %s; %g free", s.Reason, s.Need, s.Axis, s.Have)
}

// Admitted reports whether the job may run.
func (a Allocation) Admitted() bool { return len(a.Deferred) == 0 }

// Grant is the job's grant on every axis.
func (a Allocation) Grant() Term { return Term{CPU: a.CPU, MemGiB: a.MemGiB, DiskGiB: a.DiskGiB} }

// RequireRefusal says why the solver admits a job with requirement r to
// no host, or "" when every axis is valid: one line per failing axis.
func RequireRefusal(r Requires) string {
	_, reasons := r.validationIssues()
	if len(reasons) == 0 {
		return ""
	}
	return "cannot size the job: " + strings.Join(reasons, "; ")
}

// alloc is the requirement of r as the solver reads it: the axes
// normalized, and a malformed one clamped to zero so that the solver
// merely defers it.
func alloc(r Requires) (cpu, mem, disk AxisBounds) {
	return normalize(r.CPU), normalize(r.MemGiB), normalize(r.DiskGiB)
}

// normalize is a as the solver reads it: invalid bounds read as {0, 0}.
func normalize(a AxisBounds) AxisBounds {
	if !a.Valid() {
		return AxisBounds{}
	}
	return a
}

// grant is the non-greedy grant on one axis: min, plus the fraction f
// of the surplus the headroom has above min, capped at min(max, headroom).
// Budgets at or below min grant min exactly.
func grant(b AxisBounds, headroom, f float64) float64 {
	surplus := headroom - b.Min
	if !(surplus > 0) || b.Max <= b.Min {
		return b.Min
	}
	g := b.Min + f*surplus
	limit := min(b.Max, headroom)
	if g > limit {
		g = limit
	}
	if g < b.Min {
		g = b.Min
	}
	return g
}

func checkAxis(axis, reason string, need, headroom float64) (float64, *Shortfall) {
	if !isFinite(headroom) {
		return 0, &Shortfall{Reason: reason, Axis: axis, Need: need, Have: 0}
	}
	if headroom < need {
		return 0, &Shortfall{Reason: reason, Axis: axis, Need: need, Have: math.Max(headroom, 0)}
	}
	return math.Max(headroom, 0), nil
}

// SolveAllocation decides whether a job runs on a host and how much of
// each axis it is granted. It is pure and deterministic: the same input
// always gives the same answer.
//
// The job is admitted if and only if every axis satisfies headroom >=
// min; otherwise the answer defers it with one typed reason per failing
// axis. An admitted job gets, on each axis independently,
//
//	min + clamp(fraction * (headroom - min), 0, max - min)
//
// so it scales up toward max on an idle host without taking the whole
// surplus, and runs at min on a small or busy one.
func SolveAllocation(in AllocationInput) Allocation {
	// A job that cannot be sized is deferred, never run with a guessed
	// size: an invalid axis reads as {0, 0} below and would run at once.
	if short := in.Requires.Validate(); len(short) > 0 {
		return Allocation{Deferred: short}
	}
	cpu, mem, disk := alloc(in.Requires)
	headroom := in.Headroom
	var deferred []Shortfall

	// The job needs a sandbox CPU, so the CPUs that cannot run a sandbox
	// (such as non-sandbox host load) are no headroom to it for either
	// admission or sizing: granting above cpuFree would oversubscribe them.
	var cpuFree float64
	switch {
	case !isFinite(headroom.CPU):
		deferred = append(deferred, Shortfall{Reason: ReasonReserveCPU, Axis: AxisCPU, Need: cpu.Min, Have: 0})
	case !isFinite(in.Policy.NonSandboxCPU):
		deferred = append(deferred, Shortfall{Reason: ReasonNonSandboxCPU, Axis: AxisCPU, Need: cpu.Min, Have: 0})
	default:
		rawCPUFree := headroom.CPU - math.Max(in.Policy.NonSandboxCPU, 0)
		reason := ReasonReserveCPU
		if in.Policy.NonSandboxCPU > 0 {
			reason = ReasonNonSandboxCPU
		}
		var sf *Shortfall
		cpuFree, sf = checkAxis(AxisCPU, reason, cpu.Min, rawCPUFree)
		if sf != nil {
			deferred = append(deferred, *sf)
		}
	}

	memFree, memSF := checkAxis(AxisMem, ReasonReserveMem, mem.Min, headroom.MemGiB)
	if memSF != nil {
		deferred = append(deferred, *memSF)
	}
	diskFree, diskSF := checkAxis(AxisDisk, ReasonReserveDisk, disk.Min, headroom.DiskGiB)
	if diskSF != nil {
		deferred = append(deferred, *diskSF)
	}
	if len(deferred) > 0 {
		return Allocation{Deferred: deferred}
	}
	f := in.Policy.fraction()
	return Allocation{
		CPU:     grant(cpu, cpuFree, f),
		MemGiB:  grant(mem, memFree, f),
		DiskGiB: grant(disk, diskFree, f),
	}
}
