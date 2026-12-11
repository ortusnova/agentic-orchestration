// Package hatchet integrates worker-daemon with Hatchet v1 over Pomerium
// downstream_mtls, advertising host capability, live pressure and sticky
// affinity labels (deploy_env, nested, gpu, gpu_vram_gib, gpu_arch, os, arch,
// backend, cpu, mem_gib, disk_gib, psi_*, pressure_gate_open) and enforcing
// strict deploy_env isolation so dev workers can never claim prod steps.
//
// Capability predicates and resource sizes are strictly separate
// (adaptive-resource-allocation): a predicate is a hard eligibility test on
// what the host is, and a resource bound is an independent {min, max} pair
// on how much of one axis the host has free. Placement is two-phase: see
// [FilterEligible], [ScoreCandidate] and [SelectWorker].
package hatchet

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Well-known values of a worker's Backend label.
const (
	// BackendGVisor is a Talos host whose sandboxes run on gVisor (runsc),
	// with no KVM and no nesting.
	BackendGVisor = "gvisor"
	// BackendK8sSandbox is a Kubernetes agent-sandbox (gVisor) worker,
	// with no KVM and no nesting.
	BackendK8sSandbox = "k8s-sandbox"
	// BackendSmolvm is a host whose sandboxes run under smolvm on KVM.
	BackendSmolvm = "smolvm"
	// BackendFake is a test or dry-run backend.
	BackendFake = "fake"
)

// Pressure levels a worker reports; "ok" is the only one under which the
// gate is open.
const (
	PressureOK       = "ok"
	PressureHigh     = "high"
	PressureCritical = "critical"
)

// Deferral reasons a closed pressure gate names. They are typed exactly
// like [protocol]'s shortfall reasons, so a worker's check-in and its
// Hatchet labels agree (adaptive-resource-allocation).
const (
	// DeferralPSICPU defers because the host's CPU is stalled.
	DeferralPSICPU = "psi_cpu"
	// DeferralPSIMem defers because the host's memory is stalled.
	DeferralPSIMem = "psi_mem"
	// DeferralPSIIO defers because the host's disk I/O is stalled.
	DeferralPSIIO = "psi_io"
	// DeferralSwapIn defers because the host is swapping memory pages in.
	DeferralSwapIn = "swap_in"
)

// WorkerLabels captures the structured capability, live pressure and
// headroom labels a worker advertises to Hatchet.
type WorkerLabels struct {
	// Capability predicates: what the host is.
	DeployEnv string `json:"deploy_env"`
	WorkerID  string `json:"worker_id"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	Nested    bool   `json:"nested"`
	// GPU is the GPU's name, "none" when the host has none.
	GPU string `json:"gpu"`
	// GPUVRAMGiB is the GPU's memory, when the host has one.
	GPUVRAMGiB float64 `json:"gpu_vram_gib,omitempty"`
	// GPUArch is the GPU's architecture, such as "sm_90".
	GPUArch string `json:"gpu_arch,omitempty"`
	// Backend is the sandbox backend the host runs: "gvisor", "smolvm"
	// or a test's.
	Backend string `json:"backend,omitempty"`
	// KVM says whether the host offers KVM.
	KVM bool `json:"kvm,omitempty"`

	// Headroom: what the host can give a step now. CPU and DiskGiB can
	// fall to zero on a host that reserves its CPUs.
	CPU     int `json:"cpu"`
	MemGiB  int `json:"mem_gib"`
	DiskGiB int `json:"disk_gib"`
	// Sticky advertises sticky host affinity.
	Sticky bool `json:"sticky"`

	// Pressure is the host's live PSI level, "ok", "high" or "critical".
	// It is refreshed on every heartbeat.
	Pressure string `json:"pressure,omitempty"`
	// PSI*Avg10 are the host's live pressure stall figures, in percent.
	PSICPUAvg10 float64 `json:"psi_cpu_avg10"`
	PSIMemAvg10 float64 `json:"psi_mem_avg10"`
	PSIIOAvg10  float64 `json:"psi_io_avg10"`
	// PressureKnown says whether the host measured its pressure. A host
	// that measures none reports an open gate.
	PressureKnown bool `json:"-"`
	// PressureGateOpen says whether the worker takes new work now.
	PressureGateOpen bool `json:"pressure_gate_open"`
	// DeferralReason says why the gate is closed, empty when it is open.
	DeferralReason string `json:"deferral_reason,omitempty"`

	Extra map[string]string `json:"extra,omitempty"`
}

// BuildLabels computes the authoritative capability labels for this worker
// from its validated Config and live hostinfo.Snapshot, honoring reserves,
// disk floors, nested and backend overrides, and (when the snapshot
// carries them) its pressure stall figures.
func BuildLabels(cfg config.Config, snap hostinfo.Snapshot) WorkerLabels {
	l := BuildCapabilityLabels(cfg, snap)
	return ApplyHeadroom(l, cfg, snap)
}

// BuildCapabilityLabels computes the labels that say what the host is: its
// deploy_env, OS, architecture, nesting, GPU and sandbox backend. They do
// not change as the host fills up.
func BuildCapabilityLabels(cfg config.Config, snap hostinfo.Snapshot) WorkerLabels {
	nested := snap.Nested
	if cfg.Smolvm.Nested != nil {
		nested = *cfg.Smolvm.Nested
	}
	gpu := "none"
	var vramGiB float64
	var gpuArch string
	sticky := false
	var extra map[string]string
	var backendOverride string
	if cfg.Hatchet != nil {
		if cfg.Hatchet.GPU != "" {
			gpu = cfg.Hatchet.GPU
		}
		vramGiB = cfg.Hatchet.GPUVRAMGiB
		gpuArch = cfg.Hatchet.GPUArch
		backendOverride = cfg.Hatchet.Backend
		sticky = cfg.Hatchet.Sticky
		if len(cfg.Hatchet.ExtraLabels) > 0 {
			extra = make(map[string]string, len(cfg.Hatchet.ExtraLabels))
			for k, v := range cfg.Hatchet.ExtraLabels {
				if !reservedLabelKey(k) {
					extra[k] = v
				}
			}
		}
	}
	if gpu != "none" || (cfg.Hatchet == nil || cfg.Hatchet.GPU == "") {
		if gpu == "none" && len(snap.GPUs) > 0 {
			if snap.GPUs[0].Model != "" {
				gpu = snap.GPUs[0].Model
			} else if snap.GPUs[0].Vendor != "" {
				gpu = snap.GPUs[0].Vendor
			}
		}
		if vramGiB <= 0 && gpu != "none" && len(snap.GPUs) > 0 {
			var maxMiB int
			for _, g := range snap.GPUs {
				if g.VRAMMiB > maxMiB {
					maxMiB = g.VRAMMiB
				}
			}
			if maxMiB > 0 {
				vramGiB = float64(maxMiB) / 1024.0
			}
		}
	}
	if gpu == "none" {
		vramGiB = 0
		gpuArch = ""
	}
	kvm := snap.KVM
	backend := BackendSmolvm
	if cfg.Backend == config.BackendK8sSandbox {
		backend = BackendK8sSandbox
		kvm = false
		nested = false
	}
	if backendOverride != "" {
		backend = backendOverride
	} else if cfg.Backend != config.BackendK8sSandbox && !snap.KVM && strings.Contains(strings.ToLower(snap.OS), "talos") {
		backend = BackendGVisor
	}
	if backend == BackendK8sSandbox {
		kvm = false
		nested = false
	}
	return WorkerLabels{
		DeployEnv:  cfg.DeployEnv,
		WorkerID:   cfg.WorkerID,
		OS:         snap.OS,
		Arch:       snap.Arch,
		Nested:     nested,
		GPU:        gpu,
		GPUVRAMGiB: vramGiB,
		GPUArch:    gpuArch,
		Backend:    backend,
		KVM:        kvm,
		Sticky:     sticky,
		Extra:      extra,
	}
}

func safeFloorInt(x float64) int {
	if math.IsNaN(x) || math.IsInf(x, 0) || x <= 0 {
		return 0
	}
	v := math.Floor(x + 1e-9)
	if v <= 0 {
		return 0
	}
	if v >= float64(math.MaxInt) {
		return math.MaxInt
	}
	return int(v)
}

// ApplyHeadroom refreshes what changes as the host fills up and its
// pressure moves: the free CPU, memory and disk, the PSI stall figures, the
// pressure level and gate, and the typed reason the gate is closed. It is
// what a periodic Hatchet heartbeat advertises, so a worker that filled up
// since it registered no longer claims headroom it no longer has.
func ApplyHeadroom(l WorkerLabels, cfg config.Config, snap hostinfo.Snapshot) WorkerLabels {
	res := hostinfo.Reserve{
		CPU:     cfg.ReserveCPU(snap.CPUs),
		MemGiB:  cfg.ReserveMemFor(snap.MemTotalGiB),
		DiskGiB: cfg.FloorDiskFor(snap.DiskTotalGiB),
	}
	h := snap.Headroom(res, nil)
	l.CPU = safeFloorInt(h.CPU)
	l.MemGiB = safeFloorInt(h.MemGiB)
	l.DiskGiB = safeFloorInt(h.DiskGiB)

	if !snap.PSIAvailable {
		l = ApplyPressure(l, math.NaN(), math.NaN(), math.NaN())
	} else {
		l = ApplyPressure(l, snap.CPU.Some10, snap.Memory.Some10, snap.IO.Some10)
		// Close immediately on corrupted/critical full-memory PSI or when an
		// explicit config.Pressure high watermark is breached.
		if math.IsInf(snap.Memory.Full10, 0) || snap.Memory.Full10 < 0 || snap.Memory.Full10 > 100 || snap.Memory.Full10 >= PSICritical {
			l.Pressure = PressureCritical
			l.PressureGateOpen = false
			l.DeferralReason = DeferralPSIMem
		} else if cfg.Pressure != nil && cfg.Pressure.HighPct > 0 && l.PressureGateOpen {
			for _, a := range []struct {
				name string
				avg  float64
			}{{"cpu", snap.CPU.Some10}, {"mem", max(snap.Memory.Some10, snap.Memory.Full10)}, {"io", snap.IO.Some10}} {
				if !math.IsNaN(a.avg) && a.avg >= cfg.Pressure.HighPct {
					l.Pressure = PressureCritical
					l.PressureGateOpen = false
					l.DeferralReason = "psi_" + a.name
					break
				}
			}
		}
	}
	swapThreshold := cfg.PressureSettings().SwapInPagesPerSec
	if math.IsInf(snap.SwapInPagesPerSec, 0) || snap.SwapInPagesPerSec < 0 ||
		(swapThreshold > 0 && !math.IsNaN(snap.SwapInPagesPerSec) && snap.SwapInPagesPerSec >= swapThreshold) {
		l.Pressure = PressureCritical
		l.PressureGateOpen = false
		if l.DeferralReason == "" {
			l.DeferralReason = DeferralSwapIn
		}
	}
	return l
}

// ApplyPressure sets the labels' pressure: the three PSI stall figures,
// the level they name, whether the gate is open, and the typed reason it
// is closed. The busiest of the three axes decides:
//
//   - under [PSIHigh] percent the level is "ok" and the gate is open;
//   - under [PSICritical] the level is "high" and the gate stays open, so
//     the scorer steers work away from a pressured host;
//   - at or above [PSICritical] the gate closes with that axis's reason.
//
// A NaN figure is an axis the host did not measure, which never closes
// the gate; an infinite or out-of-range (<0 or >100) figure fails closed.
func ApplyPressure(l WorkerLabels, cpu, mem, io float64) WorkerLabels {
	l.PSICPUAvg10, l.PSIMemAvg10, l.PSIIOAvg10 = cpu, mem, io
	l.PressureKnown = !math.IsNaN(cpu) || !math.IsNaN(mem) || !math.IsNaN(io)
	l.Pressure, l.PressureGateOpen, l.DeferralReason = PressureOK, true, ""
	worst, axis := math.Inf(-1), ""
	for _, a := range []struct {
		name string
		avg  float64
	}{{"cpu", cpu}, {"mem", mem}, {"io", io}} {
		if math.IsNaN(a.avg) {
			continue
		}
		if math.IsInf(a.avg, 0) || a.avg < 0 || a.avg > 100 {
			l.Pressure = PressureCritical
			l.PressureGateOpen = false
			l.DeferralReason = "psi_" + a.name
			return l
		}
		if a.avg > worst {
			worst, axis = a.avg, a.name
		}
	}
	if axis == "" {
		return l
	}
	switch {
	case worst >= PSICritical:
		l.Pressure = PressureCritical
		l.PressureGateOpen = false
		l.DeferralReason = "psi_" + axis
	case worst >= PSIHigh:
		l.Pressure = PressureHigh
	}
	return l
}

// PSIHigh is the pressure, in percent, at which a worker reports "high"
// pressure: it takes work, and placement steers away from it.
var PSIHigh = 20.0

// PSICritical is the pressure, in percent, at which a worker's gate
// closes: it takes no new work until the host recovers.
var PSICritical = 80.0

func reservedLabelKey(k string) bool {
	switch k {
	case "deploy_env", "worker_id", "os", "arch", "nested", "gpu", "gpu_vram_gib", "gpu_arch",
		"backend", "kvm", "cpu", "mem_gib", "disk_gib", "sticky", "pressure", "psi_cpu_avg10",
		"psi_mem_avg10", "psi_io_avg10", "pressure_gate_open", "deferral_reason":
		return true
	}
	return false
}

// Map renders Hatchet worker affinity labels (string, float and int
// values). Every live field is always present, so a heartbeat clears a
// reason it no longer holds.
func (l WorkerLabels) Map() map[string]any {
	gpu := l.GPU
	if gpu == "" {
		gpu = "none"
	}
	m := map[string]any{
		"deploy_env":         l.DeployEnv,
		"worker_id":          l.WorkerID,
		"os":                 l.OS,
		"arch":               l.Arch,
		"nested":             fmt.Sprintf("%t", l.Nested),
		"gpu":                gpu,
		"gpu_vram_gib":       floatLabel(l.GPUVRAMGiB),
		"gpu_arch":           l.GPUArch,
		"backend":            l.Backend,
		"cpu":                l.CPU,
		"mem_gib":            l.MemGiB,
		"disk_gib":           l.DiskGiB,
		"sticky":             fmt.Sprintf("%t", l.Sticky),
		"pressure":           l.Pressure,
		"psi_cpu_avg10":      psiLabel(l.PSICPUAvg10),
		"psi_mem_avg10":      psiLabel(l.PSIMemAvg10),
		"psi_io_avg10":       psiLabel(l.PSIIOAvg10),
		"pressure_gate_open": fmt.Sprintf("%t", l.PressureGateOpen),
		"deferral_reason":    l.DeferralReason,
	}
	if l.KVM {
		m["kvm"] = "true"
	}
	for k, v := range l.Extra {
		if _, reserved := m[k]; !reserved {
			m[k] = v
		}
	}
	return m
}

func floatLabel(v float64) any {
	if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0.0
	}
	return v
}

// psiLabel writes a stall figure as a float, or as "nan" for an axis the
// host did not measure or that is out of range.
func psiLabel(v float64) any {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
		return "nan"
	}
	return v
}

// StepRequirements declares the scheduling and isolation requirements of a
// Hatchet workflow step. Its capability predicates (deploy_env, nested,
// gpu, gpu_vram_gib, gpu_arch, os, arch, backend, required_labels) are hard
// eligibility tests; its three resource bounds are independent axes, each
// a {min, max} pair that never says anything about a capability.
type StepRequirements struct {
	DeployEnv string `json:"deploy_env"`
	// WorkstreamID names the workstream, for logs and events.
	WorkstreamID string `json:"workstream_id,omitempty"`

	// Capability predicates.
	Nested         bool              `json:"nested,omitempty"`
	GPU            string            `json:"gpu,omitempty"`
	GPUVRAMGiB     float64           `json:"gpu_vram_gib,omitempty"`
	GPUArch        string            `json:"gpu_arch,omitempty"`
	OS             string            `json:"os,omitempty"`
	Arch           string            `json:"arch,omitempty"`
	Backend        string            `json:"backend,omitempty"`
	RequiredLabels map[string]string `json:"required_labels,omitempty"`

	// Resource axes: the least the step needs, Min*, and the most it may
	// grow to, Max*, on each axis independently. Both are zero when the
	// step sets no bound.
	MinCPU     int `json:"min_cpu,omitempty"`
	MaxCPU     int `json:"max_cpu,omitempty"`
	MinMemGiB  int `json:"min_mem_gib,omitempty"`
	MaxMemGiB  int `json:"max_mem_gib,omitempty"`
	MinDiskGiB int `json:"min_disk_gib,omitempty"`
	MaxDiskGiB int `json:"max_disk_gib,omitempty"`

	PreferredWorkerID string `json:"preferred_worker_id,omitempty"`
	StickyRequired    bool   `json:"sticky_required,omitempty"`
	// Repositories optionally declares multi-repo sandbox checkouts (primary +
	// read/write siblings and optional env binding hints). Omitted on single-repo
	// steps for 100% backward compatibility.
	Repositories []protocol.RunRepository `json:"repositories,omitempty"`
	// Raw is the step's payload decoded loosely, for the handler.
	Raw map[string]any `json:"-"`
}

// UnmarshalJSON reads the resource axes either as the flat min_cpu,
// min_mem_gib and min_disk_gib of protocol 1, or as {min, max} objects, so
// a step may declare a range on any axis.
func (r *StepRequirements) UnmarshalJSON(b []byte) error {
	type plain StepRequirements
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil {
		return err
	}
	// An axis may be a {min, max} object: read it apart first, so the flat
	// fields see only scalars.
	axes := map[string][2]int{}
	for _, key := range []string{"min_cpu", "min_mem_gib", "min_disk_gib"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		lo, hi, isRange, err := parseAxisBounds(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if isRange {
			axes[key] = [2]int{lo, hi}
			delete(obj, key)
		}
	}
	flat, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	var p plain
	if err := json.Unmarshal(flat, &p); err != nil {
		return err
	}
	for _, pair := range []struct {
		key string
		min *int
		max *int
	}{
		{"min_cpu", &p.MinCPU, &p.MaxCPU},
		{"min_mem_gib", &p.MinMemGiB, &p.MaxMemGiB},
		{"min_disk_gib", &p.MinDiskGiB, &p.MaxDiskGiB},
	} {
		if v, ok := axes[pair.key]; ok {
			if *pair.max != 0 && *pair.max != v[1] {
				return fmt.Errorf("%s: conflicting max (%d vs %d)", pair.key, v[1], *pair.max)
			}
			*pair.min, *pair.max = v[0], v[1]
		}
	}
	req := StepRequirements(p)
	if err := req.Validate(); err != nil {
		return err
	}
	*r = req
	return nil
}

// MarshalJSON writes a ranged axis as a {min, max} object, and a flat one
// as the protocol 1 scalar.
func (r StepRequirements) MarshalJSON() ([]byte, error) {
	type plain StepRequirements
	p := plain(r)
	obj := map[string]any{}
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &obj); err != nil {
		return nil, err
	}
	for _, a := range []struct {
		key    string
		min, m int
	}{
		{"min_cpu", r.MinCPU, r.MaxCPU},
		{"min_mem_gib", r.MinMemGiB, r.MaxMemGiB},
		{"min_disk_gib", r.MinDiskGiB, r.MaxDiskGiB},
	} {
		if a.m > a.min {
			obj[a.key] = struct {
				Min int `json:"min"`
				Max int `json:"max"`
			}{a.min, a.m}
		} else if a.min == 0 {
			delete(obj, a.key)
		}
	}
	return json.Marshal(obj)
}

// parseAxisBounds reads one axis as a flat scalar or a {min, max} object.
// A scalar, or an object whose max equals min or is omitted, is no range: the
// caller keeps the flat protocol 1 value. Negative bounds, max < min, unknown
// object fields, and trailing tokens are rejected.
func parseAxisBounds(raw json.RawMessage) (lo, hi int, isRange bool, err error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return 0, 0, false, nil
	}
	if raw[0] != '{' {
		var v int
		if err := json.Unmarshal(raw, &v); err != nil {
			return 0, 0, false, fmt.Errorf("neither a number nor a {min, max} object")
		}
		if v < 0 {
			return 0, 0, false, fmt.Errorf("negative bound %d", v)
		}
		return v, 0, false, nil
	}
	var obj struct {
		Min *int `json:"min"`
		Max *int `json:"max"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&obj); err != nil {
		return 0, 0, false, err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return 0, 0, false, errors.New("unexpected trailing token")
	}
	if obj.Min != nil && *obj.Min < 0 {
		return 0, 0, false, fmt.Errorf("negative min %d", *obj.Min)
	}
	if obj.Max != nil && *obj.Max < 0 {
		return 0, 0, false, fmt.Errorf("negative max %d", *obj.Max)
	}
	if obj.Min == nil && obj.Max != nil {
		return *obj.Max, 0, false, nil
	}
	if obj.Min != nil {
		lo = *obj.Min
	}
	if obj.Max != nil {
		if *obj.Max < lo {
			return 0, 0, false, fmt.Errorf("max %d is below min %d", *obj.Max, lo)
		}
		if *obj.Max > lo {
			return lo, *obj.Max, true, nil
		}
	}
	return lo, 0, false, nil
}

// Validate reports why r is malformed, or nil when well formed.
func (r StepRequirements) Validate() error {
	for _, a := range []struct {
		name     string
		min, max int
	}{
		{"cpu", r.MinCPU, r.MaxCPU},
		{"mem_gib", r.MinMemGiB, r.MaxMemGiB},
		{"disk_gib", r.MinDiskGiB, r.MaxDiskGiB},
	} {
		if a.min < 0 {
			return fmt.Errorf("%s: min %d is negative", a.name, a.min)
		}
		if a.max < 0 {
			return fmt.Errorf("%s: max %d is negative", a.name, a.max)
		}
		if a.max != 0 && a.max < a.min {
			return fmt.Errorf("%s: max %d is below min %d", a.name, a.max, a.min)
		}
	}
	if math.IsNaN(r.GPUVRAMGiB) || math.IsInf(r.GPUVRAMGiB, 0) || r.GPUVRAMGiB < 0 {
		return fmt.Errorf("gpu_vram_gib %g is invalid", r.GPUVRAMGiB)
	}
	if r.GPU == "none" && (r.GPUVRAMGiB > 0 || r.GPUArch != "") {
		return errors.New(`gpu="none" cannot be combined with gpu_vram_gib or gpu_arch`)
	}
	for _, s := range []struct{ name, val string }{
		{"gpu", r.GPU},
		{"gpu_arch", r.GPUArch},
		{"os", r.OS},
		{"arch", r.Arch},
		{"backend", r.Backend},
	} {
		if s.val != "" && strings.TrimSpace(s.val) == "" {
			return fmt.Errorf("%s must not be blank whitespace", s.name)
		}
	}
	if err := protocol.ValidateRepositories(r.Repositories); err != nil {
		return err
	}
	return nil
}

// Matched reports whether the step declares a resource bound on any axis.
func (r StepRequirements) Matched() bool {
	return r.MinCPU > 0 || r.MaxCPU > 0 || r.MinMemGiB > 0 || r.MaxMemGiB > 0 || r.MinDiskGiB > 0 || r.MaxDiskGiB > 0
}

// NeedsNested reports whether the step requires a host that runs nested
// virtual machines.
func (r StepRequirements) NeedsNested() bool { return r.Nested }

// NeedsGPU reports whether the step requires a GPU: any GPU, a GPU by
// name, one with a VRAM floor, or one of an architecture.
func (r StepRequirements) NeedsGPU() bool {
	return (r.GPU != "" && r.GPU != "none") || r.GPUVRAMGiB > 0 || r.GPUArch != ""
}

// NeedsBackend reports whether the step requires a sandbox backend.
func (r StepRequirements) NeedsBackend() bool { return r.Backend != "" }

// CapabilityFree reports whether the step asks for no scarce capability: no
// nesting, no GPU and no particular backend. Such a step is what Phase 2
// places on a gVisor worker first, keeping nested and GPU hosts for the
// steps that need them.
func (r StepRequirements) CapabilityFree() bool {
	return !r.NeedsNested() && !r.NeedsGPU() && !r.NeedsBackend()
}

// hasGPU reports whether the worker has a GPU.
func (l WorkerLabels) hasGPU() bool { return l.GPU != "" && l.GPU != "none" }

// MatchResult describes whether a worker can claim a step and whether sticky
// host affinity was satisfied, with a structured reason when it cannot.
type MatchResult struct {
	Allowed   bool
	StickyHit bool
	// Reason is a line for a person or a log.
	Reason string
	// Refusals are the structured reasons Phase 1 excluded the worker,
	// one per failing clause, in the order capabilities, gate, axes.
	Refusals []Refusal
}

// Refusal is one reason a worker cannot take a step.
type Refusal struct {
	// Kind is [RefusalCapability], [RefusalPressure] or [RefusalResource].
	Kind string `json:"kind"`
	// Code names the failing clause: "nested", "gpu_vram_gib",
	// "pressure_gate", "min_mem_gib" and so on.
	Code     string  `json:"code"`
	Reason   string  `json:"reason"`
	Need     float64 `json:"need,omitempty"`
	Have     float64 `json:"have,omitempty"`
	Axis     string  `json:"axis,omitempty"`
	Deferral string  `json:"deferral,omitempty"`
}

// The kinds of refusal Phase 1 records.
const (
	RefusalCapability = "capability"
	RefusalPressure   = "pressure"
	RefusalResource   = "resource"
)

func (r Refusal) String() string { return r.Reason }

// Match evaluates whether a worker advertising labels may claim a step with
// req. It is Phase 1 of placement: strict deploy_env isolation first (a dev
// worker can never claim a prod step, and a prod worker refuses unlabeled
// or non-prod steps), then every other capability predicate, then the
// worker's open pressure gate, then all three independent min axes. It
// records each failing clause.
func Match(labels WorkerLabels, req StepRequirements) MatchResult {
	res := FilterEligible(labels, req)
	res.StickyHit = labels.Sticky && req.PreferredWorkerID != "" && labels.WorkerID == req.PreferredWorkerID
	return res
}

// capabilityRefusals lists why the worker lacks a capability the step
// requires, whatever its free resources.
func capabilityRefusals(l WorkerLabels, req StepRequirements) []Refusal {
	var out []Refusal
	refuse := func(code, reason string, need, have float64) {
		out = append(out, Refusal{Kind: RefusalCapability, Code: code, Reason: reason, Need: need, Have: have})
	}
	if err := req.Validate(); err != nil {
		refuse("invalid_requires", err.Error(), 0, 0)
	}
	if req.DeployEnv == "" {
		refuse("deploy_env", "step omits required deploy_env", 0, 0)
	} else if l.DeployEnv == "" {
		refuse("deploy_env", "worker declares no deploy_env", 0, 0)
	} else if l.DeployEnv != req.DeployEnv {
		refuse("deploy_env", fmt.Sprintf("deploy_env mismatch: worker=%q step=%q", l.DeployEnv, req.DeployEnv), 0, 0)
	}
	if l.WorkerID == "" {
		refuse("worker_id", "worker declares no worker_id", 0, 0)
	}
	if req.Nested && !l.Nested {
		refuse("nested", "step requires nested=true", 1, 0)
	}
	if req.GPU != "" && req.GPU != "none" {
		if req.GPU == "any" {
			if !l.hasGPU() {
				refuse("gpu", "step requires a GPU worker", 1, 0)
			}
		} else if l.GPU != req.GPU {
			refuse("gpu", fmt.Sprintf("gpu mismatch: worker=%q step=%q", l.GPU, req.GPU), 0, 0)
		}
	}
	if req.GPUVRAMGiB > 0 {
		invalidWorkerVRAM := math.IsNaN(l.GPUVRAMGiB) || math.IsInf(l.GPUVRAMGiB, 0) || l.GPUVRAMGiB <= 0
		if !l.hasGPU() || invalidWorkerVRAM || l.GPUVRAMGiB < req.GPUVRAMGiB {
			have := l.GPUVRAMGiB
			if math.IsNaN(have) || math.IsInf(have, 0) {
				have = 0
			}
			refuse("gpu_vram_gib", fmt.Sprintf("insufficient gpu_vram_gib: have=%g need=%g", have, req.GPUVRAMGiB),
				req.GPUVRAMGiB, have)
		}
	}
	if req.GPUArch != "" && (!l.hasGPU() || l.GPUArch != req.GPUArch) {
		refuse("gpu_arch", fmt.Sprintf("gpu_arch mismatch: worker=%q step=%q", l.GPUArch, req.GPUArch), 0, 0)
	}
	if req.Backend != "" && l.Backend != req.Backend {
		refuse("backend", fmt.Sprintf("backend mismatch: worker=%q step=%q", l.Backend, req.Backend), 0, 0)
	}
	if req.OS != "" && l.OS != req.OS {
		refuse("os", fmt.Sprintf("os mismatch: worker=%q step=%q", l.OS, req.OS), 0, 0)
	}
	if req.Arch != "" && l.Arch != req.Arch {
		refuse("arch", fmt.Sprintf("arch mismatch: worker=%q step=%q", l.Arch, req.Arch), 0, 0)
	}
	for _, k := range sortedKeys(req.RequiredLabels) {
		want := req.RequiredLabels[k]
		if got, ok := l.Extra[k]; !ok || got != want {
			refuse("required_labels", fmt.Sprintf("missing required label %s=%s", k, want), 0, 0)
		}
	}
	if req.StickyRequired && req.PreferredWorkerID != "" && l.WorkerID != req.PreferredWorkerID {
		refuse("sticky_required", fmt.Sprintf("sticky worker required: want=%q have=%q", req.PreferredWorkerID, l.WorkerID), 0, 0)
	}
	return out
}

// pressureRefusal fails closed when the pressure gate is closed, the level is
// critical, or any live PSI metric is non-finite/out-of-range (while still
// permitting an explicitly unmeasured host whose three axes are NaN and
// Pressure == PressureOK with PressureKnown == false).
func pressureRefusal(l WorkerLabels) []Refusal {
	for _, a := range []struct {
		name string
		v    float64
	}{
		{"cpu", l.PSICPUAvg10},
		{"mem", l.PSIMemAvg10},
		{"io", l.PSIIOAvg10},
	} {
		if math.IsInf(a.v, 0) || a.v < 0 || a.v > 100 {
			return []Refusal{{
				Kind: RefusalPressure, Code: "pressure_invalid", Deferral: "psi_" + a.name, Axis: "pressure",
				Reason: fmt.Sprintf("invalid %s pressure reading (%g)", a.name, a.v),
			}}
		}
		if math.IsNaN(a.v) && (l.PressureKnown || l.Pressure != PressureOK) {
			return []Refusal{{
				Kind: RefusalPressure, Code: "pressure_invalid", Deferral: "psi_" + a.name, Axis: "pressure",
				Reason: fmt.Sprintf("non-finite %s pressure reading", a.name),
			}}
		}
		if a.v >= PSICritical {
			return []Refusal{{
				Kind: RefusalPressure, Code: "pressure_gate", Deferral: "psi_" + a.name, Axis: "pressure",
				Reason: fmt.Sprintf("critical %s pressure (%g%% >= %g%%)", a.name, a.v, PSICritical),
			}}
		}
	}
	if !l.PressureGateOpen || l.Pressure == PressureCritical {
		reason := l.DeferralReason
		if reason == "" {
			reason = "pressure_gate"
		}
		return []Refusal{{
			Kind: RefusalPressure, Code: "pressure_gate", Deferral: reason, Axis: "pressure",
			Reason: fmt.Sprintf("pressure gate closed (%s): worker defers with %s", l.Pressure, reason),
		}}
	}
	return nil
}

// resourceRefusals lists the axes on which the worker's headroom is negative or
// below what the step needs.
func resourceRefusals(l WorkerLabels, req StepRequirements) []Refusal {
	var out []Refusal
	for _, a := range []struct {
		axis   string
		code   string
		need   int
		have   int
		amount string
	}{
		{"cpu", "min_cpu", req.MinCPU, l.CPU, "cpu"},
		{"mem", "min_mem_gib", req.MinMemGiB, l.MemGiB, "mem_gib"},
		{"disk", "min_disk_gib", req.MinDiskGiB, l.DiskGiB, "disk_gib"},
	} {
		if a.have < 0 || (a.need > 0 && a.have < a.need) {
			out = append(out, Refusal{
				Kind: RefusalResource, Code: a.code, Axis: a.axis, Need: float64(a.need), Have: float64(a.have),
				Reason: fmt.Sprintf("insufficient %s: have=%d need=%d", a.amount, a.have, a.need),
			})
		}
	}
	return out
}
