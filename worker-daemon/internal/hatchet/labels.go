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
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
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

// NumericLabelScale is the fixed-point multiplier applied when encoding
// fractional worker labels (gpu_vram_gib and psi_*_avg10) as Hatchet v1 gRPC
// IntValue scalars (hundredths: e.g., 24.0 GiB -> 2400, 12.34% PSI -> 1234) so
// Hatchet server-side >= and <= DesiredWorkerLabels comparators evaluate
// numerically.
const NumericLabelScale = 100

// MaxScaledPSI is the scaled IntValue representing 100.00% PSI, used as the
// fail-closed upper bound when a host reports a corrupt or out-of-range PSI
// reading.
const MaxScaledPSI int32 = 100 * NumericLabelScale

// ScaleNumericLabel converts a non-negative floating-point metric (such as
// gpu_vram_gib or a PSI percentage) into its [NumericLabelScale] fixed-point
// int32 representation for Hatchet v1 IntValue comparisons. Non-finite or
// non-positive values return 0.
func ScaleNumericLabel(v float64) int32 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	scaled := math.Round(v * NumericLabelScale)
	if scaled >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	if scaled <= 0 {
		return 0
	}
	return int32(scaled)
}

// scalePSILabel converts a live PSI avg10 percentage into a scaled IntValue in
// [0, MaxScaledPSI]. An explicitly unmeasured axis (NaN with PressureKnown ==
// false and Pressure == PressureOK) encodes as 0 (open gate), matching
// [WorkerLabels.WorstPressure]. Corrupt or out-of-range figures fail closed at
// MaxScaledPSI (10000).
func scalePSILabel(v float64, known bool, pressure string) int32 {
	if math.IsInf(v, 0) || v < 0 || v > 100 {
		return MaxScaledPSI
	}
	if math.IsNaN(v) {
		if known || (pressure != "" && pressure != PressureOK) {
			return MaxScaledPSI
		}
		return 0
	}
	iv := ScaleNumericLabel(v)
	if iv > MaxScaledPSI {
		return MaxScaledPSI
	}
	return iv
}

// NormalizeLabelSlug normalizes a pack image name or warm baseline name into a
// lowercase ASCII snake_case slug suitable for Hatchet scalar label keys
// (e.g. "homelab.smolmachine" -> "homelab_smolmachine", "ci-master" -> "ci_master").
// Returns "" when raw contains no ASCII alphanumeric characters.
func NormalizeLabelSlug(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSep := true
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			lastSep = false
			continue
		}
		if !lastSep {
			b.WriteByte('_')
			lastSep = true
		}
	}
	return strings.Trim(b.String(), "_")
}

// PackLabelKey returns the normalized Hatchet scalar worker label key for an
// installed smolvm pack (e.g. "homelab.smolmachine" -> "pack_homelab_smolmachine").
// Returns "" when image normalizes to an empty slug.
func PackLabelKey(image string) string {
	slug := NormalizeLabelSlug(image)
	if slug == "" {
		return ""
	}
	return "pack_" + slug
}

// Warm baseline lifecycle states advertised via baseline_<slug>_state.
const (
	BaselineStateFresh   = "fresh"
	BaselineStateWarming = "warming"
	BaselineStateMissing = "missing"
)

// BaselineLabelKey returns the normalized Hatchet scalar worker label key for a
// cached fast-vm-sandboxes warm baseline (e.g. "ci-base" -> "baseline_ci_base").
// Returns "" when name normalizes to an empty slug.
func BaselineLabelKey(name string) string {
	slug := NormalizeLabelSlug(name)
	if slug == "" {
		return ""
	}
	return "baseline_" + slug
}

// BaselineOSLabelKey returns the normalized Hatchet label key carrying a warm
// baseline's 16-hex os_layer_hash (e.g. "ci-base" -> "baseline_ci_base_os").
func BaselineOSLabelKey(name string) string {
	base := BaselineLabelKey(name)
	if base == "" {
		return ""
	}
	return base + "_os"
}

// BaselineCompatLabelKey returns the normalized Hatchet label key carrying a
// host's storage_compat_hash cohort (e.g. "ci-base" -> "baseline_ci_base_compat").
func BaselineCompatLabelKey(name string) string {
	base := BaselineLabelKey(name)
	if base == "" {
		return ""
	}
	return base + "_compat"
}

// BaselineStateLabelKey returns the normalized Hatchet label key carrying a
// warm baseline's live lifecycle state ("fresh"|"warming"|"missing"), e.g.
// "ci-base" -> "baseline_ci_base_state".
func BaselineStateLabelKey(name string) string {
	base := BaselineLabelKey(name)
	if base == "" {
		return ""
	}
	return base + "_state"
}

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
	// Packs are the sorted installed smolvm pack names advertised by this
	// worker (rendered as pack_<slug>="true").
	Packs []string `json:"packs,omitempty"`
	// Baselines maps each cached fast-vm-sandboxes warm baseline name to its
	// storage_compat_hash (or "present" when empty), rendered as
	// baseline_<slug>="<hash>". Refreshed on every heartbeat.
	Baselines map[string]string `json:"baselines,omitempty"`
	// BaselineName names the canonical warm baseline tracked by this nested
	// worker (e.g. "ci-base") so baseline_<slug>_{os,compat,state} are always
	// advertised even when the baseline is missing on disk.
	BaselineName string `json:"baseline_name,omitempty"`
	// BaselineOSHashes maps each discovered baseline name to its 16-hex
	// os_layer_hash (rendered as baseline_<slug>_os).
	BaselineOSHashes map[string]string `json:"baseline_os_hashes,omitempty"`
	// BaselineStates maps each tracked baseline name to its live lifecycle
	// state ("fresh", "warming", or "missing"), rendered as baseline_<slug>_state.
	BaselineStates map[string]string `json:"baseline_states,omitempty"`
	// BaselineCompatFallback carries this host's storage_compat_hash cohort
	// when the canonical baseline is missing on disk.
	BaselineCompatFallback string `json:"baseline_compat_fallback,omitempty"`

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
	}
	if backend == BackendK8sSandbox {
		kvm = false
		nested = false
	}
	var packs []string
	var baselines map[string]string
	var baselineName string
	var baselineOS map[string]string
	var baselineStates map[string]string
	var compatFallback string
	if backend != BackendK8sSandbox {
		packs = mergePackNames(cfg.Smolvm.Packs, snap.Packs)
		baselines = baselinesFromSnapshot(snap.Baselines)
		baselineOS = baselineOSFromSnapshot(snap.Baselines)
		if cfg.Hatchet != nil {
			compatFallback = strings.TrimSpace(cfg.Hatchet.BaselineCompatHash)
		}
		if nested || len(baselines) > 0 || (cfg.Hatchet != nil && strings.TrimSpace(cfg.Hatchet.BaselineName) != "") {
			baselineName = cfg.Hatchet.EffectiveBaselineName()
			if compatFallback == "" {
				compatFallback = firstBaselineCompat(snap.Baselines)
			}
			if compatFallback == "" && nested && backend == BackendSmolvm {
				compatFallback = fmt.Sprintf("uid-%d-gid-%d", os.Getuid(), os.Getgid())
			}
			baselineStates = computeBaselineStates(baselineName, nested, baselines)
		}
	}
	return WorkerLabels{
		DeployEnv:              cfg.DeployEnv,
		WorkerID:               cfg.WorkerID,
		OS:                     snap.OS,
		Arch:                   snap.Arch,
		Nested:                 nested,
		GPU:                    gpu,
		GPUVRAMGiB:             vramGiB,
		GPUArch:                gpuArch,
		Backend:                backend,
		KVM:                    kvm,
		Packs:                  packs,
		Baselines:              baselines,
		BaselineName:           baselineName,
		BaselineOSHashes:       baselineOS,
		BaselineStates:         baselineStates,
		BaselineCompatFallback: compatFallback,
		Sticky:                 sticky,
		Extra:                  extra,
	}
}

func mergePackNames(configured map[string]string, discovered []string) []string {
	if len(configured) == 0 && len(discovered) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(configured)+len(discovered))
	for name := range configured {
		if n := strings.TrimSpace(name); n != "" {
			seen[n] = struct{}{}
		}
	}
	for _, name := range discovered {
		if n := strings.TrimSpace(name); n != "" {
			seen[n] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func baselinesFromSnapshot(discovered []hostinfo.WarmBaseline) map[string]string {
	if len(discovered) == 0 {
		return nil
	}
	out := make(map[string]string, len(discovered))
	for _, b := range discovered {
		name := strings.TrimSpace(b.Name)
		if name == "" || BaselineLabelKey(name) == "" {
			continue
		}
		out[name] = b.LabelValue()
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func baselineOSFromSnapshot(discovered []hostinfo.WarmBaseline) map[string]string {
	if len(discovered) == 0 {
		return nil
	}
	out := make(map[string]string, len(discovered))
	for _, b := range discovered {
		name := strings.TrimSpace(b.Name)
		osHash := strings.TrimSpace(b.OSLayerHash)
		if name == "" || osHash == "" || BaselineLabelKey(name) == "" {
			continue
		}
		out[name] = osHash
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func firstBaselineCompat(discovered []hostinfo.WarmBaseline) string {
	for _, b := range discovered {
		if h := strings.TrimSpace(b.StorageCompatHash); h != "" && h != hostinfo.BaselinePresentValue {
			return h
		}
	}
	return ""
}

func computeBaselineStates(canonicalName string, nested bool, baselines map[string]string) map[string]string {
	out := make(map[string]string, len(baselines)+1)
	for name, val := range baselines {
		if strings.TrimSpace(val) != "" {
			out[name] = BaselineStateFresh
		}
	}
	if canonicalName != "" && nested {
		if _, ok := out[canonicalName]; !ok {
			out[canonicalName] = BaselineStateMissing
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// BaselineOSHash returns the advertised 16-hex os_layer_hash for baseline name
// (empty when absent).
func (l WorkerLabels) BaselineOSHash(name string) string {
	return strings.TrimSpace(l.BaselineOSHashes[strings.TrimSpace(name)])
}

// BaselineCompatHash returns the advertised storage_compat_hash cohort for
// baseline name, falling back to BaselineCompatFallback when the baseline is
// missing on disk.
func (l WorkerLabels) BaselineCompatHash(name string) string {
	if v := strings.TrimSpace(l.Baselines[strings.TrimSpace(name)]); v != "" {
		return v
	}
	return strings.TrimSpace(l.BaselineCompatFallback)
}

// BaselineStateValue returns the live lifecycle state ("fresh", "warming", or
// "missing") for baseline name.
func (l WorkerLabels) BaselineStateValue(name string) string {
	n := strings.TrimSpace(name)
	if s := strings.TrimSpace(l.BaselineStates[n]); s != "" {
		return s
	}
	if strings.TrimSpace(l.Baselines[n]) != "" {
		return BaselineStateFresh
	}
	return BaselineStateMissing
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
// pressure level and gate, and the typed reason the gate is closed.
func ApplyHeadroom(l WorkerLabels, cfg config.Config, snap hostinfo.Snapshot) WorkerLabels {
	updated, _ := ApplyHeadroomWithRunning(l, cfg, snap, nil, nil, time.Time{})
	return updated
}

// ApplyHeadroomWithRunning refreshes live headroom (deducting active running
// sandboxes measured via ResourceMeter) and evaluates the unified PSI + swap-in
// hysteresis PressureGate when gate is non-nil.
func ApplyHeadroomWithRunning(
	l WorkerLabels,
	cfg config.Config,
	snap hostinfo.Snapshot,
	running []hostinfo.Job,
	gate *hostinfo.PressureGate,
	at time.Time,
) (WorkerLabels, hostinfo.PressureState) {
	res := hostinfo.Reserve{
		CPU:     cfg.ReserveCPU(snap.CPUs),
		MemGiB:  cfg.ReserveMemFor(snap.MemTotalGiB),
		DiskGiB: cfg.FloorDiskFor(snap.DiskTotalGiB),
	}
	h := snap.Headroom(res, running)
	l.CPU = safeFloorInt(h.CPU)
	l.MemGiB = safeFloorInt(h.MemGiB)
	l.DiskGiB = safeFloorInt(h.DiskGiB)

	var pstate hostinfo.PressureState
	if gate != nil {
		if at.IsZero() {
			pstate = gate.Evaluate(snap)
		} else {
			pstate = gate.EvaluateAt(snap, at)
		}
		if !pstate.Available {
			l = ApplyPressure(l, math.NaN(), math.NaN(), math.NaN())
		} else {
			l.PSICPUAvg10 = snap.CPU.Some10
			l.PSIMemAvg10 = snap.Memory.Some10
			l.PSIIOAvg10 = snap.IO.Some10
			l.PressureKnown = true
			l.Pressure = pstate.Level
			l.PressureGateOpen = pstate.Open
			l.DeferralReason = pstate.DeferralReason
		}
	} else {
		if !snap.PSIAvailable {
			l = ApplyPressure(l, math.NaN(), math.NaN(), math.NaN())
		} else {
			l = ApplyPressure(l, snap.CPU.Some10, snap.Memory.Some10, snap.IO.Some10)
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
		pstate = hostinfo.PressureState{
			Available:      snap.PSIAvailable,
			Open:           l.PressureGateOpen,
			Level:          l.Pressure,
			DeferralReason: l.DeferralReason,
		}
	}
	if l.Backend == BackendK8sSandbox {
		l.Packs = nil
		l.Baselines = nil
		l.BaselineName = ""
		l.BaselineOSHashes = nil
		l.BaselineStates = nil
		l.BaselineCompatFallback = ""
	} else {
		if snap.Packs != nil || len(cfg.Smolvm.Packs) > 0 {
			l.Packs = mergePackNames(cfg.Smolvm.Packs, snap.Packs)
		}
		l.Baselines = baselinesFromSnapshot(snap.Baselines)
		l.BaselineOSHashes = baselineOSFromSnapshot(snap.Baselines)
		if l.BaselineCompatFallback == "" {
			if cfg.Hatchet != nil && strings.TrimSpace(cfg.Hatchet.BaselineCompatHash) != "" {
				l.BaselineCompatFallback = strings.TrimSpace(cfg.Hatchet.BaselineCompatHash)
			} else {
				l.BaselineCompatFallback = firstBaselineCompat(snap.Baselines)
			}
		}
		if l.Nested || len(l.Baselines) > 0 || (cfg.Hatchet != nil && strings.TrimSpace(cfg.Hatchet.BaselineName) != "") {
			if l.BaselineName == "" {
				l.BaselineName = cfg.Hatchet.EffectiveBaselineName()
			}
			l.BaselineStates = computeBaselineStates(l.BaselineName, l.Nested, l.Baselines)
		} else {
			l.BaselineStates = nil
		}
	}
	return l, pstate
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
	if strings.HasPrefix(k, "pack_") || strings.HasPrefix(k, "baseline_") {
		return true
	}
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
	for _, pack := range l.Packs {
		if key := PackLabelKey(pack); key != "" {
			m[key] = "true"
		}
	}
	for _, name := range sortedKeys(l.Baselines) {
		val := strings.TrimSpace(l.Baselines[name])
		if val == "" {
			continue
		}
		if key := BaselineLabelKey(name); key != "" {
			m[key] = val
		}
	}
	trackedBaselines := make(map[string]struct{}, len(l.Baselines)+len(l.BaselineStates)+1)
	for name := range l.Baselines {
		trackedBaselines[name] = struct{}{}
	}
	for name := range l.BaselineStates {
		trackedBaselines[name] = struct{}{}
	}
	for name := range l.BaselineOSHashes {
		trackedBaselines[name] = struct{}{}
	}
	if l.Nested && strings.TrimSpace(l.BaselineName) != "" {
		trackedBaselines[strings.TrimSpace(l.BaselineName)] = struct{}{}
	}
	for _, name := range sortedKeys(trackedBaselines) {
		if BaselineLabelKey(name) == "" {
			continue
		}
		osHash := l.BaselineOSHash(name)
		compat := l.BaselineCompatHash(name)
		state := l.BaselineStateValue(name)
		if osKey := BaselineOSLabelKey(name); osKey != "" {
			m[osKey] = osHash
		}
		if compatKey := BaselineCompatLabelKey(name); compatKey != "" && compat != "" {
			m[compatKey] = compat
		}
		if stateKey := BaselineStateLabelKey(name); stateKey != "" {
			m[stateKey] = state
		}
	}
	for k, v := range l.Extra {
		if reservedLabelKey(k) {
			continue
		}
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

// PreferredIntLabel declares a soft weighted numeric worker-label preference
// emitted as a non-required Hatchet DesiredWorkerLabels entry (Required=false,
// Comparator=GREATER_THAN_OR_EQUAL, Weight>0). Unlike hard Min* resource
// bounds, soft preferences never disqualify smaller eligible workers; Hatchet's
// scheduler scores matching workers higher when they have open slots and
// overflows to smaller workers when preferred hosts are saturated.
type PreferredIntLabel struct {
	Key    string `json:"key"`
	Value  int32  `json:"value"`
	Weight int32  `json:"weight"`
}

// StepRequirements declares the scheduling and isolation requirements of a
// Hatchet workflow step. Its capability predicates (deploy_env, nested,
// gpu, gpu_vram_gib, gpu_arch, os, arch, backend, required_labels) are hard
// eligibility tests; its three resource bounds are independent axes, each
// a {min, max} pair that never says anything about a capability.
type StepRequirements struct {
	TenantID  string `json:"tenant_id,omitempty"`
	DeployEnv string `json:"deploy_env"`
	// WorkstreamID names the workstream, for logs and events.
	WorkstreamID string `json:"workstream_id,omitempty"`

	// Capability predicates.
	Nested                bool              `json:"nested,omitempty"`
	GPU                   string            `json:"gpu,omitempty"`
	GPUVRAMGiB            float64           `json:"gpu_vram_gib,omitempty"`
	GPUArch               string            `json:"gpu_arch,omitempty"`
	OS                    string            `json:"os,omitempty"`
	Arch                  string            `json:"arch,omitempty"`
	Backend               string            `json:"backend,omitempty"`
	RequiredPacks         []string          `json:"required_packs,omitempty"`
	RequiredBaselines     []string          `json:"required_baselines,omitempty"`
	RequiredBaselineState string            `json:"required_baseline_state,omitempty"`
	RequiredLabels        map[string]string `json:"required_labels,omitempty"`

	// Resource axes: the least the step needs, Min*, and the most it may
	// grow to, Max*, on each axis independently. Both are zero when the
	// step sets no bound.
	MinCPU     int `json:"min_cpu,omitempty"`
	MaxCPU     int `json:"max_cpu,omitempty"`
	MinMemGiB  int `json:"min_mem_gib,omitempty"`
	MaxMemGiB  int `json:"max_mem_gib,omitempty"`
	MinDiskGiB int `json:"min_disk_gib,omitempty"`
	MaxDiskGiB int `json:"max_disk_gib,omitempty"`

	// PreferredIntLabels declares optional soft weighted numeric preferences
	// (e.g., cpu >= 16 weight 100, mem_gib >= 32 weight 50) rendered as
	// non-required Hatchet DesiredWorkerLabels without overwriting any hard
	// requirement already present on the same key.
	PreferredIntLabels []PreferredIntLabel `json:"preferred_int_labels,omitempty"`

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
	for _, p := range r.RequiredPacks {
		if strings.TrimSpace(p) == "" || PackLabelKey(p) == "" {
			return fmt.Errorf("required_packs contains invalid pack %q", p)
		}
	}
	seenBaselineHashes := make(map[string]string, len(r.RequiredBaselines))
	for _, b := range r.RequiredBaselines {
		name, wantHash, ok := parseBaselineRequirement(b)
		if !ok {
			return fmt.Errorf("required_baselines contains invalid baseline %q", b)
		}
		if wantHash != "" {
			if prev, exists := seenBaselineHashes[name]; exists && prev != wantHash {
				return fmt.Errorf("conflicting required_baselines hash for %q (%q vs %q)", name, prev, wantHash)
			}
			seenBaselineHashes[name] = wantHash
		}
	}
	for _, pref := range r.PreferredIntLabels {
		if strings.TrimSpace(pref.Key) == "" {
			return errors.New("preferred_int_labels entry must have a non-empty key")
		}
		if pref.Value < 0 {
			return fmt.Errorf("preferred_int_labels[%q]: value %d must be non-negative", pref.Key, pref.Value)
		}
		if pref.Weight <= 0 {
			return fmt.Errorf("preferred_int_labels[%q]: weight %d must be positive", pref.Key, pref.Weight)
		}
	}
	if err := protocol.ValidateRepositories(r.Repositories); err != nil {
		return err
	}
	return nil
}

// parseBaselineRequirement parses a RequiredBaselines entry of the form
// "<name>" (requiring any valid cached baseline with that name) or
// "<name>=<storage_compat_hash>" (requiring an exact compat hash match).
func parseBaselineRequirement(spec string) (name, wantHash string, ok bool) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return "", "", false
	}
	rawName, rawHash, hasEq := strings.Cut(trimmed, "=")
	name = strings.TrimSpace(rawName)
	if name == "" || BaselineLabelKey(name) == "" {
		return "", "", false
	}
	if hasEq {
		wantHash = strings.TrimSpace(rawHash)
		if wantHash == "" {
			return "", "", false
		}
	}
	return name, wantHash, true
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

// NeedsPacks reports whether the step requires one or more smolvm packs.
func (r StepRequirements) NeedsPacks() bool { return len(r.RequiredPacks) > 0 }

// NeedsBaselines reports whether the step requires one or more warm baselines.
func (r StepRequirements) NeedsBaselines() bool { return len(r.RequiredBaselines) > 0 }

// CapabilityFree reports whether the step asks for no scarce capability: no
// nesting, no GPU, no particular backend, and no specific packs or baselines.
// Such a step is what Phase 2 places on a gVisor worker first, keeping nested
// and GPU hosts for the steps that need them.
func (r StepRequirements) CapabilityFree() bool {
	return !r.NeedsNested() && !r.NeedsGPU() && !r.NeedsBackend() && !r.NeedsPacks() && !r.NeedsBaselines()
}

// DesiredWorkerLabels renders Hatchet v1 gRPC DesiredWorkerLabels constraints
// for every capability predicate, pack, warm baseline, pressure gate, and
// numeric headroom floor declared on r. Fractional bounds (gpu_vram_gib) use
// [ScaleNumericLabel] (x100) to match [protoLabelsOf] on workers.
func (r StepRequirements) DesiredWorkerLabels() map[string]*v1.DesiredWorkerLabels {
	out := make(map[string]*v1.DesiredWorkerLabels)
	reqStr := func(key, val string, comp v1.WorkerLabelComparator) {
		required := true
		out[key] = &v1.DesiredWorkerLabels{
			StrValue:   &val,
			Required:   &required,
			Comparator: &comp,
		}
	}
	reqInt := func(key string, val int32, comp v1.WorkerLabelComparator) {
		required := true
		out[key] = &v1.DesiredWorkerLabels{
			IntValue:   &val,
			Required:   &required,
			Comparator: &comp,
		}
	}

	if r.DeployEnv != "" {
		reqStr("deploy_env", r.DeployEnv, v1.WorkerLabelComparator_EQUAL)
	}
	reqStr("pressure_gate_open", "true", v1.WorkerLabelComparator_EQUAL)
	if r.Nested {
		reqStr("nested", "true", v1.WorkerLabelComparator_EQUAL)
	}
	if r.GPU != "" && r.GPU != "none" {
		if r.GPU == "any" {
			reqStr("gpu", "none", v1.WorkerLabelComparator_NOT_EQUAL)
		} else {
			reqStr("gpu", r.GPU, v1.WorkerLabelComparator_EQUAL)
		}
	}
	if r.GPUVRAMGiB > 0 {
		reqInt("gpu_vram_gib", ScaleNumericLabel(r.GPUVRAMGiB), v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	}
	if r.GPUArch != "" {
		reqStr("gpu_arch", r.GPUArch, v1.WorkerLabelComparator_EQUAL)
	}
	if r.OS != "" {
		reqStr("os", r.OS, v1.WorkerLabelComparator_EQUAL)
	}
	if r.Arch != "" {
		reqStr("arch", r.Arch, v1.WorkerLabelComparator_EQUAL)
	}
	if r.Backend != "" {
		reqStr("backend", r.Backend, v1.WorkerLabelComparator_EQUAL)
	}
	if r.MinCPU > 0 {
		reqInt("cpu", clampInt32(int64(r.MinCPU)), v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	}
	if r.MinMemGiB > 0 {
		reqInt("mem_gib", clampInt32(int64(r.MinMemGiB)), v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	}
	if r.MinDiskGiB > 0 {
		reqInt("disk_gib", clampInt32(int64(r.MinDiskGiB)), v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL)
	}
	if r.PreferredWorkerID != "" {
		if r.StickyRequired {
			reqStr("worker_id", r.PreferredWorkerID, v1.WorkerLabelComparator_EQUAL)
		} else {
			val := r.PreferredWorkerID
			required := false
			comp := v1.WorkerLabelComparator_EQUAL
			weight := int32(100)
			out["worker_id"] = &v1.DesiredWorkerLabels{
				StrValue:   &val,
				Required:   &required,
				Comparator: &comp,
				Weight:     &weight,
			}
		}
	}
	for _, img := range sortedUniqueTrimmed(r.RequiredPacks) {
		if key := PackLabelKey(img); key != "" {
			reqStr(key, "true", v1.WorkerLabelComparator_EQUAL)
		}
	}
	for _, spec := range sortedUniqueTrimmed(r.RequiredBaselines) {
		name, wantHash, ok := parseBaselineRequirement(spec)
		if !ok {
			continue
		}
		key := BaselineLabelKey(name)
		if wantHash != "" {
			reqStr(key, wantHash, v1.WorkerLabelComparator_EQUAL)
		} else if _, exists := out[key]; !exists {
			reqStr(key, "", v1.WorkerLabelComparator_NOT_EQUAL)
		}
		if wantState := strings.TrimSpace(r.RequiredBaselineState); wantState != "" {
			if stateKey := BaselineStateLabelKey(name); stateKey != "" {
				reqStr(stateKey, wantState, v1.WorkerLabelComparator_EQUAL)
			}
		}
	}
	for _, k := range sortedKeys(r.RequiredLabels) {
		if k == "" {
			continue
		}
		if _, exists := out[k]; !exists {
			reqStr(k, r.RequiredLabels[k], v1.WorkerLabelComparator_EQUAL)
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
		val := pref.Value
		required := false
		comp := v1.WorkerLabelComparator_GREATER_THAN_OR_EQUAL
		weight := pref.Weight
		out[key] = &v1.DesiredWorkerLabels{
			IntValue:   &val,
			Required:   &required,
			Comparator: &comp,
			Weight:     &weight,
		}
	}
	return out
}

func sortedUniqueTrimmed(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

// hasGPU reports whether the worker has a GPU.
func (l WorkerLabels) hasGPU() bool { return l.GPU != "" && l.GPU != "none" }

func (l WorkerLabels) hasPack(image string) bool {
	want := strings.TrimSpace(image)
	if want == "" {
		return false
	}
	for _, p := range l.Packs {
		if strings.TrimSpace(p) == want {
			return true
		}
	}
	return false
}

func (l WorkerLabels) baselineValue(name string) (string, bool) {
	want := strings.TrimSpace(name)
	if want == "" || len(l.Baselines) == 0 {
		return "", false
	}
	v, ok := l.Baselines[want]
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return v, true
}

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
	if req.Backend != "" && !backendMatches(l.Backend, req.Backend) {
		refuse("backend", fmt.Sprintf("backend mismatch: worker=%q step=%q", l.Backend, req.Backend), 0, 0)
	}
	if req.OS != "" && l.OS != req.OS {
		refuse("os", fmt.Sprintf("os mismatch: worker=%q step=%q", l.OS, req.OS), 0, 0)
	}
	if req.Arch != "" && l.Arch != req.Arch {
		refuse("arch", fmt.Sprintf("arch mismatch: worker=%q step=%q", l.Arch, req.Arch), 0, 0)
	}
	for _, img := range sortedUniqueTrimmed(req.RequiredPacks) {
		if PackLabelKey(img) == "" {
			continue
		}
		if !l.hasPack(img) {
			refuse("pack:"+img, fmt.Sprintf("missing required pack %q", img), 0, 0)
		}
	}
	for _, spec := range sortedUniqueTrimmed(req.RequiredBaselines) {
		name, wantHash, ok := parseBaselineRequirement(spec)
		if !ok {
			continue
		}
		if wantState := strings.TrimSpace(req.RequiredBaselineState); wantState != "" {
			haveState := l.BaselineStateValue(name)
			if haveState != wantState {
				if haveState == BaselineStateWarming {
					out = append(out, Refusal{
						Kind:   RefusalResource,
						Code:   "baseline_state:" + name,
						Axis:   "baseline",
						Reason: fmt.Sprintf("warm baseline %q state is %q (need %q)", name, haveState, wantState),
					})
					continue
				}
				if _, present := l.baselineValue(name); present {
					out = append(out, Refusal{
						Kind:   RefusalResource,
						Code:   "baseline_state:" + name,
						Axis:   "baseline",
						Reason: fmt.Sprintf("warm baseline %q state is %q (need %q)", name, haveState, wantState),
					})
					continue
				}
			}
		}
		haveHash, present := l.baselineValue(name)
		if !present {
			refuse("baseline:"+name, fmt.Sprintf("missing required warm baseline %q", name), 0, 0)
			continue
		}
		if wantHash != "" && haveHash != wantHash {
			refuse("baseline:"+name, fmt.Sprintf("warm baseline %q compat hash mismatch: worker=%q step=%q", name, haveHash, wantHash), 0, 0)
		}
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

// backendMatches reports whether a worker's advertised backend satisfies a step
// backend requirement. Kubernetes agent-sandbox workers advertise "k8s-sandbox"
// and satisfy both "k8s-sandbox" and its legacy workflow alias "gvisor".
func backendMatches(workerBackend, reqBackend string) bool {
	if workerBackend == reqBackend {
		return true
	}
	return workerBackend == BackendK8sSandbox && reqBackend == BackendGVisor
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
