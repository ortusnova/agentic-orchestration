package hostinfo

import (
	"math"
	"sync"
	"time"
)

// Typed admission-deferral reasons and pressure levels shared across daemon
// and Hatchet scheduling loops.
const (
	DeferralPSICPU = "psi_cpu"
	DeferralPSIMem = "psi_mem"
	DeferralPSIIO  = "psi_io"
	DeferralSwapIn = "swap_in"

	PressureOK       = "ok"
	PressureHigh     = "high"
	PressureCritical = "critical"

	DefaultPressureHighPct   = 20.0
	DefaultSwapInPagesPerSec = 100.0
	DefaultYieldAfter        = 30 * time.Second
)

// PressureConfig parameterizes the unified PSI + swap-in hysteresis gate.
type PressureConfig struct {
	HighPct           float64
	RecoveryPct       float64
	SwapInPagesPerSec float64
	YieldAfter        time.Duration
}

// PressureState is the output of evaluating a host snapshot against the
// stateful PSI + swap-in hysteresis gate.
type PressureState struct {
	// Available reports whether the host provided PSI telemetry. When false
	// (such as on macOS or kernels without PSI), the gate is a graceful no-op.
	Available bool
	// Open is true when new job admissions are permitted.
	Open bool
	// Level is "ok", "high", or "critical" when Available is true, empty otherwise.
	Level string
	// DeferralReason is the typed reason when Open is false:
	// psi_cpu, psi_mem, psi_io, or swap_in.
	DeferralReason string
	// Transitioned is true when Open flipped on this evaluation.
	Transitioned bool
	// ShouldYield is true when host pressure has remained continuously above
	// the yield watermark for at least the configured YieldAfter duration.
	ShouldYield bool
	// SustainedFor is the continuous duration pressure has stayed above the
	// yield watermark.
	SustainedFor time.Duration
}

// PressureGate is the single shared stateful PSI + swap-in hysteresis
// admission gate and sustained-pressure yield tracker used by both the daemon
// and Hatchet worker loops. Safe for concurrent use.
type PressureGate struct {
	cfg PressureConfig
	now func() time.Time

	mu             sync.Mutex
	paused         bool
	reason         string
	sustainedSince time.Time
}

// NewPressureGate creates a PressureGate with normalized thresholds and an
// optional clock (defaults to time.Now).
func NewPressureGate(cfg PressureConfig, now func() time.Time) *PressureGate {
	if cfg.HighPct <= 0 || math.IsNaN(cfg.HighPct) || math.IsInf(cfg.HighPct, 0) {
		cfg.HighPct = DefaultPressureHighPct
	}
	if cfg.RecoveryPct <= 0 || cfg.RecoveryPct >= cfg.HighPct || math.IsNaN(cfg.RecoveryPct) || math.IsInf(cfg.RecoveryPct, 0) {
		cfg.RecoveryPct = cfg.HighPct / 2
	}
	if cfg.SwapInPagesPerSec <= 0 || math.IsNaN(cfg.SwapInPagesPerSec) || math.IsInf(cfg.SwapInPagesPerSec, 0) {
		cfg.SwapInPagesPerSec = DefaultSwapInPagesPerSec
	}
	if cfg.YieldAfter <= 0 {
		cfg.YieldAfter = DefaultYieldAfter
	}
	if now == nil {
		now = time.Now
	}
	return &PressureGate{cfg: cfg, now: now}
}

// Evaluate updates and returns the gate state for snapshot s using the gate's clock.
func (g *PressureGate) Evaluate(s Snapshot) PressureState {
	return g.EvaluateAt(s, g.now())
}

// EvaluateAt updates and returns the gate state for snapshot s at timestamp at.
func (g *PressureGate) EvaluateAt(s Snapshot, at time.Time) PressureState {
	g.mu.Lock()
	defer g.mu.Unlock()

	if !s.PSIAvailable {
		g.paused = false
		g.reason = ""
		g.sustainedSince = time.Time{}
		return PressureState{Available: false, Open: true}
	}

	cpuVal, cpuInvalid := maxPSIWindow(s.CPU)
	memVal, memInvalid := maxPSIWindow(s.Memory)
	ioVal, ioInvalid := maxPSIWindow(s.IO)
	swapVal := s.SwapInPagesPerSec
	swapInvalid := math.IsNaN(swapVal) || math.IsInf(swapVal, 0) || swapVal < 0

	breach := g.highBreachReason(cpuVal, cpuInvalid, memVal, memInvalid, ioVal, ioInvalid, swapVal, swapInvalid)
	wasPaused := g.paused

	if breach != "" {
		g.paused = true
		g.reason = breach
		if g.sustainedSince.IsZero() {
			g.sustainedSince = at
		}
		sustained := max(at.Sub(g.sustainedSince), 0)
		return PressureState{
			Available:      true,
			Open:           false,
			Level:          PressureCritical,
			DeferralReason: g.reason,
			Transitioned:   !wasPaused,
			ShouldYield:    sustained >= g.cfg.YieldAfter,
			SustainedFor:   sustained,
		}
	}

	// Pressure is below the yield/high watermark: continuous sustained timer resets.
	g.sustainedSince = time.Time{}

	if g.paused {
		swapRecovery := g.cfg.SwapInPagesPerSec * (g.cfg.RecoveryPct / g.cfg.HighPct)
		allRecovered := !cpuInvalid && !memInvalid && !ioInvalid && !swapInvalid &&
			cpuVal < g.cfg.RecoveryPct &&
			memVal < g.cfg.RecoveryPct &&
			ioVal < g.cfg.RecoveryPct &&
			swapVal < swapRecovery
		if allRecovered {
			g.paused = false
			g.reason = ""
			return PressureState{
				Available:    true,
				Open:         true,
				Level:        PressureOK,
				Transitioned: true,
			}
		}
		return PressureState{
			Available:      true,
			Open:           false,
			Level:          PressureHigh,
			DeferralReason: g.reason,
			Transitioned:   false,
		}
	}

	return PressureState{
		Available: true,
		Open:      true,
		Level:     PressureOK,
	}
}

// MarkYielded resets the sustained-pressure timer after a running job is
// selected to yield, preventing cascading kills before host pressure settles.
func (g *PressureGate) MarkYielded() {
	g.mu.Lock()
	g.sustainedSince = time.Time{}
	g.mu.Unlock()
}

func (g *PressureGate) highBreachReason(
	cpuVal float64, cpuInvalid bool,
	memVal float64, memInvalid bool,
	ioVal float64, ioInvalid bool,
	swapVal float64, swapInvalid bool,
) string {
	switch {
	case memInvalid:
		return DeferralPSIMem
	case cpuInvalid:
		return DeferralPSICPU
	case ioInvalid:
		return DeferralPSIIO
	case swapInvalid:
		return DeferralSwapIn
	}

	worst := -1.0
	reason := ""
	for _, axis := range []struct {
		reason string
		val    float64
	}{
		{DeferralPSIMem, memVal},
		{DeferralPSICPU, cpuVal},
		{DeferralPSIIO, ioVal},
	} {
		if axis.val >= g.cfg.HighPct && axis.val > worst {
			worst = axis.val
			reason = axis.reason
		}
	}
	if reason != "" {
		return reason
	}
	if swapVal >= g.cfg.SwapInPagesPerSec {
		return DeferralSwapIn
	}
	return ""
}

func maxPSIWindow(p Pressure) (float64, bool) {
	vals := [6]float64{p.Some10, p.Some60, p.Some300, p.Full10, p.Full60, p.Full300}
	best := 0.0
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
			return 0, true
		}
		if v > best {
			best = v
		}
	}
	return best, false
}
