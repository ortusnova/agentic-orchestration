package daemon

import (
	"context"
	"errors"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Typed admission-deferral reasons emitted by the PSI + swap-in hysteresis
// gate, matching hostinfo, hatchet labels, and workbench resource telemetry.
const (
	DeferralPSICPU = hostinfo.DeferralPSICPU
	DeferralPSIMem = hostinfo.DeferralPSIMem
	DeferralPSIIO  = hostinfo.DeferralPSIIO
	DeferralSwapIn = hostinfo.DeferralSwapIn

	PressureOK       = hostinfo.PressureOK
	PressureHigh     = hostinfo.PressureHigh
	PressureCritical = hostinfo.PressureCritical
)

// errYield is the context cancellation cause when a running job is gracefully
// yielded under sustained host PSI pressure.
var errYield = errors.New("yielded under sustained host pressure")

// YieldRequest carries the context of a running job selected for graceful
// checkpoint and yield under sustained host PSI pressure.
type YieldRequest struct {
	JobID       string
	Attempt     int
	WorkerID    string
	MachineName string
	Reason      string
	Machine     machine.Machine
	JobDir      string
}

// YieldResult carries the resume handoff state produced by a graceful
// checkpoint/yield hook (compatible with Phase 3B acp-broker snapshot/resume).
type YieldResult struct {
	ResumeSnapshotRef string
}

// YieldHook gracefully checkpoints a running sandbox before it is stopped and
// deleted under sustained host PSI pressure.
type YieldHook func(ctx context.Context, req YieldRequest) (YieldResult, error)

// PressureState aliases the unified hostinfo.PressureState.
type PressureState = hostinfo.PressureState

// PressureGate wraps the unified hostinfo.PressureGate so daemon and Hatchet
// share a single PSI + swap-in hysteresis implementation.
type PressureGate struct {
	inner *hostinfo.PressureGate
}

// NewPressureGate creates a PressureGate delegating to hostinfo.NewPressureGate.
func NewPressureGate(cfg config.Pressure, now func() time.Time) *PressureGate {
	return &PressureGate{
		inner: hostinfo.NewPressureGate(hostinfo.PressureConfig{
			HighPct:           cfg.HighPct,
			RecoveryPct:       cfg.RecoveryPct,
			SwapInPagesPerSec: cfg.SwapInPagesPerSec,
			YieldAfter:        time.Duration(cfg.YieldAfter.Nanoseconds()),
		}, now),
	}
}

// Evaluate updates and returns the gate state for snapshot s using the gate's clock.
func (g *PressureGate) Evaluate(s hostinfo.Snapshot) PressureState {
	return g.inner.Evaluate(s)
}

// EvaluateAt updates and returns the gate state for snapshot s at timestamp at.
func (g *PressureGate) EvaluateAt(s hostinfo.Snapshot, at time.Time) PressureState {
	return g.inner.EvaluateAt(s, at)
}

// MarkYielded resets the sustained-pressure timer after a running job is
// selected to yield.
func (g *PressureGate) MarkYielded() {
	g.inner.MarkYielded()
}

// HostinfoGate returns the underlying unified hostinfo.PressureGate.
func (g *PressureGate) HostinfoGate() *hostinfo.PressureGate {
	if g == nil {
		return nil
	}
	return g.inner
}

// lowerPriorityCandidate reports whether a should be yielded before b:
// nil priority first, then largest numeric priority, breaking ties by newest start.
func lowerPriorityCandidate(a, b *job) bool {
	pa, pb := a.offer.Job.Priority, b.offer.Job.Priority
	switch {
	case pa == nil && pb != nil:
		return true
	case pa != nil && pb == nil:
		return false
	case pa != nil && pb != nil && *pa != *pb:
		return *pa > *pb
	}
	if !a.startedAt.Equal(b.startedAt) {
		return a.startedAt.After(b.startedAt)
	}
	return a.key > b.key
}
