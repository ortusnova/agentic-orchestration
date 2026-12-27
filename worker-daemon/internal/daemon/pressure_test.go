package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func TestPressureGateHysteresisOpenPausedRecovery(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		highSnap   hostinfo.Snapshot
		midSnap    hostinfo.Snapshot
		wantReason string
	}{
		{
			name: "psi_cpu",
			highSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				CPU:          hostinfo.Pressure{Some10: 25},
			},
			midSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				CPU:          hostinfo.Pressure{Some10: 14}, // between recovery(10) and high(20)
			},
			wantReason: DeferralPSICPU,
		},
		{
			name: "psi_mem",
			highSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				Memory:       hostinfo.Pressure{Full10: 22},
			},
			midSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				Memory:       hostinfo.Pressure{Some10: 12},
			},
			wantReason: DeferralPSIMem,
		},
		{
			name: "psi_io",
			highSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				IO:           hostinfo.Pressure{Some10: 30},
			},
			midSnap: hostinfo.Snapshot{
				PSIAvailable: true,
				IO:           hostinfo.Pressure{Some10: 11},
			},
			wantReason: DeferralPSIIO,
		},
		{
			name: "swap_in",
			highSnap: hostinfo.Snapshot{
				PSIAvailable:      true,
				SwapInPagesPerSec: 120,
			},
			midSnap: hostinfo.Snapshot{
				PSIAvailable:      true,
				SwapInPagesPerSec: 65, // recovery watermark is 50 (100 * 10/20)
			},
			wantReason: DeferralSwapIn,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
			gate := NewPressureGate(config.Pressure{
				HighPct:           20,
				RecoveryPct:       10,
				SwapInPagesPerSec: 100,
				YieldAfter:        config.Duration{Seconds: 30},
			}, func() time.Time { return now })

			// Starts open on healthy snapshot.
			st := gate.EvaluateAt(hostinfo.Snapshot{PSIAvailable: true}, now)
			if !st.Available || !st.Open || st.Level != PressureOK || st.DeferralReason != "" {
				t.Fatalf("initial state = %+v, want open/ok", st)
			}

			// Immediately pauses when high watermark is crossed.
			now = now.Add(time.Second)
			st = gate.EvaluateAt(tc.highSnap, now)
			if st.Open || !st.Transitioned || st.DeferralReason != tc.wantReason || st.Level != PressureCritical {
				t.Fatalf("high state = %+v, want paused transitioned reason=%s", st, tc.wantReason)
			}

			// Stays paused in the hysteresis band (below high, above recovery).
			now = now.Add(time.Second)
			st = gate.EvaluateAt(tc.midSnap, now)
			if st.Open || st.Transitioned || st.DeferralReason != tc.wantReason || st.Level != PressureHigh {
				t.Fatalf("hysteresis state = %+v, want still paused reason=%s level=high", st, tc.wantReason)
			}

			// If another axis is still above recovery while the original axis fell below recovery, stays paused.
			now = now.Add(time.Second)
			stillHot := hostinfo.Snapshot{PSIAvailable: true, IO: hostinfo.Pressure{Some10: 12}}
			st = gate.EvaluateAt(stillHot, now)
			if st.Open {
				t.Fatalf("gate resumed while IO PSI=12 >= recovery(10): %+v", st)
			}

			// Resumes only once ALL metrics fall strictly below recovery watermarks.
			now = now.Add(time.Second)
			recovered := hostinfo.Snapshot{
				PSIAvailable:      true,
				CPU:               hostinfo.Pressure{Some10: 4},
				Memory:            hostinfo.Pressure{Some10: 5},
				IO:                hostinfo.Pressure{Some10: 3},
				SwapInPagesPerSec: 10,
			}
			st = gate.EvaluateAt(recovered, now)
			if !st.Open || !st.Transitioned || st.Level != PressureOK || st.DeferralReason != "" {
				t.Fatalf("recovered state = %+v, want open transitioned ok", st)
			}
		})
	}
}

func TestPressureGateNoPSIGracefulNoOp(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	gate := NewPressureGate(config.Pressure{
		HighPct:           20,
		RecoveryPct:       10,
		SwapInPagesPerSec: 100,
		YieldAfter:        config.Duration{Seconds: 30},
	}, func() time.Time { return now })

	st := gate.EvaluateAt(hostinfo.Snapshot{
		OS:                "darwin",
		PSIAvailable:      false,
		Memory:            hostinfo.Pressure{Some10: 99},
		SwapInPagesPerSec: 500,
	}, now)
	if st.Available || !st.Open || st.ShouldYield || st.DeferralReason != "" {
		t.Fatalf("no-PSI state = %+v, want Available=false Open=true no-op", st)
	}
}

func TestPressureGateSustainedYieldTimerAndReset(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	gate := NewPressureGate(config.Pressure{
		HighPct:           20,
		RecoveryPct:       10,
		SwapInPagesPerSec: 100,
		YieldAfter:        config.Duration{Seconds: 30},
	}, func() time.Time { return now })

	high := hostinfo.Snapshot{PSIAvailable: true, Memory: hostinfo.Pressure{Some10: 35}}
	mid := hostinfo.Snapshot{PSIAvailable: true, Memory: hostinfo.Pressure{Some10: 15}}

	// At t=0: crosses high watermark, timer starts.
	st := gate.EvaluateAt(high, now)
	if st.ShouldYield {
		t.Fatalf("should not yield at t=0: %+v", st)
	}
	// At t=29s: still below 30s sustained duration.
	now = now.Add(29 * time.Second)
	st = gate.EvaluateAt(high, now)
	if st.ShouldYield || st.SustainedFor != 29*time.Second {
		t.Fatalf("at t=29s got %+v, want ShouldYield=false SustainedFor=29s", st)
	}
	// Brief dip below yield watermark (into hysteresis band) resets continuous timer,
	// while admission gate stays paused.
	now = now.Add(time.Second)
	st = gate.EvaluateAt(mid, now)
	if st.Open || st.ShouldYield || st.SustainedFor != 0 {
		t.Fatalf("after dip got %+v, want paused with reset sustained timer", st)
	}

	// Re-enters high pressure: needs a full fresh 30s continuous window to yield.
	now = now.Add(time.Second)
	st = gate.EvaluateAt(high, now)
	if st.ShouldYield {
		t.Fatalf("should not yield immediately after re-entry: %+v", st)
	}
	now = now.Add(30 * time.Second)
	st = gate.EvaluateAt(high, now)
	if !st.ShouldYield || st.DeferralReason != DeferralPSIMem {
		t.Fatalf("at 30s continuous high pressure got %+v, want ShouldYield=true reason=psi_mem", st)
	}

	// MarkYielded resets the timer so the next tick does not immediately cascade.
	gate.MarkYielded()
	now = now.Add(time.Second)
	st = gate.EvaluateAt(high, now)
	if st.ShouldYield {
		t.Fatalf("should not immediately re-yield after MarkYielded: %+v", st)
	}
}

func TestLowerPriorityCandidateOrdering(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	p1, p3, p4 := 1, 3, 4

	nilOld := &job{key: "nil-old#1", offer: protocol.Offer{Job: protocol.Job{Priority: nil}}, startedAt: t0}
	nilNew := &job{key: "nil-new#1", offer: protocol.Offer{Job: protocol.Job{Priority: nil}}, startedAt: t0.Add(time.Minute)}
	low4 := &job{key: "p4#1", offer: protocol.Offer{Job: protocol.Job{Priority: &p4}}, startedAt: t0.Add(2 * time.Minute)}
	mid3Old := &job{key: "p3-old#1", offer: protocol.Offer{Job: protocol.Job{Priority: &p3}}, startedAt: t0}
	mid3New := &job{key: "p3-new#1", offer: protocol.Offer{Job: protocol.Job{Priority: &p3}}, startedAt: t0.Add(3 * time.Minute)}
	high1 := &job{key: "p1#1", offer: protocol.Offer{Job: protocol.Job{Priority: &p1}}, startedAt: t0.Add(4 * time.Minute)}

	// Nil priority always yields before any numeric priority.
	if !lowerPriorityCandidate(nilOld, low4) {
		t.Error("expected nil priority to yield before numeric priority 4")
	}
	if lowerPriorityCandidate(low4, nilOld) {
		t.Error("numeric priority 4 must not yield before nil priority")
	}
	// Tie among nil priorities breaks by newest start.
	if !lowerPriorityCandidate(nilNew, nilOld) {
		t.Error("expected newer nil-priority job to yield before older nil-priority job")
	}
	// Larger numeric priority yields before smaller numeric priority.
	if !lowerPriorityCandidate(low4, high1) {
		t.Error("expected priority 4 to yield before priority 1")
	}
	// Tie among equal numeric priorities breaks by newest start.
	if !lowerPriorityCandidate(mid3New, mid3Old) {
		t.Error("expected newer priority-3 job to yield before older priority-3 job")
	}
}

type staticSnapProbe struct{ s hostinfo.Snapshot }

func (p *staticSnapProbe) Snapshot(string) (hostinfo.Snapshot, error) { return p.s, nil }

func TestDaemonRefusalEmitsTypedDeferralReasons(t *testing.T) {
	t.Parallel()

	rawCfg, _ := json.Marshal(map[string]any{
		"worker_id":     "worker-gpu-1",
		"deploy_env":    "dev",
		"control_plane": map[string]any{"url": "http://127.0.0.1:9999"},
		"run_slots":     4,
		"reserve":       map[string]any{"cpu": 1, "mem_gib": 16},
		"floor":         map[string]any{"disk_gib": 10},
		"state_dir":     t.TempDir(),
		"smolvm":        map[string]any{"packs": map[string]string{"img:1": "/packs/agent.smolmachine"}},
	})
	cfg, err := config.Parse(rawCfg)
	if err != nil {
		t.Fatal(err)
	}

	probe := &staticSnapProbe{}
	var logBuf bytes.Buffer
	d, err := New(Options{
		Config:  cfg,
		Probe:   probe,
		Backend: &fakemachine.Backend{Dir: t.TempDir()},
		Log:     slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	d.backendOK.Store(true)

	offer := &protocol.Offer{
		Job: protocol.Job{
			ID:      "ONS-99",
			Attempt: 1,
			Requires: protocol.Requires{
				Capabilities: []string{"smolvm"},
				CPU:          protocol.Min(4),
				MemGiB:       protocol.Min(8),
				DiskGiB:      protocol.Min(20),
			},
		},
		Run: protocol.Run{Backend: "smolvm", Image: "img:1"},
	}

	// 1. PSI memory spike closes gate and refuses with psi_mem.
	probe.s = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 100,
		PSIAvailable: true, Memory: hostinfo.Pressure{Some10: 30},
	}
	if _, reason := d.refusal(context.Background(), offer); !strings.Contains(reason, DeferralPSIMem) {
		t.Fatalf("refusal under PSI mem spike = %q, want %s", reason, DeferralPSIMem)
	}

	// 2. Recover below recovery watermark, then trigger non_sandbox_cpu deferral.
	probe.s = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 100,
		PSIAvailable: true, NonSandboxCPU: 5,
	}
	if _, reason := d.refusal(context.Background(), offer); !strings.Contains(reason, protocol.ReasonNonSandboxCPU) {
		t.Fatalf("refusal under non-sandbox CPU load = %q, want %s", reason, protocol.ReasonNonSandboxCPU)
	}

	// 3. Reserve memory shortfall emits reserve_mem.
	probe.s = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 20, DiskAvailableGiB: 100,
		PSIAvailable: true,
	}
	if _, reason := d.refusal(context.Background(), offer); !strings.Contains(reason, protocol.ReasonReserveMem) {
		t.Fatalf("refusal under tight memory = %q, want %s", reason, protocol.ReasonReserveMem)
	}

	logs := logBuf.String()
	for _, want := range []string{
		"deferral_reason=psi_mem",
		"deferral_reason=non_sandbox_cpu",
		"deferral_reason=reserve_mem",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("structured logs missing %q:\n%s", want, logs)
		}
	}
	_ = context.Background()
}
