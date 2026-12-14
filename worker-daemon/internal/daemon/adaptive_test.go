package daemon_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// fakeClock is a goroutine-safe controllable clock for deterministic
// sustained-pressure yield tests.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock(start time.Time) *fakeClock { return &fakeClock{t: start} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// Scenario: PSI hysteresis gate pauses admissions on host pressure spike and
// resumes only below recovery watermark.
func TestPSIHysteresisGatePausesPollingAndAdvertisesDeclaration(t *testing.T) {
	s := defaults()
	s.host.PSIAvailable = true
	s.host.Memory = hostinfo.Pressure{Some10: 25} // >= 20 high watermark
	s.pressure = map[string]any{
		"high_pct":              20,
		"recovery_pct":          10,
		"swap_in_pages_per_sec": 100,
		"yield_after":           "30s",
	}
	h := newHarness(t, s)
	h.offer("ONS-PSI-1", 1, nil)

	// Wait for multiple check-ins while paused; verify Declaration advertises
	// pressure_gate_open=false and deferral_reason=psi_mem and ZERO polls occur.
	h.waitFor("paused check-in", 5*time.Second, func() bool {
		decl, ok := h.fake.Declaration("worker-gpu-1")
		return ok && decl.PressureGateOpen != nil && !*decl.PressureGateOpen && h.fake.Count("checkin", "", 0) >= 2
	})
	decl, _ := h.fake.Declaration("worker-gpu-1")
	if decl.DeferralReason != daemon.DeferralPSIMem || decl.AcceptsWork() {
		t.Fatalf("declaration under spike = %+v, want PressureGateOpen=false DeferralReason=psi_mem", decl)
	}
	if n := h.fake.Count("poll", "", 0); n != 0 {
		t.Fatalf("polled %d times while PSI gate closed", n)
	}

	// Drop PSI into the hysteresis band (15%, below 20 high but above 10 recovery):
	// gate must STAY paused and polling must NOT resume.
	h.probe.mu.Lock()
	h.probe.s.Memory = hostinfo.Pressure{Some10: 15}
	h.probe.mu.Unlock()
	baseCheckIns := h.fake.Count("checkin", "", 0)
	h.waitFor("hysteresis check-ins", 5*time.Second, func() bool {
		return h.fake.Count("checkin", "", 0) >= baseCheckIns+2
	})
	decl, _ = h.fake.Declaration("worker-gpu-1")
	if decl.AcceptsWork() || decl.DeferralReason != daemon.DeferralPSIMem {
		t.Fatalf("declaration in hysteresis band = %+v, want still closed with psi_mem", decl)
	}
	if n := h.fake.Count("poll", "", 0); n != 0 {
		t.Fatalf("polled %d times while in PSI hysteresis band", n)
	}

	// Drop all PSI metrics below the lower recovery watermark (5% < 10%):
	// gate opens, polling resumes, and the offered job completes.
	h.probe.mu.Lock()
	h.probe.s.Memory = hostinfo.Pressure{Some10: 5}
	h.probe.mu.Unlock()
	h.waitFor("job completion after recovery", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-PSI-1", 1) > 0
	})
	decl, _ = h.fake.Declaration("worker-gpu-1")
	if !decl.AcceptsWork() || decl.DeferralReason != "" || decl.Pressure != daemon.PressureOK {
		t.Fatalf("declaration after recovery = %+v, want open/ok", decl)
	}
}

// macOS / hosts without PSI (PSIAvailable: false) gracefully no-op the pressure gate.
func TestPSINoOpOnMacOSWithoutPSI(t *testing.T) {
	s := defaults()
	s.host.OS = "darwin"
	s.host.Arch = "arm64"
	s.host.PSIAvailable = false
	s.host.Memory = hostinfo.Pressure{Some10: 95}
	h := newHarness(t, s)

	h.offer("ONS-MAC-1", 1, nil)
	h.waitFor("report on macOS without PSI", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-MAC-1", 1) > 0
	})
	decl, ok := h.fake.Declaration("worker-gpu-1")
	if !ok || !decl.AcceptsWork() || decl.PressureGateOpen != nil || decl.DeferralReason != "" {
		t.Fatalf("macOS declaration = %+v, want graceful no-op (AcceptsWork=true, PressureGateOpen=nil)", decl)
	}
	r := h.reports("ONS-MAC-1", 1)
	if len(r) != 1 || r[0].Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("reports = %+v, want succeeded", r)
	}
}

// Live non-double-counted 3-axis headroom uses per-job ResourceMeter stats
// so resident memory and written disk are not subtracted twice from MemAvailable/DiskAvailable.
func TestLiveNonDoubleCountedHeadroomWithResourceMeter(t *testing.T) {
	s := defaults()
	s.runSlots = 2
	s.host = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64",
		CPUs: 16, NonSandboxCPU: 3,
		MemTotalGiB: 64, MemAvailableGiB: 40, // already reflects 6 GiB RSS of running job
		DiskTotalGiB: 500, DiskAvailableGiB: 200, // already reflects 12 GiB disk of running job
	}
	s.reserveMem = 16
	s.floorDisk = 10
	h := newHarness(t, s)

	machineName := h.d.MachineName("ONS-HEADROOM-1", 1)
	h.backend.SetResourceStats(machineName, machine.ResourceStats{
		RSSBytes:  6 * hostinfo.GiB,
		DiskBytes: 12 * hostinfo.GiB,
	})

	h.offerJob("ONS-HEADROOM-1", 1, map[string]string{"AGENT_MODE": "sleep"}, func(j *fakecp.Job) {
		j.Requires = protocol.Requires{
			Capabilities: []string{"smolvm"},
			CPU:          protocol.Min(4),
			MemGiB:       protocol.Min(8),
			DiskGiB:      protocol.Min(20),
		}
	})
	h.waitFor("machine started", 10*time.Second, func() bool {
		return h.machine("ONS-HEADROOM-1", 1) != nil && h.fake.Count("stdio-O", "ONS-HEADROOM-1", 1) > 0
	})

	// CPU: 16 total - 0 reserve - 3 non-sandbox - 4 allocated = 9 CPUs
	// Mem: 40 available - 16 reserve - unfaulted(8 min - 6 RSS = 2) = 22 GiB (NOT 40-16-8 = 16!)
	// Disk: 200 available - 10 floor - unfaulted(20 min - 12 actual = 8) = 182 GiB (NOT 200-10-20 = 170!)
	free := h.d.Free(s.host)
	if free.CPU != 9 || free.MemGiB != 22 || free.DiskGiB != 182 {
		t.Fatalf("Free() = %+v, want non-double-counted {CPU:9, MemGiB:22, DiskGiB:182}", free)
	}
	decl := h.d.Declaration(s.host)
	if decl.Free != free || decl.Running != 1 {
		t.Fatalf("Declaration() = %+v, want Free=%+v Running=1", decl, free)
	}
}

// Dynamic {min, max} sizing scales up on an idle host and stays near min on a
// busy host, and populates the configured back-seat cgroup v2 slice on Spec.
func TestDynamicSizingIdleVsBusyHostAndCgroupSpec(t *testing.T) {
	req := protocol.Requires{
		Capabilities: []string{"smolvm"},
		CPU:          protocol.Range(1, 8),
		MemGiB:       protocol.Range(2, 16),
		DiskGiB:      protocol.Range(4, 40),
	}

	// Idle host: 16 CPUs, 64 GiB total / 48 GiB avail (reserve 16 -> 32 free), 200 GiB disk (floor 10 -> 190 free).
	idleSetup := defaults()
	idleSetup.host = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64",
		CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 48, DiskAvailableGiB: 200,
	}
	idle := newHarness(t, idleSetup)
	idle.offerJob("ONS-IDLE", 1, nil, func(j *fakecp.Job) { j.Requires = req })
	idle.waitFor("idle report", 20*time.Second, func() bool { return idle.fake.Count("report", "ONS-IDLE", 1) > 0 })
	idleM := idle.machine("ONS-IDLE", 1)
	if idleM == nil {
		t.Fatal("no idle machine created")
	}
	// Solver on idle host: CPU=min(8, 1+0.5*15)=8, Mem=min(16, 2+0.5*30)=16 (16384 MiB), Disk=40.
	if idleM.Spec().CPUs != 8 || idleM.Spec().MemMiB != 16*1024 || idleM.Spec().DiskGiB != 40 {
		t.Fatalf("idle machine spec = {%d CPU, %d MiB, %d GiB}, want {8, 16384, 40}",
			idleM.Spec().CPUs, idleM.Spec().MemMiB, idleM.Spec().DiskGiB)
	}
	cg := idleM.Spec().Cgroup
	if cg == nil || cg.Slice != "ortus-sandboxes.slice" || cg.CPUWeight != 15 || cg.IOWeight != 15 ||
		cg.Nice != 10 || cg.OOMScoreAdjust != 500 || cg.MemoryHighPct != 90 {
		t.Fatalf("idle machine Cgroup = %+v, want back-seat defaults", cg)
	}

	// Busy host: 8 CPUs with 6.5 NonSandboxCPU (1.5 CPU free), 18.5 GiB avail (2.5 GiB above 16 reserve), 15 GiB disk (5 GiB above 10 floor).
	busySetup := defaults()
	busySetup.host = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64",
		CPUs: 8, NonSandboxCPU: 6.5,
		MemTotalGiB: 32, MemAvailableGiB: 18.5, DiskAvailableGiB: 15,
	}
	busy := newHarness(t, busySetup)
	busy.offerJob("ONS-BUSY", 1, nil, func(j *fakecp.Job) { j.Requires = req })
	busy.waitFor("busy report", 20*time.Second, func() bool { return busy.fake.Count("report", "ONS-BUSY", 1) > 0 })
	busyM := busy.machine("ONS-BUSY", 1)
	if busyM == nil {
		t.Fatal("no busy machine created")
	}
	// Solver on busy host: CPU=1+0.5*0.5=1.25->1, Mem=2+0.5*0.5=2.25 GiB (2304 MiB), Disk=4+0.5*1=4.5->4.
	if busyM.Spec().CPUs != 1 || busyM.Spec().MemMiB != 2304 || busyM.Spec().DiskGiB != 4 {
		t.Fatalf("busy machine spec = {%d CPU, %d MiB, %d GiB}, want {1, 2304, 4}",
			busyM.Spec().CPUs, busyM.Spec().MemMiB, busyM.Spec().DiskGiB)
	}
}

// Scenario: Sustained host PSI pressure gracefully checkpoints and yields the
// lowest-priority running sandbox, capturing a Phase 3B resume snapshot ref
// and reporting Yielded: true while higher-priority jobs keep running.
func TestSustainedPSIPressureYieldsLowestPriorityJobWithCheckpoint(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))

	var hookMu sync.Mutex
	var hookCalls []daemon.YieldRequest
	const wantSnapshotRef = "s3://snapshots/acp-broker/ONS-LOW-1/checkpoint-1.bundle"

	s := defaults()
	s.runSlots = 3
	s.host = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64",
		CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 56, DiskAvailableGiB: 200,
		PSIAvailable: true,
	}
	s.pressure = map[string]any{
		"high_pct":              20,
		"recovery_pct":          10,
		"swap_in_pages_per_sec": 100,
		"yield_after":           "30s",
	}
	s.now = clk.Now
	s.yieldHook = func(_ context.Context, req daemon.YieldRequest) (daemon.YieldResult, error) {
		hookMu.Lock()
		hookCalls = append(hookCalls, req)
		hookMu.Unlock()
		return daemon.YieldResult{ResumeSnapshotRef: wantSnapshotRef}, nil
	}
	h := newHarness(t, s)

	// Pre-populate ResourceMeter peak stats for the victim job so we verify peak capture on yield.
	victimMachine := h.d.MachineName("ONS-LOW", 1)
	h.backend.SetResourceStats(victimMachine, machine.ResourceStats{
		RSSBytes:      2 * hostinfo.GiB,
		PeakMemBytes:  3 * hostinfo.GiB,
		CPUUsage:      1.5,
		CPUPeak:       2.25,
		DiskBytes:     1 * hostinfo.GiB,
		PeakDiskBytes: 2 * hostinfo.GiB,
	})

	// Start high-priority job (priority 1) and lowest-priority job (nil priority).
	p1 := 1
	h.offerJob("ONS-HIGH", 1, map[string]string{"AGENT_MODE": "sleep"}, func(j *fakecp.Job) {
		j.Priority = &p1
		j.Requires = protocol.Requires{Capabilities: []string{"smolvm"}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)}
	})
	h.waitFor("ONS-HIGH running", 10*time.Second, func() bool {
		return h.fake.Count("stdio-O", "ONS-HIGH", 1) > 0
	})

	clk.Advance(2 * time.Second)
	h.offerJob("ONS-LOW", 1, map[string]string{"AGENT_MODE": "sleep"}, func(j *fakecp.Job) {
		j.Priority = nil // lowest priority (nil beats numeric)
		j.Requires = protocol.Requires{Capabilities: []string{"smolvm"}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)}
	})
	h.waitFor("ONS-LOW running", 10*time.Second, func() bool {
		return h.fake.Count("stdio-O", "ONS-LOW", 1) > 0
	})

	// Raise host memory PSI above high watermark (30% >= 20%).
	h.probe.mu.Lock()
	h.probe.s.Memory = hostinfo.Pressure{Some10: 30}
	h.probe.mu.Unlock()

	// Sample at t=0 of sustained pressure: gate pauses, no yield yet.
	ps, err := h.d.CheckPressure(context.Background())
	if err != nil || ps.Open || ps.ShouldYield {
		t.Fatalf("CheckPressure at t=0: ps=%+v err=%v; want closed, no yield yet", ps, err)
	}

	// Advance clock past YieldAfter (31s > 30s) and evaluate pressure.
	clk.Advance(31 * time.Second)
	ps, err = h.d.CheckPressure(context.Background())
	if err != nil || !ps.ShouldYield {
		t.Fatalf("CheckPressure at t=31s: ps=%+v err=%v; want ShouldYield=true", ps, err)
	}

	// Wait for ONS-LOW to report yielded and have its sandbox cleanly deleted.
	h.waitFor("ONS-LOW yield report", 15*time.Second, func() bool {
		return h.fake.Count("report", "ONS-LOW", 1) > 0
	})

	hookMu.Lock()
	calls := append([]daemon.YieldRequest(nil), hookCalls...)
	hookMu.Unlock()
	if len(calls) != 1 || calls[0].JobID != "ONS-LOW" || calls[0].Reason != daemon.DeferralPSIMem || calls[0].Machine == nil {
		t.Fatalf("yieldHook calls = %+v, want one call for ONS-LOW with psi_mem", calls)
	}

	lowReports := h.reports("ONS-LOW", 1)
	if len(lowReports) != 1 {
		t.Fatalf("ONS-LOW reports = %+v, want 1", lowReports)
	}
	rep := lowReports[0]
	if !rep.Yielded || rep.YieldReason != daemon.DeferralPSIMem || rep.ResumeSnapshotRef != wantSnapshotRef {
		t.Fatalf("yield report = %+v, want Yielded=true YieldReason=psi_mem ResumeSnapshotRef=%s", rep, wantSnapshotRef)
	}
	if rep.Machine != protocol.MachineDeleted || !h.machine("ONS-LOW", 1).Deleted() {
		t.Fatalf("yielded machine not cleanly deleted: report.Machine=%s deleted=%v", rep.Machine, h.machine("ONS-LOW", 1).Deleted())
	}
	if rep.Allocated == nil || rep.Peak == nil || rep.Peak.CPUPeak != 2.25 || rep.Peak.MemPeakGiB != 3 || rep.Peak.DiskPeakGiB != 2 {
		t.Fatalf("yield report telemetry: Allocated=%+v Peak=%+v", rep.Allocated, rep.Peak)
	}

	// Higher-priority job must still be running undisturbed!
	if h.fake.Count("report", "ONS-HIGH", 1) != 0 || h.machine("ONS-HIGH", 1).Deleted() {
		t.Fatal("higher-priority job ONS-HIGH should not have been yielded")
	}

	// Verify structured telemetry log contains yielded attempt_resources fields.
	logs := h.logs.String()
	for _, want := range []string{
		"resource_event=attempt_resources",
		"job_id=ONS-LOW",
		"outcome=yielded",
		"yielded=true",
		"yield_reason=psi_mem",
		"resume_snapshot_ref=" + wantSnapshotRef,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("daemon logs missing %q:\n%s", want, logs)
		}
	}
}

// Scenario: Job exit records peak versus allocated and requested resources in
// protocol.Report and structured slog telemetry events.
func TestExitPeakAndDeferralTelemetryInReportAndLogs(t *testing.T) {
	s := defaults()
	s.deployEnv = "dev"
	s.host = hostinfo.Snapshot{
		OS: "linux", Arch: "amd64",
		CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 48, DiskAvailableGiB: 200,
		PSIAvailable: true,
	}
	h := newHarness(t, s)

	mName := h.d.MachineName("ONS-TELEM", 1)
	h.backend.SetResourceStats(mName, machine.ResourceStats{
		RSSBytes:      4 * hostinfo.GiB,
		PeakMemBytes:  6 * hostinfo.GiB,
		CPUUsage:      2.0,
		CPUPeak:       3.5,
		DiskBytes:     5 * hostinfo.GiB,
		PeakDiskBytes: 7 * hostinfo.GiB,
	})

	h.offerJob("ONS-TELEM", 1, nil, func(j *fakecp.Job) {
		j.Requires = protocol.Requires{
			Capabilities: []string{"smolvm"},
			CPU:          protocol.Range(2, 8),
			MemGiB:       protocol.Range(4, 16),
			DiskGiB:      protocol.Range(10, 40),
		}
	})
	h.waitFor("ONS-TELEM report", 20*time.Second, func() bool {
		return h.fake.Count("report", "ONS-TELEM", 1) > 0
	})

	reports := h.reports("ONS-TELEM", 1)
	if len(reports) != 1 {
		t.Fatalf("reports = %+v, want 1", reports)
	}
	rep := reports[0]
	if rep.Outcome != protocol.OutcomeSucceeded {
		t.Fatalf("outcome = %s (%s), want succeeded", rep.Outcome, rep.Reason)
	}
	if rep.Allocated == nil || rep.Allocated.CPU != 8 || rep.Allocated.MemGiB != 16 || rep.Allocated.DiskGiB != 40 {
		t.Fatalf("report.Allocated = %+v, want {8, 16, 40}", rep.Allocated)
	}
	if rep.Peak == nil || rep.Peak.CPUPeak != 3.5 || rep.Peak.MemPeakGiB != 6 || rep.Peak.DiskPeakGiB != 7 {
		t.Fatalf("report.Peak = %+v, want {3.5, 6, 7}", rep.Peak)
	}

	logs := h.logs.String()
	for _, want := range []string{
		"resource_event=attempt_resources",
		"job_id=ONS-TELEM",
		"deploy_env=dev",
		"requested.cpu=2",
		"requested.mem_gib=4",
		"requested.disk_gib=10",
		"max.cpu=8",
		"max.mem_gib=16",
		"max.disk_gib=40",
		"allocated.cpu=8",
		"allocated.mem_gib=16",
		"allocated.disk_gib=40",
		"cpu_peak=3.5",
		"mem_peak_gib=6",
		"disk_peak_gib=7",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("exit telemetry log missing %q:\n%s", want, logs)
		}
	}
}
