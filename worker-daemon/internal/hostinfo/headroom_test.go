package hostinfo

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
)

// Reserves used across the headroom cases: 10% of CPU with a 2-CPU
// floor, 10% of memory with a 4-GiB floor, and 5% of disk with a 50-GiB
// floor.
func fixtureReserves() Reserves {
	return Reserves{
		CPU:  Axis{Floor: 2, Pct: 0.10},
		Mem:  Axis{Floor: 4, Pct: 0.10},
		Disk: Axis{Floor: 50, Pct: 0.05},
	}
}

// TestReservesProportionalPlusFloor proves each axis reserve is
// max(floor, pct * total) on the host shapes the fleet runs: a 4C/16G
// laptop, the 32C/91G worker-gpu-1 desktop, and a Talos node.
func TestReservesProportionalPlusFloor(t *testing.T) {
	r := fixtureReserves()
	for _, tc := range []struct {
		name string
		t    Totals
		cpu  float64
		mem  float64
		disk float64
	}{
		{"4C/16G laptop, 500G disk", Totals{4, 16, 500}, 2, 4, 50},             // floors win everywhere
		{"32C/91G worker-gpu-1, 2T disk", Totals{32, 91, 2000}, 3.2, 9.1, 100}, // proportions win
		{"a Talos node, 16C/64G, 1T", Totals{16, 64, 1000}, 2, 6.4, 50},        // CPU floor, memory and disk by share
		{"proportional memory, floor disk", Totals{8, 50, 400}, 2, 5, 50},      // 8*0.1 = 0.8 -> floor 2
		{"zero total keeps the floor", Totals{0, 0, 0}, 2, 4, 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := r.For(tc.t)
			if !almost(got.CPU, tc.cpu) || !almost(got.MemGiB, tc.mem) || !almost(got.DiskGiB, tc.disk) {
				t.Errorf("reserve cpu %g mem %g disk %g, want %g/%g/%g", got.CPU, got.MemGiB, got.DiskGiB, tc.cpu, tc.mem, tc.disk)
			}
		})
	}
	// A pure floor configuration keeps an explicit fixed reserve: 100%
	// backward compatible with reserve.mem_gib and floor.disk_gib.
	fixed := Reserves{CPU: Axis{Floor: 2}, Mem: Axis{Floor: 16}, Disk: Axis{Floor: 50}}
	if got := fixed.For(Totals{32, 91, 2000}); !almost(got.CPU, 2) || !almost(got.MemGiB, 16) || !almost(got.DiskGiB, 50) {
		t.Errorf("fixed reserve: %+v", got)
	}
	// A negative floor is no free memory at all, never a negative
	// reserve that inflates headroom.
	if got := (Axis{Floor: -1, Pct: 0.1}).For(10); got != 1 {
		t.Errorf("negative floor: %g", got)
	}
}

// Scenario: a Linux host computes non-double-counted memory, CPU and
// disk headroom across diverse host sizes. A running job's resident RSS
// is already out of MemAvailable and its written disk out of
// DiskAvailable, so only its unfaulted tail is subtracted.
func TestHeadroomNeverDoubleCounts(t *testing.T) {
	res := fixtureReserves()
	for _, tc := range []struct {
		name     string
		snap     Snapshot
		jobs     []Job
		wantCPU  float64
		wantMem  float64
		wantDisk float64
	}{
		{
			name: "4C/16G laptop: two half-faulted jobs, the desktop idle",
			// Reserve CPU max(2, 0.4) = 2, mem max(4, 1.6) = 4, disk max(50, 5) = 50.
			// CPU 4 - 2 - 0 - (1+1) = 0; mem 12 - 4 - ((4-2)+(8-6)) = 4;
			// disk 80 - 50 - ((20-5)+(40-35)) = 10.
			snap: Snapshot{CPUs: 4, MemTotalGiB: 16, MemAvailableGiB: 12, DiskTotalGiB: 100, DiskAvailableGiB: 80},
			jobs: []Job{
				{AllocatedCPU: 1, MinMemGiB: 4, ActualRSSGiB: 2, MinDiskGiB: 20, ActualDiskGiB: 5},
				{AllocatedCPU: 1, MinMemGiB: 8, ActualRSSGiB: 6, MinDiskGiB: 40, ActualDiskGiB: 35},
			},
			wantCPU: 0, wantMem: 4, wantDisk: 10,
		},
		{
			name: "32C/91G worker-gpu-1: one fully faulted job, llama-swap on 6 CPUs",
			// Reserve CPU 3.2, mem 9.1, disk 100.
			// CPU 32 - 3.2 - 6 - 4 = 18.8; mem 50 - 9.1 - 0 = 40.9;
			// disk 1500 - 100 - 0 = 1400.
			snap: Snapshot{CPUs: 32, MemTotalGiB: 91, MemAvailableGiB: 50, DiskTotalGiB: 2000, DiskAvailableGiB: 1500,
				NonSandboxCPU: 6},
			jobs: []Job{
				{AllocatedCPU: 4, MinMemGiB: 16, ActualRSSGiB: 16, MinDiskGiB: 100, ActualDiskGiB: 120},
			},
			wantCPU: 18.8, wantMem: 40.9, wantDisk: 1400,
		},
		{
			name: "Talos node, 16C/64G: nothing running, nothing else busy",
			// Reserve CPU 2, mem 6.4, disk 50.
			snap:    Snapshot{CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 60, DiskTotalGiB: 1000, DiskAvailableGiB: 900},
			wantCPU: 14, wantMem: 53.6, wantDisk: 850,
		},
		{
			name: "an under-faulted job subtracts nothing: its min is more than it holds",
			// The job holds more than its minimum (a machine that grew):
			// max(0, 4-6) = 0, so nothing is subtracted for memory or
			// disk.
			snap: Snapshot{CPUs: 8, MemTotalGiB: 32, MemAvailableGiB: 20, DiskTotalGiB: 500, DiskAvailableGiB: 300},
			jobs: []Job{{AllocatedCPU: 2, MinMemGiB: 4, ActualRSSGiB: 6, MinDiskGiB: 10, ActualDiskGiB: 15}},
			// Reserve CPU 2, mem 4, disk 50: 8-2-0-2 = 4; 20-4 = 16; 300-50 = 250.
			wantCPU: 4, wantMem: 16, wantDisk: 250,
		},
		{
			name: "a negative figure from a host adds no headroom",
			// A probe that read a counter backwards reports -5 CPUs
			// busy and a negative availability: each term reads as zero.
			snap: Snapshot{CPUs: 8, MemTotalGiB: 32, MemAvailableGiB: -2, DiskTotalGiB: 500, DiskAvailableGiB: -1,
				NonSandboxCPU: -5},
			jobs:    []Job{{AllocatedCPU: 2, MinMemGiB: 4, ActualRSSGiB: 6, MinDiskGiB: 10, ActualDiskGiB: 15}},
			wantCPU: 8 - 2 - 0 - 2, wantMem: 0, wantDisk: 0,
		},
		{
			name: "headroom never goes negative",
			snap: Snapshot{CPUs: 2, MemTotalGiB: 8, MemAvailableGiB: 1, DiskTotalGiB: 60, DiskAvailableGiB: 10,
				NonSandboxCPU: 2},
			jobs:    []Job{{AllocatedCPU: 2, MinMemGiB: 8, ActualRSSGiB: 1, MinDiskGiB: 40, ActualDiskGiB: 1}},
			wantCPU: 0, wantMem: 0, wantDisk: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := tc.snap.Headroom(res.For(tc.snap.Totals()), tc.jobs)
			if !almost(h.CPU, tc.wantCPU) || !almost(h.MemGiB, tc.wantMem) || !almost(h.DiskGiB, tc.wantDisk) {
				t.Errorf("headroom cpu %g mem %g disk %g, want %g/%g/%g", h.CPU, h.MemGiB, h.DiskGiB, tc.wantCPU, tc.wantMem, tc.wantDisk)
			}
		})
	}
}

// The same host and job, with the job's footprint counted twice versus
// not: the calculator never subtracts resident RSS again.
func TestHeadroomResidentMemoryIsNotSubtractedAgain(t *testing.T) {
	snap := Snapshot{CPUs: 4, MemTotalGiB: 16, MemAvailableGiB: 16, DiskAvailableGiB: 100, DiskTotalGiB: 100}

	// The machine touched all 4 GiB: the host already lost it, so the
	// headroom is all of MemAvailable the job has not taken.
	full := snap.Headroom(Reserve{}, []Job{{MinMemGiB: 4, ActualRSSGiB: 4}})
	if !almost(full.MemGiB, 16) {
		t.Errorf("a fully faulted job left %g GiB, want 16", full.MemGiB)
	}
	// The machine touched none of it: the host will lose 4 GiB, so the
	// headroom is 12.
	none := snap.Headroom(Reserve{}, []Job{{MinMemGiB: 4, ActualRSSGiB: 0}})
	if !almost(none.MemGiB, 12) {
		t.Errorf("an unfaulted job left %g GiB, want 12", none.MemGiB)
	}
	// And twice the resident memory is not subtracted twice: the two
	// figures add to what the host reported.
	if sum := full.MemGiB + 4; !almost(sum, none.MemGiB+8) {
		t.Errorf("full %g + 4 = %g, want none %g + 8 = %g", full.MemGiB, sum, none.MemGiB, none.MemGiB+8)
	}
}

func TestBetween(t *testing.T) {
	prev := &Readings{
		At:     10e9,
		CPU:    CPUTicks{Total: SampledJiffies{Value: 1000}, Busy: SampledJiffies{Value: 400}},
		Cgroup: &Cgroup{Usage: SampledMicros{Value: 100_000_000}}, CgroupOK: true,
		SwapInPages: 10, SwapInKnown: true,
	}
	// Over 2 s, the host counted 400 busy jiffies = 4 CPU-seconds
	// (USER_HZ=100), of which the sandbox slice used 1.5 s: 2.5 s ran
	// outside it; 6 pages came in.
	now := &Readings{
		At:     12e9,
		CPU:    CPUTicks{Total: SampledJiffies{Value: 1200}, Busy: SampledJiffies{Value: 800}},
		Cgroup: &Cgroup{Usage: SampledMicros{Value: 101_500_000}}, CgroupOK: true,
		SwapInPages: 16, SwapInKnown: true,
	}
	if got := Between(now, prev); !almost(got.NonSandbox, 2.5) || got.SwapInPages != 6 || !almost(got.Interval, 2) ||
		!almost(got.NonSandboxCPUs(), 1.25) {
		t.Errorf("Between = %+v (%g CPUs), want 2.5 CPU-seconds over 2 s, or 1.25 CPUs, 6 pages", got, got.NonSandboxCPUs())
	}
	// A first reading, or one whose counters went backwards, measures
	// nothing rather than something wild.
	if got := Between(now, nil); got != (Elapsed{}) {
		t.Errorf("no previous reading: %+v", got)
	}
	if got := Between(prev, now); got != (Elapsed{}) {
		t.Errorf("the previous reading is after: %+v", got)
	}
	// The sandbox slice used more than the host counted busy (a
	// counter read a moment apart): the figure is not negative.
	if got := Between(&Readings{At: 12e9, CPU: CPUTicks{Busy: SampledJiffies{Value: 400}},
		Cgroup: &Cgroup{Usage: SampledMicros{Value: 200_000_000}}, CgroupOK: true}, prev); got.NonSandbox != 0 {
		t.Errorf("sandbox heavier than the host: %g", got.NonSandbox)
	}
}

// --- sampling a fixture host -----------------------------------------

// The fixtures: a 4-CPU host whose busy jiffies and swap-ins rose
// between two readings, with a sandbox slice and pressure in the shape
// the kernel writes them.
func laptop() *fakeSource {
	src := &fakeSource{
		now:  100e9,
		disk: map[string][2]uint64{"/s": {500 * GiB, 400 * GiB}},
		mem:  [2]uint64{12 * GiB, 16 * GiB},
		psi: map[string][]byte{
			"cpu":    []byte("some avg10=2.00 avg60=1.00 avg300=0.50 total=10\nfull avg10=1.00 avg60=0.50 avg300=0.25 total=5\n"),
			"memory": []byte("some avg10=3.00 avg60=2.00 avg300=1.00 total=10\n"),
			"io":     []byte("some avg10=0.10 avg60=0.05 avg300=0.02 total=1\n"),
		},
		cgroup: map[string][]byte{
			"cpu.stat":       []byte("usage_usec 5000000\n"),
			"memory.current": []byte("mem 1073741824\n"),
			"memory.peak":    []byte("mem 2147483648\n"),
		},
		// /proc/stat's fields: user nice system idle iowait irq softirq
		// steal guest guest_nice. Busy is all of them but idle and
		// iowait: here 160 of 1180.
		stat:   []byte("cpu  100 0 50 1000 20 5 5 0 0 0\n"),
		vmstat: []byte("pswpin 100\npswpout 20\n"),
	}
	return src
}

func TestSamplerReadsAKernelHost(t *testing.T) {
	src := laptop()
	s := Sampler{Source: src, Env: src.env(4)}
	snap, first, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if !snap.PSIAvailable {
		t.Error("PSI should be available")
	}
	if !almost(snap.CPU.Some10, 2) || !almost(snap.Memory.Some10, 3) || !almost(snap.IO.Some300, 0.02) {
		t.Errorf("pressure: %+v", snap)
	}
	if snap.SwapInPages != 0 {
		t.Errorf("a first reading has no swap-in delta, got %d", snap.SwapInPages)
	}
	if !almost(snap.MemAvailableGiB, 12) || !almost(snap.MemTotalGiB, 16) || !almost(snap.DiskTotalGiB, 500) || !almost(snap.DiskAvailableGiB, 400) {
		t.Errorf("memory and disk: %+v", snap)
	}
	if snap.SandboxCgroup == nil || snap.SandboxCgroup.Usage.Value != 5_000_000 ||
		snap.SandboxCgroup.MemoryCurrentBytes != 1<<30 || snap.SandboxCgroup.MemoryPeakBytes != 2<<30 {
		t.Errorf("sandbox cgroup: %+v", snap.SandboxCgroup)
	}
	// The reading carries the counters the next sample measures from.
	if first.SwapInPages != 100 || !first.SwapInKnown || first.Cgroup == nil || !first.ProcRunning {
		t.Errorf("reading: %+v", first)
	}

	// Two seconds later: the host counted 200 more busy jiffies (2
	// CPU-seconds), all of which the sandbox slice used (2 s); no new
	// swaps came in.
	src.now = 102e9
	src.stat = []byte("cpu  300 0 50 1000 20 5 5 0 0 0\n")
	src.cgroup["cpu.stat"] = []byte("usage_usec 7000000\n")
	src.vmstat = []byte("pswpin 100\npswpout 20\n")
	snap2, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if !almost(snap2.NonSandboxCPU, 0) || snap2.SwapInPages != 0 {
		t.Errorf("sandboxes ran 2 s of the 2 s: non-sandbox %g CPUs, %d pages", snap2.NonSandboxCPU, snap2.SwapInPages)
	}

	// Two seconds more: no more sandbox work, 6 pages swapped in, and the
	// host busy 200 jiffies = 2 CPU-seconds, 1 CPU on average.
	src.now = 104e9
	src.stat = []byte("cpu  500 0 50 1000 20 5 5 0 0 0\n")
	src.cgroup["cpu.stat"] = []byte("usage_usec 7000000\n")
	src.vmstat = []byte("pswpin 106\npswpout 20\n")
	snap3, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	// 2 CPU-seconds over the 2 s interval is 1 CPU, on average.
	if !almost(snap3.NonSandboxCPU, 1) || snap3.SwapInPages != 6 || !almost(snap3.SwapInPagesPerSec, 3) {
		t.Errorf("host work: %g CPUs, %d pages (%g/s); want 1, 6, 3", snap3.NonSandboxCPU, snap3.SwapInPages, snap3.SwapInPagesPerSec)
	}
	// And the headroom the daemon would declare from it.
	h := snap3.Headroom(Reserves{CPU: Axis{Floor: 2}, Mem: Axis{Floor: 4}, Disk: Axis{Floor: 50}}.For(snap3.Totals()),
		[]Job{{AllocatedCPU: 1, MinMemGiB: 8, ActualRSSGiB: 3, MinDiskGiB: 20, ActualDiskGiB: 4}})
	if !almost(h.CPU, 4-2-1-1) || !almost(h.MemGiB, 12-4-5) || !almost(h.DiskGiB, 400-50-16) {
		t.Errorf("headroom %+v", h)
	}
}

// A stored reading (the daemon's last check-in before a restart) is the
// one a first sample measures from, so the first figures after a
// restart are per interval too.
func TestSamplerMeasuresFromAStoredReading(t *testing.T) {
	src := laptop()
	src.now, src.vmstat = 110e9, []byte("pswpin 130\npswpout 20\n")
	src.stat = []byte("cpu  300 0 50 1000 20 5 5 0 0 0\n")
	src.cgroup["cpu.stat"] = []byte("usage_usec 7000000\n")
	prev := &Readings{
		At: 100e9, SwapInPages: 100, SwapInKnown: true,
		// 1 s of host work, of which the slice used 1 s: nothing ran
		// outside it.
		CPU:    CPUTicks{Total: SampledJiffies{Value: 130}, Busy: SampledJiffies{Value: 100}},
		Cgroup: &Cgroup{Usage: SampledMicros{Value: 6_000_000}}, CgroupOK: true,
	}
	s := Sampler{Source: src, Env: src.env(4), Prev: prev}
	snap, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if snap.SwapInPages != 30 {
		t.Errorf("swap-in since the stored reading: %d, want 30", snap.SwapInPages)
	}
	// The busy jiffies rose 160 over the ten seconds since the stored
	// reading (1.6 CPU-seconds), and the slice's usage 100 s over the
	// boot, 7 s now, so the difference of 5 s was before: 0.16 CPUs on
	// average ran outside it.
	if !almost(snap.NonSandboxCPU, 0.16) {
		t.Errorf("non-sandbox since the stored reading: %g, want 0.16", snap.NonSandboxCPU)
	}
	// A stored reading after now measures nothing.
	later := Sampler{Source: src, Env: src.env(4), Prev: &Readings{At: 200e9, SwapInPages: 1, SwapInKnown: true}}
	if snap, _, err := later.Sample("/s"); err != nil || snap.SwapInPages != 0 {
		t.Errorf("a stored reading from the future: %d pages, %v", snap.SwapInPages, err)
	}
}

// Scenario: a host without Linux PSI or cgroup v2 falls back
// gracefully without failing startup. A host that reads no kernel files
// reports no pressure and no deltas, and the daemon still gets its
// memory and disk figures; the memory axis falls back to MemAvailable.
func TestSamplerWithoutPSIOrCgroup(t *testing.T) {
	src := &fakeSource{
		now: 1e9,
		mem: [2]uint64{8 * GiB, 16 * GiB},
		disk: map[string][2]uint64{
			"/s": {100 * GiB, 90 * GiB},
		},
	}
	s := Sampler{Source: src, Env: src.env(4)}
	snap, reading, err := s.Sample("/s")
	if err != nil {
		t.Fatalf("a host without PSI or cgroup v2 must not fail: %v", err)
	}
	if snap.PSIAvailable || snap.CPU != (Pressure{}) || snap.Memory != (Pressure{}) || snap.IO != (Pressure{}) {
		t.Errorf("pressure should be absent: %+v", snap)
	}
	if snap.SwapInPages != 0 || snap.NonSandboxCPU != 0 || snap.SandboxCgroup != nil {
		t.Errorf("no deltas or cgroup without the files: %+v", snap)
	}
	if reading.SwapInKnown || reading.CgroupOK || reading.ProcRunning {
		t.Errorf("reading should claim none of the files: %+v", reading)
	}
	if !almost(snap.MemAvailableGiB, 8) || !almost(snap.DiskAvailableGiB, 90) {
		t.Errorf("memory and disk still read: %+v", snap)
	}
	// The headroom conservatively uses MemAvailable, not MemTotal.
	h := snap.Headroom(Reserve{}, nil)
	if !almost(h.MemGiB, 8) || !almost(h.DiskGiB, 90) {
		t.Errorf("headroom on a fallback host: %+v", h)
	}
}

// A missing disk path is the one thing a snapshot cannot do without.
func TestSamplerDiskError(t *testing.T) {
	src := &fakeSource{mem: [2]uint64{1, 2}, disk: map[string][2]uint64{}}
	if _, _, err := (&Sampler{Source: src, Env: src.env(1)}).Sample("/missing"); err == nil {
		t.Error("a disk path with no file system should fail")
	}
}

// The real Host reads this host without a fatal error, whatever it
// offers; on Linux it should find pressure, or not, and still report.
func TestHostSnapshot(t *testing.T) {
	s := Host{}
	snap, err := s.Snapshot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if snap.CPUs < 1 || snap.MemAvailableGiB <= 0 || snap.MemTotalGiB < snap.MemAvailableGiB ||
		snap.DiskAvailableGiB <= 0 || snap.DiskTotalGiB < snap.DiskAvailableGiB {
		t.Errorf("implausible snapshot %+v", snap)
	}
}

func TestHeadroomAndReservesRejectNaNInfAndNegativeRSS(t *testing.T) {
	nan, inf := math.NaN(), math.Inf(1)
	if got := (Axis{Floor: nan, Pct: inf}).For(nan); got != 0 {
		t.Errorf("Axis.For(NaN) = %v, want 0", got)
	}
	if got := (Axis{Floor: 2, Pct: 0.1}).For(inf); got != 2 {
		t.Errorf("Axis.For(+Inf) = %v, want 2", got)
	}
	snap := Snapshot{
		CPUs:             4,
		NonSandboxCPU:    nan,
		MemTotalGiB:      16,
		MemAvailableGiB:  12,
		DiskTotalGiB:     100,
		DiskAvailableGiB: 80,
	}
	jobs := []Job{
		{AllocatedCPU: nan, MinMemGiB: 4, ActualRSSGiB: -5, MinDiskGiB: 20, ActualDiskGiB: -10},
		{AllocatedCPU: 1, MinMemGiB: inf, ActualRSSGiB: 2, MinDiskGiB: 10, ActualDiskGiB: nan},
	}
	h := snap.Headroom(Reserve{CPU: nan, MemGiB: 4, DiskGiB: 10}, jobs)
	if math.IsNaN(h.CPU) || math.IsInf(h.CPU, 0) || !almost(h.CPU, 3) {
		t.Errorf("h.CPU = %v, want 3", h.CPU)
	}
	// Negative ActualRSSGiB must clamp to 0 (unfaulted = MinMemGiB = 4), not inflate to 9.
	if math.IsNaN(h.MemGiB) || math.IsInf(h.MemGiB, 0) || !almost(h.MemGiB, 4) {
		t.Errorf("h.MemGiB = %v, want 4", h.MemGiB)
	}
	if math.IsNaN(h.DiskGiB) || math.IsInf(h.DiskGiB, 0) || !almost(h.DiskGiB, 40) {
		t.Errorf("h.DiskGiB = %v, want 40", h.DiskGiB)
	}
}

func TestNonSandboxCPUClampedAndGuestNotDoubleCounted(t *testing.T) {
	src := &fakeSource{
		now:  100e9,
		disk: map[string][2]uint64{"/s": {100 * GiB, 90 * GiB}},
		mem:  [2]uint64{12 * GiB, 16 * GiB},
		stat: []byte("cpu  100 0 50 1000 20 5 5 0 0 0\n"),
		cgroup: map[string][]byte{
			"cpu.stat": []byte("usage_usec 5000000\n"),
		},
	}
	s := Sampler{Source: src, Env: src.env(4)}
	if _, _, err := s.Sample("/s"); err != nil {
		t.Fatal(err)
	}

	// KVM sandbox uses 2 CPUs for 2s (200 jiffies added to both user AND guest,
	// and 2_000_000 usec added to sandbox cpu.stat): NonSandboxCPU must be 0.
	src.now = 102e9
	src.stat = []byte("cpu  300 0 50 1000 20 5 5 0 200 0\n")
	src.cgroup["cpu.stat"] = []byte("usage_usec 7000000\n")
	snap, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if !almost(snap.NonSandboxCPU, 0) {
		t.Errorf("KVM guest CPU double-counted: NonSandboxCPU = %g, want 0", snap.NonSandboxCPU)
	}

	// Short interval tick skew where busy/interval > CPUs must clamp cleanly to total CPUs (4).
	src.now = 102_010_000_000 // +10ms
	src.stat = []byte("cpu  320 0 50 1000 20 5 5 0 200 0\n")
	snap2, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if !almost(snap2.NonSandboxCPU, 4) {
		t.Errorf("NonSandboxCPU = %g, want clamped to 4", snap2.NonSandboxCPU)
	}

	// Sub-tick call with identical BootTime must not wipe the baseline.
	snapSame, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if snapSame.NonSandboxCPU != 0 {
		t.Errorf("same-tick NonSandboxCPU = %g, want 0", snapSame.NonSandboxCPU)
	}
	src.now = 104_010_000_000 // +2s after 102.01s
	src.stat = []byte("cpu  520 0 50 1000 20 5 5 0 200 0\n")
	snapAfter, _, err := s.Sample("/s")
	if err != nil {
		t.Fatal(err)
	}
	if !almost(snapAfter.NonSandboxCPU, 1) {
		t.Errorf("baseline wiped by same-tick call: NonSandboxCPU = %g, want 1", snapAfter.NonSandboxCPU)
	}
}

func TestBetweenMissingPrevProcStatAndNegativeCounters(t *testing.T) {
	// Transition from missing /proc/stat to present /proc/stat must not emit a
	// bogus since-boot CPU spike.
	prev := &Readings{At: 10e9, ProcRunning: false}
	now := &Readings{At: 12e9, ProcRunning: true, CPU: CPUTicks{Total: SampledJiffies{Value: 10000}, Busy: SampledJiffies{Value: 8000}}}
	if got := Between(now, prev); got.NonSandbox != 0 {
		t.Errorf("missing prev /proc/stat produced NonSandbox = %g, want 0", got.NonSandbox)
	}
	if got := (SampledMicros{Value: 10}).Since(SampledMicros{Value: -5}); got != 0 {
		t.Errorf("negative prev Micros Since = %d, want 0", got)
	}
	if got := (SampledJiffies{Value: 10}).Since(SampledJiffies{Value: -5}); got != 0 {
		t.Errorf("negative prev Jiffies Since = %d, want 0", got)
	}
}

func TestSamplerMemInfoErrorAndSingleDiskCall(t *testing.T) {
	diskCalls := 0
	src := &countingDiskSource{
		fakeSource: fakeSource{
			now:  1e9,
			disk: map[string][2]uint64{"/s": {100 * GiB, 90 * GiB}},
		},
		onDisk: func() { diskCalls++ },
	}
	s := Sampler{
		Source: src,
		Env: &Environment{
			OS: "linux", Arch: "amd64", CPUs: 4,
			MemInfo: func() (uint64, uint64, error) { return 0, 0, errors.New("meminfo failed") },
		},
	}
	if _, err := s.Snapshot("/s"); err == nil {
		t.Fatal("MemInfo error must fail probe")
	}
	if _, err := (&Sampler{Source: src, Env: &Environment{CPUs: 4}}).Snapshot("/s"); err == nil {
		t.Fatal("nil MemInfo must fail probe")
	}
	s.Env = src.env(4)
	if _, err := s.Snapshot("/s"); err != nil {
		t.Fatal(err)
	}
	if diskCalls != 1 {
		t.Errorf("Disk called %d times for one sample, want 1", diskCalls)
	}
}

type countingDiskSource struct {
	fakeSource
	onDisk func()
}

func (c *countingDiskSource) Disk(path string) (uint64, uint64, error) {
	if c.onDisk != nil {
		c.onDisk()
	}
	return c.fakeSource.Disk(path)
}

func TestSamplerConcurrentAccessRaceSafe(t *testing.T) {
	src := laptop()
	var mu sync.Mutex
	safeSrc := &lockedSource{inner: src, mu: &mu}
	var p Probe = &Sampler{Source: safeSrc, Env: src.env(4)}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				mu.Lock()
				src.now += 1e9
				if j%2 == 0 {
					src.stat = []byte("cpu  500 0 50 1000 20 5 5 0 0 0\n")
				}
				mu.Unlock()
				snap, err := p.Snapshot("/s")
				if err != nil {
					t.Errorf("goroutine %d: %v", id, err)
					return
				}
				if math.IsNaN(snap.NonSandboxCPU) || snap.NonSandboxCPU < 0 || snap.NonSandboxCPU > snap.CPUs {
					t.Errorf("goroutine %d: invalid NonSandboxCPU %v", id, snap.NonSandboxCPU)
				}
			}
		}(i)
	}
	wg.Wait()
}

type lockedSource struct {
	inner Source
	mu    *sync.Mutex
}

func (l *lockedSource) BootTime() Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.BootTime()
}
func (l *lockedSource) Stat() (CPUTicks, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.Stat()
}
func (l *lockedSource) Pressure(res string) (Pressure, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.Pressure(res)
}
func (l *lockedSource) SwapIn() (uint64, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.SwapIn()
}
func (l *lockedSource) Cgroup(path string) (Cgroup, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.Cgroup(path)
}
func (l *lockedSource) Disk(path string) (uint64, uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inner.Disk(path)
}

func TestPressureJSONTags(t *testing.T) {
	b, err := json.Marshal(Pressure{Some10: 1.5, Full300: 0.25})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"some10":1.5`) || !strings.Contains(string(b), `"full300":0.25`) {
		t.Errorf("unexpected Pressure JSON: %s", b)
	}
}
