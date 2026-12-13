// Package hostinfo reads what this host has: its OS and architecture,
// whether it offers KVM and nested virtualization, its CPUs, and the
// memory and disk available now; on Linux also the kernel's pressure
// stalls, the host's CPU time outside the sandboxes' cgroup, the pages
// it swaps in, and what the running sandboxes use; and from either, the
// live headroom left for another job.
package hostinfo

import (
	"errors"
	"sync"
)

// GiB is a gibibyte in bytes.
const GiB = 1 << 30

// Duration is a length of time in nanoseconds. It decouples this
// package's samplers, which run on every platform, from the time
// package's monotonic-clock details, and lets a fixture state a delta
// exactly.
type Duration int64

// Sampled counters: a counter's value and the time it was read, so
// that two readings' difference is the work done between them. A
// difference is never negative: a counter that went backwards (a
// reset) is no work, and two readings of the same value are none.
type (
	// Jiffies counts /proc/stat's USER_HZ ticks.
	Jiffies int64
	// Micros counts microseconds, as cgroup v2's cpu.stat does.
	Micros int64
	// SampledMicros is a microsecond counter's reading. At is the time
	// the reading was taken against, which is what decides whether two
	// readings are two samples at all.
	SampledMicros struct {
		Value Micros   `json:"value"`
		At    Duration `json:"at"`
	}
	// SampledJiffies is a jiffy counter's reading.
	SampledJiffies struct {
		Value Jiffies  `json:"value"`
		At    Duration `json:"at"`
	}
	// CPUTicks is /proc/stat's aggregated cpu line: the jiffies it
	// counts in all, and in all but the idle and iowait states.
	CPUTicks struct {
		Total SampledJiffies `json:"total"`
		Busy  SampledJiffies `json:"busy"`
	}
)

// Since returns the microsecond work since an earlier reading, over an
// interval that is known to have advanced: two readings of one value
// measure none, and a counter that reset measures none either.
func (v SampledMicros) Since(prev SampledMicros) Micros {
	if v.Value < 0 || prev.Value < 0 || v.Value <= prev.Value {
		return 0
	}
	return v.Value - prev.Value
}

// Since returns the jiffy work since an earlier reading, never
// negative.
func (v SampledJiffies) Since(prev SampledJiffies) Jiffies {
	if v.Value < 0 || prev.Value < 0 || v.Value <= prev.Value {
		return 0
	}
	return v.Value - prev.Value
}

// Pressure is a Linux pressure stall information reading, from
// /proc/pressure/*: the share of the last 10, 60 and 300 seconds the
// resource was unavailable to some (Some) or every (Full) task.
// Percentages are 0-100.
type Pressure struct {
	Some10  float64 `json:"some10"`
	Some60  float64 `json:"some60"`
	Some300 float64 `json:"some300"`
	Full10  float64 `json:"full10"`
	Full60  float64 `json:"full60"`
	Full300 float64 `json:"full300"`
}

// Cgroup is what one cgroup v2 slice tracks about itself.
type Cgroup struct {
	// Slice is the cgroup's path relative to /sys/fs/cgroup.
	Slice string `json:"slice"`
	// Usage is cpu.stat's cumulative usage_usec.
	Usage SampledMicros `json:"usage"`
	// MemoryCurrentBytes is memory.current: what its tasks now use.
	MemoryCurrentBytes uint64 `json:"memory_current_bytes"`
	// MemoryPeakBytes is memory.peak: the most they ever used.
	MemoryPeakBytes uint64 `json:"memory_peak_bytes"`
}

// GPU is one accelerator.
type GPU struct {
	// Vendor is nvidia, amd, intel or apple.
	Vendor string `json:"vendor"`
	// Model names the device, for a human.
	Model string `json:"model,omitempty"`
	// VRAMMiB is the device memory.
	VRAMMiB int `json:"vram_mib"`
}

// Snapshot is the host as read at one moment.
type Snapshot struct {
	OS     string `json:"os"`
	Arch   string `json:"arch"`
	KVM    bool   `json:"kvm"`
	Nested bool   `json:"nested"`
	// ArchCapabilities are optional labels for what the CPU and
	// accelerator offer ("avx512", "gpu:nvidia"...); empty if unknown.
	ArchCapabilities []string `json:"arch_capabilities,omitempty"`
	CPUs             float64  `json:"cpus"`
	// MemTotalGiB is the host's memory.
	MemTotalGiB float64 `json:"mem_total_gib"`
	// MemAvailableGiB is the memory the host can give a new machine
	// without swapping: what the kernel reports now, so it falls as
	// anything else on the host takes memory.
	MemAvailableGiB float64 `json:"mem_available_gib"`
	// DiskTotalGiB is the whole file system's space.
	DiskTotalGiB float64 `json:"disk_total_gib"`
	// DiskAvailableGiB is the space an unprivileged writer has left on
	// the file system of the disk path.
	DiskAvailableGiB float64 `json:"disk_available_gib"`
	// GPUs are the accelerators the host can give a job; empty if none.
	GPUs []GPU `json:"gpus,omitempty"`
	// Packs are the sorted installed smolvm pack names discovered on this host
	// (e.g. "agent.smolmachine", "homelab.smolmachine").
	Packs []string `json:"packs,omitempty"`
	// Baselines are the sorted cached fast-vm-sandboxes warm baselines
	// discovered on this host.
	Baselines []WarmBaseline `json:"baselines,omitempty"`

	// PSIAvailable reports whether the kernel exposes pressure stall
	// information: false where it was not built in and on macOS, whose
	// pressure fields then read zero.
	PSIAvailable bool `json:"pressure_available"`
	// CPU, Memory and IO are the host's own pressure, in percent;
	// PressureAvailable says whether the kernel reported it.
	CPU    Pressure `json:"pressure_cpu"`
	Memory Pressure `json:"pressure_memory"`
	IO     Pressure `json:"pressure_io"`
	// SwapInPages is the pages the kernel swapped in over the previous
	// reading: memory pressure that already forced data out to disk.
	// Zero where the host cannot tell, and on a first reading.
	SwapInPages uint64 `json:"swap_in_pages"`
	// SwapInPagesPerSec is the swap-in rate over the previous reading.
	// Zero where the host cannot tell, and on a first reading.
	SwapInPagesPerSec float64 `json:"swap_in_pages_per_sec"`
	// NonSandboxCPU is the CPUs busy over the previous reading, less
	// the sandbox slice's own, as a rate: the work the host ran for
	// itself. Zero where the host cannot tell, and on a first reading.
	NonSandboxCPU float64 `json:"non_sandbox_cpu"`
	// SandboxCgroup is the running sandboxes' cgroup v2 slice; nil
	// without cgroup v2.
	SandboxCgroup *Cgroup `json:"sandbox_cgroup,omitempty"`

	// CPUTotalJiffies and CPUBusyJiffies are /proc/stat's aggregated
	// counters: what the next reading's non-sandbox CPU figure is
	// measured from. Zero where the host has no /proc/stat.
	CPUTotalJiffies Jiffies `json:"cpu_total_jiffies,omitempty"`
	CPUBusyJiffies  Jiffies `json:"cpu_busy_jiffies,omitempty"`
	// At is the reading's time, nanoseconds since boot (zero as a
	// stored snapshot: nothing to measure from).
	At Duration `json:"at"`
}

// Totals is a host's capacity: the figures a proportional reserve is a
// share of.
type Totals struct {
	CPUs         float64 `json:"cpus"`
	MemTotalGiB  float64 `json:"mem_total_gib"`
	DiskTotalGiB float64 `json:"disk_total_gib"`
}

// Totals are this host's capacity.
func (s Snapshot) Totals() Totals {
	return Totals{CPUs: s.CPUs, MemTotalGiB: s.MemTotalGiB, DiskTotalGiB: s.DiskTotalGiB}
}

// Readings is what a snapshot read from the host's counters, before
// the OS facts and the file system's total are added: the figures one
// reading keeps to compare with the next.
type Readings struct {
	// At is the monotonic boot time of the reading, in nanoseconds.
	At Duration `json:"at"`
	// CPU is /proc/stat's aggregated cpu line; ProcRunning says the
	// host had one.
	CPU         CPUTicks `json:"cpu"`
	ProcRunning bool     `json:"proc_running"`
	// PSI says the kernel offered /proc/pressure/*, and CPUPSI, MemPSI
	// and IOPSI are what it said.
	PSI    bool     `json:"pressure_available"`
	CPUPSI Pressure `json:"pressure_cpu"`
	MemPSI Pressure `json:"pressure_memory"`
	IOPSI  Pressure `json:"pressure_io"`
	// SwapInPages is pswpin as of At; SwapInKnown says /proc/vmstat
	// had it.
	SwapInPages uint64 `json:"swap_in_pages"`
	SwapInKnown bool   `json:"swap_in_known"`
	// Cgroup is the sandbox slice as of At; CgroupOK says the host has
	// the slice.
	Cgroup   *Cgroup `json:"cgroup,omitempty"`
	CgroupOK bool    `json:"cgroup_ok"`
	// DiskTotalBytes and DiskAvailableBytes are the file system's space at At.
	DiskTotalBytes     uint64 `json:"-"`
	DiskAvailableBytes uint64 `json:"-"`
}

// Sampler reads snapshots of a host and keeps the counters one reading
// is a delta from, so that the pages swapped in and the CPU seconds
// run outside the sandbox slice are those of the interval since the
// last reading. Its zero value samples this host. A Sampler is safe for
// concurrent use.
type Sampler struct {
	// Source is the host's counters; nil reads this host.
	Source Source
	// Env is the host's OS facts; nil reads this host's.
	Env *Environment
	// Slice is the sandboxes' cgroup v2 slice; "" is [DefaultSlice].
	Slice string
	// Prev is the last reading, which the daemon stores, so that a
	// restart measures from it and not from now.
	Prev *Readings
	// PackDir is an optional smolvm pack directory scanned for *.smolmachine
	// files on each snapshot.
	PackDir string
	// ConfiguredPacks are optional configured smolvm.packs mappings (name ->
	// file path) merged with PackDir discoveries on each snapshot.
	ConfiguredPacks map[string]string
	// BaselinesDir overrides the default warm baselines cache directories
	// ($VMHOST_CACHE/baselines and $HOME/.cache/homelab-sandbox/baselines).
	BaselinesDir string
	// DisableBaselines disables warm baseline discovery (for example on
	// non-smolvm Kubernetes sandbox workers).
	DisableBaselines bool

	mu    sync.Mutex
	prev  Readings
	valid bool
}

// Snapshot implements [Probe] by sampling diskPath and updating the
// sampler's baseline reading.
func (s *Sampler) Snapshot(diskPath string) (Snapshot, error) {
	snap, _, err := s.Sample(diskPath)
	return snap, err
}

// Sample reads diskPath and returns the host's snapshot, and the
// reading the next sample measures from.
func (s *Sampler) Sample(diskPath string) (Snapshot, Readings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	slice := s.Slice
	if slice == "" {
		slice = DefaultSlice
	}
	src := s.Source
	if src == nil {
		src = hostSource{slice: slice}
	}
	env := hostEnvironment()
	if s.Env != nil {
		env = *s.Env
	}
	if env.MemInfo == nil {
		return Snapshot{}, Readings{}, errors.New("hostinfo: no memory info probe")
	}
	mem, memTotal, err := env.MemInfo()
	if err != nil {
		return Snapshot{}, Readings{}, err
	}
	r, err := Read(src, slice, diskPath)
	if err != nil {
		return Snapshot{}, Readings{}, err
	}
	var prev *Readings
	if s.valid {
		prev = &s.prev
	} else if s.Prev != nil && s.Prev.At > 0 && s.Prev.At < r.At {
		prev = s.Prev
	}
	snap := r.snapshot(env, mem, memTotal, r.DiskTotalBytes, prev)
	if s.Source == nil || s.PackDir != "" || len(s.ConfiguredPacks) > 0 {
		snap.Packs = DiscoverPacks(s.ConfiguredPacks, s.PackDir)
	}
	if !s.DisableBaselines {
		if s.BaselinesDir != "" {
			snap.Baselines = DiscoverBaselines(s.BaselinesDir)
		} else if s.Source == nil {
			snap.Baselines = DiscoverBaselinesFromDirs(DefaultBaselinesDirs()...)
		}
	}
	if !s.valid || r.At != s.prev.At || r.At == 0 {
		s.prev, s.valid = r, true
	}
	return snap, r, nil
}

// Probe reads a snapshot.
type Probe interface {
	Snapshot(diskPath string) (Snapshot, error)
}

// Host is the [Probe] of this host.
type Host struct{}

// Snapshot implements [Probe], reading the sandboxes' slice at
// [DefaultSlice]. A daemon that keeps the reading it sampled last (so
// that swap-ins and non-sandbox CPU are per interval) reads with a
// [Sampler] instead.
func (Host) Snapshot(diskPath string) (Snapshot, error) {
	snap, _, err := (&Sampler{}).Sample(diskPath)
	return snap, err
}

// Source reads a host's counters: procfs, cgroupfs and the file
// system. [Host] reads this host; a test supplies a fixture, so the
// samplers hold no path of their own.
type Source interface {
	// BootTime is the monotonic time since this boot, in nanoseconds.
	BootTime() Duration
	// Stat is /proc/stat's aggregated cpu line; ok=false without it.
	Stat() (CPUTicks, bool, error)
	// Pressure reads /proc/pressure/<res> where res is cpu, memory or
	// io; ok=false when the kernel has no such file.
	Pressure(res string) (Pressure, bool, error)
	// SwapIn is /proc/vmstat's pswpin, in pages; ok=false without it.
	SwapIn() (uint64, bool, error)
	// Cgroup reads the cgroup v2 slice at path; ok=false when path is
	// not a cgroup of a v2 hierarchy.
	Cgroup(path string) (Cgroup, bool, error)
	// Disk is the total and available bytes of the file system holding
	// diskPath.
	Disk(diskPath string) (total, available uint64, err error)
}

// Environment is what the host is, and what it has that is not a
// counter.
type Environment struct {
	OS     string
	Arch   string
	KVM    bool
	Nested bool
	CPUs   int
	// MemInfo is MemAvailable and MemTotal, in bytes.
	MemInfo          func() (available, total uint64, err error)
	GPUs             []GPU
	ArchCapabilities []string
}

// Read takes a reading of src's counters, the sandbox slice at
// cgroupPath (read when the host has it) and diskPath's free space.
func Read(src Source, cgroupPath, diskPath string) (Readings, error) {
	r := Readings{At: src.BootTime()}
	var err error
	if r.CPU, r.ProcRunning, err = src.Stat(); err != nil {
		return Readings{}, err
	}
	r.PSI = true
	for _, res := range pressureResources {
		p, ok, err := src.Pressure(res)
		if err != nil {
			return Readings{}, err
		}
		r.PSI = r.PSI && ok
		switch res {
		case "cpu":
			r.CPUPSI = p
		case "memory":
			r.MemPSI = p
		case "io":
			r.IOPSI = p
		}
	}
	if r.SwapInPages, r.SwapInKnown, err = src.SwapIn(); err != nil {
		return Readings{}, err
	}
	if cg, ok, err := src.Cgroup(cgroupPath); err != nil {
		return Readings{}, err
	} else if r.CgroupOK = ok; ok {
		r.Cgroup = &cg
	}
	diskTotal, avail, err := src.Disk(diskPath)
	if err != nil {
		return Readings{}, err
	}
	r.DiskTotalBytes = diskTotal
	r.DiskAvailableBytes = avail
	return r, nil
}

// pressureResources are /proc/pressure's files, in order.
var pressureResources = []string{"cpu", "memory", "io"}

// Snapshot is what the host read as env, with the counters prev was
// read at before this one (nil on a first reading): the deltas are
// between the two readings.
func (r Readings) Snapshot(src Source, env Environment, prev *Readings, diskPath string) Snapshot {
	var mem, total uint64
	if env.MemInfo != nil {
		mem, total, _ = env.MemInfo()
	}
	diskTotal := r.DiskTotalBytes
	if diskTotal == 0 && src != nil {
		diskTotal, _, _ = src.Disk(diskPath)
	}
	return r.snapshot(env, mem, total, diskTotal, prev)
}

func (r Readings) snapshot(env Environment, mem, total, diskTotal uint64, prev *Readings) Snapshot {
	d := Between(&r, prev)
	nonSandbox := nonNegFinite(d.NonSandboxCPUs())
	if env.CPUs > 0 {
		nonSandbox = min(nonSandbox, float64(env.CPUs))
	}
	s := Snapshot{
		OS: env.OS, Arch: env.Arch, KVM: env.KVM, Nested: env.Nested,
		ArchCapabilities: env.ArchCapabilities, GPUs: env.GPUs,
		CPUs:              float64(max(0, env.CPUs)),
		MemTotalGiB:       float64(total) / GiB,
		MemAvailableGiB:   float64(mem) / GiB,
		DiskTotalGiB:      float64(diskTotal) / GiB,
		DiskAvailableGiB:  float64(r.DiskAvailableBytes) / GiB,
		PSIAvailable:      r.PSI,
		CPU:               r.CPUPSI,
		Memory:            r.MemPSI,
		IO:                r.IOPSI,
		SwapInPages:       d.SwapInPages,
		SwapInPagesPerSec: nonNegFinite(d.SwapInPagesPerSec()),
		NonSandboxCPU:     nonSandbox,
		At:                r.At,
	}
	if r.ProcRunning && r.CPU.Total.Value > 0 {
		s.CPUTotalJiffies, s.CPUBusyJiffies = r.CPU.Total.Value, r.CPU.Busy.Value
	}
	if r.CgroupOK && r.Cgroup != nil {
		cg := *r.Cgroup
		s.SandboxCgroup = &cg
	}
	return s
}
