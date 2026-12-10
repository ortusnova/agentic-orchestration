package hostinfo

// This file is the live headroom calculator: what another job can take
// on this host now, on each of three axes, without double-counting what
// is already in use. It is pure, so that a test states a host and its
// jobs exactly.

// Job is a job the daemon runs, or could run: what it was promised, and
// what it now uses.
type Job struct {
	// AllocatedCPU is what the job was allotted: the CPUs its run slot
	// holds, whatever it currently uses.
	AllocatedCPU float64
	// MinMemGiB and ActualRSSGiB are what the job's machine must have
	// and what it now holds. A machine touches memory lazily, so the
	// host's MemAvailable already excludes ActualRSSGiB: only the part
	// the job has not touched yet, MinMemGiB - ActualRSSGiB, is still
	// to come out of it.
	MinMemGiB, ActualRSSGiB float64
	// MinDiskGiB and ActualDiskGiB are the same for disk: the space the
	// job must have, and what it holds on the disk path now.
	MinDiskGiB, ActualDiskGiB float64
}

// Axis is how much of one axis the host keeps for itself: a floor, and
// a share of the host's total. An axis's reserve is the larger of the
// two, max(Floor, Pct * total), so a small host keeps its floor and a
// large one keeps its share. Pct is a fraction: 0.1 is 10%.
type Axis struct {
	Floor float64 `json:"floor"`
	Pct   float64 `json:"pct"`
}

// For is the reserve on an axis of total: max(Floor, Pct * total),
// never negative.
func (a Axis) For(total float64) float64 {
	if total <= 0 {
		return max(0, a.Floor)
	}
	return max(0, a.Floor, a.Pct*total)
}

// Reserves is the reserve of each axis: CPU in CPUs, memory and disk in
// GiB.
type Reserves struct {
	CPU  Axis `json:"cpu"`
	Mem  Axis `json:"mem"`
	Disk Axis `json:"disk"`
}

// For is the reserve on each axis of a host of totals.
func (r Reserves) For(t Totals) Reserve {
	return Reserve{CPU: r.CPU.For(t.CPUs), MemGiB: r.Mem.For(t.MemTotalGiB), DiskGiB: r.Disk.For(t.DiskTotalGiB)}
}

// Reserve is what the host keeps on each axis, in that axis's unit.
type Reserve struct {
	// CPU is in CPUs.
	CPU float64 `json:"cpu"`
	// MemGiB and DiskGiB are in GiB.
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`
}

// Headroom is what another job can take on each axis now, never
// negative. CPU is in CPUs, MemGiB and DiskGiB in GiB. The terms it was
// computed from stay, so a declaration can explain itself.
type Headroom struct {
	CPU     float64 `json:"cpu"`
	MemGiB  float64 `json:"mem_gib"`
	DiskGiB float64 `json:"disk_gib"`

	Reserve         Reserve `json:"reserve"`
	TotalCPU        float64 `json:"total_cpu"`
	NonSandboxCPU   float64 `json:"non_sandbox_cpu"`
	AllocatedCPU    float64 `json:"allocated_cpu"`
	MemAvailableGiB float64 `json:"mem_available_gib"`
	// UnfaultedMemGiB is the memory the running jobs must still fault
	// in: their minimum less what they hold.
	UnfaultedMemGiB  float64 `json:"unfaulted_mem_gib"`
	DiskAvailableGiB float64 `json:"disk_available_gib"`
	// UnfaultedDiskGiB is the disk the running jobs must still write.
	UnfaultedDiskGiB float64 `json:"unfaulted_disk_gib"`
}

// Headroom computes what another job can take on s now, its reserve
// held back for the host and jobs running on it, without counting a
// running job's resident memory or written disk twice.
//
// CPU: s.CPUs less the reserve, less the CPUs busy outside the sandbox
// slice over s's interval, less what the jobs are allotted.
//
// Memory: s.MemAvailableGiB less the reserve, less only the memory the
// jobs must still fault in. What they already hold is out of
// MemAvailable, so subtracting it again would keep the host idle.
//
// Disk: s.DiskAvailableGiB less the reserve, less only the disk the
// jobs must still write, for the same reason.
//
// Every term is taken as at least zero, so a host or a job that reports
// a negative figure on one axis cannot hand back headroom on it.
func (s Snapshot) Headroom(res Reserve, jobs []Job) Headroom {
	// A negative figure from a host is no capacity, never a term that
	// would add headroom back.
	totalCPU := max(0, s.CPUs)
	nonSandbox := max(0, s.NonSandboxCPU)
	memAvailable := max(0, s.MemAvailableGiB)
	diskAvailable := max(0, s.DiskAvailableGiB)
	res = Reserve{CPU: max(0, res.CPU), MemGiB: max(0, res.MemGiB), DiskGiB: max(0, res.DiskGiB)}

	h := Headroom{
		Reserve: res, TotalCPU: totalCPU,
		NonSandboxCPU:    nonSandbox,
		MemAvailableGiB:  memAvailable,
		DiskAvailableGiB: diskAvailable,
	}
	for _, j := range jobs {
		h.AllocatedCPU += max(0, j.AllocatedCPU)
		h.UnfaultedMemGiB += max(0, j.MinMemGiB-j.ActualRSSGiB)
		h.UnfaultedDiskGiB += max(0, j.MinDiskGiB-j.ActualDiskGiB)
	}
	h.CPU = max(0, totalCPU-res.CPU-nonSandbox-h.AllocatedCPU)
	h.MemGiB = max(0, memAvailable-res.MemGiB-h.UnfaultedMemGiB)
	h.DiskGiB = max(0, diskAvailable-res.DiskGiB-h.UnfaultedDiskGiB)
	return h
}

// Elapsed is what the host did between two readings: the work whose
// rates the counters alone cannot give.
type Elapsed struct {
	// NonSandbox is the CPU work, in CPU-seconds, that ran outside the
	// sandbox slice over the interval: the host's own work, a desktop
	// or an LLM server, not the sandboxes'. It is the CPUs' busy time
	// less the slice's own usage time, never negative.
	NonSandbox float64
	// SwapInPages is the pages the kernel swapped in during it.
	SwapInPages uint64
	// Interval is how long it was, in seconds.
	Interval float64
}

// NonSandboxCPUs is the host's own CPU work as a rate: the CPUs it kept
// busy over the interval, on average. Zero when no time passed.
func (e Elapsed) NonSandboxCPUs() float64 {
	if e.Interval <= 0 {
		return 0
	}
	return e.NonSandbox / e.Interval
}

// userHz is the kernel's USER_HZ: the ticks /proc/stat counts in.
const userHz = 100

// Between is what happened between the readings r (this one) and prev
// (the one before). A nil prev, or one after r, measures nothing: a
// first reading reports no work.
func Between(r, prev *Readings) Elapsed {
	if prev == nil || r == nil || r.At <= prev.At {
		return Elapsed{}
	}
	e := Elapsed{Interval: float64(r.At-prev.At) / 1e9}
	busy := float64(r.CPU.Busy.Since(prev.CPU.Busy)) / userHz
	var sandbox float64
	if r.CgroupOK && prev.CgroupOK && r.Cgroup != nil && prev.Cgroup != nil {
		sandbox = float64(r.Cgroup.Usage.Since(prev.Cgroup.Usage)) / 1e6
	}
	e.NonSandbox = max(0, busy-sandbox)
	if r.SwapInKnown && prev.SwapInKnown && r.SwapInPages >= prev.SwapInPages {
		e.SwapInPages = r.SwapInPages - prev.SwapInPages
	}
	return e
}
