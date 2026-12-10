// Package hostinfo reads what this host has: its OS and architecture,
// whether it offers KVM and nested virtualization, its CPUs, and the
// memory and disk available now.
package hostinfo

import (
	"runtime"
)

// GiB is a gibibyte in bytes.
const GiB = 1 << 30

// Snapshot is the host as read at one moment.
type Snapshot struct {
	OS     string
	Arch   string
	KVM    bool
	Nested bool
	CPUs   float64
	// MemTotalGiB is the host's memory.
	MemTotalGiB float64
	// MemAvailableGiB is the memory the host can give a new machine
	// without swapping: what the kernel reports now, so it falls as
	// anything else on the host takes memory.
	MemAvailableGiB float64
	// DiskAvailableGiB is the space an unprivileged writer has left on
	// the file system of the disk path.
	DiskAvailableGiB float64
	// PSICPUAvg10, PSIMemAvg10 and PSIIOAvg10 are the host's pressure
	// stall information, in percent: the share of the last ten seconds
	// at least one task stalled on CPU, memory or I/O. They are NaN on a
	// host that measures none (adaptive-resource-allocation).
	PSICPUAvg10 float64
	PSIMemAvg10 float64
	PSIIOAvg10  float64
}

// Probe reads a snapshot.
type Probe interface {
	Snapshot(diskPath string) (Snapshot, error)
}

// Host is the [Probe] of this host.
type Host struct{}

// Snapshot implements [Probe].
func (Host) Snapshot(diskPath string) (Snapshot, error) {
	mem, total, err := memInfo()
	if err != nil {
		return Snapshot{}, err
	}
	disk, err := diskAvailable(diskPath)
	if err != nil {
		return Snapshot{}, err
	}
	// A host that measures no pressure, or fails to read it, is no
	// reason to refuse a snapshot: its pressure axes stay NaN.
	pc, pm, pi, _ := psiAvg10()
	return Snapshot{
		OS: runtime.GOOS, Arch: runtime.GOARCH,
		KVM: hasKVM(), Nested: hasNested(),
		CPUs:        float64(runtime.NumCPU()),
		MemTotalGiB: float64(total) / GiB, MemAvailableGiB: float64(mem) / GiB, DiskAvailableGiB: float64(disk) / GiB,
		PSICPUAvg10: pc, PSIMemAvg10: pm, PSIIOAvg10: pi,
	}, nil
}
