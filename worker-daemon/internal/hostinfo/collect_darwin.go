package hostinfo

import "runtime"

// DefaultSlice is the cgroup v2 slice the running sandboxes live in,
// where the configuration names none. macOS has no cgroup v2, so the
// slice is never read there.
const DefaultSlice = "ortus-sandboxes.slice"

// hostEnvironment is this host's OS facts.
func hostEnvironment() Environment {
	return Environment{
		OS: runtime.GOOS, Arch: runtime.GOARCH,
		KVM: hasKVM(), Nested: hasNested(), CPUs: runtime.NumCPU(),
		MemInfo:          memInfo,
		ArchCapabilities: archCapabilities(),
	}
}

// hostSource is the macOS source. It has no /proc, no PSI and no
// cgroup v2: every counter below is absent, and the probe degrades to
// the memory and disk figures alone without an error. It carries the
// sandboxes' slice for symmetry with Linux; nothing reads it.
type hostSource struct {
	slice string
}

// BootTime is zero: macOS has no /proc/uptime; the deltas of the
// counters it does not have are zero anyway.
func (hostSource) BootTime() Duration { return 0 }

// Stat is absent: macOS has no per-CPU jiffy line.
func (hostSource) Stat() (CPUTicks, bool, error) { return CPUTicks{}, false, nil }

// Pressure is absent: macOS has no pressure stall information.
func (hostSource) Pressure(res string) (Pressure, bool, error) {
	if !pressureResource(res) {
		return Pressure{}, false, nil
	}
	return Pressure{}, false, nil
}

// SwapIn is absent: macOS reports page-outs, not swapped-in pages, in
// a form this probe knows.
func (hostSource) SwapIn() (uint64, bool, error) { return 0, false, nil }

// Cgroup is absent: macOS has no cgroup v2.
func (hostSource) Cgroup(string) (Cgroup, bool, error) { return Cgroup{}, false, nil }

// Disk is the file system holding diskPath.
func (hostSource) Disk(diskPath string) (total, available uint64, err error) {
	return diskSpace(diskPath)
}

// GPUs is empty: a Mac's GPU is not offered to a Linux machine.
func (hostSource) GPUs() []GPU { return nil }

// archCapabilities labels the CPU with what a job can rely on.
func archCapabilities() []string {
	if runtime.GOARCH == "arm64" {
		return []string{"aarch64", "neon"}
	}
	return nil
}
