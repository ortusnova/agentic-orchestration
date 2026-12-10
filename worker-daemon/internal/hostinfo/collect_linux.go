package hostinfo

import (
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo/cgroup"
)

// DefaultSlice is the cgroup v2 slice the running sandboxes live in,
// where the configuration names none.
const DefaultSlice = "ortus-sandboxes.slice"

// hostEnvironment is this host's OS facts.
func hostEnvironment() Environment {
	return Environment{
		OS: runtime.GOOS, Arch: runtime.GOARCH,
		KVM: hasKVM(), Nested: hasNested(), CPUs: runtime.NumCPU(),
		MemInfo:          memInfo,
		GPUs:             hostSource{}.GPUs(),
		ArchCapabilities: archCapabilities(),
	}
}

// hostSource reads this Linux host's procfs, cgroupfs and file
// systems, for the sandboxes' slice in slice.
type hostSource struct {
	slice string
}

// BootTime is /proc/uptime's seconds, in nanoseconds: the monotonic
// boot clock the kernel counts its counters in, so that the cpu line
// and cpu.stat's usage are read against it.
func (hostSource) BootTime() Duration {
	b, err := os.ReadFile("/proc/uptime") // #nosec G304 -- a fixed procfs path
	if err != nil {
		return 0
	}
	secs, _, _ := strings.Cut(strings.TrimSpace(string(b)), " ")
	f, err := strconv.ParseFloat(secs, 64)
	if err != nil || f < 0 {
		return 0
	}
	return Duration(f * 1e9)
}

// Stat reads /proc/stat's aggregated cpu line.
func (hs hostSource) Stat() (CPUTicks, bool, error) {
	b, err := os.ReadFile("/proc/stat") // #nosec G304 -- a fixed procfs path
	if err != nil {
		return CPUTicks{}, false, nil
	}
	return parseProcStat(b, hs.BootTime())
}

// Pressure reads /proc/pressure/<res>, or the sandbox slice's own
// <res>.pressure where the kernel keeps no /proc/pressure: a host whose
// kernel was built without system-wide pressure still reports its
// sandboxes' stalls.
func (hs hostSource) Pressure(res string) (Pressure, bool, error) {
	if !pressureResource(res) {
		return Pressure{}, false, nil
	}
	if b, err := os.ReadFile("/proc/pressure/" + res); err == nil { // #nosec G304 -- res is one of pressureResources
		p, err := parsePSI(b)
		return p, err == nil, err
	}
	if !cgroup.V2() {
		return Pressure{}, false, nil
	}
	b, err := os.ReadFile(cgroup.Root + "/" + hs.slice + "/" + res + ".pressure") // #nosec G304 -- a fixed layout under the slice
	if err != nil {
		return Pressure{}, false, nil
	}
	p, err := parsePSI(b)
	return p, err == nil, err
}

// SwapIn reads /proc/vmstat's pswpin, in pages.
func (hostSource) SwapIn() (uint64, bool, error) {
	b, err := os.ReadFile("/proc/vmstat") // #nosec G304 -- a fixed procfs path
	if err != nil {
		return 0, false, nil
	}
	return parseSwapInPages(b)
}

// Cgroup reads a cgroup v2 slice: its cpu.stat usage and its memory
// now and at its peak. A slice the daemon has not created yet has no
// cpu.stat, and reads as absent.
func (hs hostSource) Cgroup(path string) (Cgroup, bool, error) {
	if !cgroup.V2() || !validSlice(path) {
		return Cgroup{}, false, nil
	}
	dir := cgroup.Root + "/" + path
	usage, ok, err := readCgroupUsage(dir + "/cpu.stat")
	if err != nil || !ok {
		return Cgroup{}, false, err
	}
	cg := Cgroup{Slice: path, Usage: SampledMicros{Value: usage, At: hs.BootTime()}}
	cg.MemoryCurrentBytes, _ = readUintFile(dir + "/memory.current")
	cg.MemoryPeakBytes, _ = readUintFile(dir + "/memory.peak")
	return cg, true, nil
}

// Disk is the file system holding diskPath: its total and available
// bytes.
func (hostSource) Disk(diskPath string) (total, available uint64, err error) {
	return diskSpace(diskPath)
}

// GPUs lists the host's GPUs from sysfs.
func (hostSource) GPUs() []GPU { return gpusFromSysfs("/sys/class/drm") }

// archCapabilities labels the CPU with what a job can rely on: the
// baseline this binary was built for, not optional extensions.
func archCapabilities() []string {
	switch runtime.GOARCH {
	case "amd64":
		return []string{"x86-64"}
	case "arm64":
		return []string{"aarch64"}
	}
	return nil
}
