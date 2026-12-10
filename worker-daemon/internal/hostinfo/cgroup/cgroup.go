// Package cgroup tells the daemon whether this host runs cgroup v2, and
// holds the settings the sandbox slice is given so that a full set of
// sandboxes stays polite to the host's own work. Nothing here fails a
// probe: a host without cgroup v2 is a host whose slices it leaves
// alone.
package cgroup

import (
	"fmt"
	"math"
	"syscall"
)

// cgroup2fs is the magic number statfs reports for a cgroup v2 mount.
const cgroup2fs = 0x63677270

// Root is where cgroup v2 is mounted on Linux.
const Root = "/sys/fs/cgroup"

// V2 reports whether Root is a cgroup v2 hierarchy. A host that mounts
// cgroup v1 there, or mounts none, is not: the probe then reads no
// cgroup figures and needs no slice.
func V2() bool { return V2At(Root) }

// V2At reports whether the file system mounted at path is cgroup v2.
func V2At(path string) bool {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return false
	}
	// st.Type is int32 on some platforms and int64 on others; compare
	// the low 32 bits, which is where the magic number lives.
	return uint32(st.Type)&0xffffffff == cgroup2fs //nolint:gosec,unconvert // the magic number is a 32-bit field
}

// Settings are the knobs a sandbox slice is given, so that the host's
// own work (a desktop, an LLM server) is not starved by a full set of
// sandboxes, nor out of memory before the slice is throttled.
type Settings struct {
	// CPUWeight is cpu.weight, the slice's share of a contended CPU
	// where the default is 100.
	CPUWeight int
	// IOWeight is the default of io.weight: the slice's share of
	// contended IO.
	IOWeight int
	// Nice is the niceness the slice's tasks run at: the rest of the
	// host wins a free CPU.
	Nice int
	// OOMScoreAdjust is how much likelier the kernel is to kill a
	// sandbox than other work.
	OOMScoreAdjust int
	// MemoryHighPct, as a percent of the host's memory, is the slice's
	// soft limit: it is throttled before the host is squeezed.
	MemoryHighPct float64
}

// Defaults are what the daemon gives the slice when the configuration
// says nothing: low CPU and IO weight, a nice task, a sandbox that
// gives memory back first, and a soft limit at 90% of the host.
func Defaults() Settings {
	return Settings{CPUWeight: 15, IOWeight: 15, Nice: 10, OOMScoreAdjust: 500, MemoryHighPct: 90}
}

// Files is the slice's cgroupfs files and their contents. cpu.weight,
// io.weight (as its "default N" line) and memory.high belong to the
// slice; the niceness and the OOM score belong to each task, so the
// caller sets them on what it starts.
func (s Settings) Files(memTotalBytes uint64) map[string]string {
	files := map[string]string{
		"cpu.weight": fmt.Sprintf("%d", s.CPUWeight),
		"io.weight":  fmt.Sprintf("default %d", s.IOWeight),
	}
	if !math.IsNaN(s.MemoryHighPct) && !math.IsInf(s.MemoryHighPct, 0) && s.MemoryHighPct > 0 && s.MemoryHighPct <= 100 && memTotalBytes > 0 {
		var limit uint64
		if s.MemoryHighPct == 100 {
			limit = memTotalBytes
		} else {
			raw := float64(memTotalBytes) * s.MemoryHighPct / 100
			if raw >= float64(memTotalBytes) {
				limit = memTotalBytes
			} else {
				limit = uint64(raw)
			}
		}
		files["memory.high"] = fmt.Sprintf("%d", limit)
	}
	return files
}
