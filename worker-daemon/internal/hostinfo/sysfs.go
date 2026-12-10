//go:build linux

package hostinfo

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// readUintFile reads a file that holds one unsigned decimal number and
// a newline, such as memory.current.
func readUintFile(path string) (uint64, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- the caller names the cgroup file
	if err != nil {
		return 0, fmt.Errorf("hostinfo: %s: %w", path, err)
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("hostinfo: %s: %w", path, err)
	}
	return n, nil
}

// readCgroupUsage reads a slice's cpu.stat usage in microseconds; ok is
// false when the slice has no cpu.stat, which is where a slice that was
// never created reads.
func readCgroupUsage(path string) (Micros, bool, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- the caller names the cgroup file
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("hostinfo: %s: %w", path, err)
	}
	return parseCgroupUsage(b)
}

// gpusFromSysfs lists the host's GPUs from the DRM devices sysfs shows
// under dir. It reads each card's PCI vendor; a host with no cards, or
// with no sysfs, has no GPU to offer. VRAM is what the driver reports
// where it reports it; zero otherwise, never guessed.
func gpusFromSysfs(dir string) []GPU {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var gpus []GPU
	seen := map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		card, ok := strings.CutPrefix(name, "card")
		if !ok || seen[card] {
			continue
		}
		if _, err := strconv.Atoi(card); err != nil {
			continue // card0-DP-1 and the like
		}
		seen[card] = true
		dev := filepath.Join(dir, name, "device")
		vendor := vendorName(readTrimmed(filepath.Join(dev, "vendor")))
		if vendor == "" {
			continue
		}
		gpus = append(gpus, GPU{
			Vendor:  vendor,
			Model:   readTrimmed(filepath.Join(dev, "product_name")),
			VRAMMiB: vramMiB(dev),
		})
	}
	return gpus
}

// readTrimmed is a file's content without its final newline, or "".
func readTrimmed(path string) string {
	b, err := os.ReadFile(path) // #nosec G304 -- a fixed sysfs layout
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// vendorName maps a PCI vendor id, as sysfs prints it, to a name.
func vendorName(id string) string {
	switch strings.ToLower(strings.TrimPrefix(id, "0x")) {
	case "10de":
		return "nvidia"
	case "1002":
		return "amd"
	case "8086":
		return "intel"
	}
	return ""
}

// vramMiB is the bytes of VRAM a device's sysfs reports, in MiB; zero
// when it reports none.
func vramMiB(dev string) int {
	for _, f := range []string{"mem_info_vram_total", "tile0/mem_info_vram_total"} {
		if n, err := readUintFile(filepath.Join(dev, f)); err == nil {
			mib := min(n/(1<<20), math.MaxInt)
			return int(mib) //nolint:gosec // clamped to MaxInt
		}
	}
	return 0
}
