// Parsers for the kernel's text fixtures: /proc/stat, /proc/pressure/*,
// /proc/vmstat and cgroup v2's cpu.stat and memory figures. They read
// bytes, not paths, so that a test states a host's shape exactly; the
// Linux collector reads the files. None of them fails on a partial
// fixture: what is missing reads as absent, which is what the probe
// degrades to.
package hostinfo

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// parseProcStat reads /proc/stat's aggregated "cpu " line: the jiffies
// its states sum to, and those that are neither idle nor iowait, which
// are the CPUs doing work. ok is false when the fixture has no such
// line5. at stamps the counters.
func parseProcStat(b []byte, at Duration) (t CPUTicks, ok bool, err error) {
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 || fields[0] != "cpu" {
			continue
		}
		var total, idle int64
		for i, f := range fields[1:] {
			n, err := strconv.ParseInt(f, 10, 64)
			if err != nil {
				return CPUTicks{}, false, fmt.Errorf("hostinfo: /proc/stat cpu field %d %q: %w", i, f, err)
			}
			if n < 0 {
				continue
			}
			total += n
			// user nice system idle iowait irq softirq steal guest guest_nice
			if i == 3 || i == 4 {
				idle += n
			}
		}
		return CPUTicks{
			Total: SampledJiffies{Value: Jiffies(total), At: at},
			Busy:  SampledJiffies{Value: Jiffies(total - idle), At: at},
		}, true, nil
	}
	return CPUTicks{}, false, nil
}

// parsePSI reads one /proc/pressure file:
//
//	some avg10=0.00 avg60=0.00 avg300=0.00 total=0
//	full avg10=0.00 avg60=0.00 avg300=0.00 total=0
//
// The total= counters are the microsecond stalls and are ignored: the
// averages are what pressure is judged by. A file with neither line is
// an error; a missing key reads as zero.
func parsePSI(b []byte) (Pressure, error) {
	var p Pressure
	var saw bool
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 0 {
			continue
		}
		var a10, a60, a300 *float64
		switch fields[0] {
		case "some":
			a10, a60, a300, saw = &p.Some10, &p.Some60, &p.Some300, true
		case "full":
			a10, a60, a300, saw = &p.Full10, &p.Full60, &p.Full300, true
		default:
			continue
		}
		for _, f := range fields[1:] {
			k, v, ok := strings.Cut(f, "=")
			if !ok {
				continue
			}
			avg := map[string]*float64{"avg10": a10, "avg60": a60, "avg300": a300}[k]
			if avg == nil {
				continue
			}
			x, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return Pressure{}, fmt.Errorf("hostinfo: /proc/pressure %s=%s: %w", k, v, err)
			}
			*avg = x
		}
	}
	if !saw {
		return Pressure{}, errors.New("hostinfo: /proc/pressure has no some or full line")
	}
	return p, nil
}

// parseSwapInPages reads /proc/vmstat's pswpin, the pages swapped in
// since boot. ok is false when the fixture has no such line.
func parseSwapInPages(b []byte) (pages uint64, ok bool, err error) {
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 2 || fields[0] != "pswpin" {
			continue
		}
		n, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("hostinfo: /proc/vmstat pswpin %q: %w", fields[1], err)
		}
		return n, true, nil
	}
	return 0, false, nil
}

// parseCgroupUsage reads cpu.stat's usage_usec, the CPU time in
// microseconds a cgroup's tasks have used. ok is false when the
// fixture has no such line. A value beyond what a Micros holds (a
// lifetime of CPU time) is clamped rather than wrapped.
func parseCgroupUsage(b []byte) (u Micros, ok bool, err error) {
	n, ok, err := keyedUint(b, "usage_usec")
	return Micros(min(n, math.MaxInt64)), ok, err
}

// keyedUint reads the decimal value of the line "key value" in b.
func keyedUint(b []byte, key string) (uint64, bool, error) {
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) != 2 || fields[0] != key {
			continue
		}
		n, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf("hostinfo: %s %q: %w", key, fields[1], err)
		}
		return n, true, nil
	}
	return 0, false, nil
}

// pressureResource reports whether res names a /proc/pressure file.
func pressureResource(res string) bool {
	switch res {
	case "cpu", "memory", "io":
		return true
	}
	return false
}

// validSlice reports whether path can name a cgroup v2 slice: one or
// more '.slice' components, each of letters, digits, '.', '_' or '-'.
// It keeps a configured slice from reading outside the cgroup mount.
func validSlice(path string) bool {
	if path == "" || strings.HasPrefix(path, "/") || strings.Contains(path, "..") {
		return false
	}
	for part := range strings.SplitSeq(path, "/") {
		base, ok := strings.CutSuffix(part, ".slice")
		if !ok || base == "" {
			return false
		}
		for _, r := range base {
			alnum := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
			if !alnum && r != '_' && r != '-' && r != '.' {
				return false
			}
		}
	}
	return true
}
