//go:build linux

package machine

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	hostcgroup "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo/cgroup"
)

// CgroupScopeUnit returns a systemd scope unit name for machineName.
func CgroupScopeUnit(machineName string) string {
	var b strings.Builder
	b.Grow(len(machineName))
	for _, r := range machineName {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	name := b.String()
	if name == "" {
		name = "machine"
	}
	return "ortus-sandbox-" + name + ".scope"
}

// MemoryHighBytes returns the cgroup v2 memory.high byte limit for
// memTotalBytes and pct (0 when unset or invalid).
func MemoryHighBytes(memTotalBytes uint64, pct float64) uint64 {
	files := (hostcgroup.Settings{MemoryHighPct: pct}).Files(memTotalBytes)
	raw, ok := files["memory.high"]
	if !ok {
		return 0
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// SystemdRunArgs builds the systemd-run --user --scope argv that launches
// binary args inside cfg's back-seat cgroup v2 slice. Only properties valid
// on transient .scope units are emitted here; Nice and OOMScoreAdjust are
// .service-only in systemd and are applied directly to the process.
func SystemdRunArgs(cfg Cgroup, unitName string, memTotalBytes uint64, binary string, args []string) []string {
	cfg = cfg.normalized()
	out := []string{
		"--user",
		"--scope",
		"--quiet",
		"--slice=" + cfg.Slice,
		"--unit=" + unitName,
		"-p", fmt.Sprintf("CPUWeight=%d", cfg.CPUWeight),
		"-p", fmt.Sprintf("IOWeight=%d", cfg.IOWeight),
	}
	if memHigh := MemoryHighBytes(memTotalBytes, cfg.MemoryHighPct); memHigh > 0 {
		out = append(out, "-p", fmt.Sprintf("MemoryHigh=%d", memHigh))
	}
	out = append(out, "--", binary)
	out = append(out, args...)
	return out
}

func validCgroupSlice(slice string) bool {
	if slice == "" || strings.HasPrefix(slice, "/") || strings.Contains(slice, "..") || strings.ContainsRune(slice, 0) {
		return false
	}
	for part := range strings.SplitSeq(slice, "/") {
		if part == "" || part == "." || !strings.HasSuffix(part, ".slice") {
			return false
		}
	}
	return true
}

func readMemTotalBytes() uint64 {
	b, err := os.ReadFile("/proc/meminfo") // #nosec G304 -- fixed procfs path
	if err != nil {
		return 0
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kib, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kib * 1024
	}
	return 0
}

func isSystemdUnavailable(stderr string) bool {
	low := strings.ToLower(stderr)
	for _, needle := range []string{
		"failed to connect to bus",
		"failed to connect to user scope bus",
		"system has not been booted with systemd",
		"no medium found",
		"interactive authentication required",
		"cannot connect to user bus",
		"dbus",
	} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func (s *Smolvm) checkCgroupV2(root string) bool {
	if s.IsCgroupV2 != nil {
		return s.IsCgroupV2(root)
	}
	return hostcgroup.V2At(root)
}

func (s *Smolvm) hostMemTotalBytes(cfg Cgroup) uint64 {
	if cfg.MemTotalBytes > 0 {
		return cfg.MemTotalBytes
	}
	if s.MemTotal != nil {
		return s.MemTotal()
	}
	return readMemTotalBytes()
}

// prioritySyncScript pauses the child shell on fd 3 until the parent applies
// setpriority, oom_score_adj, and any cgroup placement, then closes fd 3 and
// execs the target command with no shell interpolation.
const prioritySyncScript = `read -r _ <&3 || true; exec 3<&-; exec "$@"`

func applyProcessPriority(pid int, cfg Cgroup, log *slog.Logger) {
	if pid <= 0 {
		return
	}
	if err := syscall.Setpriority(syscall.PRIO_PROCESS, pid, cfg.Nice); err != nil && log != nil {
		log.Debug("could not set sandbox process priority",
			slog.Int("pid", pid),
			slog.Int("nice", cfg.Nice),
			slog.String("error", err.Error()))
	}
	oomPath := fmt.Sprintf("/proc/%d/oom_score_adj", pid)
	if err := os.WriteFile(oomPath, []byte(strconv.Itoa(cfg.OOMScoreAdjust)+"\n"), 0o600); err != nil && log != nil {
		log.Debug("could not set sandbox oom_score_adj",
			slog.Int("pid", pid),
			slog.Int("oom_score_adj", cfg.OOMScoreAdjust),
			slog.String("error", err.Error()))
	}
}

func runWithPriority(ctx context.Context, env []string, sysAttr *syscall.SysProcAttr, cfg Cgroup, log *slog.Logger, binary string, args []string, onStart func(pid int)) (started bool, stderr string, err error) {
	var cmd *exec.Cmd
	var pr, pw *os.File
	if shBin, shErr := exec.LookPath("sh"); shErr == nil {
		if r, w, pipeErr := os.Pipe(); pipeErr == nil {
			pr, pw = r, w
			shArgs := make([]string, 0, 4+len(args))
			shArgs = append(shArgs, "-c", prioritySyncScript, "sh", binary)
			shArgs = append(shArgs, args...)
			cmd = exec.CommandContext(ctx, shBin, shArgs...) // #nosec G204 -- constant wrapper script; binary and argv passed positionally
			cmd.ExtraFiles = []*os.File{pr}
		}
	}
	if cmd == nil {
		cmd = exec.CommandContext(ctx, binary, args...) // #nosec G204 -- argv, no shell
	}
	var stderrBuf bytes.Buffer
	cmd.Env = withEnv(env)
	cmd.Stderr = &stderrBuf
	cmd.SysProcAttr = sysAttr
	if err := cmd.Start(); err != nil {
		if pr != nil {
			_ = pr.Close()
			_ = pw.Close()
		}
		return false, stderrBuf.String(), err
	}
	if pr != nil {
		_ = pr.Close()
	}
	if onStart != nil {
		onStart(cmd.Process.Pid)
	}
	applyProcessPriority(cmd.Process.Pid, cfg, log)
	if pw != nil {
		_ = pw.Close()
	}
	waitErr := cmd.Wait()
	return true, stderrBuf.String(), waitErr
}

func (s *Smolvm) runInBackseat(ctx context.Context, env, args []string, machineName string, cfg Cgroup) (cgroupDir string, ownDir bool, err error) {
	cfg = cfg.normalized()
	if !validCgroupSlice(cfg.Slice) {
		s.logger().Warn("invalid cgroup slice; launching sandbox directly",
			slog.String("slice", cfg.Slice),
			slog.String("machine", machineName))
		return "", false, s.run(ctx, env, args)
	}
	unitName := CgroupScopeUnit(machineName)
	memTotal := s.hostMemTotalBytes(cfg)

	// Path 1: systemd-run --user --scope
	var systemdErr string
	if !s.DisableSystemdRun {
		systemdBin := s.SystemdRun
		if systemdBin == "" {
			if found, lerr := exec.LookPath("systemd-run"); lerr == nil {
				systemdBin = found
			} else {
				systemdErr = "systemd-run not found"
			}
		}
		if systemdBin != "" {
			sdArgs := SystemdRunArgs(cfg, unitName, memTotal, s.Binary, args)
			_, sdStderr, runErr := runWithPriority(ctx, env, nil, cfg, s.logger(), systemdBin, sdArgs, nil)
			if runErr == nil {
				dir := resolveMachineCgroupDir(s.cgroupRootPath(), cfg.Slice, unitName)
				return dir, false, nil
			}
			if !isSystemdUnavailable(sdStderr) {
				return "", false, fmt.Errorf("smolvm %s %s (systemd-run): %w: %s", args[0], args[1], runErr, tail(sdStderr))
			}
			systemdErr = tail(sdStderr)
			s.logger().Debug("systemd-run unavailable; attempting cgroupfs fallback",
				slog.String("machine", machineName),
				slog.String("error", systemdErr))
		}
	}

	// Path 2: direct cgroupfs fallback
	root := s.cgroupRootPath()
	if s.checkCgroupV2(root) {
		dir, ok, ferr := s.runInCgroupFS(ctx, env, args, root, cfg, unitName, memTotal)
		if ok {
			return dir, true, ferr
		}
		if ferr != nil {
			systemdErr = ferr.Error()
		}
	} else if systemdErr == "" {
		systemdErr = "cgroup v2 hierarchy not mounted"
	}

	// Path 3: graceful degradation
	s.logger().Warn("cgroup v2 back-seat slice unavailable; running sandbox without cgroup isolation",
		slog.String("slice", cfg.Slice),
		slog.String("machine", machineName),
		slog.String("reason", systemdErr))
	return "", false, s.run(ctx, env, args)
}

func (s *Smolvm) runInCgroupFS(ctx context.Context, env, args []string, root string, cfg Cgroup, unitName string, memTotal uint64) (string, bool, error) {
	sliceDir := filepath.Join(root, cfg.Slice)
	if err := os.MkdirAll(sliceDir, 0o750); err != nil {
		return "", false, fmt.Errorf("create cgroup slice %s: %w", sliceDir, err)
	}
	scopeDir := filepath.Join(sliceDir, unitName)
	if err := os.MkdirAll(scopeDir, 0o750); err != nil {
		return "", false, fmt.Errorf("create cgroup scope %s: %w", scopeDir, err)
	}

	settings := hostcgroup.Settings{
		CPUWeight:      cfg.CPUWeight,
		IOWeight:       cfg.IOWeight,
		Nice:           cfg.Nice,
		OOMScoreAdjust: cfg.OOMScoreAdjust,
		MemoryHighPct:  cfg.MemoryHighPct,
	}
	files := settings.Files(memTotal)
	for _, dir := range []string{sliceDir, scopeDir} {
		for name, val := range files {
			if werr := os.WriteFile(filepath.Join(dir, name), []byte(val+"\n"), 0o600); werr != nil {
				s.logger().Debug("could not write cgroup controller setting",
					slog.String("path", filepath.Join(dir, name)),
					slog.String("error", werr.Error()))
			}
		}
	}

	// Use atomic clone3 cgroup placement when scopeDir is a real kernel cgroup2fs directory.
	var cgFD *os.File
	var sysAttr *syscall.SysProcAttr
	if hostcgroup.V2At(scopeDir) {
		f, err := os.Open(scopeDir) // #nosec G304 -- validated slice and unit name
		if err == nil {
			if fd := f.Fd(); fd <= math.MaxInt {
				cgFD = f
				sysAttr = &syscall.SysProcAttr{
					UseCgroupFD: true,
					CgroupFD:    int(fd),
				}
			} else {
				_ = f.Close()
			}
		}
	}

	started, stderrStr, runErr := runWithPriority(ctx, env, sysAttr, cfg, s.logger(), s.Binary, args, func(pid int) {
		if cgFD != nil {
			_ = cgFD.Close()
			cgFD = nil
			return
		}
		// Non-cgroup2fs (for example, test fixture directory) or fallback: write PID to cgroup.procs.
		pidBytes := []byte(strconv.Itoa(pid) + "\n")
		_ = os.WriteFile(filepath.Join(scopeDir, "cgroup.procs"), pidBytes, 0o600)
	})
	if cgFD != nil {
		_ = cgFD.Close()
	}
	if !started {
		_ = os.Remove(scopeDir)
		return "", false, fmt.Errorf("start in cgroupfs %s: %w", scopeDir, runErr)
	}
	if runErr != nil {
		return scopeDir, true, fmt.Errorf("smolvm %s %s: %w: %s", args[0], args[1], runErr, tail(stderrStr))
	}
	return scopeDir, true, nil
}

// systemdSlicePath expands a systemd slice unit name's dash-separated
// parent hierarchy into the relative cgroup v2 directory path systemd
// creates (e.g. "ortus-sandboxes.slice" -> "ortus.slice/ortus-sandboxes.slice").
func systemdSlicePath(slice string) string {
	if strings.Contains(slice, "/") || !strings.HasSuffix(slice, ".slice") {
		return slice
	}
	stem := strings.TrimSuffix(slice, ".slice")
	parts := strings.Split(stem, "-")
	if len(parts) <= 1 {
		return slice
	}
	elems := make([]string, 0, len(parts))
	for i, part := range parts {
		if part == "" {
			return slice
		}
		elems = append(elems, strings.Join(parts[:i+1], "-")+".slice")
	}
	return filepath.Join(elems...)
}

func resolveMachineCgroupDir(cgroupRoot, slice, unitName string) string {
	sdSlice := systemdSlicePath(slice)
	candidates := []string{
		filepath.Join(cgroupRoot, slice, unitName),
	}
	if sdSlice != slice {
		candidates = append(candidates, filepath.Join(cgroupRoot, sdSlice, unitName))
	}
	uid := os.Getuid()
	userBase := filepath.Join(cgroupRoot, "user.slice", fmt.Sprintf("user-%d.slice", uid), fmt.Sprintf("user@%d.service", uid))
	if sdSlice != slice {
		candidates = append(candidates, filepath.Join(userBase, sdSlice, unitName))
	}
	candidates = append(candidates,
		filepath.Join(userBase, slice, unitName),
		filepath.Join(userBase, unitName),
	)
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return ""
}

func readCgroupResourceStats(cgroupDir string) (rssBytes, peakMemBytes uint64, cpuUsageTotal time.Duration, ok bool) {
	if cgroupDir == "" {
		return 0, 0, 0, false
	}
	if v, err := readUint64File(filepath.Join(cgroupDir, "memory.current")); err == nil {
		rssBytes = v
		ok = true
	}
	if v, err := readUint64File(filepath.Join(cgroupDir, "memory.peak")); err == nil {
		peakMemBytes = v
		ok = true
	}
	if usec, uok := readCPUStatUsec(filepath.Join(cgroupDir, "cpu.stat")); uok {
		cpuUsageTotal = time.Duration(usec) * time.Microsecond
		ok = true
	}
	return rssBytes, peakMemBytes, cpuUsageTotal, ok
}

func readUint64File(path string) (uint64, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- cgroupfs file inside validated scope dir
	if err != nil {
		return 0, err
	}
	s := strings.TrimSpace(string(b))
	return strconv.ParseUint(s, 10, 64)
}

func readCPUStatUsec(path string) (int64, bool) {
	b, err := os.ReadFile(path) // #nosec G304 -- cgroupfs file inside validated scope dir
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), " ")
		if ok && k == "usage_usec" {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err == nil && n >= 0 {
				return n, true
			}
		}
	}
	return 0, false
}

func cleanupCgroupDir(dir string) {
	if dir != "" {
		_ = os.Remove(dir)
	}
}
