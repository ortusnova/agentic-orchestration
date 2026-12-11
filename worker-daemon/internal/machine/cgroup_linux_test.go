//go:build linux

package machine

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	hostcgroup "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo/cgroup"
)

func readProcNiceAndOOM(t *testing.T, pid int) (nice int, oomAdj int, ok bool) {
	t.Helper()
	statPath := fmt.Sprintf("/proc/%d/stat", pid)
	if pid == 0 {
		statPath = "/proc/self/stat"
	}
	statBytes, err := os.ReadFile(statPath)
	if err != nil {
		return 0, 0, false
	}
	statStr := string(statBytes)
	idx := strings.LastIndexByte(statStr, ')')
	if idx < 0 || idx+2 >= len(statStr) {
		return 0, 0, false
	}
	fields := strings.Fields(statStr[idx+2:])
	if len(fields) <= 16 {
		return 0, 0, false
	}
	niceVal, err := strconv.Atoi(fields[16])
	if err != nil {
		return 0, 0, false
	}
	oomPath := fmt.Sprintf("/proc/%d/oom_score_adj", pid)
	if pid == 0 {
		oomPath = "/proc/self/oom_score_adj"
	}
	oomBytes, err := os.ReadFile(oomPath)
	if err != nil {
		return 0, 0, false
	}
	oomVal, err := strconv.Atoi(strings.TrimSpace(string(oomBytes)))
	if err != nil {
		return 0, 0, false
	}
	return niceVal, oomVal, true
}

func TestSystemdRunArgsDefaultsAndMemoryHigh(t *testing.T) {
	const memTotal = uint64(64) << 30 // 64 GiB
	args := SystemdRunArgs(DefaultCgroup(), CgroupScopeUnit("wd-ONS-7-1"), memTotal, "/usr/bin/smolvm", []string{"machine", "start", "--name", "wd-ONS-7-1"})
	got := strings.Join(args, " ")
	for _, want := range []string{
		"--user --scope --quiet",
		"--slice=ortus-sandboxes.slice",
		"--unit=ortus-sandbox-wd-ONS-7-1.scope",
		"-p CPUWeight=15",
		"-p IOWeight=15",
		"-p MemoryHigh=61847529062", // 90% of 64 GiB
		"-- /usr/bin/smolvm machine start --name wd-ONS-7-1",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SystemdRunArgs missing %q:\n  got: %s", want, got)
		}
	}
	for _, forbidden := range []string{"Nice=", "OOMScoreAdjust="} {
		if strings.Contains(got, forbidden) {
			t.Errorf("SystemdRunArgs must not emit .service-only property %q for --scope:\n  got: %s", forbidden, got)
		}
	}
}

func TestSmolvmLaunchesStartInSystemdRunScope(t *testing.T) {
	dir := t.TempDir()
	smolLog := filepath.Join(dir, "smolvm.calls")
	prioLog := filepath.Join(dir, "smolvm.prio")
	bin := filepath.Join(dir, "smolvm")
	smolScript := `#!/bin/sh
echo "$*" >> ` + smolLog + `
case "$*" in
  *' start '*)
    printf '%s %s\n' "$(sed 's/.*) //' /proc/self/stat | awk '{print $17}')" "$(cat /proc/self/oom_score_adj)" > ` + prioLog + `
    ;;
esac
exit 0
`
	if err := os.WriteFile(bin, []byte(smolScript), 0o700); err != nil {
		t.Fatal(err)
	}

	sdLog := filepath.Join(dir, "systemd-run.log")
	sdBin := filepath.Join(dir, "systemd-run")
	// Fake systemd-run logs its own args, finds "--", and executes the wrapped command.
	sdScript := `#!/bin/sh
echo "$*" >> ` + sdLog + `
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--" ]; then
    shift
    exec "$@"
  fi
  shift
done
exit 1
`
	if err := os.WriteFile(sdBin, []byte(sdScript), 0o700); err != nil {
		t.Fatal(err)
	}

	const memTotal = uint64(32) << 30
	s := &Smolvm{
		Binary:     bin,
		SystemdRun: sdBin,
		Cgroup:     &Cgroup{MemTotalBytes: memTotal},
	}
	m, err := s.Create(context.Background(), Spec{
		Name: "wd-ONS-10-1",
		Pack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	sdCalls, err := os.ReadFile(sdLog)
	if err != nil {
		t.Fatalf("read systemd-run log: %v", err)
	}
	line := strings.TrimSpace(string(sdCalls))
	for _, want := range []string{
		"--user --scope --quiet --slice=ortus-sandboxes.slice",
		"--unit=ortus-sandbox-wd-ONS-10-1.scope",
		"-p CPUWeight=15",
		"-p IOWeight=15",
		"-p MemoryHigh=",
		"-- " + bin + " machine start --error-format json --name wd-ONS-10-1",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("systemd-run invocation missing %q:\n  got: %s", want, line)
		}
	}
	for _, forbidden := range []string{"Nice=", "OOMScoreAdjust="} {
		if strings.Contains(line, forbidden) {
			t.Errorf("systemd-run invocation must not pass .service-only property %q:\n  got: %s", forbidden, line)
		}
	}

	smolCalls, _ := os.ReadFile(smolLog)
	if !strings.Contains(string(smolCalls), "machine start --error-format json --name wd-ONS-10-1") {
		t.Errorf("wrapped smolvm start did not execute:\n%s", smolCalls)
	}

	if prioBytes, err := os.ReadFile(prioLog); err != nil {
		t.Fatalf("read child priority log: %v", err)
	} else if fields := strings.Fields(strings.TrimSpace(string(prioBytes))); len(fields) != 2 {
		t.Fatalf("unexpected priority log %q", string(prioBytes))
	} else {
		parentNice, parentOOM, ok := readProcNiceAndOOM(t, 0)
		if ok && parentNice <= 10 && fields[0] != "10" {
			t.Errorf("child nice = %s, want 10 (parent nice=%d)", fields[0], parentNice)
		}
		if ok && parentOOM <= 500 && fields[1] != "500" {
			t.Errorf("child oom_score_adj = %s, want 500 (parent oom_score_adj=%d)", fields[1], parentOOM)
		}
	}
}

func TestResolveMachineCgroupDirSystemdHierarchy(t *testing.T) {
	for _, tc := range []struct {
		slice string
		want  string
	}{
		{"ortus-sandboxes.slice", filepath.Join("ortus.slice", "ortus-sandboxes.slice")},
		{"a-b-c.slice", filepath.Join("a.slice", "a-b.slice", "a-b-c.slice")},
		{"sandboxes.slice", "sandboxes.slice"},
		{"ortus.slice/ortus-sandboxes.slice", "ortus.slice/ortus-sandboxes.slice"},
	} {
		if got := systemdSlicePath(tc.slice); got != tc.want {
			t.Errorf("systemdSlicePath(%q) = %q, want %q", tc.slice, got, tc.want)
		}
	}

	cgRoot := t.TempDir()
	uid := os.Getuid()
	unit := CgroupScopeUnit("wd-hier-1")
	wantDir := filepath.Join(
		cgRoot,
		"user.slice",
		fmt.Sprintf("user-%d.slice", uid),
		fmt.Sprintf("user@%d.service", uid),
		"ortus.slice",
		"ortus-sandboxes.slice",
		unit,
	)
	if err := os.MkdirAll(wantDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if got := resolveMachineCgroupDir(cgRoot, "ortus-sandboxes.slice", unit); got != wantDir {
		t.Errorf("resolveMachineCgroupDir = %q, want %q", got, wantDir)
	}
}

func TestSmolvmLiveSystemdRunScope(t *testing.T) {
	sdBin, err := exec.LookPath("systemd-run")
	if err != nil {
		t.Skip("systemd-run not installed")
	}
	probeCtx, cancelProbe := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelProbe()
	probeCmd := exec.CommandContext(probeCtx, sdBin, "--user", "--scope", "--quiet", "--", "true")
	var probeStderr bytes.Buffer
	probeCmd.Stderr = &probeStderr
	if err := probeCmd.Run(); err != nil {
		if isSystemdUnavailable(probeStderr.String()) {
			t.Skipf("systemd user bus unavailable: %s", tail(probeStderr.String()))
		}
		t.Fatalf("systemd-run --user --scope probe failed: %v: %s", err, tail(probeStderr.String()))
	}

	dir := t.TempDir()
	bgPidFile := filepath.Join(dir, "bg.pid")
	obsFile := filepath.Join(dir, "observed.env")
	bin := filepath.Join(dir, "smolvm")
	// Simulate smolvm machine start daemonizing a VM child inside the .scope
	// and staying alive until machine delete kills it.
	smolScript := `#!/bin/sh
case "$*" in
  *' start '*)
    sleep 30 </dev/null >/dev/null 2>&1 &
    bgpid=$!
    echo "$bgpid" > ` + bgPidFile + `
    cg=$(sed 's/^0:://' "/proc/$bgpid/cgroup")
    nice_val=$(sed 's/.*) //' "/proc/$bgpid/stat" | awk '{print $17}')
    oom_val=$(cat "/proc/$bgpid/oom_score_adj")
    cpu_w=$(cat "/sys/fs/cgroup$cg/cpu.weight" 2>/dev/null || true)
    io_w=$(cat "/sys/fs/cgroup$cg/io.weight" 2>/dev/null || true)
    mem_h=$(cat "/sys/fs/cgroup$cg/memory.high" 2>/dev/null || true)
    {
      echo "bgpid=$bgpid"
      echo "cg=$cg"
      echo "nice=$nice_val"
      echo "oom=$oom_val"
      echo "cpu_weight=$cpu_w"
      echo "io_weight=$io_w"
      echo "memory_high=$mem_h"
    } > ` + obsFile + `
    ;;
  *' delete '*|*' stop '*)
    if [ -f ` + bgPidFile + ` ]; then
      kill "$(cat ` + bgPidFile + `)" 2>/dev/null || true
    fi
    ;;
esac
exit 0
`
	if err := os.WriteFile(bin, []byte(smolScript), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if b, err := os.ReadFile(bgPidFile); err == nil {
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(b))); perr == nil && pid > 0 {
				if proc, ferr := os.FindProcess(pid); ferr == nil {
					_ = proc.Kill()
				}
			}
		}
	})

	machineName := fmt.Sprintf("wd-live-scope-%d", os.Getpid())
	const memTotal = uint64(2) << 30 // 2 GiB -> 50% = 1073741824
	s := &Smolvm{
		Binary:     bin,
		SystemdRun: sdBin,
		Cgroup: &Cgroup{
			Slice:          "ortus-sandboxes.slice",
			CPUWeight:      20,
			IOWeight:       20,
			Nice:           10,
			OOMScoreAdjust: 500,
			MemoryHighPct:  50,
			MemTotalBytes:  memTotal,
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	m, err := s.Create(ctx, Spec{
		Name: machineName,
		Pack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("Create with live systemd-run --user --scope failed: %v", err)
	}
	defer func() { _ = m.Delete(context.Background()) }()

	obsBytes, err := os.ReadFile(obsFile)
	if err != nil {
		t.Fatalf("read observed child properties: %v", err)
	}
	obs := map[string]string{}
	for line := range strings.SplitSeq(string(obsBytes), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			obs[k] = v
		}
	}

	t.Logf("live systemd scope verified: cgroup=%s cpu.weight=%s io.weight=%q memory.high=%s nice=%s oom_score_adj=%s",
		obs["cg"], obs["cpu_weight"], obs["io_weight"], obs["memory_high"], obs["nice"], obs["oom"])

	unitName := CgroupScopeUnit(machineName)
	if !strings.Contains(obs["cg"], "ortus-sandboxes.slice/"+unitName) {
		t.Errorf("child cgroup = %q, want slice ortus-sandboxes.slice and unit %s", obs["cg"], unitName)
	}
	if obs["cpu_weight"] != "20" {
		t.Errorf("cpu.weight = %q, want 20", obs["cpu_weight"])
	}
	if obs["io_weight"] != "" && obs["io_weight"] != "default 20" {
		t.Errorf("io.weight = %q, want 'default 20'", obs["io_weight"])
	}
	if obs["memory_high"] != "1073741824" {
		t.Errorf("memory.high = %q, want 1073741824", obs["memory_high"])
	}
	parentNice, parentOOM, ok := readProcNiceAndOOM(t, 0)
	if ok && parentNice <= 10 && obs["nice"] != "10" {
		t.Errorf("child nice = %q, want 10 (parent nice=%d)", obs["nice"], parentNice)
	}
	if ok && parentOOM <= 500 && obs["oom"] != "500" {
		t.Errorf("child oom_score_adj = %q, want 500 (parent oom_score_adj=%d)", obs["oom"], parentOOM)
	}

	if hostcgroup.V2() {
		wantDir := filepath.Join(hostcgroup.Root, strings.TrimPrefix(obs["cg"], "/"))
		if gotDir := resolveMachineCgroupDir(hostcgroup.Root, "ortus-sandboxes.slice", unitName); gotDir != wantDir {
			t.Errorf("resolveMachineCgroupDir = %q, want %q", gotDir, wantDir)
		}
		if _, err := m.(ResourceMeter).ResourceStats(ctx); err != nil {
			t.Errorf("ResourceStats: %v", err)
		}
	}
}

func TestSmolvmCgroupFSFallbackAndResourceMeter(t *testing.T) {
	bin, _ := fakeSmolvm(t)
	cgRoot := t.TempDir()
	shareDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(shareDir, "payload.bin"), make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}

	// Fake systemd-run that simulates missing user D-Bus so launcher falls back to cgroupfs.
	sdBin := filepath.Join(t.TempDir(), "systemd-run")
	sdScript := "#!/bin/sh\necho 'Failed to connect to bus: No medium found' >&2\nexit 1\n"
	if err := os.WriteFile(sdBin, []byte(sdScript), 0o700); err != nil {
		t.Fatal(err)
	}

	const memTotal = uint64(16) << 30
	s := &Smolvm{
		Binary:     bin,
		SystemdRun: sdBin,
		CgroupRoot: cgRoot,
		IsCgroupV2: func(path string) bool { return path == cgRoot },
		MemTotal:   func() uint64 { return memTotal },
		Cgroup:     &Cgroup{},
	}

	m, err := s.Create(context.Background(), Spec{
		Name:  "wd-ONS-11-1",
		Pack:  "/packs/agent.smolmachine",
		Share: shareDir,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	scopeDir := filepath.Join(cgRoot, "ortus-sandboxes.slice", CgroupScopeUnit("wd-ONS-11-1"))
	for file, want := range map[string]string{
		"cpu.weight":  "15",
		"io.weight":   "default 15",
		"memory.high": "15461882265", // 90% of 16 GiB
	} {
		got, err := os.ReadFile(filepath.Join(scopeDir, file))
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		if strings.TrimSpace(string(got)) != want {
			t.Errorf("%s = %q, want %q", file, strings.TrimSpace(string(got)), want)
		}
	}
	if procs, err := os.ReadFile(filepath.Join(scopeDir, "cgroup.procs")); err != nil || strings.TrimSpace(string(procs)) == "" {
		t.Errorf("cgroup.procs = %q, err=%v; want child pid recorded", string(procs), err)
	}

	// Populate cgroup v2 stats files and verify ResourceMeter reads RSS, peak memory, CPU usage, and disk usage.
	if err := os.WriteFile(filepath.Join(scopeDir, "memory.current"), []byte("1073741824\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scopeDir, "memory.peak"), []byte("2147483648\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scopeDir, "cpu.stat"), []byte("usage_usec 1000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	meter, ok := m.(ResourceMeter)
	if !ok {
		t.Fatal("smolvmMachine does not implement ResourceMeter")
	}
	st1, err := meter.ResourceStats(context.Background())
	if err != nil {
		t.Fatalf("ResourceStats #1: %v", err)
	}
	if st1.RSSBytes != 1<<30 || st1.PeakMemBytes != 2<<30 || st1.CPUUsageTotal != time.Second || st1.DiskBytes != 4096 {
		t.Errorf("stats #1 = %+v, want RSS=1GiB PeakMem=2GiB CPUTotal=1s Disk=4096", st1)
	}

	// Advance cpu.stat to verify live CPU usage rate and CPUPeak.
	time.Sleep(25 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(scopeDir, "cpu.stat"), []byte("usage_usec 1050000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	st2, err := meter.ResourceStats(context.Background())
	if err != nil {
		t.Fatalf("ResourceStats #2: %v", err)
	}
	if st2.CPUUsage <= 0 || st2.CPUPeak < st2.CPUUsage {
		t.Errorf("stats #2 CPUUsage=%g CPUPeak=%g, want positive CPU rate tracked in peak", st2.CPUUsage, st2.CPUPeak)
	}

	if err := m.Delete(context.Background()); err != nil {
		t.Fatalf("Delete: %v", err)
	}
}

func TestSmolvmDegradesGracefullyWithoutCgroupV2Delegation(t *testing.T) {
	bin, smolLog := fakeSmolvm(t)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	s := &Smolvm{
		Binary:            bin,
		DisableSystemdRun: true,
		CgroupRoot:        t.TempDir(),
		IsCgroupV2:        func(string) bool { return false },
		Log:               logger,
		Cgroup:            &Cgroup{},
	}
	m, err := s.Create(context.Background(), Spec{
		Name: "wd-ONS-12-1",
		Pack: "/packs/agent.smolmachine",
	})
	if err != nil {
		t.Fatalf("Create should degrade gracefully, got error: %v", err)
	}
	defer func() { _ = m.Delete(context.Background()) }()

	if !strings.Contains(logBuf.String(), "level=WARN") || !strings.Contains(logBuf.String(), "cgroup v2 back-seat slice unavailable") {
		t.Errorf("expected graceful degradation warning in log, got:\n%s", logBuf.String())
	}
	smolCalls, _ := os.ReadFile(smolLog)
	if !strings.Contains(string(smolCalls), "machine start --error-format json --name wd-ONS-12-1") {
		t.Errorf("smolvm start did not run in degraded mode:\n%s", smolCalls)
	}
}
