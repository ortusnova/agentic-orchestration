//go:build linux

package machine

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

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
		"-p Nice=10",
		"-p OOMScoreAdjust=500",
		"-p MemoryHigh=61847529062", // 90% of 64 GiB
		"-- /usr/bin/smolvm machine start --name wd-ONS-7-1",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SystemdRunArgs missing %q:\n  got: %s", want, got)
		}
	}
}

func TestSmolvmLaunchesStartInSystemdRunScope(t *testing.T) {
	bin, smolLog := fakeSmolvm(t)
	dir := t.TempDir()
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
		"-p Nice=10",
		"-p OOMScoreAdjust=500",
		"-p MemoryHigh=",
		"-- " + bin + " machine start --error-format json --name wd-ONS-10-1",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("systemd-run invocation missing %q:\n  got: %s", want, line)
		}
	}

	smolCalls, _ := os.ReadFile(smolLog)
	if !strings.Contains(string(smolCalls), "machine start --error-format json --name wd-ONS-10-1") {
		t.Errorf("wrapped smolvm start did not execute:\n%s", smolCalls)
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
