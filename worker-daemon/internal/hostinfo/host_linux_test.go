package hostinfo

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseMeminfo(t *testing.T) {
	got, total, err := parseMeminfo([]byte("MemTotal:       33554432 kB\nMemFree:  100 kB\nMemAvailable:   20971520 kB\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got != 20*GiB || total != 32*GiB {
		t.Errorf("got %d of %d, want 20 GiB of 32 GiB", got, total)
	}
	if _, _, err := parseMeminfo([]byte("MemTotal: 1 kB\n")); err == nil {
		t.Error("no MemAvailable should fail")
	}
	if _, _, err := parseMeminfo([]byte("MemAvailable: 1 kB\n")); err == nil {
		t.Error("no MemTotal should fail")
	}
}

func TestLinuxCgroupMaxAndInvalidSliceDegradeCleanly(t *testing.T) {
	dir := t.TempDir()
	maxFile := filepath.Join(dir, "memory.peak")
	if err := os.WriteFile(maxFile, []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readUintFile(maxFile); err == nil {
		t.Error("non-numeric max should return parse error rather than panic")
	}
	if cg, ok, err := (hostSource{}).Cgroup("../etc.slice"); err != nil || ok || cg != (Cgroup{}) {
		t.Errorf("invalid slice Cgroup = %+v, %v, %v", cg, ok, err)
	}
	if p, ok, err := (hostSource{slice: "../etc.slice"}).Pressure("bogus"); err != nil || ok || p != (Pressure{}) {
		t.Errorf("invalid resource Pressure = %+v, %v, %v", p, ok, err)
	}
}
