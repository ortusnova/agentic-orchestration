package cgroup

import (
	"strings"
	"testing"
)

func TestDefaults(t *testing.T) {
	s := Defaults()
	if s.CPUWeight != 15 || s.IOWeight != 15 || s.Nice != 10 || s.OOMScoreAdjust != 500 || s.MemoryHighPct != 90 {
		t.Errorf("defaults = %+v", s)
	}
}

func TestSettingsFiles(t *testing.T) {
	files := Defaults().Files(16 << 30)
	if got := files["cpu.weight"]; got != "15" {
		t.Errorf("cpu.weight = %q, want 15", got)
	}
	// io.weight takes a "default N" line, not a bare number.
	if got := files["io.weight"]; got != "default 15" {
		t.Errorf("io.weight = %q, want %q", got, "default 15")
	}
	// memory.high is a soft limit at 90% of the host's memory.
	if got := files["memory.high"]; got != "15461882265" {
		t.Errorf("memory.high = %q, want 15461882265", got)
	}
	// The soft limit is omitted where the configuration does not ask
	// for one, or the host's memory is unknown.
	for _, s := range []Settings{{MemoryHighPct: 0}, Defaults()} {
		if _, ok := s.Files(0)["memory.high"]; ok {
			t.Errorf("memory.high written from %+v and no memory", s)
		}
	}
}

func TestV2At(t *testing.T) {
	// A directory that is not a file system is not cgroup v2; the probe
	// then reads no cgroup figures, which is the fallback.
	if V2At(t.TempDir()) {
		t.Error("a temporary directory is not cgroup v2")
	}
	if V2At("/nonexistent/cgroup") {
		t.Error("a path that does not exist is not cgroup v2")
	}
}

func TestNamesAreCgroupfsFiles(t *testing.T) {
	for name := range Defaults().Files(1 << 30) {
		if !strings.HasSuffix(name, ".weight") && name != "memory.high" {
			t.Errorf("unexpected cgroupfs file %q", name)
		}
	}
}
