package hostinfo

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDiscoverPacksConfiguredAndOnDisk(t *testing.T) {
	packDir := t.TempDir()

	// Valid packs on disk (regular file and symlink to regular file).
	if err := os.WriteFile(filepath.Join(packDir, "homelab.smolmachine"), []byte("pack"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "real-live-proof.smolmachine")
	if err := os.WriteFile(target, []byte("pack"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(packDir, "live-proof.smolmachine")); err != nil {
		t.Fatal(err)
	}

	// Ignored entries: hidden files, directories, non-.smolmachine files, broken symlinks.
	if err := os.WriteFile(filepath.Join(packDir, ".hidden.smolmachine"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(packDir, "dir.smolmachine"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(packDir, "README.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/nonexistent/broken.smolmachine", filepath.Join(packDir, "broken.smolmachine")); err != nil {
		t.Fatal(err)
	}

	configured := map[string]string{
		"agent.smolmachine":   "/opt/packs/agent.smolmachine",
		"homelab.smolmachine": "/opt/packs/homelab-abc123.smolmachine",
		"  ":                  "/opt/packs/blank.smolmachine",
	}

	got := DiscoverPacks(configured, packDir)
	want := []string{"agent.smolmachine", "homelab.smolmachine", "live-proof.smolmachine"}
	if !slices.Equal(got, want) {
		t.Fatalf("DiscoverPacks = %v, want %v", got, want)
	}

	// Missing directory degrades cleanly without error.
	missing := DiscoverPacksInDir(filepath.Join(t.TempDir(), "does-not-exist"))
	if len(missing) != 0 || missing == nil {
		t.Fatalf("DiscoverPacksInDir(missing) = %#v, want non-nil empty slice", missing)
	}
}

func TestDiscoverBaselinesParsesHashAndFailsSafe(t *testing.T) {
	baseDir := t.TempDir()

	writeBaseline := func(name, content string) {
		t.Helper()
		dir := filepath.Join(baseDir, name)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "baseline.json"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	writeBaseline("ci-master", `{"storage_compat_hash":"sha256-deadbeef","created_at":"2026-01-01T00:00:00Z"}`)
	writeBaseline("dev-empty-hash", `{"storage_compat_hash":"   "}`)
	writeBaseline("dev-no-hash", `{"created_at":"2026-01-01T00:00:00Z"}`)
	// Corrupt / partial / non-object JSON must be skipped fail-safe.
	writeBaseline("corrupt-truncated", `{"storage_compat_hash":`)
	writeBaseline("corrupt-array", `["not","an","object"]`)
	writeBaseline("corrupt-empty", ``)
	// Hidden dir must be skipped.
	writeBaseline(".staging", `{"storage_compat_hash":"staging"}`)
	// Directory without baseline.json must be skipped.
	if err := os.MkdirAll(filepath.Join(baseDir, "incomplete"), 0o700); err != nil {
		t.Fatal(err)
	}
	// Symlinked baseline dir must work (used for atomic baseline swaps).
	realTarget := filepath.Join(t.TempDir(), "ci-canary-v2")
	if err := os.MkdirAll(realTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(realTarget, "baseline.json"), []byte(`{"storage_compat_hash":"v2hash"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realTarget, filepath.Join(baseDir, "ci-canary")); err != nil {
		t.Fatal(err)
	}

	got := DiscoverBaselines(baseDir)
	want := []WarmBaseline{
		{Name: "ci-canary", StorageCompatHash: "v2hash"},
		{Name: "ci-master", StorageCompatHash: "sha256-deadbeef"},
		{Name: "dev-empty-hash", StorageCompatHash: ""},
		{Name: "dev-no-hash", StorageCompatHash: ""},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("DiscoverBaselines = %+v, want %+v", got, want)
	}

	if got[1].LabelValue() != "sha256-deadbeef" {
		t.Fatalf("ci-master LabelValue = %q, want sha256-deadbeef", got[1].LabelValue())
	}
	if got[2].LabelValue() != BaselinePresentValue || got[3].LabelValue() != BaselinePresentValue {
		t.Fatalf("empty/missing hash must default to %q, got %q and %q", BaselinePresentValue, got[2].LabelValue(), got[3].LabelValue())
	}
}

func TestDefaultBaselinesDirsAndPriority(t *testing.T) {
	homeDir := t.TempDir()
	vmhostCache := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("VMHOST_CACHE", vmhostCache)

	homeBase := filepath.Join(homeDir, ".cache", "homelab-sandbox", "baselines", "ci-master")
	vmhostBase := filepath.Join(vmhostCache, "baselines", "ci-master")
	homeOnly := filepath.Join(homeDir, ".cache", "homelab-sandbox", "baselines", "staging")
	for _, d := range []string{homeBase, vmhostBase, homeOnly} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(homeBase, "baseline.json"), []byte(`{"storage_compat_hash":"from-home"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vmhostBase, "baseline.json"), []byte(`{"storage_compat_hash":"from-vmhost"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(homeOnly, "baseline.json"), []byte(`{"storage_compat_hash":"staging-h"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	dirs := DefaultBaselinesDirs()
	if len(dirs) != 2 || dirs[0] != filepath.Join(vmhostCache, "baselines") || dirs[1] != filepath.Join(homeDir, ".cache", "homelab-sandbox", "baselines") {
		t.Fatalf("DefaultBaselinesDirs = %v", dirs)
	}

	got := DiscoverBaselinesFromDirs(dirs...)
	want := []WarmBaseline{
		{Name: "ci-master", StorageCompatHash: "from-vmhost"},
		{Name: "staging", StorageCompatHash: "staging-h"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("DiscoverBaselinesFromDirs = %+v, want %+v", got, want)
	}
}

func TestSamplerRefreshesPacksAndBaselinesWithoutRestart(t *testing.T) {
	packDir := t.TempDir()
	baseDir := t.TempDir()
	src := &fakeSource{
		now:  10e9,
		mem:  [2]uint64{16 * GiB, 32 * GiB},
		disk: map[string][2]uint64{"/state": {200 * GiB, 100 * GiB}},
	}
	sampler := &Sampler{
		Source:          src,
		Env:             src.env(8),
		PackDir:         packDir,
		ConfiguredPacks: map[string]string{"agent.smolmachine": "/packs/agent.smolmachine"},
		BaselinesDir:    baseDir,
	}

	snap1, err := sampler.Snapshot("/state")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(snap1.Packs, []string{"agent.smolmachine"}) {
		t.Fatalf("snap1.Packs = %v, want [agent.smolmachine]", snap1.Packs)
	}
	if len(snap1.Baselines) != 0 {
		t.Fatalf("snap1.Baselines = %+v, want empty", snap1.Baselines)
	}

	// Add a new pack file and warm baseline on disk; next Snapshot picks them up.
	if err := os.WriteFile(filepath.Join(packDir, "homelab.smolmachine"), []byte("pack"), 0o600); err != nil {
		t.Fatal(err)
	}
	ciDir := filepath.Join(baseDir, "ci-master")
	if err := os.MkdirAll(ciDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ciDir, "baseline.json"), []byte(`{"storage_compat_hash":"hash-v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	src.now = 20e9
	snap2, err := sampler.Snapshot("/state")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(snap2.Packs, []string{"agent.smolmachine", "homelab.smolmachine"}) {
		t.Fatalf("snap2.Packs = %v, want [agent.smolmachine homelab.smolmachine]", snap2.Packs)
	}
	if !slices.Equal(snap2.Baselines, []WarmBaseline{{Name: "ci-master", StorageCompatHash: "hash-v1"}}) {
		t.Fatalf("snap2.Baselines = %+v", snap2.Baselines)
	}

	// DisableBaselines suppresses baseline discovery even when BaselinesDir is set.
	sampler.DisableBaselines = true
	src.now = 30e9
	snap3, err := sampler.Snapshot("/state")
	if err != nil {
		t.Fatal(err)
	}
	if len(snap3.Baselines) != 0 {
		t.Fatalf("snap3.Baselines with DisableBaselines = %+v, want empty", snap3.Baselines)
	}
}

func TestDiscoverBaselinesParsesOSLayerHashAndLegacyInputsHashFallback(t *testing.T) {
	baseDir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		d := filepath.Join(baseDir, name)
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "baseline.json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("ci-base", `{"os_layer_hash":"0123456789abcdef","inputs_hash":"vm-0123456789abcdef","storage_compat_hash":"fedcba9876543210"}`)
	write("ci-legacy", `{"inputs_hash":"vm-aabbccddeeff0011","storage_compat_hash":"1122334455667788"}`)

	got := DiscoverBaselines(baseDir)
	want := []WarmBaseline{
		{Name: "ci-base", OSLayerHash: "0123456789abcdef", StorageCompatHash: "fedcba9876543210"},
		{Name: "ci-legacy", OSLayerHash: "aabbccddeeff0011", StorageCompatHash: "1122334455667788"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("DiscoverBaselines = %+v, want %+v", got, want)
	}
}
