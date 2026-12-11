package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
)

// Scenario: Version. An operator runs `worker-daemon version`; it
// prints the daemon's version and protocol 1.
func TestVersion(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"version"}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	got := out.String()
	if !strings.Contains(got, "worker-daemon "+version+"\n") {
		t.Errorf("output %q does not carry the version %q", got, version)
	}
	if !strings.Contains(got, "worker API protocol 1\n") {
		t.Errorf("output %q does not name protocol 1", got)
	}
}

// TestLoadConfigEnablesHatchetFromTheHostsToken checks that an operator's
// configuration with no Hatchet block keeps Sortie polling alone, and that a
// host-prepared token file enables the worker without a configuration change.
func TestLoadConfigEnablesHatchetFromTheHostsToken(t *testing.T) {
	old := daemon.HatchetTokenFilePath()
	t.Cleanup(func() { daemon.SetHatchetTokenFile(old) })
	daemon.SetHatchetTokenFile(filepath.Join(t.TempDir(), "absent"))

	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	doc := `{"worker_id":"taichi","deploy_env":"prod","control_plane":{"url":"https://pomerium.example"},
		"reserve":{"mem_gib":16},"floor":{"disk_gib":50},"state_dir":"` + dir + `"}`
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Hatchet != nil {
		t.Fatalf("a host with no Hatchet token leaves Hatchet unset: %+v", cfg.Hatchet)
	}

	token := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(token, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	daemon.SetHatchetTokenFile(token)
	cfg, err = loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Hatchet == nil || cfg.Hatchet.TokenFile != token {
		t.Fatalf("a prepared token enables the worker with that file: %+v", cfg.Hatchet)
	}
}

func TestCheckConfig(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	_ = os.WriteFile(good, []byte(`{"worker_id":"taichi","control_plane":{"url":"http://127.0.0.1:7690"},
		"reserve":{"mem_gib":16},"floor":{"disk_gib":50},"state_dir":"`+dir+`"}`), 0o600)
	var out, errOut bytes.Buffer
	if code := run([]string{"check", "-config", good}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte(`{"worker_id":"taichi","control_plane":{"url":"http://127.0.0.1:7690"},"state_dir":"/x"}`), 0o600)
	errOut.Reset()
	if code := run([]string{"check", "-config", bad}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "reserve.mem_gib") {
		t.Errorf("exit %d, %q; want 1 naming reserve.mem_gib", code, errOut.String())
	}
}

func TestBuildBackendSelectsSmolvmByDefaultAndK8sSandboxOnOptIn(t *testing.T) {
	dir := t.TempDir()
	// Default (unset backend) produces *machine.Smolvm unchanged.
	defCfg, err := config.Parse([]byte(`{"worker_id":"taichi","control_plane":{"url":"http://127.0.0.1:7690"},
		"reserve":{"mem_gib":16},"floor":{"disk_gib":50},"state_dir":"` + dir + `"}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := buildBackend(defCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	smol, ok := b.(*machine.Smolvm)
	if !ok || b.Name() != "smolvm" {
		t.Fatalf("default buildBackend = %T (%q), want *machine.Smolvm", b, b.Name())
	}
	if smol.Cgroup == nil || smol.Cgroup.Slice != defCfg.CgroupSettings().Slice {
		t.Fatalf("default smolvm Cgroup = %+v, want slice %q", smol.Cgroup, defCfg.CgroupSettings().Slice)
	}

	// Opt-in k8s-sandbox builds *k8ssandbox.Backend.
	k8sCfg, err := config.Parse([]byte(`{"worker_id":"k8s-w1","backend":"k8s-sandbox",
		"k8s_sandbox":{"api_server":"https://127.0.0.1:6443","namespace":"sandboxes","image":"ghcr.io/ortusnova/agent:v1"},
		"control_plane":{"url":"https://cp.example"},"reserve":{"mem_gib":4},"floor":{"disk_gib":10},"state_dir":"` + dir + `"}`))
	if err != nil {
		t.Fatal(err)
	}
	kb, err := buildBackend(k8sCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := kb.(*k8ssandbox.Backend); !ok || kb.Name() != "k8s-sandbox" {
		t.Fatalf("k8s-sandbox buildBackend = %T (%q), want *k8ssandbox.Backend", kb, kb.Name())
	}
}

func TestLoadConfigAndCheckInClusterK8sSandbox(t *testing.T) {
	old := daemon.HatchetTokenFilePath()
	t.Cleanup(func() { daemon.SetHatchetTokenFile(old) })
	daemon.SetHatchetTokenFile(filepath.Join(t.TempDir(), "absent"))

	roDir := filepath.Join(t.TempDir(), "etc")
	if err := os.MkdirAll(roDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	cfgPath := filepath.Join(roDir, "config.json")
	doc := `{"worker_id":"k8s-incluster-0","deploy_env":"prod","backend":"k8s-sandbox",` +
		`"control_plane":{"url":"http://sortie.agent-factory.svc.cluster.local:7690"},` +
		`"k8s_sandbox":{"template":"agent-gvisor","warm_pool":"agent-gvisor-warm","sandbox_register_url":"http://agent-factory-acp-gateway.agent-factory.svc.cluster.local:8080/v1/sandbox/register"},` +
		`"reserve":{"mem_gib":1},"floor":{"disk_gib":1},"state_dir":"` + stateDir + `"}`
	if err := os.WriteFile(cfgPath, []byte(doc), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })

	t.Setenv(config.EnvPodIP, "10.244.2.15")
	t.Setenv(config.EnvCapabilityNested, "false")

	cfg, err := loadConfig(cfgPath)
	if err != nil {
		t.Fatalf("loadConfig() = %v", err)
	}
	if !cfg.IsInClusterK8sSandbox() {
		t.Fatal("IsInClusterK8sSandbox() = false, want true")
	}
	if err := cfg.ValidateZeroHostCredentials(); err != nil {
		t.Fatalf("ValidateZeroHostCredentials() = %v", err)
	}
	if got := cfg.K8sSandboxSettings().ForwarderHost; got != "10.244.2.15" {
		t.Errorf("forwarder_host = %q, want 10.244.2.15", got)
	}
	if cfg.Smolvm.Nested == nil || *cfg.Smolvm.Nested {
		t.Errorf("Smolvm.Nested = %v, want false", cfg.Smolvm.Nested)
	}

	var out, errOut bytes.Buffer
	if code := run([]string{"check", "-config", cfgPath}, &out, &errOut); code != 0 {
		t.Fatalf("check exit %d: %s", code, errOut.String())
	}

	// CAPABILITY_NESTED=true must fail closed in `worker-daemon check`.
	t.Setenv(config.EnvCapabilityNested, "true")
	errOut.Reset()
	if code := run([]string{"check", "-config", cfgPath}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "CAPABILITY_NESTED") {
		t.Fatalf("check with CAPABILITY_NESTED=true: exit %d, stderr %q; want 1 naming CAPABILITY_NESTED", code, errOut.String())
	}
}
