package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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
// configuration with no Hatchet block leaves Hatchet unset when absent, and
// that a host-prepared token file enables the worker without a config change.
func TestLoadConfigEnablesHatchetFromTheHostsToken(t *testing.T) {
	old := daemon.HatchetTokenFilePath()
	t.Cleanup(func() { daemon.SetHatchetTokenFile(old) })
	daemon.SetHatchetTokenFile(filepath.Join(t.TempDir(), "absent"))

	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	doc := `{"worker_id":"worker-gpu-1","deploy_env":"prod","control_plane":{"url":"https://pomerium.example"},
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
	_ = os.WriteFile(good, []byte(`{"worker_id":"worker-gpu-1","control_plane":{"url":"http://127.0.0.1:7690"},
		"reserve":{"mem_gib":16},"floor":{"disk_gib":50},"state_dir":"`+dir+`"}`), 0o600)
	var out, errOut bytes.Buffer
	if code := run([]string{"check", "-config", good}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte(`{"worker_id":"worker-gpu-1","control_plane":{"url":"http://127.0.0.1:7690"},"state_dir":"/x"}`), 0o600)
	errOut.Reset()
	if code := run([]string{"check", "-config", bad}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "reserve.mem_gib") {
		t.Errorf("exit %d, %q; want 1 naming reserve.mem_gib", code, errOut.String())
	}
}

func TestBuildBackendSelectsSmolvmByDefaultAndK8sSandboxOnOptIn(t *testing.T) {
	dir := t.TempDir()
	// Default (unset backend) produces *machine.Smolvm unchanged.
	defCfg, err := config.Parse([]byte(`{"worker_id":"worker-gpu-1","control_plane":{"url":"http://127.0.0.1:7690"},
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
		`"control_plane":{"url":"http://ao-control.ao-dev.svc.cluster.local:8793"},` +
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

// TestStewardCLICompatibilityAndRoleFiltering verifies that the unified
// worker-daemon binary supports standalone steward mode (flags, STEWARD_* env
// vars, JSON check output, and role filtering) as well as unified -config +
// steward validation.
func TestStewardCLICompatibilityAndRoleFiltering(t *testing.T) {
	var stdout, stderr bytes.Buffer

	dir := t.TempDir()
	rsPath := filepath.Join(dir, "release-steward.json")
	if err := os.WriteFile(rsPath, []byte(`{"deploy_env":"prod","target_environment":"metal-prod","fleet":{"repository":"acme/fleet"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wcPath := filepath.Join(dir, "workclasses.json")
	if err := os.WriteFile(wcPath, []byte(`{"version":"v1","protected_paths":["deploy/locked/**"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	wfPath := filepath.Join(dir, "steward-workflows.yaml")
	wfYAML := `version: v1
deploy_env: prod
worker_id: worker-steward-cli-test
dry_run: true
workflows:
  ops-triage:
    enabled: true
  ops-repair:
    enabled: true
  release-steward:
    enabled: true
  spec-steward:
    enabled: true
  planner-steward:
    enabled: true
`
	if err := os.WriteFile(wfPath, []byte(wfYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	// Explicit steward flags via worker-daemon check emit the exact JSON summary.
	stdout.Reset()
	stderr.Reset()
	code := run([]string{"check", "-workflows", wfPath, "-release-steward", rsPath, "-workclasses", wcPath, "-dry-run", "-register-workflows"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("check exit = %d, stderr=%s", code, stderr.String())
	}

	var parsed struct {
		Status         string   `json:"status"`
		DeployEnv      string   `json:"deploy_env"`
		WorkerID       string   `json:"worker_id"`
		DryRun         bool     `json:"dry_run"`
		Workflows      []string `json:"workflows"`
		Actions        []string `json:"actions"`
		ProtectedPaths []string `json:"protected_paths"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("decode check output: %v\nraw: %s", err, stdout.String())
	}
	if parsed.Status != "ok" || parsed.DeployEnv != "prod" || parsed.WorkerID != "worker-steward-cli-test" || !parsed.DryRun {
		t.Fatalf("unexpected check summary: %+v", parsed)
	}
	for _, wf := range []string{"ops-triage", "ops-repair", "release-steward", "spec-steward", "planner-steward"} {
		if !slices.Contains(parsed.Workflows, wf) {
			t.Fatalf("missing workflow %q in %v", wf, parsed.Workflows)
		}
	}
	if !slices.Contains(parsed.ProtectedPaths, "deploy/locked/**") {
		t.Fatalf("missing protected path from workclasses.json: %v", parsed.ProtectedPaths)
	}

	// Role filtering via -steward-roles restricts registered steward workflows.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check", "-workflows", wfPath, "-release-steward", rsPath, "-steward-roles", "ops-triage,release-steward"}, &stdout, &stderr); code != 0 {
		t.Fatalf("filtered check exit = %d, stderr=%s", code, stderr.String())
	}
	parsed = struct {
		Status         string   `json:"status"`
		DeployEnv      string   `json:"deploy_env"`
		WorkerID       string   `json:"worker_id"`
		DryRun         bool     `json:"dry_run"`
		Workflows      []string `json:"workflows"`
		Actions        []string `json:"actions"`
		ProtectedPaths []string `json:"protected_paths"`
	}{}
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		t.Fatalf("decode filtered check output: %v", err)
	}
	if !slices.Equal(parsed.Workflows, []string{"ops-triage", "release-steward"}) {
		t.Fatalf("filtered workflows = %v, want [ops-triage release-steward]", parsed.Workflows)
	}

	// STEWARD_* environment variables activate steward mode cleanly without flags.
	t.Setenv("STEWARD_WORKFLOWS_FILE", wfPath)
	t.Setenv("STEWARD_RELEASE_CONFIG_FILE", rsPath)
	t.Setenv("STEWARD_WORKCLASSES_FILE", wcPath)
	t.Setenv("STEWARD_DRY_RUN", "true")
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check"}, &stdout, &stderr); code != 0 {
		t.Fatalf("env check exit = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"worker_id": "worker-steward-cli-test"`) {
		t.Fatalf("env check missing worker_id in output: %s", stdout.String())
	}

	// Unified -config + -workflows check validates both daemon config and steward workflows.
	cfgPath := filepath.Join(dir, "config.json")
	tokPath := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(tokPath, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgDoc := `{"worker_id":"worker-1","deploy_env":"prod","control_plane":{"url":"https://cp.example"},` +
		`"hatchet":{"token_file":"` + tokPath + `"},` +
		`"reserve":{"mem_gib":4},"floor":{"disk_gib":10},"state_dir":"` + dir + `"}`
	if err := os.WriteFile(cfgPath, []byte(cfgDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check", "-config", cfgPath, "-workflows", wfPath, "-release-steward", rsPath, "-workclasses", wcPath, "-dry-run"}, &stdout, &stderr); code != 0 {
		t.Fatalf("unified check exit = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), cfgPath+": ok") {
		t.Fatalf("unexpected unified check stdout: %q", stdout.String())
	}

	// Missing workflows file fails cleanly with non-zero exit code.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check", "-workflows", filepath.Join(dir, "does-not-exist.yaml")}, &stdout, &stderr); code == 0 {
		t.Fatal("expected non-zero exit for missing workflows file")
	}
}

func TestRunConfigureSubcommand(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "worker.json")
	var stdout, stderr bytes.Buffer

	// 1. Dry-run prints validated JSON without creating worker.json.
	code := run([]string{
		"configure",
		"-config", cfgPath,
		"-worker-id", "worker-cli-test",
		"-deploy-env", "prod",
		"-state-root", dir,
		"-control-plane-url", "https://cp.example.invalid:31443",
		"-hatchet-tenant-id", "11111111-2222-3333-4444-555555555555",
		"-dry-run",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("configure -dry-run exit = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"identity_header": "X-AO-Worker-Identity"`) {
		t.Fatalf("dry-run stdout missing canonical identity_header: %s", stdout.String())
	}
	if _, err := os.Stat(cfgPath); !os.IsNotExist(err) {
		t.Fatalf("expected dry-run not to write %s", cfgPath)
	}

	// 2. Real configure writes worker.json that passes `worker-daemon check -config`.
	stdout.Reset()
	stderr.Reset()
	code = run([]string{
		"configure",
		"-config", cfgPath,
		"-worker-id", "worker-cli-test",
		"-deploy-env", "prod",
		"-state-root", dir,
		"-control-plane-url", "https://cp.example.invalid:31443",
		"-hatchet-tenant-id", "11111111-2222-3333-4444-555555555555",
		"-run-slots", "2",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("configure exit = %d, stderr=%s", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"check", "-config", cfgPath}, &stdout, &stderr); code != 0 {
		t.Fatalf("check after configure exit = %d, stderr=%s", code, stderr.String())
	}

	// 3. -render-systemd prints the canonical user service unit.
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"configure", "-render-systemd", "-deploy-env", "prod", "-state-root", dir}, &stdout, &stderr); code != 0 {
		t.Fatalf("configure -render-systemd exit = %d, stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ExecStart="+filepath.Join(dir, "bin", "worker-daemon")+" run -config "+cfgPath) {
		t.Fatalf("unexpected systemd unit:\n%s", stdout.String())
	}
}
