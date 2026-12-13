package daemon_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
)

// The daemon's optional Hatchet mode is checked here, against the package's
// exported surface, as an operator command uses it.

func parse(t *testing.T, doc map[string]any) config.Config {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func quiet() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// baseDoc is a worker's configuration without a Hatchet block.
func baseDoc(stateDir string, extra map[string]any) map[string]any {
	doc := map[string]any{
		"worker_id":     "taichi",
		"control_plane": map[string]any{"url": "http://127.0.0.1:1"},
		"run_slots":     1,
		"reserve":       map[string]any{"mem_gib": 1},
		"floor":         map[string]any{"disk_gib": 1},
		"state_dir":     stateDir,
	}
	maps.Copy(doc, extra)
	return doc
}

// TestRuntimeWithoutHatchetIsNil checks that a configuration with no
// Hatchet block builds no runtime and no worker, so Sortie polling is all
// the daemon runs.
func TestRuntimeWithoutHatchetIsNil(t *testing.T) {
	cfg := parse(t, baseDoc(t.TempDir(), nil))
	r, err := daemon.NewHatchetRuntime(cfg, daemon.EngineeringOptions{}, nil, quiet())
	if r != nil || err != nil {
		t.Fatalf("a daemon with no Hatchet builds no runtime: %v %v", r, err)
	}
	r, err = daemon.NewDefaultHatchetRuntime(cfg, nil, quiet())
	if r != nil || err != nil {
		t.Fatalf("the default runtime is nil without Hatchet: %v %v", r, err)
	}
}

// TestRuntimeWiresEngineeringSteps checks that a Hatchet-configured daemon
// binds the engineering adapter's four steps.
func TestRuntimeWiresEngineeringSteps(t *testing.T) {
	dir := t.TempDir()
	token := dir + "/hatchet-token"
	if err := os.WriteFile(token, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := parse(t, baseDoc(dir, map[string]any{
		"deploy_env": "dev",
		"hatchet":    map[string]any{"token_file": token},
	}))
	r, err := daemon.NewHatchetRuntime(cfg, daemon.EngineeringOptions{}, nil, quiet())
	if err != nil {
		t.Fatal(err)
	}
	if r == nil || r.Worker == nil {
		t.Fatal("a Hatchet-configured daemon builds the worker")
	}
	got := strings.Join(sortedCopy(r.Worker.Actions()), ",")
	want := "engineering:execute_session,engineering:prepare_workspace,engineering:ship_deliverable,engineering:verify_gate,interactive:sandbox-lease"
	if got != want {
		t.Fatalf("the four engineering steps plus interactive:sandbox-lease are wired:\n got %s\nwant %s", got, want)
	}
	if r.Worker.Labels().DeployEnv != "dev" {
		t.Fatalf("the worker advertises its deploy_env: %+v", r.Worker.Labels())
	}
	if r.Engineering == nil || r.Deliverables == nil {
		t.Fatal("the runtime holds the deliverable registry and the engineering adapter")
	}
	if _, err := r.Deliverables.Get(engineering.Kind); err != nil {
		t.Fatalf("the engineering adapter is registered: %v", err)
	}
}

// TestHatchetConfiguredFollowsTheHostsToken checks that a host prepared a
// Hatchet token enables the worker, and one that is not leaves Sortie
// polling alone with the configuration untouched.
func TestHatchetConfiguredFollowsTheHostsToken(t *testing.T) {
	cfg := parse(t, baseDoc(t.TempDir(), map[string]any{"deploy_env": "prod"}))
	old := daemon.HatchetTokenFilePath()
	t.Cleanup(func() { daemon.SetHatchetTokenFile(old) })

	daemon.SetHatchetTokenFile(t.TempDir() + "/absent")
	if got := daemon.HatchetConfigured(cfg, os.Stat); got.Hatchet != nil {
		t.Fatal("a host with no Hatchet token keeps Hatchet unset")
	}
	path := t.TempDir() + "/hatchet-token"
	if err := os.WriteFile(path, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	daemon.SetHatchetTokenFile(path)
	got := daemon.HatchetConfigured(cfg, os.Stat)
	if got.Hatchet == nil || got.Hatchet.TokenFile != daemon.HatchetTokenFilePath() {
		t.Fatalf("a prepared host enables Hatchet with the default token file: %+v", got.Hatchet)
	}
	// A deployment that names its own Hatchet block keeps it.
	named := parse(t, baseDoc(t.TempDir(), map[string]any{
		"deploy_env": "prod",
		"hatchet":    map[string]any{"token_file": path, "sticky": true},
	}))
	if keep := daemon.HatchetConfigured(named, os.Stat); keep.Hatchet == nil || !keep.Hatchet.Sticky {
		t.Fatalf("an explicit Hatchet block is kept: %+v", keep.Hatchet)
	}
	// A directory at HatchetTokenFilePath does not enable Hatchet.
	dirToken := t.TempDir()
	daemon.SetHatchetTokenFile(dirToken)
	if got := daemon.HatchetConfigured(cfg, os.Stat); got.Hatchet != nil {
		t.Fatalf("a directory must not enable Hatchet: %+v", got.Hatchet)
	}
}

// TestDefaultHatchetRuntimeDoesNotCopyGitHubTokenOrReusePomeriumMTLS verifies
// that NewDefaultHatchetRuntime uses the host GitHub token path directly
// (without copying secrets into StateDir) and gives GitHubSCM a clean
// system-CA HTTP client without Pomerium's mTLS certificates or RootCAs.
func TestDefaultHatchetRuntimeDoesNotCopyGitHubTokenOrReusePomeriumMTLS(t *testing.T) {
	dir := t.TempDir()
	hatchetTok := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTok, []byte("hatchet-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hostGHTokDir := t.TempDir()
	hostGHTok := filepath.Join(hostGHTokDir, "github-token")
	if err := os.WriteFile(hostGHTok, []byte("ghp_HostOnlySecret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldGH := daemon.GitHubTokenFilePath()
	t.Cleanup(func() { daemon.SetGitHubTokenFile(oldGH) })
	daemon.SetGitHubTokenFile(hostGHTok)

	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := parse(t, baseDoc(stateDir, map[string]any{
		"deploy_env": "prod",
		"hatchet":    map[string]any{"token_file": hatchetTok},
	}))
	pomeriumTLS := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		ServerName:   "pomerium.internal",
		RootCAs:      x509.NewCertPool(),
		Certificates: []tls.Certificate{{Certificate: [][]byte{{1}}}},
	}
	r, err := daemon.NewDefaultHatchetRuntime(cfg, pomeriumTLS, quiet())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "github-token")); !os.IsNotExist(err) {
		t.Fatalf("StateDir must not store a copy of github-token, stat err=%v", err)
	}
	scm, ok := r.Engineering.SCM.(*engineering.GitHubSCM)
	if !ok {
		t.Fatalf("unexpected SCM type: %T", r.Engineering.SCM)
	}
	if scm.TokenFile != hostGHTok {
		t.Fatalf("SCM TokenFile = %q, want %q", scm.TokenFile, hostGHTok)
	}
	if scm.WorkspaceRoot != filepath.Join(stateDir, "workspaces") {
		t.Fatalf("SCM WorkspaceRoot = %q, want %q", scm.WorkspaceRoot, filepath.Join(stateDir, "workspaces"))
	}
	if tr, ok := scm.HTTP.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil {
		t.Fatalf("GitHubSCM HTTP client must not carry Pomerium TLSClientConfig: %+v", tr.TLSClientConfig)
	}
}

func TestHatchetRuntimeWiresACPGatewayExecutor(t *testing.T) {
	dir := t.TempDir()
	hatTok := filepath.Join(dir, "hatchet-tok")
	gwTok := filepath.Join(dir, "gw-tok")
	for _, p := range []string{hatTok, gwTok} {
		if err := os.WriteFile(p, []byte("secret\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := parse(t, baseDoc(dir, map[string]any{
		"deploy_env": "prod",
		"backend":    config.BackendK8sSandbox,
		"k8s_sandbox": map[string]any{
			"forwarder_host":       "10.244.0.9",
			"sandbox_register_url": "http://agent-factory-acp-gateway.homelab.svc:7692",
		},
		"hatchet": map[string]any{
			"token_file": hatTok,
			"acp_gateway": map[string]any{
				"url":              "http://agent-factory-acp-gateway.homelab.svc:7692",
				"token_file":       gwTok,
				"policy":           "build",
				"fallback_command": []string{"agent-acp", "--model", "build"},
			},
		},
	}))
	r, err := daemon.NewHatchetRuntime(cfg, daemon.EngineeringOptions{}, nil, quiet())
	if err != nil {
		t.Fatal(err)
	}
	exec, ok := r.Engineering.Sessions.(*engineering.ACPGatewayExecutor)
	if !ok {
		t.Fatalf("Sessions type = %T, want *engineering.ACPGatewayExecutor", r.Engineering.Sessions)
	}
	if exec.GatewayURL != "http://agent-factory-acp-gateway.homelab.svc:7692" ||
		exec.SandboxMode != "http" ||
		exec.SandboxURL != "http://agent-factory-acp-gateway.homelab.svc:7692" ||
		exec.AdvertiseHost != "10.244.0.9" ||
		exec.Policy != "build" ||
		len(exec.FallbackCommand) != 3 {
		t.Fatalf("unexpected wired ACPGatewayExecutor: %+v", exec)
	}
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	slices.Sort(out)
	return out
}
