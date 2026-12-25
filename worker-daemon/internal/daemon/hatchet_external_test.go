package daemon_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/fakemachine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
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
		"worker_id":     "worker-gpu-1",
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
	t.Parallel()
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
	t.Parallel()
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
	got := sortedCopy(r.Worker.Actions())
	for _, wantAction := range []string{
		"engineering:prepare_workspace",
		"engineering:execute_session",
		"engineering:verify_gate",
		"engineering:ship_deliverable",
		"content:prepare_workspace",
		"content:execute_session",
		"content:verify_gate",
		"content:ship_deliverable",
		"support:prepare_workspace",
		"support:execute_session",
		"support:verify_gate",
		"support:ship_deliverable",
		"ops-triage:prepare_workspace",
		"ops-triage:execute_session",
		"ops-triage:verify_gate",
		"ops-triage:ship_deliverable",
		"ops-repair:prepare_workspace",
		"ops-repair:execute_session",
		"ops-repair:verify_gate",
		"ops-repair:ship_deliverable",
		"interactive:sandbox-lease",
	} {
		if !slices.Contains(got, wantAction) {
			t.Fatalf("missing expected action %q in %v", wantAction, got)
		}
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
	t.Parallel()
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

// TestDefaultHatchetRuntimeWiresAllProductionCollaborators verifies that
// NewDefaultHatchetRuntime wires real production collaborators with zero
// host-local /etc/worker-daemon/github-token dependency and never leaks
// Pomerium mTLS credentials onto the inner GitHub HTTP transport.
func TestDefaultHatchetRuntimeWiresAllProductionCollaborators(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	hatchetTok := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTok, []byte("hatchet-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctrlTok := filepath.Join(dir, "control-token")
	if err := os.WriteFile(ctrlTok, []byte("control-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := parse(t, baseDoc(stateDir, map[string]any{
		"deploy_env": "prod",
		"smolvm":     map[string]any{"packs": map[string]string{"agent.smolmachine": "/packs/agent.smolmachine"}},
		"hatchet": map[string]any{
			"token_file":         hatchetTok,
			"control_token_file": ctrlTok,
			"bundles_url":        "https://control.example",
			"egress_url":         "https://egress.example:3128",
			"review_gateway_url": "https://review.example",
			"webdav_url":         "https://files.example",
		},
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

	// 1. Shared Bundles client targeting ao-control /api/v1/bundles/.
	gw, ok := r.Engineering.Workspaces.(*engineering.GitWorkspaces)
	if !ok || gw.Bundles == nil {
		t.Fatalf("expected *engineering.GitWorkspaces with non-nil Bundles, got %#v", r.Engineering.Workspaces)
	}
	cpBundles, ok := gw.Bundles.(*engineering.ControlPlaneBundles)
	if !ok || cpBundles.Client == nil || cpBundles.Client.BaseURL != "https://control.example" {
		t.Fatalf("expected *engineering.ControlPlaneBundles targeting https://control.example, got %#v", gw.Bundles)
	}

	// 2. MachineFactory wired to configured backend.
	if r.MachineFactory == nil {
		t.Fatal("expected non-nil MachineFactory")
	}

	// 3. WorkClasses, Reviewer, Diffs wired with real implementations.
	if r.Engineering.WorkClasses == nil {
		t.Fatal("expected non-nil Engineering.WorkClasses")
	}
	wc, found, err := r.Engineering.WorkClasses.ResolveWorkClass(context.Background(), "autonomous-feature")
	if err != nil || !found || wc.ID != "autonomous-feature" {
		t.Fatalf("WorkClasses.ResolveWorkClass(autonomous-feature) = (%+v, %v, %v)", wc, found, err)
	}
	reviewer, ok := r.Engineering.Reviewer.(*engineering.GatewayAdversarialReviewer)
	if !ok || reviewer.BaseURL != "https://review.example" || reviewer.TokenFile != ctrlTok {
		t.Fatalf("unexpected Reviewer: %#v", r.Engineering.Reviewer)
	}
	if r.Engineering.Diffs == nil {
		t.Fatal("expected non-nil Engineering.Diffs")
	}

	// 4. Egress-routed SCM and neutral REST CIGate (zero host github-token, zero Pomerium TLS on inner GitHub client).
	scm, ok := r.Engineering.SCM.(*engineering.GitHubSCM)
	if !ok {
		t.Fatalf("unexpected SCM type: %T", r.Engineering.SCM)
	}
	if !scm.EgressRouted || scm.TokenFile != "" || scm.EgressProxyURL != "https://egress.example:3128" {
		t.Fatalf("expected egress-routed GitHubSCM with empty TokenFile, got %+v", scm)
	}
	if scm.WorkspaceRoot != filepath.Join(stateDir, "workspaces") {
		t.Fatalf("SCM WorkspaceRoot = %q, want %q", scm.WorkspaceRoot, filepath.Join(stateDir, "workspaces"))
	}
	if tr, ok := scm.HTTP.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil {
		t.Fatalf("GitHubSCM inner HTTP transport must not carry Pomerium TLSClientConfig: %+v", tr.TLSClientConfig)
	}
	gate, ok := r.Engineering.Gates.(*engineering.CIGate)
	if !ok || gate.SCM != scm {
		t.Fatalf("expected *engineering.CIGate wired to egress-routed SCM, got %#v", r.Engineering.Gates)
	}

	// 5. Shared cross-worker HTTPCheckpointStore (not host-local DirCheckpointStore).
	httpCkpt, ok := r.Checkpoints.(*workspace.HTTPCheckpointStore)
	if !ok || httpCkpt.Client == nil || httpCkpt.Client.BaseURL != "https://control.example" {
		t.Fatalf("expected *workspace.HTTPCheckpointStore targeting https://control.example, got %T", r.Checkpoints)
	}

	// 6. Real interactive LeaseManager collaborators (Leaser, Broker, Callbacks) and files:// WebDAVProvider.
	if r.Interactive == nil {
		t.Fatal("expected non-nil Interactive LeaseManager")
	}
	if _, ok := r.Interactive.Leaser().(*interactive.BackendSandboxLeaser); !ok {
		t.Fatalf("expected *interactive.BackendSandboxLeaser, got %T", r.Interactive.Leaser())
	}
	if _, ok := r.Interactive.Broker().(*interactive.ACPBrokerStarter); !ok {
		t.Fatalf("expected *interactive.ACPBrokerStarter, got %T", r.Interactive.Broker())
	}
	if _, ok := r.Interactive.Callbacks().(*interactive.ControlPlaneCallbacks); !ok {
		t.Fatalf("expected *interactive.ControlPlaneCallbacks, got %T", r.Interactive.Callbacks())
	}
	wsReg := r.Interactive.Workspaces()
	if wsReg == nil {
		t.Fatal("expected non-nil interactive workspace registry")
	}
	if err := wsReg.Validate(workspace.Binding{
		URI:   "files://team-space/docs",
		Mode:  workspace.ModeReadWrite,
		Token: secret.New("webdav-tok-1234"),
	}); err != nil {
		t.Fatalf("expected files:// WebDAVProvider registered alongside git:// and scratch://, got error: %v", err)
	}
}

func TestDefaultHatchetRuntimeMachineFactoryAndInvalidOverlayFailClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	hatchetTok := filepath.Join(dir, "hatchet-token")
	if err := os.WriteFile(hatchetTok, []byte("hatchet-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeBackend := &fakemachine.Backend{Dir: t.TempDir()}

	cfg := parse(t, map[string]any{
		"worker_id":     "worker-test",
		"control_plane": map[string]any{"url": "http://127.0.0.1:1"},
		"run_slots":     1,
		"reserve":       map[string]any{"mem_gib": 1},
		"floor":         map[string]any{"disk_gib": 1},
		"state_dir":     dir,
		"deploy_env":    "dev",
		"smolvm":        map[string]any{"packs": map[string]string{"agent.smolmachine": "/packs/agent.smolmachine"}},
		"hatchet":       map[string]any{"token_file": hatchetTok},
	})
	r, err := daemon.NewDefaultHatchetRuntimeWithBackend(cfg, fakeBackend, nil, quiet())
	if err != nil {
		t.Fatalf("NewDefaultHatchetRuntimeWithBackend: %v", err)
	}
	m, cleanup, err := r.MachineFactory(
		context.Background(),
		deliverable.WorkstreamContext{WorkstreamID: "ws-1", RunID: "run-1"},
		engineering.StorySpec{StoryID: "ONS-42", Repository: "acme/app", Branch: "feat/test"},
		deliverable.Workspace{RootDir: t.TempDir()},
	)
	if err != nil {
		t.Fatalf("MachineFactory: %v", err)
	}
	if m == nil || m.Name() == "" {
		t.Fatalf("expected live machine from MachineFactory, got %#v", m)
	}
	cleanup()

	// Invalid workclass_overlay must fail closed during runtime construction.
	badOverlay := filepath.Join(dir, "bad-workclasses.json")
	if err := os.WriteFile(badOverlay, []byte(`{"version":"v1","unknown_field":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.Hatchet.WorkClassOverlay = badOverlay
	if _, err := daemon.NewDefaultHatchetRuntimeWithBackend(cfg, fakeBackend, nil, quiet()); err == nil {
		t.Fatal("expected invalid workclass_overlay to fail closed")
	}
}

func TestHatchetRuntimeWiresACPGatewayExecutor(t *testing.T) {
	t.Parallel()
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
