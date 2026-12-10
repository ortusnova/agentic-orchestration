package daemon_test

import (
	"encoding/json"
	"log/slog"
	"maps"
	"os"
	"sort"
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
	want := "engineering:execute_session,engineering:prepare_workspace,engineering:ship_deliverable,engineering:verify_gate"
	if got != want {
		t.Fatalf("the four engineering steps are wired:\n got %s\nwant %s", got, want)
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
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}
