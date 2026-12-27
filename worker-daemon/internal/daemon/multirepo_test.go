package daemon_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fakecp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func runMultiRepoGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	full := append([]string{"-c", "maintenance.auto=0", "-c", "gc.auto=0", "-C", dir}, args...)
	cmd := exec.Command("git", full...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

func multiRepoTestGitEnv() map[string]string {
	return map[string]string{
		"GIT_CONFIG_GLOBAL":   "/dev/null",
		"GIT_CONFIG_NOSYSTEM": "1",
		"GIT_CONFIG_COUNT":    "2",
		"GIT_CONFIG_KEY_0":    "maintenance.auto",
		"GIT_CONFIG_VALUE_0":  "0",
		"GIT_CONFIG_KEY_1":    "gc.auto",
		"GIT_CONFIG_VALUE_1":  "0",
	}
}

func seedBundleWithFiles(t *testing.T, branch string, files map[string]string) []byte {
	t.Helper()
	repo := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		runMultiRepoGit(t, repo, args...)
	}
	runGit("init", "-q", "-b", branch)
	runGit("config", "user.name", "test")
	runGit("config", "user.email", "test@example.invalid")
	for rel, content := range files {
		p := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		mode := os.FileMode(0o644)
		if strings.HasSuffix(rel, ".sh") {
			mode = 0o755
		}
		if err := os.WriteFile(p, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", "-A")
	runGit("commit", "-q", "-m", "seed "+branch)
	bundle := filepath.Join(t.TempDir(), "seed.bundle")
	runGit("bundle", "create", "-q", bundle, "HEAD", "refs/heads/"+branch)
	b, err := os.ReadFile(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func cloneBundleFiles(t *testing.T, baseSeed, resultBundle []byte, branch string) string {
	t.Helper()
	dst := t.TempDir()
	basePath := filepath.Join(t.TempDir(), "base.bundle")
	resPath := filepath.Join(t.TempDir(), "result.bundle")
	if err := os.WriteFile(basePath, baseSeed, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resPath, resultBundle, 0o600); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		runMultiRepoGit(t, dst, args...)
	}
	runGit("init", "-q")
	runGit("fetch", "-q", basePath, "+refs/*:refs/*")
	runGit("fetch", "-q", resPath, "+refs/heads/"+branch+":refs/heads/"+branch)
	runGit("checkout", "-q", branch)
	return dst
}

// execution-state-and-sandboxes#Multi-repo sandboxes seed sibling repositories
// with strict per-repo read/write enforcement, scenario:
// Sibling read-only homelab checkout seeds cleanly alongside writable estate (smolvm/fakemachine).
func TestMultiRepoSmolvmSeedingHomelabAndFleetCheck(t *testing.T) {
	t.Parallel()
	s := defaults()
	h := newHarness(t, s)

	homelabSeed := seedBundleWithFiles(t, "main", map[string]string{
		"homelab/fleet_check.sh": `#!/bin/sh
set -eu
baseline_file="$1/lib/fleet-baseline/baseline.conf"
test -f "$baseline_file"
val="$(cat "$baseline_file")"
printf 'fleet_check_ok:%s\n' "$val"
`,
		"lib/fleet-baseline/baseline.conf": "talos-v1.10-strict\n",
	})
	estateSeed := seedBundleWithFiles(t, "sortie/ONS-MULTI-SMOL", map[string]string{
		"README.md": "# estate\n",
		"tests/verify_against_homelab.sh": `#!/bin/sh
set -eu
# 1. Verify HOMELAB_DIR env binding points to the mounted sibling checkout.
test -n "${HOMELAB_DIR:-}"
test -d "$HOMELAB_DIR/lib/fleet-baseline"
# 2. Verify no raw forge tokens were injected into the guest environment.
if env | grep -E 'ghs_|github_pat_|SORTIE_CONTROL_TOKEN' >/dev/null 2>&1; then
  echo "raw forge token leaked into guest env" >&2
  exit 91
fi
# 3. Verify read-only permissions on the mounted sibling homelab tree (no write bits on any file or dir).
if [ -n "$(find "$HOMELAB_DIR" -perm /222 -print -quit)" ]; then
  echo "expected read-only sibling tree to have no write mode bits" >&2
  exit 92
fi
if [ "$(id -u)" -ne 0 ]; then
  if (echo "tamper" >> "$HOMELAB_DIR/lib/fleet-baseline/baseline.conf") 2>/dev/null; then
    echo "expected read-only sibling file to reject write" >&2
    exit 93
  fi
fi
# 4. Run real homelab.fleet_check & lib/fleet-baseline validation against mounted sibling tree.
result="$(sh "$HOMELAB_DIR/homelab/fleet_check.sh" "$HOMELAB_DIR")"
printf '%s\n' "$result" > estate-verified.txt
mkdir -p .ao
printf '{"title":"Verified estate","body":"Checked against homelab."}\n' > .ao/pr.json
git add -A
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "verify estate against homelab"
printf 'verified:%s\n' "$result"
`,
	})

	h.fake.Offer(fakecp.Job{
		ID:       "ONS-MULTI-SMOL",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{"smolvm"}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend: "smolvm",
			Image:   testImage,
			Command: "sh",
			Args:    []string{"tests/verify_against_homelab.sh"},
			Env:     multiRepoTestGitEnv(),
			Repositories: []protocol.RunRepository{
				{Repo: "example-org/estate", Ref: "sortie/ONS-MULTI-SMOL", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
				{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Mount: ".repos/homelab", Env: "HOMELAB_DIR"},
			},
		},
		Seed:       estateSeed,
		RepoSeeds:  map[string][]byte{"ortusnova/homelab": homelabSeed},
		StdioInput: []string{"run\n"},
	})

	h.waitFor("multi-repo smolvm report", 15*time.Second, func() bool {
		return len(h.reports("ONS-MULTI-SMOL", 1)) == 1
	})
	rep := h.reports("ONS-MULTI-SMOL", 1)[0]
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("report = %+v, want succeeded/deleted; stdout=%q stderr=%q",
			rep, h.fake.StdioOutput("ONS-MULTI-SMOL", 1), h.fake.StdioError("ONS-MULTI-SMOL", 1))
	}

	// Verify exported result bundle contains primary commit and excludes RO sibling .repos/homelab.
	res, ok := h.fake.Result("ONS-MULTI-SMOL", 1)
	if !ok || len(res.Bundle) == 0 {
		t.Fatalf("expected non-empty result bundle, got (%+v, %v)", res, ok)
	}
	cloned := cloneBundleFiles(t, estateSeed, res.Bundle, "sortie/ONS-MULTI-SMOL")
	got, err := os.ReadFile(filepath.Join(cloned, "estate-verified.txt"))
	if err != nil {
		t.Fatalf("missing estate-verified.txt in result bundle: %v", err)
	}
	if !strings.Contains(string(got), "fleet_check_ok:talos-v1.10-strict") {
		t.Fatalf("estate-verified.txt = %q, want fleet_check_ok:talos-v1.10-strict", string(got))
	}
	if _, err := os.Stat(filepath.Join(cloned, ".repos")); !os.IsNotExist(err) {
		t.Fatalf("exported result bundle leaked RO sibling .repos directory: err=%v", err)
	}

	// Verify machine was deleted and host job directory was cleaned up.
	ms := h.backend.Machines()
	if len(ms) != 1 || !ms[0].Deleted() {
		t.Fatalf("expected 1 deleted machine, got %d", len(ms))
	}
	h.waitFor("host job dir cleanup", 5*time.Second, func() bool {
		_, err := os.Stat(h.d.JobDir("ONS-MULTI-SMOL", 1))
		return os.IsNotExist(err)
	})
}

// execution-state-and-sandboxes#Multi-repo sandboxes seed sibling repositories
// with strict per-repo read/write enforcement, scenario:
// Sibling read-only homelab checkout seeds cleanly alongside writable estate (k8s-sandbox).
func TestMultiRepoK8sSandboxEndToEndWithFakeK8sAPI(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	t.Cleanup(fakeCP.Close)

	podRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(podRoot, "workspace"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(podRoot, "run", "worker"), 0o750); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Restore directory write perms on fake podRoot so t.TempDir() cleans up cleanly.
		_ = filepath.WalkDir(podRoot, func(p string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o750)
			}
			return nil
		})
	})

	var (
		k8sMu          sync.Mutex
		createdSandbox *k8ssandbox.Sandbox
		sandboxes      = map[string]*k8ssandbox.Sandbox{}
		deleted        bool
	)
	k8sSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer multi-k8s-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.GroupVersion,
				Resources:    []k8ssandbox.APIResource{{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"}},
			})
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes" && r.Method == http.MethodPost:
			var sb k8ssandbox.Sandbox
			if err := json.NewDecoder(r.Body).Decode(&sb); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sb.Status = k8ssandbox.SandboxStatus{
				PodName:    sb.Metadata.Name + "-pod",
				Replicas:   1,
				Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
			}
			k8sMu.Lock()
			cpSB := sb
			createdSandbox = &cpSB
			sandboxes[sb.Metadata.Name] = &cpSB
			k8sMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sb)
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes" && r.Method == http.MethodGet:
			k8sMu.Lock()
			items := make([]k8ssandbox.Sandbox, 0, len(sandboxes))
			for _, sb := range sandboxes {
				items = append(items, *sb)
			}
			k8sMu.Unlock()
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxList{Items: items})
		case strings.HasPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/")
			k8sMu.Lock()
			defer k8sMu.Unlock()
			switch r.Method {
			case http.MethodGet:
				sb, ok := sandboxes[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(sb)
			case http.MethodDelete:
				delete(sandboxes, name)
				deleted = true
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			}
		case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/sandboxes/pods/") && strings.HasSuffix(r.URL.Path, "/exec"):
			serveDaemonTestExec(w, r, podRoot)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(k8sSrv.Close)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k8sSrv.Certificate().Raw})

	state, err := os.MkdirTemp("", "wdk8smulti")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })

	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-multi",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"reserve": {"mem_gib": 4},
		"floor": {"disk_gib": 10},
		"state_dir": %q
	}`, fakeCP.URL(), state)))
	if err != nil {
		t.Fatal(err)
	}

	k8sBackend, err := k8ssandbox.New(k8ssandbox.Options{
		ClientConfig: k8ssandbox.ClientConfig{
			APIServer:   k8sSrv.URL,
			CAData:      caPEM,
			BearerToken: secret.New("multi-k8s-token"),
			Namespace:   "sandboxes",
		},
		Namespace:    "sandboxes",
		Image:        "ghcr.io/ortusnova/agent:v1",
		WorkerID:     "k8s-multi",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: k8sBackend,
		Log:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.RunWorkerAPIForTest(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	homelabSeed := seedBundleWithFiles(t, "main", map[string]string{
		"homelab/fleet_check.sh":        "#!/bin/sh\nset -eu\ncat \"$1/lib/fleet-baseline/policy.txt\"\n",
		"lib/fleet-baseline/policy.txt": "k8s-gvisor-baseline-ok\n",
	})
	estateSeed := seedBundleWithFiles(t, "sortie/ONS-MULTI-K8S", map[string]string{
		"check.sh": `#!/bin/sh
set -eu
test -n "${HOMELAB_DIR:-}"
if [ -n "$(find "$HOMELAB_DIR" -perm /222 -print -quit)" ]; then
  echo "RO sibling had write permission bits" >&2
  exit 88
fi
if [ "$(id -u)" -ne 0 ] && (echo "x" >> "$HOMELAB_DIR/lib/fleet-baseline/policy.txt") 2>/dev/null; then
  echo "RO sibling was writable" >&2
  exit 89
fi
out="$(sh "$HOMELAB_DIR/homelab/fleet_check.sh" "$HOMELAB_DIR")"
printf '%s\n' "$out" > k8s-verified.txt
mkdir -p .ao
printf '{"title":"K8s multi-repo","body":"Verified."}\n' > .ao/pr.json
git add -A
git -c user.name=agent -c user.email=agent@example.invalid commit -q -m "k8s multi-repo verification"
`,
	})

	fakeCP.Offer(fakecp.Job{
		ID:       "ONS-MULTI-K8S",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{config.BackendK8sSandbox}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/agent:v1",
			Command: "sh",
			Args:    []string{"check.sh"},
			Env:     multiRepoTestGitEnv(),
			Repositories: []protocol.RunRepository{
				{Repo: "example-org/estate", Ref: "sortie/ONS-MULTI-K8S", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
				{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Env: "HOMELAB_DIR"},
			},
		},
		Seed:       estateSeed,
		RepoSeeds:  map[string][]byte{"ortusnova/homelab": homelabSeed},
		StdioInput: []string{"go\n"},
	})

	deadline := time.Now().Add(15 * time.Second)
	var rep *protocol.Report
	for time.Now().Before(deadline) {
		for _, e := range fakeCP.Events() {
			if e.Kind == "report" && e.Job == "ONS-MULTI-K8S" {
				var r protocol.Report
				_ = json.Unmarshal(e.Body, &r)
				rep = &r
				break
			}
		}
		if rep != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if rep == nil {
		t.Fatal("timed out waiting for k8s-sandbox multi-repo report")
	}
	if rep.Outcome != protocol.OutcomeSucceeded || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("k8s-sandbox report = %+v, want succeeded/deleted; stderr=%q", rep, fakeCP.StdioError("ONS-MULTI-K8S", 1))
	}

	k8sMu.Lock()
	sb := createdSandbox
	wasDeleted := deleted
	k8sMu.Unlock()
	if sb == nil {
		t.Fatal("expected Sandbox to be created")
	}
	if err := k8ssandbox.ValidateSandboxSecurity(sb); err != nil {
		t.Fatalf("created Sandbox violated PodSecurity: restricted: %v", err)
	}
	if !wasDeleted {
		t.Fatal("expected Sandbox to be deleted on teardown")
	}
	var hasRepoMount bool
	for _, vm := range sb.Spec.PodTemplate.Spec.Containers[0].VolumeMounts {
		if vm.MountPath == "/workspace/.repos/homelab" {
			hasRepoMount = true
		}
	}
	if !hasRepoMount {
		t.Fatalf("Sandbox missing /workspace/.repos/homelab VolumeMount: %+v", sb.Spec.PodTemplate.Spec.Containers[0].VolumeMounts)
	}

	res, ok := fakeCP.Result("ONS-MULTI-K8S", 1)
	if !ok || len(res.Bundle) == 0 {
		t.Fatalf("expected result bundle, got (%+v, %v)", res, ok)
	}
	cloned := cloneBundleFiles(t, estateSeed, res.Bundle, "sortie/ONS-MULTI-K8S")
	got, err := os.ReadFile(filepath.Join(cloned, "k8s-verified.txt"))
	if err != nil || !strings.Contains(string(got), "k8s-gvisor-baseline-ok") {
		t.Fatalf("k8s-verified.txt = (%q, %v), want k8s-gvisor-baseline-ok", string(got), err)
	}
	if _, err := os.Stat(filepath.Join(cloned, ".repos")); !os.IsNotExist(err) {
		t.Fatalf("k8s-sandbox result bundle leaked RO sibling .repos tree: err=%v", err)
	}
	if _, err := os.Stat(d.JobDir("ONS-MULTI-K8S", 1)); !os.IsNotExist(err) {
		t.Fatalf("host job dir still exists after k8s-sandbox teardown: %v", err)
	}
}

func TestMultiRepoExcludesReadOnlySiblingFromWIPPatchOnTimeout(t *testing.T) {
	t.Parallel()
	s := defaults()
	h := newHarness(t, s)

	homelabSeed := seedBundleWithFiles(t, "main", map[string]string{
		"lib/fleet-baseline/baseline.conf": "baseline-ro\n",
	})
	estateSeed := seedBundleWithFiles(t, "sortie/ONS-MULTI-WIP", map[string]string{
		"README.md": "# estate\n",
	})

	h.fake.Offer(fakecp.Job{
		ID:       "ONS-MULTI-WIP",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{"smolvm"}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend:        "smolvm",
			Image:          testImage,
			Command:        "sh",
			Args:           []string{"-c", `echo "uncommitted primary edit" > wip-primary.txt && sleep 30`},
			StallTimeoutMS: 400,
			Env:            multiRepoTestGitEnv(),
			Repositories: []protocol.RunRepository{
				{Repo: "example-org/estate", Ref: "sortie/ONS-MULTI-WIP", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
				{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Mount: ".repos/homelab", Env: "HOMELAB_DIR"},
			},
		},
		Seed:          estateSeed,
		RepoSeeds:     map[string][]byte{"ortusnova/homelab": homelabSeed},
		StdioInput:    []string{"go\n"},
		KeepInputOpen: true,
	})

	h.waitFor("timeout report", 15*time.Second, func() bool {
		return len(h.reports("ONS-MULTI-WIP", 1)) == 1
	})
	rep := h.reports("ONS-MULTI-WIP", 1)[0]
	if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
		t.Fatalf("timeout report = %+v, want failed/deleted", rep)
	}
	res, ok := h.fake.Result("ONS-MULTI-WIP", 1)
	if !ok || len(res.WIPPatch) == 0 {
		t.Fatalf("expected WIP patch on timeout, got (%+v, %v)", res, ok)
	}
	patch := string(res.WIPPatch)
	if !strings.Contains(patch, "wip-primary.txt") {
		t.Fatalf("WIP patch missing primary uncommitted file:\n%s", patch)
	}
	if strings.Contains(patch, ".repos/homelab") || strings.Contains(patch, "baseline-ro") {
		t.Fatalf("WIP patch leaked RO sibling path:\n%s", patch)
	}
	h.waitFor("host job dir cleanup after timeout", 5*time.Second, func() bool {
		_, err := os.Stat(h.d.JobDir("ONS-MULTI-WIP", 1))
		return os.IsNotExist(err)
	})
}

func TestMultiRepoTraversalRejectedBeforeMachineStart(t *testing.T) {
	t.Parallel()
	s := defaults()
	h := newHarness(t, s)

	badMounts := []string{
		"../escape",
		".repos/../../etc",
		"/workspace/../etc",
		"/etc/passwd",
		".git/hooks",
		".ao/evil",
	}
	for i, mount := range badMounts {
		jobID := fmt.Sprintf("ONS-TRAV-%d", i)
		h.fake.Offer(fakecp.Job{
			ID:       jobID,
			Attempt:  1,
			Requires: protocol.Requires{Capabilities: []string{"smolvm"}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
			Run: protocol.Run{
				Backend: "smolvm",
				Image:   testImage,
				Command: "true",
				Repositories: []protocol.RunRepository{
					{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: mount},
				},
			},
			Seed: seedBundle(t, "sortie/"+jobID),
		})
		h.waitFor("traversal refusal "+jobID, 5*time.Second, func() bool {
			return len(h.reports(jobID, 1)) == 1
		})
		rep := h.reports(jobID, 1)[0]
		if rep.Outcome != protocol.OutcomeFailed || rep.Machine != protocol.MachineDeleted {
			t.Fatalf("%s (%q): report = %+v, want failed/deleted", jobID, mount, rep)
		}
		if !strings.Contains(rep.Reason, "repositories") {
			t.Errorf("%s (%q): reason = %q, want repositories validation refusal", jobID, mount, rep.Reason)
		}
	}
	if got := len(h.backend.Machines()); got != 0 {
		t.Fatalf("traversal offers created %d machines, want 0", got)
	}
}

func TestMultiRepoCleanTeardownOnCancellation(t *testing.T) {
	t.Parallel()
	fakeCP := fakecp.New()
	t.Cleanup(fakeCP.Close)

	podRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(podRoot, "workspace"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(podRoot, "run", "worker"), 0o750); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = filepath.WalkDir(podRoot, func(p string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o750)
			}
			return nil
		})
	})

	var (
		k8sMu         sync.Mutex
		claims        = map[string]*k8ssandbox.SandboxClaim{}
		sandboxes     = map[string]*k8ssandbox.Sandbox{}
		claimDeleted  bool
		sandboxDel    bool
		startedSignal = make(chan struct{})
		signalOnce    sync.Once
	)
	k8sSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.GroupVersion,
				Resources: []k8ssandbox.APIResource{
					{Name: "sandboxes", Namespaced: true, Kind: "Sandbox"},
				},
			})
		case r.URL.Path == "/apis/"+k8ssandbox.ExtensionsGroupVersion && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.APIResourceList{
				GroupVersion: k8ssandbox.ExtensionsGroupVersion,
				Resources: []k8ssandbox.APIResource{
					{Name: "sandboxclaims", Namespaced: true, Kind: "SandboxClaim"},
					{Name: "sandboxwarmpools", Namespaced: true, Kind: "SandboxWarmPool"},
				},
			})
		case r.URL.Path == "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/sandboxes/sandboxwarmpools" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxWarmPoolList{
				APIVersion: k8ssandbox.ExtensionsGroupVersion,
				Kind:       "SandboxWarmPoolList",
				Items: []k8ssandbox.SandboxWarmPool{{
					APIVersion: k8ssandbox.ExtensionsGroupVersion,
					Kind:       "SandboxWarmPool",
					Metadata:   k8ssandbox.ObjectMeta{Name: "gvisor-restricted-warm", Namespace: "sandboxes"},
					Spec:       k8ssandbox.SandboxWarmPoolSpec{SandboxTemplateRef: k8ssandbox.SandboxTemplateRef{Name: "gvisor-restricted"}},
				}},
			})
		case r.URL.Path == "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/sandboxes/sandboxclaims" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxClaimList{})
		case r.URL.Path == "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/sandboxes/sandboxclaims" && r.Method == http.MethodPost:
			var claim k8ssandbox.SandboxClaim
			_ = json.NewDecoder(r.Body).Decode(&claim)
			boundName := claim.Metadata.Name + "-sb"
			claim.Status = k8ssandbox.SandboxClaimStatus{
				Sandbox:    &k8ssandbox.SandboxRef{Name: boundName},
				Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}},
			}
			rc := k8ssandbox.RuntimeClassGVisor
			fBool, tBool := false, true
			uid := int64(1000)
			sb := &k8ssandbox.Sandbox{
				APIVersion: k8ssandbox.GroupVersion,
				Kind:       "Sandbox",
				Metadata:   k8ssandbox.ObjectMeta{Name: boundName, Namespace: "sandboxes", Labels: claim.Metadata.Labels, Annotations: claim.Metadata.Annotations},
				Spec: k8ssandbox.SandboxSpec{
					PodTemplate: k8ssandbox.PodTemplateSpec{
						Spec: k8ssandbox.PodSpec{
							RuntimeClassName:             &rc,
							AutomountServiceAccountToken: &fBool,
							SecurityContext: &k8ssandbox.PodSecurityContext{
								RunAsNonRoot:   &tBool,
								RunAsUser:      &uid,
								SeccompProfile: &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
							},
							Containers: []k8ssandbox.Container{{
								Name:  "sandbox",
								Image: "ghcr.io/ortusnova/agent:v1",
								SecurityContext: &k8ssandbox.SecurityContext{
									RunAsNonRoot:             &tBool,
									RunAsUser:                &uid,
									AllowPrivilegeEscalation: &fBool,
									Privileged:               &fBool,
									Capabilities:             &k8ssandbox.Capabilities{Drop: []string{k8ssandbox.CapabilityAll}},
									SeccompProfile:           &k8ssandbox.SeccompProfile{Type: k8ssandbox.SeccompRuntimeDefault},
								},
							}},
						},
					},
				},
				Status: k8ssandbox.SandboxStatus{PodName: boundName + "-pod", Replicas: 1, Conditions: []k8ssandbox.Condition{{Type: "Ready", Status: "True"}}},
			}
			k8sMu.Lock()
			cCopy := claim
			claims[claim.Metadata.Name] = &cCopy
			sandboxes[boundName] = sb
			k8sMu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(claim)
		case strings.HasPrefix(r.URL.Path, "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/sandboxes/sandboxclaims/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/"+k8ssandbox.ExtensionsGroupVersion+"/namespaces/sandboxes/sandboxclaims/")
			k8sMu.Lock()
			defer k8sMu.Unlock()
			switch r.Method {
			case http.MethodGet:
				c, ok := claims[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(c)
			case http.MethodDelete:
				delete(claims, name)
				claimDeleted = true
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			}
		case r.URL.Path == "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(k8ssandbox.SandboxList{})
		case strings.HasPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/"):
			name := strings.TrimPrefix(r.URL.Path, "/apis/"+k8ssandbox.GroupVersion+"/namespaces/sandboxes/sandboxes/")
			k8sMu.Lock()
			defer k8sMu.Unlock()
			switch r.Method {
			case http.MethodGet:
				sb, ok := sandboxes[name]
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				_ = json.NewEncoder(w).Encode(sb)
			case http.MethodPatch:
				_ = json.NewEncoder(w).Encode(sandboxes[name])
			case http.MethodDelete:
				delete(sandboxes, name)
				sandboxDel = true
				_ = json.NewEncoder(w).Encode(k8ssandbox.Status{Status: "Success"})
			}
		case strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/sandboxes/pods/") && strings.HasSuffix(r.URL.Path, "/exec"):
			if strings.Contains(r.URL.RawQuery, "sleep") {
				signalOnce.Do(func() { close(startedSignal) })
			}
			serveDaemonTestExec(w, r, podRoot)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(k8sSrv.Close)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k8sSrv.Certificate().Raw})

	fakeCP.LeaseMS = 600
	state, err := os.MkdirTemp("", "wdk8scancel")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	cfg, err := config.Parse([]byte(fmt.Sprintf(`{
		"worker_id": "k8s-cancel",
		"backend": "k8s-sandbox",
		"control_plane": {"url": %q},
		"reserve": {"mem_gib": 4},
		"floor": {"disk_gib": 10},
		"state_dir": %q
	}`, fakeCP.URL(), state)))
	if err != nil {
		t.Fatal(err)
	}
	k8sBackend, err := k8ssandbox.New(k8ssandbox.Options{
		ClientConfig: k8ssandbox.ClientConfig{APIServer: k8sSrv.URL, CAData: caPEM, BearerToken: secret.New("tok"), Namespace: "sandboxes"},
		Namespace:    "sandboxes",
		Template:     "gvisor-restricted",
		WorkerID:     "k8s-cancel",
		PollInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &fakeProbe{s: hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: 8, MemAvailableGiB: 40, DiskAvailableGiB: 200}},
		Backend: k8sBackend,
		Log:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = d.RunWorkerAPIForTest(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	homelabSeed := seedBundleWithFiles(t, "main", map[string]string{"baseline.txt": "ok\n"})
	estateSeed := seedBundleWithFiles(t, "sortie/ONS-CANCEL", map[string]string{"README.md": "ok\n"})

	fakeCP.Offer(fakecp.Job{
		ID:       "ONS-CANCEL",
		Attempt:  1,
		Requires: protocol.Requires{Capabilities: []string{config.BackendK8sSandbox}, CPU: protocol.Min(2), MemGiB: protocol.Min(4), DiskGiB: protocol.Min(10)},
		Run: protocol.Run{
			Backend: config.BackendK8sSandbox,
			Image:   "ghcr.io/ortusnova/agent:v1",
			Command: "sleep",
			Args:    []string{"30"},
			Repositories: []protocol.RunRepository{
				{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Env: "HOMELAB_DIR"},
			},
		},
		Seed:          estateSeed,
		RepoSeeds:     map[string][]byte{"ortusnova/homelab": homelabSeed},
		StdioInput:    []string{"go\n"},
		KeepInputOpen: true,
	})

	select {
	case <-startedSignal:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for cancelled k8s job agent to start")
	}
	fakeCP.Cancel("ONS-CANCEL", 1)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		k8sMu.Lock()
		ok := claimDeleted && sandboxDel
		k8sMu.Unlock()
		_, dirErr := os.Stat(d.JobDir("ONS-CANCEL", 1))
		if ok && os.IsNotExist(dirErr) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	k8sMu.Lock()
	t.Fatalf("clean teardown on cancellation incomplete: claimDeleted=%v sandboxDeleted=%v", claimDeleted, sandboxDel)
}
