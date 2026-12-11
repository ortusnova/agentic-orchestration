package engineering

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func runEngineeringTestGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	full := []string{"-c", "maintenance.auto=0", "-c", "gc.auto=0"}
	if dir != "" {
		full = append(full, "-C", dir)
	}
	full = append(full, args...)
	cmd := exec.Command("git", full...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

func makeTestGitBundle(t *testing.T, branch string, files map[string]string) []byte {
	t.Helper()
	repo := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		runEngineeringTestGit(t, repo, args...)
	}
	runGit("init", "-q", "-b", branch)
	runGit("config", "user.name", "test")
	runGit("config", "user.email", "test@example.invalid")
	for rel, content := range files {
		p := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", "-A")
	runGit("commit", "-q", "-m", "initial")
	bundlePath := filepath.Join(t.TempDir(), "out.bundle")
	runGit("bundle", "create", "-q", bundlePath, "HEAD", "refs/heads/"+branch)
	b, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGitWorkspacesMultiRepoSeedingExcludesSiblingAndCleansUp(t *testing.T) {
	primaryBundle := makeTestGitBundle(t, "sortie/multi-1", map[string]string{
		"README.md": "# homelab-estate\n",
	})
	siblingBundle := makeTestGitBundle(t, "main", map[string]string{
		"lib/fleet-baseline/policy.txt": "baseline=v1\n",
		"homelab/fleet_check.py":        "print('ok')\n",
	})

	gw := &GitWorkspaces{
		Root: t.TempDir(),
		Bundles: Bundles{
			Seed: func(_ context.Context, _ WorkstreamKey, w io.Writer) error {
				_, err := w.Write(primaryBundle)
				return err
			},
			SiblingSeed: func(_ context.Context, _ WorkstreamKey, repo protocol.RunRepository, w io.Writer) error {
				if repo.Repo != "ortusnova/homelab" {
					t.Fatalf("unexpected sibling repo %q", repo.Repo)
				}
				_, err := w.Write(siblingBundle)
				return err
			},
		},
	}

	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-multi",
		RunID:        "run-1",
		Deliverable:  Kind,
		DeployEnv:    "dev",
	}
	spec := StorySpec{
		StoryID:    "multi-1",
		Repository: "ortusnova/homelab-estate",
		BaseBranch: "sortie/multi-1",
		Branch:     "sortie/multi-1",
		Repositories: []protocol.RunRepository{
			{Repo: "ortusnova/homelab-estate", Ref: "sortie/multi-1", Access: protocol.RepoAccessWrite, Mount: "/workspace"},
			{Repo: "ortusnova/homelab", Ref: "main", Access: protocol.RepoAccessRead, Mount: ".repos/homelab", Env: "HOMELAB_DIR"},
		},
	}

	root, baseSHA, err := gw.SeedBundle(context.Background(), ws, spec)
	if err != nil {
		t.Fatalf("SeedBundle: %v", err)
	}
	if baseSHA == "" {
		t.Fatal("expected non-empty baseSHA")
	}
	// Verify sibling checkout exists at .repos/homelab and enforces read-only permissions.
	sibFile := filepath.Join(root, ".repos", "homelab", "lib", "fleet-baseline", "policy.txt")
	got, err := os.ReadFile(sibFile)
	if err != nil {
		t.Fatalf("read sibling file: %v", err)
	}
	if string(got) != "baseline=v1\n" {
		t.Fatalf("sibling file = %q, want baseline=v1", got)
	}
	if info, err := os.Stat(sibFile); err != nil {
		t.Fatalf("stat sibling file: %v", err)
	} else if info.Mode().Perm()&0o222 != 0 {
		t.Fatalf("read-only sibling file still writable: mode=%04o", info.Mode().Perm())
	}
	if info, err := os.Stat(filepath.Join(root, ".repos", "homelab")); err != nil {
		t.Fatalf("stat sibling dir: %v", err)
	} else if info.Mode().Perm()&0o222 != 0 {
		t.Fatalf("read-only sibling dir still writable: mode=%04o", info.Mode().Perm())
	}

	// Make a primary commit and export bundle: sibling tree MUST be excluded from primary repo & bundle.
	if err := os.WriteFile(filepath.Join(root, "estate-change.txt"), []byte("updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := gw.Commit(context.Background(), root, "estate edit"); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	outBundle := filepath.Join(t.TempDir(), "result.bundle")
	if err := gw.Export(context.Background(), root, spec.Branch, outBundle); err != nil {
		t.Fatalf("Export: %v", err)
	}

	// Inspect files committed into the exported bundle.
	verifyDir := t.TempDir()
	runEngineeringTestGit(t, "", "clone", "-q", "-b", spec.Branch, outBundle, verifyDir)
	if _, err := os.Stat(filepath.Join(verifyDir, "estate-change.txt")); err != nil {
		t.Fatalf("exported bundle missing primary edit: %v", err)
	}
	if _, err := os.Stat(filepath.Join(verifyDir, ".repos")); !os.IsNotExist(err) {
		t.Fatalf("exported bundle leaked sibling .repos directory: err=%v", err)
	}

	if err := gw.Cleanup(root); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("workspace root still exists after Cleanup: err=%v", err)
	}
}

func TestParseSpecRejectsSiblingTraversal(t *testing.T) {
	raw, _ := json.Marshal(StorySpec{
		StoryID:    "multi-bad",
		Repository: "ortusnova/homelab-estate",
		Branch:     "sortie/multi-bad",
		Repositories: []protocol.RunRepository{
			{Repo: "ortusnova/homelab", Access: protocol.RepoAccessRead, Mount: "../escape"},
		},
	})
	if _, err := parseSpec(raw); err == nil || !strings.Contains(err.Error(), "traversal") {
		t.Fatalf("parseSpec traversal err = %v, want traversal error", err)
	}
}
