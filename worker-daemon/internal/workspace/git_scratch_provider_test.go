package workspace

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

func TestParseScratchURIAndRoundTrip(t *testing.T) {
	t.Parallel()

	spec, err := ParseScratchURI("scratch://exp-01")
	if err != nil {
		t.Fatalf("ParseScratchURI: %v", err)
	}
	if spec.CanonicalURI() != "scratch://exp-01" {
		t.Fatalf("got %q, want scratch://exp-01", spec.CanonicalURI())
	}

	for _, bad := range []string{
		"",
		"files://brian/docs",
		"scratch://user:pass@exp",
		"scratch://exp/subpath",
		"scratch://../escape",
		"scratch://exp?foo=bar",
		"scratch://exp#frag",
		"scratch://exp:8080",
	} {
		if _, err := ParseScratchURI(bad); err == nil {
			t.Fatalf("expected error for bad scratch URI %q", bad)
		}
	}

	ckptDir := filepath.Join(t.TempDir(), "ckpts")
	store := &DirCheckpointStore{Dir: ckptDir}
	prov := NewScratchProvider(ScratchProviderConfig{Checkpoints: store, MaxWorkspaceMB: 16})
	reg := NewRegistry(prov)

	workDir1 := filepath.Join(t.TempDir(), "ws1")
	binding := Binding{
		URI:       "scratch://my-scratch",
		Mode:      ModeReadWrite,
		SessionID: "sess-1",
		Principal: "user:alice",
	}
	ws, err := reg.Materialize(context.Background(), binding, workDir1)
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "notes.txt"), []byte("hello scratch"), 0o600); err != nil {
		t.Fatalf("write note: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(ws.LocalDir, "sub"), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "sub", "a.md"), []byte("# title"), 0o600); err != nil {
		t.Fatalf("write sub: %v", err)
	}

	syncRes, err := reg.Checkpoint(context.Background(), ws)
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if syncRes.CheckpointRef == "" {
		t.Fatalf("expected non-empty CheckpointRef")
	}
	if len(syncRes.Uploaded) != 2 {
		t.Fatalf("expected 2 uploaded files, got %v", syncRes.Uploaded)
	}

	// Symlink inside scratch workspace fails closed on checkpoint.
	if err := os.Symlink("/etc/passwd", filepath.Join(ws.LocalDir, "badlink")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := reg.Checkpoint(context.Background(), ws); !errors.Is(err, ErrSymlinkRefused) {
		t.Fatalf("expected ErrSymlinkRefused, got %v", err)
	}

	if err := reg.Cleanup(context.Background(), ws); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(workDir1); !os.IsNotExist(err) {
		t.Fatalf("expected workDir1 removed after Cleanup")
	}

	// Resume on a fresh worker directory using CheckpointRef.
	workDir2 := filepath.Join(t.TempDir(), "ws2")
	resumeBinding := binding
	resumeBinding.CheckpointRef = syncRes.CheckpointRef
	ws2, err := reg.Materialize(context.Background(), resumeBinding, workDir2)
	if err != nil {
		t.Fatalf("Resume Materialize: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(ws2.LocalDir, "notes.txt"))
	if err != nil || string(got) != "hello scratch" {
		t.Fatalf("resumed notes.txt = %q, err=%v", string(got), err)
	}
	gotSub, err := os.ReadFile(filepath.Join(ws2.LocalDir, "sub", "a.md"))
	if err != nil || string(gotSub) != "# title" {
		t.Fatalf("resumed sub/a.md = %q, err=%v", string(gotSub), err)
	}
	if err := reg.Cleanup(context.Background(), ws2); err != nil {
		t.Fatalf("Cleanup resumed: %v", err)
	}
}

func TestParseGitURIAndRoundTripWithDirtyEdits(t *testing.T) {
	t.Parallel()

	spec, err := ParseGitURI("git://github.com/ortusnova/demo@main")
	if err != nil {
		t.Fatalf("ParseGitURI: %v", err)
	}
	if spec.Host != "github.com" || spec.Owner != "ortusnova" || spec.Repo != "demo" || spec.Ref != "main" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	if spec.CanonicalURI() != "git://github.com/ortusnova/demo@main" {
		t.Fatalf("unexpected canonical URI: %q", spec.CanonicalURI())
	}

	for _, bad := range []string{
		"",
		"https://github.com/org/repo",
		"git://user:token@github.com/org/repo",
		"git://github.com/org/repo?-evil",
		"git://github.com/org/repo#frag",
		"git://github.com/org/repo@--upload-pack=sh",
		"git://github.com/../escape/repo",
		"git://github.com/only-one",
	} {
		if _, err := ParseGitURI(bad); err == nil {
			t.Fatalf("expected error for bad git URI %q", bad)
		}
	}

	// Create a local origin git repository for offline test.
	originDir := filepath.Join(t.TempDir(), "origin")
	initTestGitRepo(t, originDir)

	ckptDir := filepath.Join(t.TempDir(), "git-ckpts")
	store := &DirCheckpointStore{Dir: ckptDir}
	prov := NewGitProvider(GitProviderConfig{
		Checkpoints: store,
		ResolveCloneURL: func(_ GitSpec) (string, error) {
			return originDir, nil
		},
		MaxWorkspaceMB: 32,
	})
	reg := NewRegistry(prov)

	workDir1 := filepath.Join(t.TempDir(), "git-ws1")
	tok := secret.New("super-secret-git-token")
	binding := Binding{
		URI:       "git://github.com/ortusnova/demo@main",
		Mode:      ModeReadWrite,
		Token:     tok,
		SessionID: "sess-git-1",
		Principal: "user:brian",
	}
	ws, err := reg.Materialize(context.Background(), binding, workDir1)
	if err != nil {
		t.Fatalf("Materialize git: %v", err)
	}
	// Credentials must never appear in SandboxEnv.
	for k, v := range ws.CloneSandboxEnv() {
		if strings.Contains(v, "super-secret-git-token") {
			t.Fatalf("secret leaked in SandboxEnv[%q]=%q", k, v)
		}
	}

	// Make both tracked modification, untracked addition, and file deletion.
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "README.md"), []byte("updated readme\n"), 0o600); err != nil {
		t.Fatalf("modify README.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(ws.LocalDir, "newfile.txt"), []byte("untracked content\n"), 0o600); err != nil {
		t.Fatalf("write newfile.txt: %v", err)
	}
	if err := os.Remove(filepath.Join(ws.LocalDir, "old.txt")); err != nil {
		t.Fatalf("remove old.txt: %v", err)
	}

	syncRes, err := reg.Checkpoint(context.Background(), ws)
	if err != nil {
		t.Fatalf("Checkpoint git: %v", err)
	}
	if syncRes.CheckpointRef == "" {
		t.Fatalf("expected CheckpointRef from git checkpoint")
	}
	if len(syncRes.Uploaded) != 2 || len(syncRes.Deleted) != 1 {
		t.Fatalf("unexpected git sync result: uploaded=%v deleted=%v", syncRes.Uploaded, syncRes.Deleted)
	}

	if err := reg.Cleanup(context.Background(), ws); err != nil {
		t.Fatalf("Cleanup git: %v", err)
	}

	// Transparent resume on a new directory without talking to originDir.
	provOffline := NewGitProvider(GitProviderConfig{
		Checkpoints: store,
		ResolveCloneURL: func(_ GitSpec) (string, error) {
			return "", errors.New("origin must not be contacted when restoring checkpoint")
		},
	})
	workDir2 := filepath.Join(t.TempDir(), "git-ws2")
	resumeBinding := binding
	resumeBinding.CheckpointRef = syncRes.CheckpointRef
	ws2, err := provOffline.Materialize(context.Background(), resumeBinding, workDir2)
	if err != nil {
		t.Fatalf("Resume git Materialize: %v", err)
	}
	gotReadme, err := os.ReadFile(filepath.Join(ws2.LocalDir, "README.md"))
	if err != nil || string(gotReadme) != "updated readme\n" {
		t.Fatalf("resumed README.md = %q, err=%v", string(gotReadme), err)
	}
	gotNew, err := os.ReadFile(filepath.Join(ws2.LocalDir, "newfile.txt"))
	if err != nil || string(gotNew) != "untracked content\n" {
		t.Fatalf("resumed newfile.txt = %q, err=%v", string(gotNew), err)
	}
	if _, err := os.Stat(filepath.Join(ws2.LocalDir, "old.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected old.txt to remain deleted after resume")
	}
	if err := provOffline.Cleanup(context.Background(), ws2); err != nil {
		t.Fatalf("Cleanup resumed git: %v", err)
	}
}

func TestReadOnlyScratchAndGitRefuseCheckpoint(t *testing.T) {
	t.Parallel()

	prov := NewScratchProvider(ScratchProviderConfig{})
	ws, err := prov.Materialize(context.Background(), Binding{URI: "scratch://ro-test", Mode: ModeReadOnly}, filepath.Join(t.TempDir(), "ro"))
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	if _, err := prov.Checkpoint(context.Background(), ws); !errors.Is(err, ErrReadOnlyWorkspace) {
		t.Fatalf("expected ErrReadOnlyWorkspace, got %v", err)
	}
}

func TestGitProviderDetachedCommitSHACloneCheckpointAndResume(t *testing.T) {
	t.Parallel()

	originDir := filepath.Join(t.TempDir(), "origin")
	initTestGitRepo(t, originDir)

	shaCmd := exec.Command("git", "-C", originDir, "rev-parse", "HEAD")
	shaOut, err := shaCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("rev-parse HEAD: %v\n%s", err, string(shaOut))
	}
	commitSHA := strings.TrimSpace(string(shaOut))

	store := &DirCheckpointStore{Dir: filepath.Join(t.TempDir(), "ckpts")}
	prov := NewGitProvider(GitProviderConfig{
		Checkpoints: store,
		ResolveCloneURL: func(_ GitSpec) (string, error) {
			return originDir, nil
		},
	})

	ws1, err := prov.Materialize(context.Background(), Binding{
		URI:       "git://github.com/ortusnova/demo@" + commitSHA,
		Mode:      ModeReadWrite,
		SessionID: "sess-detached",
	}, filepath.Join(t.TempDir(), "ws1"))
	if err != nil {
		t.Fatalf("Materialize detached SHA: %v", err)
	}
	if ws1.ProviderMeta["head_sha"] != commitSHA {
		t.Fatalf("head_sha = %q, want %q", ws1.ProviderMeta["head_sha"], commitSHA)
	}

	if err := os.WriteFile(filepath.Join(ws1.LocalDir, "detached.txt"), []byte("kept\n"), 0o600); err != nil {
		t.Fatalf("write detached.txt: %v", err)
	}
	syncRes, err := prov.Checkpoint(context.Background(), ws1)
	if err != nil {
		t.Fatalf("Checkpoint detached: %v", err)
	}
	if syncRes.CheckpointRef == "" {
		t.Fatalf("expected non-empty checkpoint ref")
	}

	ws2, err := prov.Materialize(context.Background(), Binding{
		URI:           "git://github.com/ortusnova/demo@" + commitSHA,
		Mode:          ModeReadWrite,
		SessionID:     "sess-detached",
		CheckpointRef: syncRes.CheckpointRef,
	}, filepath.Join(t.TempDir(), "ws2"))
	if err != nil {
		t.Fatalf("Restore detached checkpoint: %v", err)
	}
	if ws2.ProviderMeta["head_sha"] != commitSHA {
		t.Fatalf("restored head_sha = %q, want %q", ws2.ProviderMeta["head_sha"], commitSHA)
	}
	got, err := os.ReadFile(filepath.Join(ws2.LocalDir, "detached.txt"))
	if err != nil || string(got) != "kept\n" {
		t.Fatalf("restored detached.txt = %q, err=%v", string(got), err)
	}
}

func initTestGitRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir origin: %v", err)
	}
	run := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
			"GIT_CONFIG_NOSYSTEM=1",
			"HOME=/nonexistent",
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\n"), 0o600); err != nil {
		t.Fatalf("write README: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "old.txt"), []byte("old\n"), 0o600); err != nil {
		t.Fatalf("write old.txt: %v", err)
	}
	run("add", ".")
	run("commit", "-m", "init")
}
