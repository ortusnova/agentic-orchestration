package aocli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestPackWorkspaceSnapshotRespectsGitignoreAndDeterministicCAS(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-q")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	runGit("remote", "add", "origin", "https://user:supersecret@github.com/org/repo.git")
	if err := os.WriteFile(filepath.Join(dir, ".git", "hooks", "pre-commit"), []byte("#!/bin/sh\necho secret-hook\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("ignored.log\nbuild/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".gitignore", "main.go")
	runGit("commit", "-q", "-m", "init")
	if err := os.WriteFile(filepath.Join(dir, "run.sh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ignored.log"), []byte("secret-noise\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "build"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "build", "artifact.bin"), []byte("huge"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Symlink should be skipped cleanly without failing.
	_ = os.Symlink("/etc/hosts", filepath.Join(dir, "external-link"))

	snap1, err := PackWorkspaceSnapshotWithOrigin(t.Context(), dir, DefaultMaxSnapshotUncompressedBytes, DefaultMaxSnapshotCompressedBytes, "")
	if err != nil {
		t.Fatalf("PackWorkspaceSnapshotWithOrigin #1: %v", err)
	}
	snap2, err := PackWorkspaceSnapshotWithOrigin(t.Context(), dir, DefaultMaxSnapshotUncompressedBytes, DefaultMaxSnapshotCompressedBytes, "")
	if err != nil {
		t.Fatalf("PackWorkspaceSnapshotWithOrigin #2: %v", err)
	}
	if snap1.SHA256 != snap2.SHA256 || snap1.SnapshotRef != snap2.SnapshotRef {
		t.Fatalf("expected deterministic CAS hash: %s vs %s", snap1.SHA256, snap2.SHA256)
	}
	if snap1.SkippedSymlinks != 1 {
		t.Fatalf("SkippedSymlinks = %d, want 1", snap1.SkippedSymlinks)
	}

	entries, err := readSnapshotArchiveEntries(snap1.Archive, DefaultMaxSnapshotUncompressedBytes)
	if err != nil {
		t.Fatalf("readSnapshotArchiveEntries: %v", err)
	}
	if _, ok := entries["main.go"]; !ok {
		t.Fatalf("expected main.go in snapshot, got keys: %v", entries)
	}
	if _, ok := entries["ignored.log"]; ok {
		t.Fatal("ignored.log must be excluded by .gitignore")
	}
	if _, ok := entries["build/artifact.bin"]; ok {
		t.Fatal("build/artifact.bin must be excluded by .gitignore")
	}
	if entries["run.sh"].mode&0o111 == 0 {
		t.Fatalf("expected run.sh to keep executable bit, got %o", entries["run.sh"].mode)
	}
	// Sanitized .git metadata MUST be included without raw credentials or hooks.
	if _, ok := entries[".git/HEAD"]; !ok {
		t.Fatal("expected .git/HEAD in git repo snapshot")
	}
	cfgEntry, ok := entries[".git/config"]
	if !ok {
		t.Fatal("expected sanitized .git/config in git repo snapshot")
	}
	if strings.Contains(string(cfgEntry.data), "supersecret") {
		t.Fatal("raw .git/config credentials must never be copied into snapshot")
	}
	if _, ok := entries[".git/hooks/pre-commit"]; ok {
		t.Fatal(".git/hooks must never be copied into snapshot")
	}
	// DiffWorkspaceSnapshot MUST ignore .git internals so host .git is never touched.
	diff, err := DiffWorkspaceSnapshot(t.Context(), dir, snap1.Archive)
	if err != nil {
		t.Fatalf("DiffWorkspaceSnapshot self: %v", err)
	}
	if len(diff.Entries) != 0 {
		t.Fatalf("expected zero working-tree diffs for identical repo snapshot, got %+v", diff.Entries)
	}

	// Size threshold must fail closed with Tier 2 guidance.
	if _, err := PackWorkspaceSnapshotWithOrigin(t.Context(), dir, 10, DefaultMaxSnapshotCompressedBytes, ""); err == nil || !strings.Contains(err.Error(), "Tier 2") {
		t.Fatalf("expected fail-closed Tier 2 threshold error, got %v", err)
	}
}

func TestACPProxyLocalWorkspaceTransformAndCASDedupAndDiffApply(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "hello.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("keep\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	store := map[string][]byte{}
	postCount := 0
	headHits := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/api/v1/workspaces/snapshots/"):
			ref := strings.TrimPrefix(r.URL.Path, "/api/v1/workspaces/snapshots/")
			mu.Lock()
			data, ok := store[ref]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			headHits++
			sum := sha256.Sum256(data)
			w.Header().Set("X-Content-SHA256", hex.EncodeToString(sum[:]))
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/workspaces/snapshots":
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			sum := sha256.Sum256(data)
			shaHex := hex.EncodeToString(sum[:])
			ref := workspaceSnapshotPrefix + shaHex[:24]
			mu.Lock()
			store[ref] = data
			postCount++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"snapshot_ref": ref,
				"sha256":       shaHex,
				"size":         len(data),
				"cached":       false,
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/workspaces/snapshots/"):
			ref := strings.TrimPrefix(r.URL.Path, "/api/v1/workspaces/snapshots/")
			mu.Lock()
			data, ok := store[ref]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(data)
			w.Header().Set("X-Content-SHA256", hex.EncodeToString(sum[:]))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := NewControlPlaneClient(ClientConfig{
		BaseURL: srv.URL,
		Token:   secret.New("tok-test"),
	})
	if err != nil {
		t.Fatalf("NewControlPlaneClient: %v", err)
	}

	transform := newACPProxyLocalWorkspaceTransformerWithForge(client, "off", nil)
	rawFrame, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "session/new",
		"params": map[string]any{
			"profile": "standard",
			"cwd":     dir,
			"model":   "deepseek-ai/DeepSeek-V4.1-Flash-1214",
		},
	})

	// First session/new uploads once.
	rewritten1, err := transform(t.Context(), string(rawFrame))
	if err != nil {
		t.Fatalf("transform #1: %v", err)
	}
	var f1 map[string]any
	if err := json.Unmarshal([]byte(rewritten1), &f1); err != nil {
		t.Fatalf("decode rewritten #1: %v", err)
	}
	p1 := f1["params"].(map[string]any)
	wsURI := p1["workspaceUri"].(string)
	seedRef := p1["seedCheckpointRef"].(string)
	if !strings.HasPrefix(wsURI, "scratch://") || !strings.HasPrefix(seedRef, workspaceSnapshotPrefix) {
		t.Fatalf("unexpected rewritten params: workspaceUri=%q seedCheckpointRef=%q", wsURI, seedRef)
	}
	if postCount != 1 {
		t.Fatalf("postCount after #1 = %d, want 1", postCount)
	}

	// Second identical session/new hits CAS HEAD dedup (zero extra POSTs!).
	rewritten2, err := transform(t.Context(), string(rawFrame))
	if err != nil {
		t.Fatalf("transform #2: %v", err)
	}
	var f2 map[string]any
	_ = json.Unmarshal([]byte(rewritten2), &f2)
	meta2 := f2["params"].(map[string]any)["metadata"].(map[string]any)
	if postCount != 1 || headHits != 1 || meta2["workspace_snapshot_cached"] != true {
		t.Fatalf("expected CAS dedup hit: postCount=%d headHits=%d meta=%v", postCount, headHits, meta2)
	}

	// Explicit remote git:// URI must pass through untouched.
	remoteFrame := `{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"workspaceUri":"git://github.com/org/repo"}}`
	gotRemote, err := transform(t.Context(), remoteFrame)
	if err != nil || gotRemote != remoteFrame {
		t.Fatalf("remote frame should pass through untouched: got=%q err=%v", gotRemote, err)
	}

	// Simulate sandbox edits in a separate directory, pack, diff against host, and apply.
	sandboxDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(sandboxDir, "hello.txt"), []byte("v2-from-sandbox\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sandboxDir, "added.txt"), []byte("brand-new\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// keep.txt deleted inside sandbox.
	sbSnap, err := PackWorkspaceSnapshotWithOrigin(t.Context(), sandboxDir, DefaultMaxSnapshotUncompressedBytes, DefaultMaxSnapshotCompressedBytes, "")
	if err != nil {
		t.Fatalf("pack sandbox dir: %v", err)
	}

	diff, err := DiffWorkspaceSnapshot(t.Context(), dir, sbSnap.Archive)
	if err != nil {
		t.Fatalf("DiffWorkspaceSnapshot: %v", err)
	}
	rendered := FormatWorkspaceDiff(diff, false)
	if !strings.Contains(rendered, "A added.txt") || !strings.Contains(rendered, "M hello.txt") || !strings.Contains(rendered, "D keep.txt") {
		t.Fatalf("unexpected diff output:\n%s", rendered)
	}
	// Host MUST still be untouched after Diff (Host-RO!).
	if raw, _ := os.ReadFile(filepath.Join(dir, "hello.txt")); string(raw) != "v1\n" {
		t.Fatalf("Diff must not modify host file, got %q", string(raw))
	}

	// Apply writes added/modified and removes deleted.
	added, modified, deleted, err := ApplyWorkspaceDiff(diff)
	if err != nil {
		t.Fatalf("ApplyWorkspaceDiff: %v", err)
	}
	if added != 1 || modified != 1 || deleted != 1 {
		t.Fatalf("Apply counts = (%d,%d,%d), want (1,1,1)", added, modified, deleted)
	}
	if raw, _ := os.ReadFile(filepath.Join(dir, "hello.txt")); !bytes.Equal(raw, []byte("v2-from-sandbox\n")) {
		t.Fatalf("applied hello.txt = %q, want v2-from-sandbox", string(raw))
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected keep.txt to be deleted on apply, err=%v", err)
	}

	// Ensure non-git directories also work cleanly.
	if _, err := PackWorkspaceSnapshotWithOrigin(context.Background(), dir, DefaultMaxSnapshotUncompressedBytes, DefaultMaxSnapshotCompressedBytes, ""); err != nil {
		t.Fatalf("PackWorkspaceSnapshotWithOrigin non-git: %v", err)
	}
}

func TestApplyWorkspaceDiffBlocksSymlinkEscapeAndCaseInsensitiveGitHooks(t *testing.T) {
	t.Parallel()

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}

	hostDir := t.TempDir()
	if err := os.Symlink(outsideFile, filepath.Join(hostDir, "escape.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(hostDir, "linked_dir")); err != nil {
		t.Fatal(err)
	}

	// 1. Direct leaf symlink overwrite MUST fail closed.
	if _, _, _, err := ApplyWorkspaceDiff(&WorkspaceDiff{
		HostDir: hostDir,
		Entries: []WorkspaceDiffEntry{{Path: "escape.txt", Status: "added", NewBytes: []byte("pwned"), NewMode: 0o644}},
	}); err == nil {
		t.Fatal("expected symlink leaf overwrite to fail closed")
	}

	// 2. Intermediate symlink directory write MUST fail closed.
	if _, _, _, err := ApplyWorkspaceDiff(&WorkspaceDiff{
		HostDir: hostDir,
		Entries: []WorkspaceDiffEntry{{Path: "linked_dir/pwn.txt", Status: "added", NewBytes: []byte("pwned"), NewMode: 0o644}},
	}); err == nil {
		t.Fatal("expected intermediate symlink directory write to fail closed")
	}

	// 3. Case-insensitive .GIT hook injection MUST fail closed.
	if _, _, _, err := ApplyWorkspaceDiff(&WorkspaceDiff{
		HostDir: hostDir,
		Entries: []WorkspaceDiffEntry{{Path: ".GIT/hooks/post-checkout", Status: "added", NewBytes: []byte("#!/bin/sh\necho pwn\n"), NewMode: 0o755}},
	}); err == nil {
		t.Fatal("expected case-insensitive .GIT/hooks write to fail closed")
	}

	// Verify outside file remained untouched.
	got, err := os.ReadFile(outsideFile)
	if err != nil || string(got) != "untouched" {
		t.Fatalf("outside file modified: %q err=%v", string(got), err)
	}

	// 4. Git config injection via newline in origin URL / forge repo MUST fail closed.
	if got := ParseGitHubRepoURL("git@github.com:org/repo\n[core]\n\tfsmonitor=pwn"); got != "" {
		t.Fatalf("expected newline-injected GitHub URL to be rejected, got %q", got)
	}
	if _, err := ParseForgeRepoFlags([]string{"org/repo\n[core]:read"}, "read"); err == nil {
		t.Fatal("expected newline-injected --forge-repo to fail closed")
	}
}
