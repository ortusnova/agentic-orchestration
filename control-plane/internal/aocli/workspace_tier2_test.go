package aocli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestResolveWorkspaceConfigPrecedenceAndValidation(t *testing.T) {
	t.Parallel()

	depthZero := 0
	cfg := ClientConfigFile{
		Workspace: WorkspaceClientConfig{
			Tier:                   "remote",
			Tier1MaxUncompressedMB: 750,
			Tier1MaxCompressedMB:   200,
			Tier1GitDepth:          &depthZero,
			HostID:                 "cfg-host",
		},
	}

	// Config values apply when flags and env are empty.
	res, err := ResolveWorkspaceConfig("", 0, 0, "", func(string) string { return "" }, cfg)
	if err != nil {
		t.Fatalf("ResolveWorkspaceConfig(config): %v", err)
	}
	if res.Tier != "remote" || res.Tier1MaxUncompressedByte != 750<<20 || res.Tier1MaxCompressedByte != 200<<20 || res.Tier1GitDepth != 0 || res.HostID != "cfg-host" {
		t.Fatalf("unexpected config resolution: %+v", res)
	}

	// Env overrides config.yml.
	env := map[string]string{
		"AO_WORKSPACE_TIER":                         "local",
		"AO_WORKSPACE_SNAPSHOT_MAX_UNCOMPRESSED_MB": "600",
		"AO_WORKSPACE_SNAPSHOT_MAX_COMPRESSED_MB":   "150",
		"AO_WORKSPACE_GIT_DEPTH":                    "3",
		"AO_WORKSPACE_HOST_ID":                      "Env-Host.01",
	}
	res, err = ResolveWorkspaceConfig("", 0, 0, "", func(k string) string { return env[k] }, cfg)
	if err != nil {
		t.Fatalf("ResolveWorkspaceConfig(env): %v", err)
	}
	if res.Tier != "local" || res.Tier1MaxUncompressedByte != 600<<20 || res.Tier1MaxCompressedByte != 150<<20 || res.Tier1GitDepth != 3 || res.HostID != "env-host.01" {
		t.Fatalf("unexpected env resolution: %+v", res)
	}

	// Explicit flags override env and config.
	res, err = ResolveWorkspaceConfig("auto", 900, 250, "flag-host", func(k string) string { return env[k] }, cfg)
	if err != nil {
		t.Fatalf("ResolveWorkspaceConfig(flags): %v", err)
	}
	if res.Tier != "auto" || res.Tier1MaxUncompressedByte != 900<<20 || res.Tier1MaxCompressedByte != 250<<20 || res.HostID != "flag-host" {
		t.Fatalf("unexpected flag resolution: %+v", res)
	}

	// Invalid tier fails closed.
	if _, err := ResolveWorkspaceConfig("bogus", 0, 0, "", func(string) string { return "" }, ClientConfigFile{}); err == nil {
		t.Fatal("expected invalid workspace tier to fail closed")
	}
}

func TestPackWorkspaceSnapshotShallowGitShrinksLargeHistory(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Fatalf("git binary not installed: %v", err)
	}

	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}

	runGit("init", "-b", "main")
	// Commit 1: add a 1.5 MiB incompressible random blob so full .git history is large.
	bigBlob := make([]byte, 1500*1024)
	if _, err := rand.Read(bigBlob); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "old-artifact.bin"), bigBlob, 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "old-artifact.bin")
	runGit("commit", "-m", "add large historical blob")

	// Commit 2 (HEAD): remove the huge blob and leave a tiny tracked source file.
	if err := os.Remove(filepath.Join(dir, "old-artifact.bin")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "-A")
	runGit("commit", "-m", "remove large blob and add main.go")
	runGit("gc", "--aggressive", "--quiet")

	// Full history pack (GitDepth=0) exceeds 1 MiB compressed because old-artifact.bin lives in packfile.
	depthFull := 0
	fullPacked, err := PackWorkspaceSnapshotWithOptions(t.Context(), dir, PackWorkspaceOptions{
		MaxUncompressedBytes: 50 << 20,
		MaxCompressedBytes:   50 << 20,
		GitDepth:             &depthFull,
	})
	if err != nil {
		t.Fatalf("full pack: %v", err)
	}

	// Shallow depth-1 pack drops historical blob and stays tiny (< 256 KiB).
	depthOne := 1
	shallow1, err := PackWorkspaceSnapshotWithOptions(t.Context(), dir, PackWorkspaceOptions{
		MaxUncompressedBytes: 50 << 20,
		MaxCompressedBytes:   50 << 20,
		OriginGitHubRepo:     "acme/demo",
		GitDepth:             &depthOne,
	})
	if err != nil {
		t.Fatalf("shallow pack 1: %v", err)
	}
	shallow2, err := PackWorkspaceSnapshotWithOptions(t.Context(), dir, PackWorkspaceOptions{
		MaxUncompressedBytes: 50 << 20,
		MaxCompressedBytes:   50 << 20,
		OriginGitHubRepo:     "acme/demo",
		GitDepth:             &depthOne,
	})
	if err != nil {
		t.Fatalf("shallow pack 2: %v", err)
	}
	if shallow1.CompressedBytes >= fullPacked.CompressedBytes/4 {
		t.Fatalf("expected shallow pack (%d bytes) to be dramatically smaller than full pack (%d bytes)", shallow1.CompressedBytes, fullPacked.CompressedBytes)
	}
	if shallow1.SHA256 != shallow2.SHA256 {
		t.Fatalf("expected deterministic shallow snapshot SHA-256 (%s vs %s)", shallow1.SHA256, shallow2.SHA256)
	}

	// Extract shallow snapshot into a fresh dir and confirm git status/log work cleanly.
	extracted := t.TempDir()
	gr, err := gzip.NewReader(bytes.NewReader(shallow1.Archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(extracted, filepath.FromSlash(hdr.Name))
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, os.FileMode(hdr.Mode)&0o777); err != nil {
			t.Fatal(err)
		}
	}
	_ = gr.Close()

	statusOut, err := exec.Command("git", "-C", extracted, "status", "--porcelain").CombinedOutput()
	if err != nil {
		t.Fatalf("git status in extracted shallow snapshot failed: %v\n%s", err, statusOut)
	}
	if strings.TrimSpace(string(statusOut)) != "" {
		t.Fatalf("expected clean git status in extracted shallow snapshot, got:\n%s", statusOut)
	}
	logOut, err := exec.Command("git", "-C", extracted, "log", "-1", "--pretty=%s").CombinedOutput()
	if err != nil || strings.TrimSpace(string(logOut)) != "remove large blob and add main.go" {
		t.Fatalf("git log -1 = (%q, %v), want commit subject", strings.TrimSpace(string(logOut)), err)
	}
}

func TestResolveLocalWorkspaceAutoFlipsToTier2WhenWorkerOnline(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Create a 3 MiB incompressible file to exceed a small server-advertised 1 MiB Tier 1 cap.
	payload := make([]byte, 3<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "weights.bin"), payload, 0o600); err != nil {
		t.Fatal(err)
	}

	var tier2Online bool
	var gotHostQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/workspaces/capabilities" {
			gotHostQuery = r.URL.Query().Get("host_id")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(WorkspaceCapabilities{
				Tier1MaxUncompressedBytes: 2 << 20,
				Tier1MaxCompressedBytes:   1 << 20,
				Tier2Available:            tier2Online,
				Tier2WorkerID:             "workstation-smolvm-1",
				DeployEnv:                 "dev",
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	client, err := NewControlPlaneClient(ClientConfig{
		BaseURL: srv.URL,
		Token:   secret.New("tok-test"),
	})
	if err != nil {
		t.Fatal(err)
	}

	wsCfg := ResolvedWorkspaceConfig{
		Tier:          "auto",
		Tier1GitDepth: DefaultTier1GitDepth,
		HostID:        "dev-workstation-1",
	}

	// 1. When Tier 2 local smolvm worker is online, auto mode flips seamlessly to local://<abs-path>.
	tier2Online = true
	transform := newACPProxyLocalWorkspaceTransformerWithOptions(client, "off", nil, wsCfg)
	rawFrame, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "session/new",
		"params": map[string]any{
			"profile": "standard",
			"cwd":     dir,
		},
	})
	rewritten, err := transform(t.Context(), string(rawFrame))
	if err != nil {
		t.Fatalf("expected automatic Tier 2 flip, got error: %v", err)
	}
	if gotHostQuery != "dev-workstation-1" {
		t.Fatalf("capabilities host_id query = %q, want dev-workstation-1", gotHostQuery)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(rewritten), &out); err != nil {
		t.Fatal(err)
	}
	params := out["params"].(map[string]any)
	if params["workspaceUri"] != "local://"+dir {
		t.Fatalf("workspaceUri = %v, want local://%s", params["workspaceUri"], dir)
	}
	if params["localCowHost"] != "dev-workstation-1" {
		t.Fatalf("localCowHost = %v, want dev-workstation-1", params["localCowHost"])
	}
	if params["nested"] != true {
		t.Fatalf("nested = %v, want true", params["nested"])
	}
	if params["profile"] != "nested" {
		t.Fatalf("profile = %v, want upgraded 'nested'", params["profile"])
	}
	meta := params["metadata"].(map[string]any)
	if meta["workspace_tier"] != "local-cow" || meta["tier2_worker_id"] != "workstation-smolvm-1" {
		t.Fatalf("unexpected tier2 metadata: %+v", meta)
	}

	// 2. When no Tier 2 worker is online, auto mode fails closed with ErrTier1SnapshotTooLarge + config guidance.
	tier2Online = false
	_, err = ResolveLocalWorkspaceForSession(t.Context(), client, dir, "", wsCfg)
	if !errors.Is(err, ErrTier1SnapshotTooLarge) {
		t.Fatalf("expected ErrTier1SnapshotTooLarge when no Tier 2 worker online, got: %v", err)
	}
	if !strings.Contains(err.Error(), "workspace.tier1_max_compressed_mb") && !strings.Contains(err.Error(), "workspace.tier1_max_uncompressed_mb") {
		t.Fatalf("expected actionable config hint in error, got: %v", err)
	}

	// 3. Explicit workspace.tier=local fails closed when no Tier 2 worker is online.
	localCfg := wsCfg
	localCfg.Tier = "local"
	if _, err := ResolveLocalWorkspaceForSession(t.Context(), client, dir, "", localCfg); err == nil {
		t.Fatal("expected workspace.tier=local without online Tier 2 worker to fail closed")
	}
}
