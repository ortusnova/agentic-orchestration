package stack

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseRejectsBuildContextSymlinkEscapeOutsideRepo(t *testing.T) {
	t.Parallel()

	libDir := t.TempDir()
	for _, layer := range []string{"base", "go"} {
		d := filepath.Join(libDir, layer)
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatal(err)
		}
		df := "FROM scratch\n"
		if layer != "base" {
			df = "ARG BASE\nFROM ${BASE}\n"
		}
		if err := os.WriteFile(filepath.Join(d, "Dockerfile"), []byte(df), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lib, err := OpenLibrary(libDir)
	if err != nil {
		t.Fatal(err)
	}

	outsideSecret := filepath.Join(t.TempDir(), "host-secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("TOP-SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("file symlink in build context pointing outside repo is rejected", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideSecret, filepath.Join(ctxDir, "leak.txt")); err != nil {
			t.Fatal(err)
		}
		_, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib)
		if err == nil || !strings.Contains(err.Error(), "leaves the repository") {
			t.Fatalf("expected symlink escape error, got %v", err)
		}
	})

	t.Run("dangling symlink in build context pointing outside repo is rejected", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../../../../etc/nonexistent-secret", filepath.Join(ctxDir, "dangling")); err != nil {
			t.Fatal(err)
		}
		_, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib)
		if err == nil || !strings.Contains(err.Error(), "leaves the repository") {
			t.Fatalf("expected dangling symlink escape error, got %v", err)
		}
	})

	t.Run("in-repo symlink inside build context is allowed", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "shared.txt"), []byte("ok"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../shared.txt", filepath.Join(ctxDir, "shared-link.txt")); err != nil {
			t.Fatal(err)
		}
		if _, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib); err != nil {
			t.Fatalf("expected in-repo symlink to succeed, got %v", err)
		}
	})

	t.Run("2-hop dangling symlink escaping outside repo is rejected", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// a -> b -> ../../../../etc/nonexistent-secret
		if err := os.Symlink("../../../../etc/nonexistent-secret", filepath.Join(ctxDir, "hop-b")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("hop-b", filepath.Join(ctxDir, "hop-a")); err != nil {
			t.Fatal(err)
		}
		_, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib)
		if err == nil || !strings.Contains(err.Error(), "leaves the repository") {
			t.Fatalf("expected 2-hop dangling symlink escape error, got %v", err)
		}
	})

	t.Run("escape inside an in-repo symlinked directory is rejected", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		sharedDir := filepath.Join(repo, "shared")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(sharedDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		// ci/linked -> ../shared (in-repo), and shared/escape -> outsideSecret!
		if err := os.Symlink(outsideSecret, filepath.Join(sharedDir, "escape.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../shared", filepath.Join(ctxDir, "linked")); err != nil {
			t.Fatal(err)
		}
		_, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib)
		if err == nil || !strings.Contains(err.Error(), "leaves the repository") {
			t.Fatalf("expected symlinked-dir escape error, got %v", err)
		}
	})

	t.Run("symlink cycle inside build context fails closed without hanging", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("cyc-b", filepath.Join(ctxDir, "cyc-a")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("cyc-a", filepath.Join(ctxDir, "cyc-b")); err != nil {
			t.Fatal(err)
		}
		_, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib)
		if err == nil || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("expected symlink cycle error, got %v", err)
		}
	})

	t.Run("cyclic in-repo directory symlink terminates cleanly", func(t *testing.T) {
		t.Parallel()
		repo := t.TempDir()
		ctxDir := filepath.Join(repo, "ci")
		if err := os.MkdirAll(ctxDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctxDir, "Dockerfile"), []byte("ARG BASE\nFROM ${BASE}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(".", filepath.Join(ctxDir, "self-dir")); err != nil {
			t.Fatal(err)
		}
		if _, err := Parse([]byte(`project_layer = "ci/Dockerfile"`), repo, lib); err != nil {
			t.Fatalf("expected cyclic in-repo dir symlink to terminate cleanly, got %v", err)
		}
	})
}
