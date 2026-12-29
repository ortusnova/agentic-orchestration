package k8ssandbox

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func buildTestTar(t *testing.T, entries []struct {
	name     string
	typeflag byte
	mode     int64
	body     string
	linkname string
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Mode:     e.mode,
			Size:     int64(len(e.body)),
			Linkname: e.linkname,
		}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("WriteHeader %s: %v", e.name, err)
		}
		if tf == tar.TypeReg && len(e.body) > 0 {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("Write %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close: %v", err)
	}
	return buf.Bytes()
}

func TestExtractGuestTarConfinedAndReplaceDirContents(t *testing.T) {
	t.Parallel()

	dstDir := t.TempDir()
	// Pre-populate a file that should be removed when replaced by guest state.
	if err := os.WriteFile(filepath.Join(dstDir, "deleted-in-sandbox.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}

	stageDir := t.TempDir()
	rawTar := buildTestTar(t, []struct {
		name     string
		typeflag byte
		mode     int64
		body     string
		linkname string
	}{
		{name: "./", typeflag: tar.TypeDir, mode: 0o755},
		{name: "./bin/tool.sh", typeflag: tar.TypeReg, mode: 0o755, body: "#!/bin/sh\necho ok\n"},
		{name: "./notes.md", typeflag: tar.TypeReg, mode: 0o644, body: "updated\n"},
		{name: "./link-skip", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "/etc/passwd"},
	})
	if err := extractGuestTarConfined(stageDir, bytes.NewReader(rawTar), 1<<20); err != nil {
		t.Fatalf("extractGuestTarConfined: %v", err)
	}
	if err := replaceDirContents(dstDir, stageDir); err != nil {
		t.Fatalf("replaceDirContents: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dstDir, "deleted-in-sandbox.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected deleted-in-sandbox.txt to be removed, stat err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(dstDir, "link-skip")); !os.IsNotExist(err) {
		t.Fatalf("expected symlink to be skipped, lstat err=%v", err)
	}
	info, err := os.Stat(filepath.Join(dstDir, "bin", "tool.sh"))
	if err != nil {
		t.Fatalf("stat bin/tool.sh: %v", err)
	}
	if info.Mode().Perm()&0o100 == 0 {
		t.Fatalf("bin/tool.sh mode = %o, want executable", info.Mode().Perm())
	}

	// Traversal tar MUST fail closed.
	evilTar := buildTestTar(t, []struct {
		name     string
		typeflag byte
		mode     int64
		body     string
		linkname string
	}{
		{name: "../escape.txt", typeflag: tar.TypeReg, mode: 0o600, body: "nope"},
	})
	if err := extractGuestTarConfined(t.TempDir(), bytes.NewReader(evilTar), 1<<20); err == nil {
		t.Fatal("expected traversal tar to fail closed")
	}
}
