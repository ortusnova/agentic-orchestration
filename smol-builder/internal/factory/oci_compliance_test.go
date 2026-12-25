package factory

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOCIArchiveTargetAtomicRollbackWhenMetaRenameFails(t *testing.T) {
	srcDir := t.TempDir()
	outDir := t.TempDir()

	newPayload := []byte("new-oci-archive-payload-must-be-rolled-back")
	archivePath := filepath.Join(srcDir, "image.tar")
	if err := os.WriteFile(archivePath, newPayload, 0o600); err != nil {
		t.Fatal(err)
	}

	outputPath := filepath.Join(outDir, "sandbox.tar")
	oldArchive := []byte("previous-good-oci-archive")
	oldMeta := []byte(`{"target":"oci-archive","image_tag":"old:1"}`)
	if err := os.WriteFile(outputPath, oldArchive, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outputPath+".meta.json", oldMeta, 0o600); err != nil {
		t.Fatal(err)
	}

	// Inject a failure during the metadata rename after archive rename succeeded.
	origRename := commitMetaRename
	commitMetaRename = func(_, _ string) error {
		return errors.New("simulated metadata rename failure")
	}
	t.Cleanup(func() { commitMetaRename = origRename })

	var tgt OCIArchiveTarget
	_, err := tgt.Package(context.Background(), PackageRequest{
		Engine:      "podman",
		Platform:    "linux/arm64",
		ImageTag:    "localhost/ao/chain:new",
		ArchivePath: archivePath,
		OutputPath:  outputPath,
	})
	if err == nil {
		t.Fatal("expected Package error when metadata commit fails")
	}

	// Both previous archive and previous metadata MUST remain intact after rollback.
	gotArchive, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("reading rolled-back archive: %v", err)
	}
	if !bytes.Equal(gotArchive, oldArchive) {
		t.Fatalf("archive was not rolled back: got %q, want %q", gotArchive, oldArchive)
	}
	gotMeta, err := os.ReadFile(outputPath + ".meta.json")
	if err != nil {
		t.Fatalf("reading preserved metadata: %v", err)
	}
	if !bytes.Equal(gotMeta, oldMeta) {
		t.Fatalf("metadata diverged: got %q, want %q", gotMeta, oldMeta)
	}
	assertDirEntries(t, outDir, "sandbox.tar", "sandbox.tar.meta.json")
}

func TestOCIArchiveTargetAtomicRollbackRemovesFreshOutputOnMetaFailure(t *testing.T) {
	srcDir := t.TempDir()
	outDir := t.TempDir()

	archivePath := filepath.Join(srcDir, "image.tar")
	if err := os.WriteFile(archivePath, []byte("fresh-payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(outDir, "fresh.tar")

	origRename := commitMetaRename
	commitMetaRename = func(_, _ string) error {
		return errors.New("simulated metadata rename failure")
	}
	t.Cleanup(func() { commitMetaRename = origRename })

	var tgt OCIArchiveTarget
	if _, err := tgt.Package(context.Background(), PackageRequest{
		Engine:      "podman",
		Platform:    "linux/amd64",
		ImageTag:    "localhost/ao/chain:fresh",
		ArchivePath: archivePath,
		OutputPath:  outputPath,
	}); err == nil {
		t.Fatal("expected Package error when metadata commit fails")
	}
	if _, err := os.Stat(outputPath); !os.IsNotExist(err) {
		t.Fatalf("expected fresh output archive removed on rollback, stat err = %v", err)
	}
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty outDir after rollback, got %d entries", len(entries))
	}
}

func TestOCIArchiveTargetRecordsPlatformInMetadata(t *testing.T) {
	srcDir := t.TempDir()
	outDir := t.TempDir()

	archivePath := filepath.Join(srcDir, "image.tar")
	if err := os.WriteFile(archivePath, []byte("arm64-oci-layout"), 0o600); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(outDir, "arm64.tar")

	var tgt OCIArchiveTarget
	res, err := tgt.Package(context.Background(), PackageRequest{
		Engine:      "podman",
		Platform:    "linux/arm64",
		ImageTag:    "localhost/ao/chain:arm64",
		ArchivePath: archivePath,
		OutputPath:  outputPath,
	})
	if err != nil {
		t.Fatalf("Package: %v", err)
	}
	if res.TargetName != OCIArchiveName {
		t.Fatalf("TargetName = %q, want %q", res.TargetName, OCIArchiveName)
	}
	metaRaw, err := os.ReadFile(outputPath + ".meta.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(metaRaw, []byte(`"platform": "linux/arm64"`)) {
		t.Fatalf("expected platform in metadata JSON, got: %s", metaRaw)
	}
}
