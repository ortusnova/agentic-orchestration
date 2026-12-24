package factory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func TestOCIArchiveTargetDetect(t *testing.T) {
	var tgt OCIArchiveTarget
	if tgt.Name() != OCIArchiveName || tgt.Name() != "oci-archive" {
		t.Fatalf("Name() = %q, want oci-archive", tgt.Name())
	}
	if err := tgt.Detect(nil); err != nil {
		t.Fatalf("Detect(nil) = %v, want nil", err)
	}
	alwaysMissing := func(string) (string, error) {
		return "", errors.New("not on PATH")
	}
	if err := tgt.Detect(alwaysMissing); err != nil {
		t.Fatalf("Detect(alwaysMissing) = %v, want nil (zero smolvm requirement)", err)
	}
}

func TestOCIArchiveTargetPackageAtomicAndMetadata(t *testing.T) {
	srcDir := t.TempDir()
	outDir := t.TempDir()

	payload := []byte("oci-docker-archive-tar-payload-bytes-0123456789")
	archivePath := filepath.Join(srcDir, "image.tar")
	if err := os.WriteFile(archivePath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	outputPath := filepath.Join(outDir, "sandbox.tar")
	// Pre-populate prior output and metadata to verify atomic replacement.
	if err := os.WriteFile(outputPath, []byte("old-archive"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outputPath+".meta.json", []byte(`{"old":true}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	var tgt OCIArchiveTarget
	res, err := tgt.Package(context.Background(), PackageRequest{
		Engine:      "podman",
		ImageTag:    "localhost/smol-builder/chain:0123456789abcdef",
		ArchivePath: archivePath,
		OutputPath:  outputPath,
		TempDir:     srcDir,
		ImageConfig: ImageConfig{
			Env:        []string{"PATH=/usr/local/go/bin:/usr/bin", "AO_STACK=go"},
			WorkingDir: "/workspace",
		},
		Log: &logBuf,
	})
	if err != nil {
		t.Fatalf("Package: %v", err)
	}

	wantSumBytes := sha256.Sum256(payload)
	wantSum := hex.EncodeToString(wantSumBytes[:])

	if res.TargetName != "oci-archive" {
		t.Errorf("TargetName = %q, want oci-archive", res.TargetName)
	}
	if res.ArtifactPath != outputPath {
		t.Errorf("ArtifactPath = %q, want %q", res.ArtifactPath, outputPath)
	}
	if res.SHA256 != wantSum {
		t.Errorf("SHA256 = %q, want %q", res.SHA256, wantSum)
	}
	if res.Bytes != int64(len(payload)) {
		t.Errorf("Bytes = %d, want %d", res.Bytes, len(payload))
	}
	if res.BuilderSecs != 0 {
		t.Errorf("BuilderSecs = %v, want 0", res.BuilderSecs)
	}

	gotArchive, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("reading output archive: %v", err)
	}
	if !bytes.Equal(gotArchive, payload) {
		t.Fatalf("output archive bytes mismatch: got %q, want %q", gotArchive, payload)
	}

	metaPath := outputPath + ".meta.json"
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatalf("reading metadata %s: %v", metaPath, err)
	}
	var gotMeta OCIArchiveMeta
	if err := json.Unmarshal(metaBytes, &gotMeta); err != nil {
		t.Fatalf("unmarshaling metadata: %v", err)
	}
	wantMeta := OCIArchiveMeta{
		Target:     "oci-archive",
		ImageTag:   "localhost/smol-builder/chain:0123456789abcdef",
		Env:        []string{"PATH=/usr/local/go/bin:/usr/bin", "AO_STACK=go"},
		WorkingDir: "/workspace",
		SHA256:     wantSum,
		Bytes:      int64(len(payload)),
	}
	if !reflect.DeepEqual(gotMeta, wantMeta) {
		t.Fatalf("metadata = %+v, want %+v", gotMeta, wantMeta)
	}

	// Verify exact JSON keys required by contract.
	var rawMeta map[string]any
	if err := json.Unmarshal(metaBytes, &rawMeta); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"image_tag", "env", "working_dir", "sha256", "bytes", "target"} {
		if _, ok := rawMeta[key]; !ok {
			t.Errorf("metadata JSON missing key %q: %s", key, metaBytes)
		}
	}

	// Verify no temporary files remain in outDir.
	assertDirEntries(t, outDir, "sandbox.tar", "sandbox.tar.meta.json")
}

func TestOCIArchiveTargetPackageNilEnvSerializesEmptyArray(t *testing.T) {
	srcDir := t.TempDir()
	outDir := t.TempDir()

	archivePath := filepath.Join(srcDir, "image.tar")
	if err := os.WriteFile(archivePath, []byte("tar"), 0o600); err != nil {
		t.Fatal(err)
	}
	outputPath := filepath.Join(outDir, "minimal.tar")

	var tgt OCIArchiveTarget
	if _, err := tgt.Package(context.Background(), PackageRequest{
		ImageTag:    "example/minimal:v1",
		ArchivePath: archivePath,
		OutputPath:  outputPath,
	}); err != nil {
		t.Fatalf("Package: %v", err)
	}

	metaBytes, err := os.ReadFile(outputPath + ".meta.json")
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(metaBytes, &raw); err != nil {
		t.Fatal(err)
	}
	envVal, ok := raw["env"].([]any)
	if !ok || len(envVal) != 0 {
		t.Fatalf("expected empty JSON array for env, got %#v (%s)", raw["env"], metaBytes)
	}
}

func TestOCIArchiveTargetPackageFailureCleanup(t *testing.T) {
	t.Run("missing archive leaves existing outputs intact", func(t *testing.T) {
		outDir := t.TempDir()
		outputPath := filepath.Join(outDir, "app.tar")
		prev := []byte("previous-tar")
		if err := os.WriteFile(outputPath, prev, 0o600); err != nil {
			t.Fatal(err)
		}

		var tgt OCIArchiveTarget
		_, err := tgt.Package(context.Background(), PackageRequest{
			ImageTag:    "img:v1",
			ArchivePath: filepath.Join(t.TempDir(), "does-not-exist.tar"),
			OutputPath:  outputPath,
		})
		if err == nil {
			t.Fatal("expected error for missing archive")
		}
		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, prev) {
			t.Fatalf("existing output modified: got %q, want %q", got, prev)
		}
		assertDirEntries(t, outDir, "app.tar")
	})

	t.Run("canceled context cleans up and keeps prior output", func(t *testing.T) {
		srcDir := t.TempDir()
		outDir := t.TempDir()
		archivePath := filepath.Join(srcDir, "image.tar")
		if err := os.WriteFile(archivePath, []byte("payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		outputPath := filepath.Join(outDir, "app.tar")
		prev := []byte("previous-tar")
		if err := os.WriteFile(outputPath, prev, 0o600); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var tgt OCIArchiveTarget
		_, err := tgt.Package(ctx, PackageRequest{
			ImageTag:    "img:v1",
			ArchivePath: archivePath,
			OutputPath:  outputPath,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, prev) {
			t.Fatalf("existing output modified: got %q, want %q", got, prev)
		}
		assertDirEntries(t, outDir, "app.tar")
	})

	t.Run("invalid request fails closed", func(t *testing.T) {
		var tgt OCIArchiveTarget
		if _, err := tgt.Package(context.Background(), PackageRequest{}); err == nil {
			t.Fatal("expected validation error for empty PackageRequest")
		}
	})

	t.Run("missing output directory fails closed", func(t *testing.T) {
		srcDir := t.TempDir()
		archivePath := filepath.Join(srcDir, "image.tar")
		if err := os.WriteFile(archivePath, []byte("payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		var tgt OCIArchiveTarget
		_, err := tgt.Package(context.Background(), PackageRequest{
			ImageTag:    "img:v1",
			ArchivePath: archivePath,
			OutputPath:  filepath.Join(t.TempDir(), "missing", "app.tar"),
		})
		if err == nil {
			t.Fatal("expected error for missing output directory")
		}
	})

	t.Run("output path is directory cleans up without writing metadata", func(t *testing.T) {
		srcDir := t.TempDir()
		outDir := t.TempDir()
		archivePath := filepath.Join(srcDir, "image.tar")
		if err := os.WriteFile(archivePath, []byte("payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		outputPath := filepath.Join(outDir, "dir-not-file")
		if err := os.Mkdir(outputPath, 0o750); err != nil {
			t.Fatal(err)
		}
		var tgt OCIArchiveTarget
		if _, err := tgt.Package(context.Background(), PackageRequest{
			ImageTag:    "img:v1",
			ArchivePath: archivePath,
			OutputPath:  outputPath,
		}); err == nil {
			t.Fatal("expected error when OutputPath is a directory")
		}
		assertDirEntries(t, outDir, "dir-not-file")
	})

	t.Run("meta path is directory leaves existing output untouched", func(t *testing.T) {
		srcDir := t.TempDir()
		outDir := t.TempDir()
		archivePath := filepath.Join(srcDir, "image.tar")
		if err := os.WriteFile(archivePath, []byte("new-payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		outputPath := filepath.Join(outDir, "app.tar")
		prev := []byte("previous-tar")
		if err := os.WriteFile(outputPath, prev, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(outputPath+".meta.json", 0o750); err != nil {
			t.Fatal(err)
		}

		var tgt OCIArchiveTarget
		if _, err := tgt.Package(context.Background(), PackageRequest{
			ImageTag:    "img:v1",
			ArchivePath: archivePath,
			OutputPath:  outputPath,
		}); err == nil {
			t.Fatal("expected error when meta path is a directory")
		}
		got, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, prev) {
			t.Fatalf("existing output modified: got %q, want %q", got, prev)
		}
		assertDirEntries(t, outDir, "app.tar", "app.tar.meta.json")
	})
}

func assertDirEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(entries))
	for _, e := range entries {
		got = append(got, e.Name())
	}
	slices.Sort(got)
	slices.Sort(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("directory %s holds %v, want %v", dir, got, want)
	}
}
