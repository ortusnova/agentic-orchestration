package build

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/factory"
)

func TestOCIArchiveUsesTrueOCIFormatAndSupportsMultiArchPlatform(t *testing.T) {
	t.Parallel()

	f := newFixture(t, "podman", `layers = ["go"]`, nil)
	f.output = filepath.Join(f.outDir, "sandbox-arm64.tar")
	f.builder.LookPath = lookPath("podman")

	rep, err := f.builder.Build(context.Background(), Options{
		Repo:      f.repo,
		Output:    f.output,
		LayersDir: f.libDir,
		Target:    factory.OCIArchiveName,
		Platform:  "linux/arm64",
	})
	if err != nil {
		t.Fatalf("Build(oci-archive, linux/arm64): %v\nlog:\n%s", err, f.log)
	}

	// 1. Verify podman save used true --format oci-archive (NOT docker-archive).
	saveCall := f.findCall(t, "podman save")
	if !slices.Contains(saveCall.argv, "oci-archive") || slices.Contains(saveCall.argv, "docker-archive") {
		t.Fatalf("expected podman save --format oci-archive, got: %v", saveCall.argv)
	}

	// 2. Verify podman build passed --platform linux/arm64.
	buildCall := f.findCall(t, "podman build")
	if flagValue(buildCall.argv, "--platform") != "linux/arm64" {
		t.Fatalf("expected --platform linux/arm64 in build argv, got: %v", buildCall.argv)
	}

	// 3. Verify target-neutral Report fields AND backward-compatible pack aliases.
	if rep.Target != factory.OCIArchiveName || rep.Platform != "linux/arm64" {
		t.Fatalf("unexpected report target/platform: %+v", rep)
	}
	if rep.ArtifactPath != f.output || rep.Pack != f.output || rep.ArtifactSHA256 == "" || rep.ArtifactSHA256 != rep.PackSHA256 || rep.ArtifactBytes != rep.PackBytes {
		t.Fatalf("artifact fields diverged from pack aliases: %+v", rep)
	}
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"artifact_path"`, `"artifact_sha256"`, `"artifact_bytes"`, `"platform"`, `"pack"`, `"pack_sha256"`, `"pack_bytes"`} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("report JSON missing %s: %s", key, raw)
		}
	}

	// 4. Verify metadata file records platform.
	metaBytes, err := os.ReadFile(f.output + ".meta.json")
	if err != nil {
		t.Fatalf("read metadata: %v", err)
	}
	if !strings.Contains(string(metaBytes), `"linux/arm64"`) {
		t.Fatalf("metadata missing platform linux/arm64: %s", metaBytes)
	}

	// 5. Unsupported platform fails closed before invoking any container engine.
	if _, err := f.builder.Build(context.Background(), Options{
		Repo:      f.repo,
		Output:    filepath.Join(t.TempDir(), "bad.tar"),
		LayersDir: f.libDir,
		Target:    factory.OCIArchiveName,
		Platform:  "windows/amd64",
	}); err == nil || !strings.Contains(err.Error(), "unsupported platform") {
		t.Fatalf("expected fail-closed unsupported platform error, got %v", err)
	}
}

func TestMultiArchPlatformIsolationPreventsCacheTagPoisoning(t *testing.T) {
	t.Parallel()

	f := newFixture(t, "podman", `layers = ["go"]`, nil)
	f.builder.LookPath = lookPath("podman")

	amdOut := filepath.Join(f.outDir, "sandbox-amd64.tar")
	repAMD, err := f.builder.Build(context.Background(), Options{
		Repo:      f.repo,
		Output:    amdOut,
		LayersDir: f.libDir,
		Target:    factory.OCIArchiveName,
		Platform:  "linux/amd64",
	})
	if err != nil {
		t.Fatalf("Build(linux/amd64): %v", err)
	}

	// Building linux/arm64 right after linux/amd64 on the SAME engine cache
	// MUST produce a distinct image tag and MUST NOT reuse the amd64 tags!
	armOut := filepath.Join(f.outDir, "sandbox-arm64.tar")
	repARM, err := f.builder.Build(context.Background(), Options{
		Repo:      f.repo,
		Output:    armOut,
		LayersDir: f.libDir,
		Target:    factory.OCIArchiveName,
		Platform:  "linux/arm64",
	})
	if err != nil {
		t.Fatalf("Build(linux/arm64): %v", err)
	}
	if repAMD.Image == repARM.Image {
		t.Fatalf("multi-arch tag cache poisoning: amd64 and arm64 shared image tag %q", repAMD.Image)
	}
	if len(repARM.Reused) != 0 {
		t.Fatalf("arm64 build unexpectedly reused amd64 cached layers: %v", repARM.Reused)
	}
}

func TestDockerOCIArchiveUsesBuildxOCIExporterNotSaveFormat(t *testing.T) {
	t.Parallel()

	f := newFixture(t, "docker", `layers = ["go"]`, nil)
	f.output = filepath.Join(f.outDir, "sandbox-docker-oci.tar")
	f.builder.LookPath = lookPath("docker")

	rep, err := f.builder.Build(context.Background(), Options{
		Repo:      f.repo,
		Output:    f.output,
		LayersDir: f.libDir,
		Target:    factory.OCIArchiveName,
		Platform:  "linux/amd64",
	})
	if err != nil {
		t.Fatalf("Build(docker, oci-archive): %v\nlog:\n%s", err, f.log)
	}
	if rep.Target != factory.OCIArchiveName || rep.ArtifactPath != f.output {
		t.Fatalf("unexpected docker oci-archive report: %+v", rep)
	}

	buildxCall := f.findCall(t, "docker buildx build")
	outFlag := flagValue(buildxCall.argv, "--output")
	if !strings.HasPrefix(outFlag, "type=oci,dest=") {
		t.Fatalf("expected docker buildx build --output type=oci,dest=..., got argv=%v", buildxCall.argv)
	}
	if flagValue(buildxCall.argv, "--platform") != "linux/amd64" {
		t.Fatalf("expected --platform linux/amd64 on buildx call, got argv=%v", buildxCall.argv)
	}
	for _, c := range f.tools.calls {
		if len(c.argv) >= 2 && c.argv[0] == "docker" && c.argv[1] == "save" {
			t.Fatalf("docker + oci-archive must NOT invoke unsupported docker save --format; got %v", c.argv)
		}
	}
}
