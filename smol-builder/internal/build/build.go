// Package build turns a repository's stack definition into a packaged
// sandbox artifact via a pluggable Sandbox Factory target (smolvm microVM
// pack, generic oci-archive, or any registered factory.Target).
package build

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/factory"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/runner"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/stack"
	"github.com/ortusnova/agentic-orchestration/smol-builder/layers"
)

// Builder machines are named with BuilderPrefix and carry BuilderLabel, so a
// leftover one can be told apart from every other machine.
const (
	BuilderPrefix = "smol-builder-"
	BuilderLabel  = "smol-builder=1"
)

// packSuffix is what smolvm pack create appends to its output stem for the
// pack itself. The stem path receives a launcher executable.
const packSuffix = ".smolmachine"

// cleanupTimeout bounds deleting the builder machine once the build's
// context is done.
const cleanupTimeout = 2 * time.Minute

// Options selects what to build and where to write it.
type Options struct {
	// Repo is the repository root holding smol-builder.toml.
	Repo string
	// Output is the packaged sandbox artifact's path.
	Output string
	// LayersDir is the layer library. Empty means the shipped library.
	LayersDir string
	// Target selects the Sandbox Factory target backend ("smolvm",
	// "oci-archive", or a custom registered target). Empty defaults to "smolvm".
	Target string
	// Platform optionally selects the OCI build target platform
	// ("linux/amd64" or "linux/arm64"). Empty uses the host engine default.
	Platform string
}

// ValidatePlatform validates an optional OCI platform string fail-closed.
func ValidatePlatform(raw string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(raw))
	switch p {
	case "", "linux/amd64", "linux/arm64":
		return p, nil
	default:
		return "", fmt.Errorf("unsupported platform %q (supported: linux/amd64, linux/arm64)", raw)
	}
}

// Report describes a finished build.
type Report struct {
	// Target is the Sandbox Factory target that packaged the artifact.
	Target string `json:"target,omitempty"`
	// Platform is the OCI target platform when explicitly selected.
	Platform string `json:"platform,omitempty"`
	// Layers is the applied layer list, in order: base, library layers,
	// then "project" when there is a project layer.
	Layers []string `json:"layers"`
	// Image is the last chain step's tag.
	Image string `json:"image"`
	// Reused lists the steps that already existed in the engine.
	Reused []string `json:"reused"`
	// Target-neutral artifact fields.
	ArtifactPath   string `json:"artifact_path,omitempty"`
	ArtifactSHA256 string `json:"artifact_sha256,omitempty"`
	ArtifactBytes  int64  `json:"artifact_bytes,omitempty"`
	// Backward-compatible pack aliases.
	Pack       string  `json:"pack"`
	PackSHA256 string  `json:"pack_sha256"`
	PackBytes  int64   `json:"pack_bytes"`
	Timings    Timings `json:"timings"`
}

// Timings are wall-clock seconds per build phase.
type Timings struct {
	// Layers holds each chain step's build time; a reused step takes 0.
	Layers map[string]float64 `json:"layers"`
	// Save is exporting the image to an archive.
	Save float64 `json:"save"`
	// Builder is creating, starting, and stopping the builder machine.
	Builder float64 `json:"builder"`
	// Pack is packaging the image archive into the target sandbox artifact.
	Pack  float64 `json:"pack"`
	Total float64 `json:"total"`
}

// Builder builds sandbox artifacts via registered Sandbox Factory targets.
// The zero value is not usable; see New.
type Builder struct {
	Run      runner.Runner
	LookPath func(string) (string, error)
	// Log receives diagnostics.
	Log io.Writer
	// TempDir holds the extracted library and the image archive. Empty
	// means the system default.
	TempDir string
	// Library is the shipped layer library, used when Options.LayersDir is
	// empty.
	Library fs.FS
	// Host tells which builds still run, to find the builder machines and
	// temporary directories that interrupted builds left behind.
	Host Host
	// Targets holds the pluggable Sandbox Factory target backends. When nil,
	// Build defaults to a registry with both "smolvm" and "oci-archive".
	Targets *factory.Registry
}

// DefaultRegistry returns a Target Registry populated with the built-in
// Sandbox Factory targets ("smolvm" and "oci-archive").
func DefaultRegistry(run runner.Runner, host Host, log io.Writer) *factory.Registry {
	reg := factory.NewRegistry()
	_ = reg.Register(NewSmolvmTarget(run, host, log))
	_ = reg.Register(factory.OCIArchiveTarget{})
	return reg
}

// New returns a Builder that runs host programs, logs to log, and has both
// "smolvm" and "oci-archive" targets registered by default.
func New(log io.Writer) *Builder {
	run := runner.Exec{Log: log}
	host := systemHost{}
	reg := factory.NewRegistry()
	smol := NewSmolvmTarget(run, host, log)
	smol.inheritBuilder = true
	_ = reg.Register(smol)
	_ = reg.Register(factory.OCIArchiveTarget{})
	return &Builder{
		Run:      run,
		LookPath: exec.LookPath,
		Log:      log,
		Library:  layers.FS,
		Host:     host,
		Targets:  reg,
	}
}

func (b *Builder) logf(format string, args ...any) {
	if b.Log != nil {
		_, _ = fmt.Fprintf(b.Log, "smol-builder: "+format+"\n", args...)
	}
}

func (b *Builder) resolveTarget(name string) (factory.Target, error) {
	if strings.TrimSpace(name) == "" {
		name = DefaultTarget
	}
	reg := b.Targets
	if reg == nil {
		reg = DefaultRegistry(b.Run, b.Host, b.Log)
	}
	tgt, err := reg.Get(name)
	if err != nil {
		return nil, err
	}
	if st, ok := tgt.(*SmolvmTarget); ok && st.inheritBuilder {
		cp := *st
		cp.Run = b.Run
		cp.Host = b.Host
		cp.Log = b.Log
		return &cp, nil
	}
	return tgt, nil
}

// Build builds the sandbox artifact described by opts.Repo into opts.Output
// using the target selected by opts.Target (default "smolvm"). On failure the
// file at opts.Output is left as it was, and no builder machine it created
// remains.
func (b *Builder) Build(ctx context.Context, opts Options) (*Report, error) {
	start := time.Now()

	tgt, err := b.resolveTarget(opts.Target)
	if err != nil {
		return nil, err
	}
	platform, err := ValidatePlatform(opts.Platform)
	if err != nil {
		return nil, err
	}

	output, err := filepath.Abs(opts.Output)
	if err != nil {
		return nil, err
	}
	outDir := filepath.Dir(output)
	if info, err := os.Stat(outDir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("output directory %s does not exist", outDir)
	}

	// Directories an interrupted build left: its work directory, and its
	// pack directory beside this output.
	packPattern := "." + filepath.Base(output) + ".*.tmp"
	b.sweepDirs(b.TempDir, "smol-builder-*")
	b.sweepDirs(outDir, packPattern)

	work, err := ownedTempDir(b.Host, b.TempDir, "smol-builder-")
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := os.RemoveAll(work); err != nil {
			b.logf("removing %s: %v", work, err)
		}
	}()

	steps, err := b.resolve(work, opts, platform)
	if err != nil {
		return nil, err
	}
	engineName, err := detectEngine(b.LookPath)
	if err != nil {
		return nil, err
	}
	if err := tgt.Detect(b.LookPath); err != nil {
		return nil, err
	}
	eng := engine{name: engineName, run: b.Run}

	report := &Report{Platform: platform, Reused: []string{}, Timings: Timings{Layers: map[string]float64{}}}
	prev := ""
	lastBase := ""
	for _, step := range steps {
		report.Layers = append(report.Layers, step.Name)
		lastBase = prev
		secs, reused, err := b.buildStep(ctx, eng, step, prev, platform)
		if err != nil {
			return nil, fmt.Errorf("layer %s: %w", step.Name, err)
		}
		if reused {
			report.Reused = append(report.Reused, step.Name)
		}
		report.Timings.Layers[step.Name] = secs
		prev = step.Tag
	}
	last := steps[len(steps)-1]
	report.Image = last.Tag

	t := time.Now()
	archive := filepath.Join(work, "image.tar")
	b.logf("saving %s", last.Tag)
	if err := eng.save(ctx, last, lastBase, archive, tgt.Name(), platform); err != nil {
		return nil, fmt.Errorf("saving %s: %w", last.Tag, err)
	}
	cfg, err := eng.config(ctx, last.Tag)
	if err != nil {
		return nil, err
	}
	report.Timings.Save = seconds(t)

	pkgRes, err := tgt.Package(ctx, factory.PackageRequest{
		Engine:      engineName,
		Platform:    platform,
		ImageTag:    last.Tag,
		ArchivePath: archive,
		OutputPath:  output,
		TempDir:     work,
		ImageConfig: cfg,
		Log:         b.Log,
	})
	if err != nil {
		return nil, err
	}

	report.Target = pkgRes.TargetName
	if report.Target == "" {
		report.Target = tgt.Name()
	}
	artifactPath := pkgRes.ArtifactPath
	if artifactPath == "" {
		artifactPath = output
	}
	report.ArtifactPath = artifactPath
	report.ArtifactSHA256 = pkgRes.SHA256
	report.ArtifactBytes = pkgRes.Bytes
	report.Pack = artifactPath
	report.PackSHA256 = pkgRes.SHA256
	report.PackBytes = pkgRes.Bytes
	report.Timings.Builder = pkgRes.BuilderSecs
	report.Timings.Pack = pkgRes.PackageSecs
	report.Timings.Total = seconds(start)
	return report, nil
}

// resolve opens the layer library, extracting the shipped one into work when
// opts names none, and resolves the repository's stack into a chain.
func (b *Builder) resolve(work string, opts Options, platform string) ([]stack.Step, error) {
	dir := opts.LayersDir
	if dir == "" {
		dir = filepath.Join(work, "layers")
		if err := os.Mkdir(dir, 0o750); err != nil {
			return nil, err
		}
		if err := stack.ExtractLibrary(b.Library, dir); err != nil {
			return nil, err
		}
	}
	lib, err := stack.OpenLibrary(dir)
	if err != nil {
		return nil, err
	}
	def, err := stack.Load(opts.Repo, lib)
	if err != nil {
		return nil, err
	}
	return stack.ResolveForPlatform(lib, def, platform)
}

func (b *Builder) buildStep(ctx context.Context, eng engine, step stack.Step, base, platform string) (float64, bool, error) {
	ok, err := eng.exists(ctx, step.Tag)
	if err != nil {
		return 0, false, err
	}
	if ok {
		b.logf("%s: reusing %s", step.Name, step.Tag)
		return 0, true, nil
	}
	b.logf("%s: building %s", step.Name, step.Tag)
	t := time.Now()
	if err := eng.build(ctx, step.Tag, base, step.Dockerfile, step.Context, platform); err != nil {
		return 0, false, err
	}
	return seconds(t), false, nil
}

// hashFile returns the file's SHA-256 and size after flushing it to disk.
func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the pack this build just wrote
	if err != nil {
		return "", 0, err
	}
	defer f.Close() //nolint:errcheck // read-only
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	if err := f.Sync(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func seconds(since time.Time) float64 {
	return math.Round(time.Since(since).Seconds()*10) / 10
}
