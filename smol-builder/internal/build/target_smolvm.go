package build

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/factory"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/runner"
)

// TargetSmolvm is the canonical registry name for SmolvmTarget.
const TargetSmolvm = "smolvm"

// DefaultTarget is the Sandbox Factory target selected when Options.Target is empty.
const DefaultTarget = TargetSmolvm

// SmolvmTarget packages a built layered container image into a smolvm microVM
// pack (.smolmachine) by booting a temporary labeled builder machine and
// running `smolvm pack create`.
type SmolvmTarget struct {
	Run  runner.Runner
	Host Host
	Log  io.Writer

	// inheritBuilder is set on the default target registered by New so shallow
	// copies of Builder with overridden Run/Host/Log continue to route smolvm
	// invocations through the updated Builder fields.
	inheritBuilder bool
}

var _ factory.Target = (*SmolvmTarget)(nil)

// NewSmolvmTarget returns a SmolvmTarget configured with run, host, and log.
func NewSmolvmTarget(run runner.Runner, host Host, log io.Writer) *SmolvmTarget {
	return &SmolvmTarget{
		Run:  run,
		Host: host,
		Log:  log,
	}
}

// Name returns the canonical target name ("smolvm").
func (*SmolvmTarget) Name() string { return TargetSmolvm }

// Detect verifies that the smolvm binary is available on PATH.
func (*SmolvmTarget) Detect(lookPath func(string) (string, error)) error {
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	if _, err := lookPath("smolvm"); err != nil {
		return errors.New("smolvm is not on PATH")
	}
	return nil
}

func (s *SmolvmTarget) logf(format string, args ...any) {
	if s.Log != nil {
		_, _ = fmt.Fprintf(s.Log, "smol-builder: "+format+"\n", args...)
	}
}

// Package sweeps abandoned smolvm builder machines, creates a labeled builder
// machine from req.ArchivePath, packs it into a sibling temporary directory,
// hashes the resulting .smolmachine file, and atomically renames it onto
// req.OutputPath.
func (s *SmolvmTarget) Package(ctx context.Context, req factory.PackageRequest) (*factory.PackageResult, error) {
	if err := req.Validate(); err != nil {
		return nil, err
	}

	log := req.Log
	if log == nil {
		log = s.Log
	}
	run := s.Run
	if run == nil {
		run = runner.Exec{Log: log}
	}
	host := s.Host
	if host == nil {
		host = systemHost{}
	}
	execTarget := &SmolvmTarget{
		Run:  run,
		Host: host,
		Log:  log,
	}

	suffix, err := randomHex(4)
	if err != nil {
		return nil, err
	}

	outDir := filepath.Dir(req.OutputPath)
	packPattern := "." + filepath.Base(req.OutputPath) + ".*.tmp"
	// smolvm writes the pack and a launcher; both go in a directory beside
	// the output, so the pack can be renamed onto it.
	packDir, err := ownedTempDir(host, outDir, packPattern)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := os.RemoveAll(packDir); err != nil {
			execTarget.logf("removing %s: %v", packDir, err)
		}
	}()
	stem := filepath.Join(packDir, "pack")

	machine := BuilderPrefix + machineIDPrefix(req.ImageTag) + "-" + suffix
	builderSecs, packSecs, err := execTarget.pack(ctx, machine, req.ArchivePath, req.ImageConfig, stem)
	if err != nil {
		return nil, err
	}

	sum, size, err := hashFile(stem + packSuffix)
	if err != nil {
		return nil, fmt.Errorf("pack: %w", err)
	}
	if err := os.Rename(stem+packSuffix, req.OutputPath); err != nil {
		return nil, err
	}

	return &factory.PackageResult{
		TargetName:   TargetSmolvm,
		ArtifactPath: req.OutputPath,
		SHA256:       sum,
		Bytes:        size,
		BuilderSecs:  builderSecs,
		PackageSecs:  packSecs,
	}, nil
}

// pack boots a builder machine from the archive and packs it into stem.
// A pack made with --from-vm drops the image's ENV and WORKDIR but keeps
// the machine's own -e and -w, so the image config is passed as flags.
// The machine is deleted on every path before pack returns. Before creating
// it, pack deletes the builder machines earlier runs left behind.
func (s *SmolvmTarget) pack(ctx context.Context, machine, archive string, cfg factory.ImageConfig, stem string) (builderSecs, packSecs float64, err error) {
	created := false
	defer func() {
		if !created {
			return
		}
		if derr := s.deleteMachine(ctx, machine); derr != nil {
			err = errors.Join(err, derr)
		}
	}()

	if err := s.sweep(ctx); err != nil {
		return 0, 0, err
	}

	t := time.Now()
	args := append([]string{"machine", "create", "--name", machine, "--image", archive}, s.builderLabels()...)
	for _, kv := range cfg.Env {
		args = append(args, "-e", kv)
	}
	if cfg.WorkingDir != "" {
		args = append(args, "-w", cfg.WorkingDir)
	}
	s.logf("creating builder machine %s", machine)
	// A create that fails part way may still leave the machine behind.
	created = true
	if err := s.Run.Run(ctx, "smolvm", args...); err != nil {
		return 0, 0, fmt.Errorf("builder machine: %w", err)
	}
	if err := s.Run.Run(ctx, "smolvm", "machine", "start", "--name", machine); err != nil {
		return 0, 0, fmt.Errorf("builder machine: %w", err)
	}
	if err := s.Run.Run(ctx, "smolvm", "machine", "stop", "--name", machine); err != nil {
		return 0, 0, fmt.Errorf("builder machine: %w", err)
	}
	builderSecs = seconds(t)

	t = time.Now()
	s.logf("packing %s", machine)
	if err := s.Run.Run(ctx, "smolvm", "pack", "create", "--from-vm", machine, "-o", stem); err != nil {
		return builderSecs, 0, fmt.Errorf("pack: %w", err)
	}
	packSecs = seconds(t)
	return builderSecs, packSecs, nil
}

// deleteMachine deletes machine even when ctx is already done, so an
// interrupted build still removes it.
func (s *SmolvmTarget) deleteMachine(ctx context.Context, machine string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	s.logf("deleting builder machine %s", machine)
	_, err := s.Run.Output(ctx, "smolvm", "machine", "delete", "--name", machine, "-f")
	if err == nil {
		return nil
	}
	// A create that failed before registering the machine leaves nothing.
	if exists, lerr := s.machineExists(ctx, machine); lerr == nil && !exists {
		return nil
	}
	return fmt.Errorf("deleting builder machine %s (label %s): %w", machine, BuilderLabel, err)
}

func (s *SmolvmTarget) machineExists(ctx context.Context, machine string) (bool, error) {
	out, err := s.Run.Output(ctx, "smolvm", "machine", "ls", "-q")
	if err != nil {
		return false, err
	}
	for name := range strings.FieldsSeq(string(out)) {
		if name == machine {
			return true, nil
		}
	}
	return false, nil
}

// machineIDPrefix returns a 12-character hex prefix derived from imageTag,
// reusing the tag's leading 12 hex characters when already hex-hashed (such
// as smol-builder chain tags) and hashing arbitrary image tags otherwise.
func machineIDPrefix(imageTag string) string {
	if _, tag, ok := strings.Cut(imageTag, ":"); ok && len(tag) >= 12 && isLowerHex(tag[:12]) {
		return tag[:12]
	}
	sum := sha256.Sum256([]byte(imageTag))
	return hex.EncodeToString(sum[:6])
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
