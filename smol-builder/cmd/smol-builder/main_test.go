package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/build"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/factory"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/runner"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/stack"
	"github.com/ortusnova/agentic-orchestration/smol-builder/layers"
)

type fakeBuilder struct {
	opts   build.Options
	called bool
	err    error
}

func (f *fakeBuilder) Build(_ context.Context, opts build.Options) (*build.Report, error) {
	f.called, f.opts = true, opts
	if f.err != nil {
		return nil, f.err
	}
	return &build.Report{Layers: []string{"base", "go"}, Image: "img", Pack: opts.Output, PackSHA256: "abc", PackBytes: 3}, nil
}

func TestRunPrintsOneJSONObject(t *testing.T) {
	var stdout, stderr bytes.Buffer
	b := &fakeBuilder{}
	code := run(context.Background(), []string{"build", "--repo", "r", "--output", "o.smolmachine", "--layers", "l"}, &stdout, &stderr, b)
	if code != 0 {
		t.Fatalf("exit %d, stderr %s", code, stderr.String())
	}
	if b.opts != (build.Options{Repo: "r", Output: "o.smolmachine", LayersDir: "l", Target: build.DefaultTarget}) {
		t.Fatalf("options %+v", b.opts)
	}
	dec := json.NewDecoder(&stdout)
	var report map[string]any
	if err := dec.Decode(&report); err != nil {
		t.Fatal(err)
	}
	if dec.More() {
		t.Fatal("stdout holds more than one JSON value")
	}
	if report["pack_sha256"] != "abc" || report["pack"] != "o.smolmachine" {
		t.Fatalf("report %v", report)
	}
}

func TestRunFailure(t *testing.T) {
	var stdout, stderr bytes.Buffer
	b := &fakeBuilder{err: errors.New("layer rust: boom")}
	code := run(context.Background(), []string{"build", "--repo", "r", "--output", "o"}, &stdout, &stderr, b)
	if code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "layer rust: boom") {
		t.Fatalf("exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
}

func TestRunUsage(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{"pack"},
		{"build"},
		{"build", "--repo", "r"},
		{"build", "--output", "o"},
		{"build", "--repo", "r", "--output", "o", "extra"},
		{"build", "--bogus"},
	} {
		var stdout, stderr bytes.Buffer
		b := &fakeBuilder{}
		if code := run(context.Background(), args, &stdout, &stderr, b); code != 2 || b.called || stdout.Len() != 0 {
			t.Errorf("%v: exit %d, called %v, stdout %q", args, code, b.called, stdout.String())
		}
		if !strings.Contains(stderr.String(), "usage:") && !strings.Contains(stderr.String(), "flag provided but not defined") {
			t.Errorf("%v: stderr %q", args, stderr.String())
		}
	}
}

func TestRunTargetFlagPassedThrough(t *testing.T) {
	var stdout, stderr bytes.Buffer
	b := &fakeBuilder{}
	code := run(context.Background(), []string{
		"build", "--repo", "r", "--output", "out.tar", "--target", factory.OCIArchiveName,
	}, &stdout, &stderr, b)
	if code != 0 {
		t.Fatalf("exit %d, stderr %s", code, stderr.String())
	}
	if b.opts.Target != factory.OCIArchiveName {
		t.Fatalf("opts.Target = %q, want %q", b.opts.Target, factory.OCIArchiveName)
	}
}

type fakeOCIRunner struct {
	images map[string]bool
}

func (f *fakeOCIRunner) Output(_ context.Context, name string, args ...string) ([]byte, error) {
	if name != "podman" {
		return nil, errors.New("unexpected binary: " + name)
	}
	if len(args) >= 3 && args[0] == "image" && args[1] == "exists" {
		if !f.images[args[2]] {
			return nil, &runner.Error{Command: "podman image exists", ExitCode: 1, Err: errors.New("exit status 1")}
		}
		return nil, nil
	}
	if len(args) >= 3 && args[0] == "image" && args[1] == "inspect" {
		return []byte(`[{"Config":{"Env":["PATH=/usr/bin"],"WorkingDir":"/workspace"}}]`), nil
	}
	return nil, nil
}

func (f *fakeOCIRunner) Run(_ context.Context, name string, args ...string) error {
	if name != "podman" {
		return errors.New("unexpected binary: " + name)
	}
	if len(args) > 0 && args[0] == "build" {
		for i, a := range args {
			if a == "-t" && i+1 < len(args) {
				f.images[args[i+1]] = true
			}
		}
		return nil
	}
	if len(args) > 0 && args[0] == "save" {
		for i, a := range args {
			if a == "-o" && i+1 < len(args) {
				return os.WriteFile(args[i+1], []byte("oci-tar-bytes"), 0o600)
			}
		}
	}
	return nil
}

func TestRunCLIWithOCIArchiveAndUnknownTarget(t *testing.T) {
	repo := t.TempDir()
	libDir := t.TempDir()
	outDir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(libDir, "base"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(libDir, "base", "Dockerfile"), []byte("FROM debian\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, stack.FileName), []byte("layers = []\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	lookPodmanOnly := func(name string) (string, error) {
		if name == "podman" {
			return "/usr/bin/podman", nil
		}
		return "", errors.New("not found")
	}

	t.Run("oci-archive succeeds without smolvm", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		output := filepath.Join(outDir, "sandbox.tar")
		b := &build.Builder{
			Run:      &fakeOCIRunner{images: map[string]bool{}},
			LookPath: lookPodmanOnly,
			Log:      &stderr,
			TempDir:  t.TempDir(),
			Library:  layers.FS,
		}
		code := run(context.Background(), []string{
			"build", "--repo", repo, "--output", output, "--layers", libDir, "--target", factory.OCIArchiveName,
		}, &stdout, &stderr, b)
		if code != 0 {
			t.Fatalf("exit %d, stderr: %s", code, stderr.String())
		}
		var report build.Report
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("unmarshal stdout %q: %v", stdout.String(), err)
		}
		if report.Target != factory.OCIArchiveName {
			t.Fatalf("report.Target = %q, want %q", report.Target, factory.OCIArchiveName)
		}
		if _, err := os.Stat(output + ".meta.json"); err != nil {
			t.Fatalf("missing sibling metadata file: %v", err)
		}
	})

	t.Run("unknown target bogus fails closed with ErrUnknownTarget", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		output := filepath.Join(outDir, "bogus.tar")
		b := &build.Builder{
			Run:      &fakeOCIRunner{images: map[string]bool{}},
			LookPath: lookPodmanOnly,
			Log:      &stderr,
			TempDir:  t.TempDir(),
			Library:  layers.FS,
		}
		code := run(context.Background(), []string{
			"build", "--repo", repo, "--output", output, "--layers", libDir, "--target", "bogus",
		}, &stdout, &stderr, b)
		if code != 1 {
			t.Fatalf("exit %d, want 1; stderr: %s", code, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("expected empty stdout on failure, got %q", stdout.String())
		}
		if !strings.Contains(stderr.String(), factory.ErrUnknownTarget.Error()) {
			t.Fatalf("stderr %q does not contain %q", stderr.String(), factory.ErrUnknownTarget.Error())
		}
	})
}
