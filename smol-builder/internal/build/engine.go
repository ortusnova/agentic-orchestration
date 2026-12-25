package build

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/factory"
	"github.com/ortusnova/agentic-orchestration/smol-builder/internal/runner"
)

// engine drives a container engine CLI. podman and docker differ only in
// how they test for an image and in their save flags.
type engine struct {
	name string
	run  runner.Runner
}

// detectEngine picks podman, else docker.
func detectEngine(lookPath func(string) (string, error)) (string, error) {
	for _, candidate := range []string{"podman", "docker"} {
		if _, err := lookPath(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", errors.New("no container engine: neither podman nor docker is on PATH")
}

// exists reports whether tag is an image the engine already holds.
func (e engine) exists(ctx context.Context, tag string) (bool, error) {
	var err error
	if e.name == "podman" {
		_, err = e.run.Output(ctx, e.name, "image", "exists", tag)
	} else {
		_, err = e.run.Output(ctx, e.name, "image", "inspect", tag)
	}
	switch {
	case err == nil:
		return true, nil
	case runner.ExitCode(err) == 1:
		return false, nil
	default:
		return false, err
	}
}

func (e engine) build(ctx context.Context, tag, base, dockerfile, context, platform string) error {
	args := []string{"build", "-t", tag}
	if platform != "" {
		args = append(args, "--platform", platform)
	}
	if base != "" {
		args = append(args, "--build-arg", "BASE="+base)
	}
	args = append(args, "-f", dockerfile, context)
	return e.run.Run(ctx, e.name, args...)
}

func (e engine) save(ctx context.Context, tag, archive, targetName string) error {
	if targetName == factory.OCIArchiveName {
		// Emit a true OCI Image Layout archive (not docker-archive).
		return e.run.Run(ctx, e.name, "save", "--format", "oci-archive", "-o", archive, tag)
	}
	if e.name == "podman" {
		return e.run.Run(ctx, e.name, "save", "--format", "docker-archive", "-o", archive, tag)
	}
	return e.run.Run(ctx, e.name, "save", "-o", archive, tag)
}

func (e engine) config(ctx context.Context, tag string) (factory.ImageConfig, error) {
	out, err := e.run.Output(ctx, e.name, "image", "inspect", tag)
	if err != nil {
		return factory.ImageConfig{}, err
	}
	var images []struct {
		Config factory.ImageConfig
	}
	if err := json.Unmarshal(out, &images); err != nil {
		return factory.ImageConfig{}, fmt.Errorf("%s image inspect %s: %w", e.name, tag, err)
	}
	if len(images) != 1 {
		return factory.ImageConfig{}, fmt.Errorf("%s image inspect %s: got %d images, want 1", e.name, tag, len(images))
	}
	return images[0].Config, nil
}
