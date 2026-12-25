// Package factory defines the pluggable Sandbox Factory Target contract so
// smol-builder can package reproducible sandbox environments for multiple
// runtime backends (smolvm microVM packs, generic OCI archives for gVisor /
// k8s-sandbox, or future custom runtimes) without coupling the build pipeline
// to a single sandbox implementation (PRODUCT.md Design Invariants #1, #2, #5).
package factory

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
)

// ErrUnknownTarget is returned fail-closed when a requested target backend is
// not registered.
var ErrUnknownTarget = errors.New("target: unknown sandbox factory target")

// ImageConfig holds the container image metadata preserved when packaging a
// sandbox artifact.
type ImageConfig struct {
	Env        []string
	WorkingDir string
}

// PackageRequest carries the built OCI image archive and metadata into a
// Target backend for final runtime packaging.
type PackageRequest struct {
	// Engine is the container engine used ("podman" or "docker").
	Engine string
	// Platform is the optional OCI target platform (e.g., "linux/amd64", "linux/arm64").
	Platform string
	// ImageTag is the local built container image tag.
	ImageTag string
	// ArchivePath is the saved OCI/docker-archive tar path produced by the build step.
	ArchivePath string
	// OutputPath is the requested output path for the packaged sandbox artifact.
	OutputPath string
	// TempDir is a build-scoped scratch directory for intermediate packaging state.
	TempDir string
	// ImageConfig holds Env and WorkingDir inspected from the built image.
	ImageConfig ImageConfig
	// Log receives diagnostic messages.
	Log io.Writer
}

// Validate checks that r has the required fields before invoking a Target.
func (r PackageRequest) Validate() error {
	if strings.TrimSpace(r.ImageTag) == "" {
		return errors.New("target: image tag is required")
	}
	if strings.TrimSpace(r.ArchivePath) == "" {
		return errors.New("target: archive path is required")
	}
	if strings.TrimSpace(r.OutputPath) == "" {
		return errors.New("target: output path is required")
	}
	return nil
}

// PackageResult describes the finalized artifact produced by a Target.
type PackageResult struct {
	TargetName   string  `json:"target"`
	ArtifactPath string  `json:"artifact_path"`
	SHA256       string  `json:"sha256"`
	Bytes        int64   `json:"bytes"`
	BuilderSecs  float64 `json:"builder_secs,omitempty"`
	PackageSecs  float64 `json:"package_secs"`
}

// Target packages a built layered container image into a runtime-specific
// sandbox artifact (e.g., "smolvm" microVM pack or "oci-archive" for gVisor /
// k8s-sandbox).
type Target interface {
	Name() string
	Detect(lookPath func(string) (string, error)) error
	Package(ctx context.Context, req PackageRequest) (*PackageResult, error)
}

// Registry stores pluggable Sandbox Factory targets by canonical name.
type Registry struct {
	mu      sync.RWMutex
	targets map[string]Target
}

// NewRegistry creates an empty Target Registry.
func NewRegistry() *Registry {
	return &Registry{
		targets: make(map[string]Target),
	}
}

// Register adds t to r under normalized t.Name().
func (r *Registry) Register(t Target) error {
	if t == nil {
		return errors.New("target: nil target")
	}
	name := strings.ToLower(strings.TrimSpace(t.Name()))
	if name == "" {
		return errors.New("target: empty target name")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.targets == nil {
		r.targets = make(map[string]Target)
	}
	r.targets[name] = t
	return nil
}

// Get returns the target registered under name or ErrUnknownTarget fail-closed.
func (r *Registry) Get(name string) (Target, error) {
	key := strings.ToLower(strings.TrimSpace(name))
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.targets[key]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownTarget, name)
	}
	return t, nil
}

// Names returns sorted registered target names.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.targets))
	for k := range r.targets {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
