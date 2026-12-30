package workspace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const localCoWScheme = "local"

// LocalCoWProviderConfig configures an opt-in Tier 2 client-local CoW
// WorkspaceProvider for smolvm workers. AllowedRoots MUST be explicitly
// populated; an empty AllowedRoots list fails closed on every Validate call so
// shared/in-cluster workers never expose arbitrary host directories.
type LocalCoWProviderConfig struct {
	AllowedRoots []string
}

// LocalCoWProvider implements WorkspaceProvider for `local://<abs-path>`
// bindings on client-local Tier 2 smolvm workers. It performs zero copying on
// Materialize (O(1) mount for multi-GiB trees), enforces Host-RO confinement,
// marks CopyOnWrite=true for read-write bindings (guest kernel overlayfs over
// read-only virtiofs), and never mutates or deletes the host directory.
type LocalCoWProvider struct {
	allowedRoots []string
}

// NewLocalCoWProvider constructs a validated Tier 2 local:// CoW provider.
func NewLocalCoWProvider(cfg LocalCoWProviderConfig) *LocalCoWProvider {
	roots := make([]string, 0, len(cfg.AllowedRoots))
	for _, r := range cfg.AllowedRoots {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			continue
		}
		abs, err := filepath.Abs(trimmed)
		if err != nil {
			continue
		}
		if resolved, rerr := filepath.EvalSymlinks(abs); rerr == nil {
			abs = resolved
		}
		roots = append(roots, filepath.Clean(abs))
	}
	return &LocalCoWProvider{allowedRoots: roots}
}

// Scheme returns "local".
func (p *LocalCoWProvider) Scheme() string { return localCoWScheme }

// ParseLocalURI extracts the host absolute path from a `local://<abs-path>` URI.
func ParseLocalURI(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty local:// URI", ErrInvalidURI)
	}
	if hasControlOrBackslash(trimmed) || hasEncodedTraversal(trimmed) {
		return "", fmt.Errorf("%w: unsafe characters in local:// URI", ErrPathTraversal)
	}
	after, ok := strings.CutPrefix(trimmed, localCoWScheme+"://")
	if !ok {
		return "", fmt.Errorf("%w: expected scheme %q in %q", ErrInvalidURI, localCoWScheme, raw)
	}
	if strings.ContainsAny(after, "?#") {
		return "", fmt.Errorf("%w: query strings and fragments are forbidden in local:// URI", ErrInvalidURI)
	}
	if !strings.HasPrefix(after, "/") {
		return "", fmt.Errorf("%w: local:// path must be absolute: %q", ErrInvalidURI, raw)
	}
	for seg := range strings.SplitSeq(after, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: traversal segment in local:// URI %q", ErrPathTraversal, raw)
		}
	}
	return filepath.Clean(after), nil
}

func (p *LocalCoWProvider) resolveConfinedHostDir(rawURI string) (string, error) {
	if len(p.allowedRoots) == 0 {
		return "", fmt.Errorf("%w: local:// CoW mounts are disabled (no allowed_roots configured)", ErrPathTraversal)
	}
	hostPath, err := ParseLocalURI(rawURI)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(hostPath)
	if err != nil {
		return "", fmt.Errorf("%w: resolve local workspace %q: %w", ErrInvalidURI, hostPath, err)
	}
	resolved = filepath.Clean(resolved)
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("%w: stat local workspace %q: %w", ErrInvalidURI, resolved, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: local workspace %q is not a directory", ErrInvalidURI, resolved)
	}
	for _, root := range p.allowedRoots {
		rel, rerr := filepath.Rel(root, resolved)
		if rerr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("%w: local workspace %q is outside allowed roots", ErrPathTraversal, resolved)
}

// Validate checks a local:// binding fail-closed against AllowedRoots.
func (p *LocalCoWProvider) Validate(binding Binding) error {
	if _, err := ParseMode(string(binding.Mode)); err != nil {
		return err
	}
	if binding.MountPath != "" && (hasControlOrBackslash(binding.MountPath) || strings.Contains(binding.MountPath, "..") || !strings.HasPrefix(binding.MountPath, "/")) {
		return fmt.Errorf("%w: invalid mount path %q", ErrPathTraversal, binding.MountPath)
	}
	_, err := p.resolveConfinedHostDir(binding.URI)
	return err
}

// Materialize returns an O(1) Host-RO -> Sandbox-CoW workspace reference
// pointing directly to the validated host directory without copying files.
func (p *LocalCoWProvider) Materialize(ctx context.Context, binding Binding, _ string) (*MaterializedWorkspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mode, err := ParseMode(string(binding.Mode))
	if err != nil {
		return nil, err
	}
	resolved, err := p.resolveConfinedHostDir(binding.URI)
	if err != nil {
		return nil, err
	}
	mountPath := binding.MountPath
	if mountPath == "" {
		mountPath = "/workspace"
	}
	return &MaterializedWorkspace{
		Binding:     binding,
		LocalDir:    resolved,
		ReadOnly:    mode == ModeReadOnly,
		CopyOnWrite: mode == ModeReadWrite,
		SandboxEnv: map[string]string{
			"AO_WORKSPACE_SCHEME": localCoWScheme,
			"AO_WORKSPACE_URI":    localCoWScheme + "://" + resolved,
			"AO_WORKSPACE_MOUNT":  mountPath,
			"AO_WORKSPACE_MODE":   string(mode),
			"AO_WORKSPACE_TIER":   "local-cow",
		},
		ProviderMeta: map[string]string{
			"host_dir": resolved,
		},
	}, nil
}

// Checkpoint is a no-op on the host directory (host remains strictly read-only;
// guest mutations stay isolated inside the microVM overlayfs upperdir).
func (p *LocalCoWProvider) Checkpoint(ctx context.Context, ws *MaterializedWorkspace) (*SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ws == nil {
		return nil, fmt.Errorf("%w: nil workspace", ErrInvalidURI)
	}
	if ws.ReadOnly {
		return nil, ErrReadOnlyWorkspace
	}
	return &SyncResult{
		Notices: []string{"local-cow workspace keeps host directory read-only; edits remain inside guest overlayfs upperdir"},
	}, nil
}

// Cleanup clears in-memory state without ever modifying or removing the host
// directory.
func (p *LocalCoWProvider) Cleanup(_ context.Context, ws *MaterializedWorkspace) error {
	if ws != nil {
		ws.token = secret.Secret{}
	}
	return nil
}
