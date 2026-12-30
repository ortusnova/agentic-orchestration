package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	scratchScheme = "scratch"
)

var scratchNameRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// ScratchSpec is the parsed target of a scratch://<name> URI.
type ScratchSpec struct {
	Name string
}

// CanonicalURI returns the normalized scratch:// URI.
func (s ScratchSpec) CanonicalURI() string {
	return scratchScheme + "://" + s.Name
}

// ParseScratchURI parses and strictly validates a scratch://<name> URI.
func ParseScratchURI(raw string) (ScratchSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ScratchSpec{}, fmt.Errorf("%w: empty URI", ErrInvalidURI)
	}
	if hasControlOrBackslash(trimmed) || hasEncodedTraversal(trimmed) {
		return ScratchSpec{}, fmt.Errorf("%w: unsafe characters in scratch:// URI", ErrPathTraversal)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ScratchSpec{}, fmt.Errorf("%w: %w", ErrInvalidURI, err)
	}
	if !strings.EqualFold(u.Scheme, scratchScheme) {
		return ScratchSpec{}, fmt.Errorf("%w: expected scheme %q, got %q", ErrInvalidURI, scratchScheme, u.Scheme)
	}
	if u.User != nil {
		return ScratchSpec{}, fmt.Errorf("%w: embedded credentials are forbidden in scratch:// URI", ErrInvalidURI)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return ScratchSpec{}, fmt.Errorf("%w: query strings and fragments are forbidden in scratch:// URI", ErrInvalidURI)
	}
	if strings.Contains(u.Host, ":") {
		return ScratchSpec{}, fmt.Errorf("%w: port is forbidden in scratch:// URI", ErrInvalidURI)
	}
	if u.Path != "" && u.Path != "/" {
		return ScratchSpec{}, fmt.Errorf("%w: subpaths are forbidden in scratch:// URI %q", ErrInvalidURI, raw)
	}
	name := u.Host
	if !scratchNameRe.MatchString(name) || strings.Contains(name, "..") {
		return ScratchSpec{}, fmt.Errorf("%w: invalid scratch name %q", ErrInvalidURI, name)
	}
	return ScratchSpec{Name: name}, nil
}

// ScratchProviderConfig configures a ScratchProvider.
type ScratchProviderConfig struct {
	Checkpoints    CheckpointStore
	MaxWorkspaceMB int64
}

// ScratchProvider implements WorkspaceProvider for ephemeral/checkpointable
// scratch://<name> workspaces.
type ScratchProvider struct {
	checkpoints    CheckpointStore
	maxWorkspaceMB int64
}

// NewScratchProvider constructs a scratch:// WorkspaceProvider.
func NewScratchProvider(cfg ScratchProviderConfig) *ScratchProvider {
	maxMB := cfg.MaxWorkspaceMB
	if maxMB <= 0 {
		maxMB = DefaultMaxWorkspaceMB
	}
	return &ScratchProvider{
		checkpoints:    cfg.Checkpoints,
		maxWorkspaceMB: maxMB,
	}
}

// Scheme returns "scratch".
func (p *ScratchProvider) Scheme() string { return scratchScheme }

// Validate checks a scratch:// binding fail-closed.
func (p *ScratchProvider) Validate(binding Binding) error {
	if _, err := ParseScratchURI(binding.URI); err != nil {
		return err
	}
	if _, err := ParseMode(string(binding.Mode)); err != nil {
		return err
	}
	if binding.MaxWorkspaceMB < 0 {
		return fmt.Errorf("%w: negative max_workspace_mb %d", ErrWorkspaceSizeLimitExceeded, binding.MaxWorkspaceMB)
	}
	if binding.MountPath != "" && (hasControlOrBackslash(binding.MountPath) || strings.Contains(binding.MountPath, "..") || !strings.HasPrefix(binding.MountPath, "/")) {
		return fmt.Errorf("%w: invalid mount path %q", ErrPathTraversal, binding.MountPath)
	}
	return nil
}

func (p *ScratchProvider) effectiveMaxBytes(binding Binding) int64 {
	mb := p.maxWorkspaceMB
	if mb <= 0 {
		mb = DefaultMaxWorkspaceMB
	}
	if binding.MaxWorkspaceMB > 0 && binding.MaxWorkspaceMB < mb {
		mb = binding.MaxWorkspaceMB
	}
	return mb * 1024 * 1024
}

// Materialize prepares an empty scratch directory, or restores a previously
// checkpointed tarball when binding.CheckpointRef is set.
func (p *ScratchProvider) Materialize(ctx context.Context, binding Binding, targetDir string) (*MaterializedWorkspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.Validate(binding); err != nil {
		return nil, err
	}
	spec, err := ParseScratchURI(binding.URI)
	if err != nil {
		return nil, err
	}
	mode, err := ParseMode(string(binding.Mode))
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(targetDir) == "" {
		return nil, fmt.Errorf("%w: empty target directory", ErrInvalidURI)
	}
	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		return nil, fmt.Errorf("workspace: create scratch target dir: %w", err)
	}
	maxBytes := p.effectiveMaxBytes(binding)

	var totalBytes int64
	if ref := strings.TrimSpace(binding.CheckpointRef); ref != "" {
		if p.checkpoints == nil {
			return nil, fmt.Errorf("%w: checkpoint store not configured for resume", ErrCheckpointNotFound)
		}
		blob, err := p.checkpoints.Get(ctx, ref)
		if err != nil {
			return nil, err
		}
		totalBytes, err = extractTarGzConfined(targetDir, blob, maxBytes)
		if err != nil {
			return nil, err
		}
	}

	mountPath := binding.MountPath
	if mountPath == "" {
		mountPath = "/workspace"
	}
	return &MaterializedWorkspace{
		Binding:       binding,
		LocalDir:      targetDir,
		TotalBytes:    totalBytes,
		ReadOnly:      mode == ModeReadOnly,
		MaxBytes:      maxBytes,
		CheckpointRef: strings.TrimSpace(binding.CheckpointRef),
		SandboxEnv: map[string]string{
			"AO_WORKSPACE_SCHEME": scratchScheme,
			"AO_WORKSPACE_URI":    spec.CanonicalURI(),
			"AO_WORKSPACE_MOUNT":  mountPath,
			"AO_WORKSPACE_MODE":   string(mode),
		},
		ProviderMeta: map[string]string{
			"scratch_name": spec.Name,
		},
	}, nil
}

// Checkpoint archives the scratch workspace into the configured CheckpointStore,
// rejecting symlinks and enforcing max_workspace_mb fail-closed.
func (p *ScratchProvider) Checkpoint(ctx context.Context, ws *MaterializedWorkspace) (*SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ws == nil || strings.TrimSpace(ws.LocalDir) == "" {
		return nil, fmt.Errorf("%w: nil or unmaterialized workspace", ErrInvalidURI)
	}
	if ws.ReadOnly {
		return nil, ErrReadOnlyWorkspace
	}
	maxBytes := ws.MaxBytes
	if maxBytes <= 0 {
		maxBytes = p.effectiveMaxBytes(ws.Binding)
	}
	archiveBytes, uploaded, totalBytes, err := packTarGzConfined(ws.LocalDir, maxBytes)
	if err != nil {
		return nil, err
	}
	res := &SyncResult{
		Uploaded:    uploaded,
		BytesSynced: totalBytes,
	}
	if p.checkpoints != nil {
		key := "scratch-" + ws.ProviderMeta["scratch_name"]
		if ws.Binding.SessionID != "" {
			key = "scratch-" + ws.Binding.SessionID
		}
		ref, err := p.checkpoints.Put(ctx, key, archiveBytes)
		if err != nil {
			return nil, err
		}
		ws.CheckpointRef = ref
		res.CheckpointRef = ref
	}
	ws.TotalBytes = totalBytes
	return res, nil
}

// Cleanup removes the worker-side materialized scratch directory.
func (p *ScratchProvider) Cleanup(_ context.Context, ws *MaterializedWorkspace) error {
	if ws == nil {
		return nil
	}
	ws.token = secret.Secret{}
	if ws.LocalDir != "" {
		if err := os.RemoveAll(ws.LocalDir); err != nil {
			return fmt.Errorf("workspace: cleanup scratch dir: %w", err)
		}
	}
	return nil
}

func packTarGzConfined(rootDir string, maxBytes int64) ([]byte, []string, int64, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, nil, 0, err
	}
	evalRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return nil, nil, 0, err
	}

	var relPaths []string
	var totalBytes int64
	err = filepath.WalkDir(evalRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == evalRoot {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			rel, _ := filepath.Rel(evalRoot, path)
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, filepath.ToSlash(rel))
		}
		if d.IsDir() {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		totalBytes += info.Size()
		if maxBytes > 0 && totalBytes > maxBytes {
			return fmt.Errorf("%w: %d bytes exceeds limit %d", ErrWorkspaceSizeLimitExceeded, totalBytes, maxBytes)
		}
		rel, relErr := filepath.Rel(evalRoot, path)
		if relErr != nil {
			return relErr
		}
		cleanRel, vErr := ValidateRelPath(filepath.ToSlash(rel))
		if vErr != nil {
			return vErr
		}
		relPaths = append(relPaths, cleanRel)
		return nil
	})
	if err != nil {
		return nil, nil, 0, err
	}
	slices.Sort(relPaths)

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, rel := range relPaths {
		localPath, err := ConfineLocalPath(evalRoot, rel)
		if err != nil {
			return nil, nil, 0, err
		}
		info, statErr := os.Lstat(localPath)
		if statErr != nil {
			return nil, nil, 0, statErr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		fileMode := int64(0o600)
		if info.Mode().Perm()&0o111 != 0 {
			fileMode = 0o700
		}
		data, err := os.ReadFile(localPath) // #nosec G304 -- confined to evalRoot without symlinks
		if err != nil {
			return nil, nil, 0, err
		}
		hdr := &tar.Header{
			Name: rel,
			Mode: fileMode,
			Size: int64(len(data)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, nil, 0, err
		}
		if _, err := tw.Write(data); err != nil {
			return nil, nil, 0, err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, nil, 0, err
	}
	if err := gw.Close(); err != nil {
		return nil, nil, 0, err
	}
	return buf.Bytes(), relPaths, totalBytes, nil
}

func extractTarGzConfined(targetDir string, blob []byte, maxBytes int64) (int64, error) {
	gr, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		return 0, fmt.Errorf("workspace: decode checkpoint gzip: %w", err)
	}
	defer func() { _ = gr.Close() }()

	tr := tar.NewReader(gr)
	var totalBytes int64
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("workspace: read checkpoint tar: %w", err)
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			return 0, fmt.Errorf("%w: %q", ErrSymlinkRefused, hdr.Name)
		}
		if hdr.Typeflag == tar.TypeDir {
			continue
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		rawName := strings.TrimPrefix(hdr.Name, "./")
		if rawName == "" || rawName == "." {
			continue
		}
		cleanRel, err := ValidateRelPath(rawName)
		if err != nil {
			return 0, err
		}
		dst, err := ConfineLocalPath(targetDir, cleanRel)
		if err != nil {
			return 0, err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return 0, err
		}
		limit := maxBytes - totalBytes
		if maxBytes > 0 && limit < 0 {
			return 0, fmt.Errorf("%w: checkpoint exceeds limit %d", ErrWorkspaceSizeLimitExceeded, maxBytes)
		}
		var data []byte
		if maxBytes > 0 {
			data, err = io.ReadAll(io.LimitReader(tr, limit+1))
			if err != nil {
				return 0, err
			}
			if int64(len(data)) > limit {
				return 0, fmt.Errorf("%w: checkpoint exceeds limit %d", ErrWorkspaceSizeLimitExceeded, maxBytes)
			}
		} else {
			data, err = io.ReadAll(tr)
			if err != nil {
				return 0, err
			}
		}
		totalBytes += int64(len(data))
		perm := os.FileMode(0o600)
		if hdr.Mode&0o111 != 0 {
			perm = 0o700
		}
		if err := os.WriteFile(dst, data, perm); err != nil {
			return 0, err
		}
	}
	return totalBytes, nil
}
