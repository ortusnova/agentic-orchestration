// Package workspace defines the WorkspaceProvider contract used by
// interactive-sandbox-sessions and implements the scoped files:// WebDAV
// WorkspaceProvider with worker-held tokens, canonical subpath confinement,
// fail-closed size limits, and ETag conflict-safe checkpoint sync-back.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// Mode controls whether a materialized workspace is read-only or read-write.
type Mode string

const (
	// ModeReadOnly mounts the workspace read-only and refuses any sync-back mutation.
	ModeReadOnly Mode = "ro"
	// ModeReadWrite permits local edits and ETag-checked checkpoint sync-back.
	ModeReadWrite Mode = "rw"
)

// ParseMode validates a workspace binding mode fail-closed.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case ModeReadOnly:
		return ModeReadOnly, nil
	case ModeReadWrite:
		return ModeReadWrite, nil
	default:
		return "", fmt.Errorf("%w: %q (expected %q or %q)", ErrInvalidMode, raw, ModeReadOnly, ModeReadWrite)
	}
}

// Sentinel errors returned by WorkspaceProvider implementations.
var (
	ErrUnknownScheme              = errors.New("workspace: unknown URI scheme")
	ErrInvalidURI                 = errors.New("workspace: invalid URI")
	ErrPathTraversal              = errors.New("workspace: path traversal refused")
	ErrInvalidMode                = errors.New("workspace: invalid access mode")
	ErrReadOnlyWorkspace          = errors.New("workspace: read-only workspace refuses writes")
	ErrWorkspaceSizeLimitExceeded = errors.New("workspace: max_workspace_mb limit exceeded")
	ErrMissingCredentials         = errors.New("workspace: missing worker-held WebDAV token")
	ErrPreconditionFailed         = errors.New("workspace: remote ETag precondition failed (412)")
	ErrSymlinkRefused             = errors.New("workspace: symlinks are refused inside workspace")
)

// Binding describes a single workspace mount attached to an interactive session.
type Binding struct {
	// URI is the canonical workspace address (e.g. "files://alice/project").
	URI string `json:"uri"`
	// Mode is "ro" or "rw".
	Mode Mode `json:"mode"`
	// MountPath is the target mount point inside the sandbox (defaults to "/workspace").
	MountPath string `json:"mount_path,omitempty"`
	// MaxWorkspaceMB bounds the total materialized/synced byte size fail-closed.
	MaxWorkspaceMB int64 `json:"max_workspace_mb,omitempty"`
	// Token is an optional worker-held short-lived WebDAV token for this binding.
	// secret.Secret masks itself in logs, fmt output, and text marshaling.
	Token secret.Secret `json:"-"`
	// SessionID identifies the owning interactive session (used in conflict copy names).
	SessionID string `json:"session_id,omitempty"`
	// TenantID identifies the owning tenant for multi-tenant isolation.
	TenantID string `json:"tenant_id,omitempty"`
	// Principal identifies the authenticated caller (e.g. "user:alice").
	Principal string `json:"principal,omitempty"`
	// CheckpointRef optionally points to a previously saved checkpoint to restore
	// on transparent session auto-resume (used by git:// and scratch:// providers).
	CheckpointRef string `json:"checkpoint_ref,omitempty"`
}

// FileSnapshot records the baseline state of a materialized file in worker memory.
// It is never written inside the sandbox directory.
type FileSnapshot struct {
	RelPath string
	ETag    string
	SHA256  string
	Size    int64
	ModTime time.Time
}

// MaterializedWorkspace represents a workspace prepared on the worker host for
// mounting into a sandbox. Credentials remain strictly worker-side and are
// never placed in LocalDir or SandboxEnv.
type MaterializedWorkspace struct {
	Binding       Binding
	Scope         FilesSpec
	LocalDir      string
	SandboxEnv    map[string]string
	Files         map[string]FileSnapshot
	TotalBytes    int64
	ReadOnly      bool
	CopyOnWrite   bool
	MaxBytes      int64
	CheckpointRef string
	ProviderMeta  map[string]string

	// token holds the worker-side short-lived WebDAV/Git token for checkpoint sync-back.
	// It is unexported and wrapped in secret.Secret so it never leaks to sandboxes or logs.
	token secret.Secret
}

// CloneSandboxEnv returns a defensive copy of the sandbox environment map.
func (w *MaterializedWorkspace) CloneSandboxEnv() map[string]string {
	if w == nil || len(w.SandboxEnv) == 0 {
		return map[string]string{}
	}
	return maps.Clone(w.SandboxEnv)
}

// ConflictNotice describes a non-destructive 412 Precondition Failed collision
// preserved as a conflict copy during checkpoint sync-back.
type ConflictNotice struct {
	Path             string    `json:"path"`
	ConflictCopyPath string    `json:"conflict_copy_path,omitempty"`
	BaseETag         string    `json:"base_etag,omitempty"`
	ServerETag       string    `json:"server_etag,omitempty"`
	Reason           string    `json:"reason"`
	Message          string    `json:"message"`
	DetectedAt       time.Time `json:"detected_at"`
}

// SyncResult summarizes a checkpoint sync-back operation.
type SyncResult struct {
	Uploaded      []string         `json:"uploaded,omitempty"`
	Deleted       []string         `json:"deleted,omitempty"`
	Conflicts     []ConflictNotice `json:"conflicts,omitempty"`
	Unchanged     int              `json:"unchanged"`
	BytesSynced   int64            `json:"bytes_synced"`
	CheckpointRef string           `json:"checkpoint_ref,omitempty"`
	Notices       []string         `json:"notices,omitempty"`
}

// HasConflicts reports whether any concurrent edit collision occurred during sync-back.
func (r *SyncResult) HasConflicts() bool {
	return r != nil && len(r.Conflicts) > 0
}

// WorkspaceProvider is the pluggable contract shared with interactive-sandbox-sessions.
type WorkspaceProvider interface {
	// Scheme returns the URI scheme handled by this provider (e.g. "files").
	Scheme() string
	// Validate checks a Binding fail-closed before materialization.
	Validate(binding Binding) error
	// Materialize populates targetDir with the scoped workspace contents.
	Materialize(ctx context.Context, binding Binding, targetDir string) (*MaterializedWorkspace, error)
	// Checkpoint syncs local workspace mutations back to the upstream store.
	Checkpoint(ctx context.Context, ws *MaterializedWorkspace) (*SyncResult, error)
	// Cleanup removes worker-side materialized files and clears in-memory tokens.
	Cleanup(ctx context.Context, ws *MaterializedWorkspace) error
}

// Registry dispatches workspace lifecycle operations by URI scheme.
type Registry struct {
	mu        sync.RWMutex
	providers map[string]WorkspaceProvider
}

// NewRegistry creates a Registry pre-populated with any given providers.
func NewRegistry(providers ...WorkspaceProvider) *Registry {
	r := &Registry{providers: make(map[string]WorkspaceProvider)}
	for _, p := range providers {
		if p != nil {
			r.Register(p)
		}
	}
	return r
}

// Register binds a WorkspaceProvider to its lowercase URI scheme.
func (r *Registry) Register(p WorkspaceProvider) {
	if p == nil {
		return
	}
	scheme := strings.ToLower(strings.TrimSpace(p.Scheme()))
	if scheme == "" {
		return
	}
	r.mu.Lock()
	r.providers[scheme] = p
	r.mu.Unlock()
}

// Resolve returns the provider registered for the URI's scheme.
func (r *Registry) Resolve(rawURI string) (WorkspaceProvider, error) {
	u, err := url.Parse(strings.TrimSpace(rawURI))
	if err != nil || u.Scheme == "" {
		return nil, fmt.Errorf("%w: %q", ErrInvalidURI, rawURI)
	}
	scheme := strings.ToLower(u.Scheme)
	r.mu.RLock()
	p, ok := r.providers[scheme]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownScheme, scheme)
	}
	return p, nil
}

// Validate validates a binding using its registered provider.
func (r *Registry) Validate(binding Binding) error {
	p, err := r.Resolve(binding.URI)
	if err != nil {
		return err
	}
	return p.Validate(binding)
}

// Materialize delegates to the provider matching binding.URI.
func (r *Registry) Materialize(ctx context.Context, binding Binding, targetDir string) (*MaterializedWorkspace, error) {
	p, err := r.Resolve(binding.URI)
	if err != nil {
		return nil, err
	}
	return p.Materialize(ctx, binding, targetDir)
}

// Checkpoint delegates to the provider matching ws.Binding.URI.
func (r *Registry) Checkpoint(ctx context.Context, ws *MaterializedWorkspace) (*SyncResult, error) {
	if ws == nil {
		return nil, fmt.Errorf("%w: nil workspace", ErrInvalidURI)
	}
	p, err := r.Resolve(ws.Binding.URI)
	if err != nil {
		return nil, err
	}
	return p.Checkpoint(ctx, ws)
}

// Cleanup delegates to the provider matching ws.Binding.URI.
func (r *Registry) Cleanup(ctx context.Context, ws *MaterializedWorkspace) error {
	if ws == nil {
		return nil
	}
	p, err := r.Resolve(ws.Binding.URI)
	if err != nil {
		return err
	}
	return p.Cleanup(ctx, ws)
}
