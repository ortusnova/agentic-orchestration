package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

const (
	// DefaultMaxWorkspaceMB is applied when a Binding omits MaxWorkspaceMB.
	DefaultMaxWorkspaceMB int64 = 256
	// DefaultHardMaxWorkspaceMB caps any single workspace binding fail-closed.
	DefaultHardMaxWorkspaceMB int64 = 4096
	// DefaultSpacePathPrefix is the OpenCloud/OCIS WebDAV space root prefix.
	DefaultSpacePathPrefix = "/dav/spaces"

	bytesPerMiB = 1024 * 1024
)

// TokenSource mints or resolves a short-lived worker-held WebDAV bearer token
// for a validated FilesSpec and Mode. Tokens remain strictly inside worker memory.
type TokenSource interface {
	TokenForBinding(ctx context.Context, spec FilesSpec, mode Mode) (secret.Token, error)
}

// TokenFunc adapts a plain function to TokenSource.
type TokenFunc func(ctx context.Context, spec FilesSpec, mode Mode) (secret.Token, error)

// TokenForBinding invokes f.
func (f TokenFunc) TokenForBinding(ctx context.Context, spec FilesSpec, mode Mode) (secret.Token, error) {
	return f(ctx, spec, mode)
}

// ConflictHandler receives ConflictNotices when 412 collisions occur during Checkpoint.
type ConflictHandler func(ctx context.Context, notice ConflictNotice)

// WebDAVConfig configures a files:// WebDAV WorkspaceProvider.
type WebDAVConfig struct {
	// BaseURL is the OpenCloud/WebDAV server base URL (without embedded credentials).
	BaseURL string
	// SpacePathPrefix is prepended before "/<space>/<subpath>" (defaults to "/dav/spaces").
	// Set to "/" for servers that mount spaces directly at "/<space>/<subpath>".
	SpacePathPrefix string
	// HTTPClient is an optional custom HTTP client (e.g. mTLS or test transport).
	HTTPClient *http.Client
	// TokenSource resolves worker-held short-lived WebDAV tokens when Binding.Token is empty.
	TokenSource TokenSource
	// DefaultMaxWorkspaceMB is used when Binding.MaxWorkspaceMB is 0.
	DefaultMaxWorkspaceMB int64
	// HardMaxWorkspaceMB is the maximum permitted workspace size in MiB.
	HardMaxWorkspaceMB int64
	// Clock provides timestamps for conflict copies and notices (defaults to time.Now().UTC()).
	Clock func() time.Time
	// Logger records structured operational events (never credentials).
	Logger *slog.Logger
	// OnConflict is invoked synchronously for each 412 conflict copy created.
	OnConflict ConflictHandler
}

// WebDAVProvider implements WorkspaceProvider for files://<space>/<subpath> bindings.
type WebDAVProvider struct {
	client       *WebDAVClient
	spacePrefix  string
	tokenSource  TokenSource
	defaultMaxMB int64
	hardMaxMB    int64
	clock        func() time.Time
	logger       *slog.Logger
	onConflict   ConflictHandler
}

// NewWebDAVProvider builds a validated files:// WorkspaceProvider.
func NewWebDAVProvider(cfg WebDAVConfig) (*WebDAVProvider, error) {
	client, err := NewWebDAVClient(cfg.BaseURL, cfg.HTTPClient)
	if err != nil {
		return nil, err
	}
	prefix := strings.TrimSpace(cfg.SpacePathPrefix)
	if prefix == "" {
		prefix = DefaultSpacePathPrefix
	}
	if prefix == "/" {
		prefix = ""
	} else {
		prefix = "/" + strings.Trim(prefix, "/")
	}

	defaultMax := cfg.DefaultMaxWorkspaceMB
	if defaultMax == 0 {
		defaultMax = DefaultMaxWorkspaceMB
	}
	hardMax := cfg.HardMaxWorkspaceMB
	if hardMax == 0 {
		hardMax = DefaultHardMaxWorkspaceMB
	}
	if defaultMax < 0 || hardMax <= 0 || defaultMax > hardMax {
		return nil, fmt.Errorf("%w: invalid workspace size limits (default=%d, hard=%d)",
			ErrWorkspaceSizeLimitExceeded, defaultMax, hardMax)
	}

	clk := cfg.Clock
	if clk == nil {
		clk = func() time.Time { return time.Now().UTC() }
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &WebDAVProvider{
		client:       client,
		spacePrefix:  prefix,
		tokenSource:  cfg.TokenSource,
		defaultMaxMB: defaultMax,
		hardMaxMB:    hardMax,
		clock:        clk,
		logger:       logger,
		onConflict:   cfg.OnConflict,
	}, nil
}

// Scheme implements WorkspaceProvider.
func (p *WebDAVProvider) Scheme() string { return filesScheme }

// Validate checks binding URI, access mode, size limits, and token availability fail-closed.
func (p *WebDAVProvider) Validate(binding Binding) error {
	if _, err := ParseFilesURI(binding.URI); err != nil {
		return err
	}
	if _, err := ParseMode(string(binding.Mode)); err != nil {
		return err
	}
	if _, err := p.effectiveMaxBytes(binding.MaxWorkspaceMB); err != nil {
		return err
	}
	if binding.Token.Empty() && p.tokenSource == nil {
		return ErrMissingCredentials
	}
	return nil
}

func (p *WebDAVProvider) effectiveMaxBytes(requestedMB int64) (int64, error) {
	if requestedMB < 0 {
		return 0, fmt.Errorf("%w: negative max_workspace_mb %d", ErrWorkspaceSizeLimitExceeded, requestedMB)
	}
	limitMB := requestedMB
	if limitMB == 0 {
		limitMB = p.defaultMaxMB
	}
	if limitMB <= 0 {
		return 0, fmt.Errorf("%w: max_workspace_mb must be positive", ErrWorkspaceSizeLimitExceeded)
	}
	if limitMB > p.hardMaxMB {
		return 0, fmt.Errorf("%w: requested %d MiB exceeds hard cap %d MiB",
			ErrWorkspaceSizeLimitExceeded, limitMB, p.hardMaxMB)
	}
	return limitMB * bytesPerMiB, nil
}

type bindingMetaCtxKey struct{}

// BindingMeta holds caller identity metadata propagated to TokenSource via ctx.
type BindingMeta struct {
	Principal string
	SessionID string
}

// WithBindingMeta attaches principal and session metadata to ctx for TokenSource.
func WithBindingMeta(ctx context.Context, meta BindingMeta) context.Context {
	if strings.TrimSpace(meta.Principal) == "" && strings.TrimSpace(meta.SessionID) == "" {
		return ctx
	}
	return context.WithValue(ctx, bindingMetaCtxKey{}, BindingMeta{
		Principal: strings.TrimSpace(meta.Principal),
		SessionID: strings.TrimSpace(meta.SessionID),
	})
}

// BindingMetaFromContext extracts BindingMeta attached to ctx, if any.
func BindingMetaFromContext(ctx context.Context) BindingMeta {
	if ctx == nil {
		return BindingMeta{}
	}
	m, _ := ctx.Value(bindingMetaCtxKey{}).(BindingMeta)
	return m
}

func (p *WebDAVProvider) resolveToken(ctx context.Context, binding Binding, spec FilesSpec, mode Mode) (secret.Token, error) {
	if !binding.Token.Empty() {
		return binding.Token, nil
	}
	if p.tokenSource == nil {
		return secret.Token{}, ErrMissingCredentials
	}
	if binding.TenantID != "" {
		ctx = cp.WithTenantID(ctx, binding.TenantID)
	}
	ctx = WithBindingMeta(ctx, BindingMeta{
		Principal: binding.Principal,
		SessionID: binding.SessionID,
	})
	tok, err := p.tokenSource.TokenForBinding(ctx, spec, mode)
	if err != nil {
		return secret.Token{}, fmt.Errorf("acquire WebDAV token: %w", err)
	}
	if tok.Empty() {
		return secret.Token{}, ErrMissingCredentials
	}
	return tok, nil
}

func (p *WebDAVProvider) remoteScopePath(spec FilesSpec) string {
	base := p.spacePrefix + "/" + spec.Space
	if spec.Subpath != "" {
		base += "/" + spec.Subpath
	}
	return base
}

func (p *WebDAVProvider) remoteFilePath(spec FilesSpec, relPath string) string {
	return p.remoteScopePath(spec) + "/" + relPath
}

// Materialize downloads only the bound files://<space>/<subpath> into targetDir
// with strict subpath confinement, fail-closed max_workspace_mb checks, and
// zero WebDAV credentials inside targetDir or SandboxEnv.
func (p *WebDAVProvider) Materialize(
	ctx context.Context,
	binding Binding,
	targetDir string,
) (*MaterializedWorkspace, error) {
	spec, err := ParseFilesURI(binding.URI)
	if err != nil {
		return nil, err
	}
	mode, err := ParseMode(string(binding.Mode))
	if err != nil {
		return nil, err
	}
	maxBytes, err := p.effectiveMaxBytes(binding.MaxWorkspaceMB)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(targetDir) == "" {
		return nil, fmt.Errorf("%w: empty targetDir", ErrInvalidURI)
	}

	token, err := p.resolveToken(ctx, binding, spec, mode)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		return nil, fmt.Errorf("create target workspace dir: %w", err)
	}
	absTarget, err := filepath.Abs(targetDir)
	if err != nil {
		return nil, fmt.Errorf("resolve target dir: %w", err)
	}

	scopePath := p.remoteScopePath(spec)
	scopeFullHrefPath := p.client.BasePath() + scopePath

	// Walk the scoped WebDAV tree recursively using Depth: 1.
	type remoteFile struct {
		relPath       string
		remotePath    string
		etag          string
		contentLength int64
		lastModified  time.Time
	}

	var dirs []string
	var files []remoteFile
	queue := []string{""}
	visited := map[string]bool{"": true}
	var declaredTotalBytes int64

	for len(queue) > 0 {
		curRel := queue[0]
		queue = queue[1:]

		curRemote := scopePath
		if curRel != "" {
			curRemote += "/" + curRel
		}
		if !strings.HasSuffix(curRemote, "/") {
			curRemote += "/"
		}

		entries, pfErr := p.client.Propfind(ctx, curRemote, "1", token)
		if pfErr != nil {
			return nil, pfErr
		}
		for _, entry := range entries {
			rel, isSelf, confErr := ConfineRemoteHref(scopeFullHrefPath, entry.Href)
			if confErr != nil {
				return nil, confErr
			}
			if isSelf || rel == curRel {
				continue
			}
			// Guard against server returning entries outside the queried subtree.
			if curRel != "" && !strings.HasPrefix(rel, curRel+"/") {
				return nil, fmt.Errorf("%w: WebDAV entry %q outside queried folder %q",
					ErrPathTraversal, rel, curRel)
			}
			if entry.IsDir {
				if !visited[rel] {
					visited[rel] = true
					dirs = append(dirs, rel)
					queue = append(queue, rel)
				}
				continue
			}

			if entry.ContentLength > 0 {
				if entry.ContentLength > maxBytes-declaredTotalBytes {
					return nil, fmt.Errorf("%w: remote scope %q declared size exceeds limit %d bytes",
						ErrWorkspaceSizeLimitExceeded, spec.CanonicalURI(), maxBytes)
				}
				declaredTotalBytes += entry.ContentLength
			}
			files = append(files, remoteFile{
				relPath:       rel,
				remotePath:    p.remoteFilePath(spec, rel),
				etag:          entry.ETag,
				contentLength: entry.ContentLength,
				lastModified:  entry.LastModified,
			})
		}
	}

	sort.Strings(dirs)
	sort.Slice(files, func(i, j int) bool { return files[i].relPath < files[j].relPath })

	// Create subdirectories first.
	for _, relDir := range dirs {
		localDir, confErr := ConfineLocalPath(absTarget, relDir)
		if confErr != nil {
			return nil, confErr
		}
		if mkErr := os.MkdirAll(localDir, 0o700); mkErr != nil {
			return nil, fmt.Errorf("mkdir %q: %w", relDir, mkErr)
		}
	}

	// Download files while strictly enforcing the cumulative byte budget.
	snapshots := make(map[string]FileSnapshot, len(files))
	var actualTotalBytes int64
	cleanupPartial := func() {
		_ = restoreWritable(absTarget)
		for rel := range snapshots {
			if pth, cErr := ConfineLocalPath(absTarget, rel); cErr == nil {
				_ = os.Remove(pth)
			}
		}
	}

	for _, rf := range files {
		remaining := maxBytes - actualTotalBytes
		if remaining < 0 {
			cleanupPartial()
			return nil, fmt.Errorf("%w: workspace exceeded %d bytes", ErrWorkspaceSizeLimitExceeded, maxBytes)
		}
		data, getETag, getErr := p.client.Get(ctx, rf.remotePath, remaining, token)
		if getErr != nil {
			cleanupPartial()
			return nil, getErr
		}
		actualTotalBytes += int64(len(data))
		if actualTotalBytes > maxBytes {
			cleanupPartial()
			return nil, fmt.Errorf("%w: downloaded %d bytes exceeds limit %d bytes",
				ErrWorkspaceSizeLimitExceeded, actualTotalBytes, maxBytes)
		}

		localPath, confErr := ConfineLocalPath(absTarget, rf.relPath)
		if confErr != nil {
			cleanupPartial()
			return nil, confErr
		}
		if mkErr := os.MkdirAll(filepath.Dir(localPath), 0o700); mkErr != nil {
			cleanupPartial()
			return nil, fmt.Errorf("mkdir parent for %q: %w", rf.relPath, mkErr)
		}

		filePerm := os.FileMode(0o600)
		if mode == ModeReadOnly {
			filePerm = 0o444
		}
		if writeErr := os.WriteFile(localPath, data, filePerm); writeErr != nil {
			cleanupPartial()
			return nil, fmt.Errorf("write %q: %w", rf.relPath, writeErr)
		}
		if !rf.lastModified.IsZero() {
			_ = os.Chtimes(localPath, rf.lastModified, rf.lastModified)
		}

		etag := getETag
		if etag == "" {
			etag = rf.etag
		}
		snapshots[rf.relPath] = FileSnapshot{
			RelPath: rf.relPath,
			ETag:    etag,
			SHA256:  sha256Hex(data),
			Size:    int64(len(data)),
			ModTime: rf.lastModified,
		}
	}

	normBinding := binding
	normBinding.URI = spec.CanonicalURI()
	normBinding.Mode = mode
	if normBinding.MountPath == "" {
		normBinding.MountPath = "/workspace"
	}
	// Strip the token from the exported Binding copy so callers inspecting
	// MaterializedWorkspace.Binding cannot accidentally pass it into a sandbox.
	normBinding.Token = secret.Token{}

	p.logger.Info("materialized files:// workspace",
		slog.String("uri", spec.CanonicalURI()),
		slog.String("mode", string(mode)),
		slog.Int("files", len(snapshots)),
		slog.Int64("bytes", actualTotalBytes),
		slog.String("session_id", binding.SessionID),
		slog.Any("token", token), // secret.Token logs strictly as "[redacted]"
	)

	return &MaterializedWorkspace{
		Binding:    normBinding,
		Scope:      spec,
		LocalDir:   absTarget,
		SandboxEnv: map[string]string{}, // Explicitly zero WebDAV credentials in sandbox env.
		Files:      snapshots,
		TotalBytes: actualTotalBytes,
		ReadOnly:   mode == ModeReadOnly,
		MaxBytes:   maxBytes,
		token:      token,
	}, nil
}

// Checkpoint syncs local edits back to WebDAV via conditional ETag requests.
//
//   - Read-only workspaces reject any local mutation fail-closed with
//     ErrReadOnlyWorkspace and issue zero mutating WebDAV requests.
//   - Read-write workspaces enforce max_workspace_mb fail-closed before uploading,
//     reject symlinks/traversal, upload modified files with If-Match, upload new
//     files with If-None-Match: *, delete removed files with If-Match, and
//     preserve any 412 Precondition Failed collision as a non-destructive
//     conflict copy while surfacing ConflictNotices to the session.
func (p *WebDAVProvider) Checkpoint(
	ctx context.Context,
	ws *MaterializedWorkspace,
) (*SyncResult, error) {
	if ws == nil || strings.TrimSpace(ws.LocalDir) == "" {
		return nil, fmt.Errorf("%w: workspace is not materialized", ErrInvalidURI)
	}

	if ws.ReadOnly {
		localFiles, _, err := scanLocalWorkspace(ws.LocalDir, 0, ws.Files)
		if err != nil {
			return nil, err
		}
		if err := verifyUnmodifiedReadOnly(ws.Files, localFiles); err != nil {
			return nil, err
		}
		return &SyncResult{Unchanged: len(ws.Files)}, nil
	}

	maxBytes := ws.MaxBytes
	if maxBytes <= 0 {
		var limErr error
		maxBytes, limErr = p.effectiveMaxBytes(ws.Binding.MaxWorkspaceMB)
		if limErr != nil {
			return nil, limErr
		}
	}

	localFiles, totalLocalBytes, err := scanLocalWorkspace(ws.LocalDir, maxBytes, nil)
	if err != nil {
		return nil, err
	}
	if totalLocalBytes > maxBytes {
		return nil, fmt.Errorf("%w: local workspace size %d exceeds limit %d bytes",
			ErrWorkspaceSizeLimitExceeded, totalLocalBytes, maxBytes)
	}

	token := ws.token
	if token.Empty() {
		var tokErr error
		token, tokErr = p.resolveToken(ctx, ws.Binding, ws.Scope, ModeReadWrite)
		if tokErr != nil {
			return nil, tokErr
		}
		ws.token = token
	}

	result := &SyncResult{}
	ensuredDirs := map[string]bool{"": true}

	// Deterministic traversal order across all local paths.
	localPaths := make([]string, 0, len(localFiles))
	for rel := range localFiles {
		localPaths = append(localPaths, rel)
	}
	sort.Strings(localPaths)

	for _, rel := range localPaths {
		lf := localFiles[rel]
		base, existed := ws.Files[rel]
		if existed && base.SHA256 == lf.sha256 {
			result.Unchanged++
			continue
		}

		if err := p.ensureRemoteParentDirs(ctx, ws.Scope, rel, ensuredDirs, token); err != nil {
			return result, err
		}

		remotePath := p.remoteFilePath(ws.Scope, rel)
		opts := PutOptions{}
		if existed && base.ETag != "" {
			opts.IfMatch = base.ETag
		} else if !existed {
			opts.IfNoneMatch = "*"
		}

		putRes, putErr := p.client.Put(ctx, remotePath, lf.data, opts, token)
		if putErr == nil {
			newETag := putRes.ETag
			if newETag == "" {
				if headETag, hErr := p.client.Head(ctx, remotePath, token); hErr == nil {
					newETag = headETag
				}
			}
			ws.Files[rel] = FileSnapshot{
				RelPath: rel,
				ETag:    newETag,
				SHA256:  lf.sha256,
				Size:    int64(len(lf.data)),
				ModTime: p.clock(),
			}
			result.Uploaded = append(result.Uploaded, rel)
			result.BytesSynced += int64(len(lf.data))
			continue
		}

		precondErr, ok := errors.AsType[*PreconditionError](putErr)
		if !ok {
			return result, putErr
		}

		// 412 Precondition Failed: preserve local edits in a non-destructive
		// conflict copy without overwriting the concurrent upstream revision.
		notice, copyErr := p.writeConflictCopy(ctx, ws, rel, lf.data, base.ETag, precondErr.ServerETag, ensuredDirs, token)
		if copyErr != nil {
			return result, copyErr
		}
		result.Conflicts = append(result.Conflicts, notice)
		result.Notices = append(result.Notices, notice.Message)
		result.BytesSynced += int64(len(lf.data))
		if p.onConflict != nil {
			p.onConflict(ctx, notice)
		}
	}

	// Handle files deleted inside the sandbox.
	baselinePaths := make([]string, 0, len(ws.Files))
	for rel := range ws.Files {
		baselinePaths = append(baselinePaths, rel)
	}
	sort.Strings(baselinePaths)

	for _, rel := range baselinePaths {
		if _, stillLocal := localFiles[rel]; stillLocal {
			continue
		}
		// Never treat a conflict copy we just created as a deletion.
		if slices.ContainsFunc(result.Conflicts, func(c ConflictNotice) bool { return c.ConflictCopyPath == rel }) {
			continue
		}
		base := ws.Files[rel]
		remotePath := p.remoteFilePath(ws.Scope, rel)
		delErr := p.client.Delete(ctx, remotePath, base.ETag, token)
		if delErr == nil {
			delete(ws.Files, rel)
			result.Deleted = append(result.Deleted, rel)
			continue
		}
		precondErr, ok := errors.AsType[*PreconditionError](delErr)
		if !ok {
			return result, delErr
		}
		// Remote file changed concurrently: do NOT clobber/delete upstream revision.
		now := p.clock()
		notice := ConflictNotice{
			Path:       rel,
			BaseETag:   base.ETag,
			ServerETag: precondErr.ServerETag,
			Reason:     "412 Precondition Failed: remote file modified concurrently; local deletion skipped",
			Message: fmt.Sprintf(
				"Conflict on %q: remote file changed concurrently (base ETag %s, server ETag %s); kept upstream revision instead of deleting",
				rel, base.ETag, precondErr.ServerETag,
			),
			DetectedAt: now,
		}
		result.Conflicts = append(result.Conflicts, notice)
		result.Notices = append(result.Notices, notice.Message)
		if p.onConflict != nil {
			p.onConflict(ctx, notice)
		}
	}

	ws.TotalBytes = totalLocalBytes
	p.logger.Info("checkpointed files:// workspace",
		slog.String("uri", ws.Scope.CanonicalURI()),
		slog.Int("uploaded", len(result.Uploaded)),
		slog.Int("deleted", len(result.Deleted)),
		slog.Int("conflicts", len(result.Conflicts)),
		slog.Int("unchanged", result.Unchanged),
		slog.Int64("bytes_synced", result.BytesSynced),
		slog.Any("token", token),
	)
	return result, nil
}

// Cleanup restores permissions on read-only files, removes ws.LocalDir, and
// zeroes worker-held token references.
func (p *WebDAVProvider) Cleanup(_ context.Context, ws *MaterializedWorkspace) error {
	if ws == nil {
		return nil
	}
	ws.token = secret.Token{}
	if ws.LocalDir == "" {
		return nil
	}
	_ = restoreWritable(ws.LocalDir)
	return os.RemoveAll(ws.LocalDir)
}

func (p *WebDAVProvider) ensureRemoteParentDirs(
	ctx context.Context,
	spec FilesSpec,
	relPath string,
	ensured map[string]bool,
	token secret.Token,
) error {
	dir := path.Dir(relPath)
	if dir == "." || dir == "" || ensured[dir] {
		return nil
	}
	parts := strings.Split(dir, "/")
	cur := ""
	for _, seg := range parts {
		if cur == "" {
			cur = seg
		} else {
			cur += "/" + seg
		}
		if ensured[cur] {
			continue
		}
		if err := p.client.Mkcol(ctx, p.remoteFilePath(spec, cur), token); err != nil {
			return err
		}
		ensured[cur] = true
	}
	return nil
}

func (p *WebDAVProvider) writeConflictCopy(
	ctx context.Context,
	ws *MaterializedWorkspace,
	origRelPath string,
	data []byte,
	baseETag string,
	serverETag string,
	ensuredDirs map[string]bool,
	token secret.Token,
) (ConflictNotice, error) {
	now := p.clock().UTC()
	ts := now.Format("20060102T150405Z")
	sessionTag := sanitizeConflictTag(ws.Binding.SessionID)
	if sessionTag == "" {
		sessionTag = "session"
	}

	var chosenRel string
	var putRes PutResult
	for attempt := range 16 {
		candidate := conflictCopyRelPath(origRelPath, sessionTag, ts, attempt)
		if _, err := ValidateRelPath(candidate); err != nil {
			return ConflictNotice{}, err
		}
		if err := p.ensureRemoteParentDirs(ctx, ws.Scope, candidate, ensuredDirs, token); err != nil {
			return ConflictNotice{}, err
		}
		res, err := p.client.Put(ctx, p.remoteFilePath(ws.Scope, candidate), data, PutOptions{IfNoneMatch: "*"}, token)
		if err == nil {
			chosenRel = candidate
			putRes = res
			break
		}
		if _, isPrecond := errors.AsType[*PreconditionError](err); isPrecond {
			continue
		}
		return ConflictNotice{}, fmt.Errorf("upload conflict copy %q: %w", candidate, err)
	}
	if chosenRel == "" {
		return ConflictNotice{}, fmt.Errorf("could not allocate unique conflict copy path for %q", origRelPath)
	}

	// Mirror the conflict copy inside LocalDir so the session can inspect both copies.
	localCopyPath, confErr := ConfineLocalPath(ws.LocalDir, chosenRel)
	if confErr != nil {
		return ConflictNotice{}, confErr
	}
	if err := os.WriteFile(localCopyPath, data, 0o600); err != nil {
		return ConflictNotice{}, fmt.Errorf("write local conflict copy %q: %w", chosenRel, err)
	}
	ws.Files[chosenRel] = FileSnapshot{
		RelPath: chosenRel,
		ETag:    putRes.ETag,
		SHA256:  sha256Hex(data),
		Size:    int64(len(data)),
		ModTime: now,
	}

	if serverETag == "" {
		if hETag, hErr := p.client.Head(ctx, p.remoteFilePath(ws.Scope, origRelPath), token); hErr == nil {
			serverETag = hETag
		}
	}

	notice := ConflictNotice{
		Path:             origRelPath,
		ConflictCopyPath: chosenRel,
		BaseETag:         baseETag,
		ServerETag:       serverETag,
		Reason:           "412 Precondition Failed: remote file modified concurrently",
		Message: fmt.Sprintf(
			"Conflict on %q (412 Precondition Failed): remote file was modified concurrently; preserved your changes in %q without overwriting upstream",
			origRelPath, chosenRel,
		),
		DetectedAt: now,
	}
	return notice, nil
}

func conflictCopyRelPath(origRel, sessionTag, timestamp string, attempt int) string {
	dir := path.Dir(origRel)
	base := path.Base(origRel)
	ext := path.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if stem == "" {
		// Dotfiles such as ".env" have empty stem under path.Ext.
		stem = base
		ext = ""
	}
	suffix := fmt.Sprintf(".conflict-%s-%s", sessionTag, timestamp)
	if attempt > 0 {
		suffix = fmt.Sprintf("%s-%d", suffix, attempt+1)
	}
	name := stem + suffix + ext
	if dir == "." || dir == "" {
		return name
	}
	return dir + "/" + name
}

func sanitizeConflictTag(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw) && b.Len() < 24; i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	return b.String()
}

type localFileData struct {
	relPath string
	data    []byte
	sha256  string
}

func scanLocalWorkspace(rootDir string, maxBytes int64, roBaseline map[string]FileSnapshot) (map[string]localFileData, int64, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, 0, fmt.Errorf("resolve local workspace: %w", err)
	}
	info, err := os.Lstat(absRoot)
	if err != nil {
		return nil, 0, fmt.Errorf("stat local workspace: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, 0, fmt.Errorf("%w: local workspace root must be a real directory", ErrSymlinkRefused)
	}

	root, err := os.OpenRoot(absRoot)
	if err != nil {
		return nil, 0, fmt.Errorf("open workspace root: %w", err)
	}
	defer func() { _ = root.Close() }()

	files := make(map[string]localFileData)
	var totalBytes int64

	walkErr := filepath.WalkDir(absRoot, func(current string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if current == absRoot {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, current)
		}
		relOS, relErr := filepath.Rel(absRoot, current)
		if relErr != nil {
			return relErr
		}
		relPOSIX := filepath.ToSlash(relOS)
		if _, vErr := ValidateRelPath(relPOSIX); vErr != nil {
			return vErr
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%w: non-regular file %q refused", ErrPathTraversal, relPOSIX)
		}
		if _, confErr := ConfineLocalPath(absRoot, relPOSIX); confErr != nil {
			return confErr
		}
		fi, infoErr := d.Info()
		if infoErr != nil {
			return fmt.Errorf("stat local workspace file %q: %w", relPOSIX, infoErr)
		}
		var readLimit int64
		if roBaseline != nil {
			base, ok := roBaseline[relPOSIX]
			if !ok {
				return fmt.Errorf("%w: new file %q created in read-only workspace", ErrReadOnlyWorkspace, relPOSIX)
			}
			if fi.Size() != base.Size {
				return fmt.Errorf("%w: file %q modified in read-only workspace", ErrReadOnlyWorkspace, relPOSIX)
			}
			readLimit = base.Size
		} else if maxBytes > 0 {
			if fi.Size() > maxBytes-totalBytes {
				return fmt.Errorf("%w: local workspace file %q exceeds limit %d bytes",
					ErrWorkspaceSizeLimitExceeded, relPOSIX, maxBytes)
			}
			readLimit = maxBytes - totalBytes
		}

		f, openErr := root.Open(relPOSIX)
		if openErr != nil {
			return fmt.Errorf("open local workspace file %q: %w", relPOSIX, openErr)
		}
		var data []byte
		var readErr error
		if roBaseline != nil || maxBytes > 0 {
			data, readErr = io.ReadAll(io.LimitReader(f, readLimit+1))
		} else {
			data, readErr = io.ReadAll(f)
		}
		_ = f.Close()
		if readErr != nil {
			return fmt.Errorf("read local workspace file %q: %w", relPOSIX, readErr)
		}
		if roBaseline != nil && int64(len(data)) != readLimit {
			return fmt.Errorf("%w: file %q modified in read-only workspace", ErrReadOnlyWorkspace, relPOSIX)
		}
		if maxBytes > 0 && int64(len(data)) > readLimit {
			return fmt.Errorf("%w: local workspace size exceeds limit %d bytes",
				ErrWorkspaceSizeLimitExceeded, maxBytes)
		}
		totalBytes += int64(len(data))
		files[relPOSIX] = localFileData{
			relPath: relPOSIX,
			data:    data,
			sha256:  sha256Hex(data),
		}
		return nil
	})
	if walkErr != nil {
		return nil, 0, walkErr
	}
	return files, totalBytes, nil
}

func verifyUnmodifiedReadOnly(baseline map[string]FileSnapshot, local map[string]localFileData) error {
	for rel, lf := range local {
		base, ok := baseline[rel]
		if !ok {
			return fmt.Errorf("%w: new file %q created in read-only workspace", ErrReadOnlyWorkspace, rel)
		}
		if base.SHA256 != lf.sha256 {
			return fmt.Errorf("%w: file %q modified in read-only workspace", ErrReadOnlyWorkspace, rel)
		}
	}
	for rel := range baseline {
		if _, ok := local[rel]; !ok {
			return fmt.Errorf("%w: file %q deleted in read-only workspace", ErrReadOnlyWorkspace, rel)
		}
	}
	return nil
}

func restoreWritable(rootDir string) error {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	return fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil || rel == "." {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			_ = root.Chmod(rel, 0o700)
		} else {
			_ = root.Chmod(rel, 0o600)
		}
		return nil
	})
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
