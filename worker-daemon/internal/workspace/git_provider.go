package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
)

const gitScheme = "git"

var (
	gitHostRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]{0,127}$`)
	gitSegRe  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	gitRefRe  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)
)

// GitSpec is the parsed target of a git://<host>/<owner>/<repo>[@<ref>] URI.
type GitSpec struct {
	Host  string
	Owner string
	Repo  string
	Ref   string
}

// RepoPath returns "<owner>/<repo>".
func (s GitSpec) RepoPath() string {
	return s.Owner + "/" + s.Repo
}

// CanonicalURI returns the normalized git:// URI.
func (s GitSpec) CanonicalURI() string {
	base := fmt.Sprintf("%s://%s/%s/%s", gitScheme, s.Host, s.Owner, s.Repo)
	if s.Ref != "" {
		return base + "@" + s.Ref
	}
	return base
}

// DefaultCloneURL returns the HTTPS clone URL for this git repository.
func (s GitSpec) DefaultCloneURL() string {
	return fmt.Sprintf("https://%s/%s/%s.git", s.Host, s.Owner, s.Repo)
}

// ParseGitURI parses and strictly validates a git://<host>/<owner>/<repo>[@<ref>] URI.
// It fails closed on embedded credentials, query strings, fragments, traversal
// sequences, leading dashes in refs, and malformed segments.
func ParseGitURI(raw string) (GitSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return GitSpec{}, fmt.Errorf("%w: empty URI", ErrInvalidURI)
	}
	if hasControlOrBackslash(trimmed) || hasEncodedTraversal(trimmed) {
		return GitSpec{}, fmt.Errorf("%w: unsafe characters in git:// URI", ErrPathTraversal)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return GitSpec{}, fmt.Errorf("%w: %w", ErrInvalidURI, err)
	}
	if !strings.EqualFold(u.Scheme, gitScheme) {
		return GitSpec{}, fmt.Errorf("%w: expected scheme %q, got %q", ErrInvalidURI, gitScheme, u.Scheme)
	}
	if u.User != nil {
		return GitSpec{}, fmt.Errorf("%w: embedded credentials are forbidden in git:// URI", ErrInvalidURI)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return GitSpec{}, fmt.Errorf("%w: query strings and fragments are forbidden in git:// URI", ErrInvalidURI)
	}
	if strings.Contains(u.Host, ":") {
		return GitSpec{}, fmt.Errorf("%w: port is forbidden in git:// URI", ErrInvalidURI)
	}
	host := u.Host
	if !gitHostRe.MatchString(host) || strings.Contains(host, "..") {
		return GitSpec{}, fmt.Errorf("%w: invalid git host %q", ErrInvalidURI, host)
	}
	rawPath := strings.TrimPrefix(u.EscapedPath(), "/")
	rawPath = strings.TrimSuffix(rawPath, "/")
	if rawPath == "" || strings.Contains(rawPath, "//") {
		return GitSpec{}, fmt.Errorf("%w: expected git://<host>/<owner>/<repo>[@<ref>]", ErrInvalidURI)
	}
	parts := strings.Split(rawPath, "/")
	if len(parts) != 2 {
		return GitSpec{}, fmt.Errorf("%w: expected git://<host>/<owner>/<repo>[@<ref>]", ErrInvalidURI)
	}
	owner, err := url.PathUnescape(parts[0])
	if err != nil || !gitSegRe.MatchString(owner) || owner == "." || owner == ".." || strings.Contains(owner, "..") {
		return GitSpec{}, fmt.Errorf("%w: invalid git owner %q", ErrInvalidURI, parts[0])
	}
	repoAndRef, err := url.PathUnescape(parts[1])
	if err != nil {
		return GitSpec{}, fmt.Errorf("%w: invalid git repo %q", ErrInvalidURI, parts[1])
	}
	repo, ref, hasAt := strings.Cut(repoAndRef, "@")
	repo = strings.TrimSuffix(repo, ".git")
	if !gitSegRe.MatchString(repo) || repo == "." || repo == ".." || strings.Contains(repo, "..") {
		return GitSpec{}, fmt.Errorf("%w: invalid git repo %q", ErrInvalidURI, repo)
	}
	if hasAt {
		if ref == "" || strings.HasPrefix(ref, "-") || strings.Contains(ref, "..") || !gitRefRe.MatchString(ref) {
			return GitSpec{}, fmt.Errorf("%w: invalid git ref %q", ErrInvalidURI, ref)
		}
	}
	return GitSpec{Host: host, Owner: owner, Repo: repo, Ref: ref}, nil
}

// GitProviderConfig configures a GitProvider.
type GitProviderConfig struct {
	// ResolveCloneURL optionally maps a parsed GitSpec to a local or mirror
	// clone URL (e.g. a local bare repo in tests or an internal forge mirror).
	// When nil, GitSpec.DefaultCloneURL() is used.
	ResolveCloneURL func(GitSpec) (string, error)
	// SeedBundleFetcher optionally hydrates repositories from credential-free
	// Control Plane Seed Bundles instead of cloning directly from a remote forge.
	// When configured, it returns the path to a local git bundle file (and an
	// optional cleanup func) that is cloned into targetDir with zero raw forge credentials.
	SeedBundleFetcher func(ctx context.Context, spec GitSpec, binding Binding) (bundlePath string, cleanup func(), err error)
	// EgressProxyURL optionally routes remote HTTPS git clones strictly through
	// Control Plane Egress + Credential Proxy (never passing raw forge PATs).
	EgressProxyURL string
	// EgressTokenFunc optionally mints a short-lived flow="egress" attempt token
	// used to authenticate to EgressProxyURL (Proxy-Authorization / http.proxy).
	EgressTokenFunc func(ctx context.Context, spec GitSpec, binding Binding) (string, error)
	// RequireEgress refuses raw worker-side forge tokens in binding.Token and
	// requires SeedBundleFetcher or EgressProxyURL for remote HTTPS clones.
	RequireEgress bool
	// Checkpoints stores git bundle + dirty working-tree snapshots for
	// hibernation and transparent auto-resume.
	Checkpoints CheckpointStore
	// MaxWorkspaceMB bounds the materialized/checkpointed working tree size.
	MaxWorkspaceMB int64
}

// GitProvider implements WorkspaceProvider for git://<host>/<owner>/<repo>[@<ref>]
// workspaces with bundle+diff checkpointing and transparent resume.
type GitProvider struct {
	resolveURL        func(GitSpec) (string, error)
	seedBundleFetcher func(ctx context.Context, spec GitSpec, binding Binding) (string, func(), error)
	egressProxyURL    string
	egressTokenFunc   func(ctx context.Context, spec GitSpec, binding Binding) (string, error)
	requireEgress     bool
	checkpoints       CheckpointStore
	maxWorkspaceMB    int64
}

// NewGitProvider constructs a git:// WorkspaceProvider.
func NewGitProvider(cfg GitProviderConfig) *GitProvider {
	maxMB := cfg.MaxWorkspaceMB
	if maxMB <= 0 {
		maxMB = DefaultMaxWorkspaceMB
	}
	return &GitProvider{
		resolveURL:        cfg.ResolveCloneURL,
		seedBundleFetcher: cfg.SeedBundleFetcher,
		egressProxyURL:    strings.TrimSpace(cfg.EgressProxyURL),
		egressTokenFunc:   cfg.EgressTokenFunc,
		requireEgress:     cfg.RequireEgress,
		checkpoints:       cfg.Checkpoints,
		maxWorkspaceMB:    maxMB,
	}
}

// Scheme returns "git".
func (p *GitProvider) Scheme() string { return gitScheme }

// Validate checks a git:// binding fail-closed.
func (p *GitProvider) Validate(binding Binding) error {
	if _, err := ParseGitURI(binding.URI); err != nil {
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

func (p *GitProvider) effectiveMaxBytes(binding Binding) int64 {
	mb := p.maxWorkspaceMB
	if mb <= 0 {
		mb = DefaultMaxWorkspaceMB
	}
	if binding.MaxWorkspaceMB > 0 && binding.MaxWorkspaceMB < mb {
		mb = binding.MaxWorkspaceMB
	}
	return mb * 1024 * 1024
}

type gitCheckpointManifest struct {
	URI           string   `json:"uri"`
	HeadSHA       string   `json:"head_sha"`
	Branch        string   `json:"branch"`
	DirtyFiles    []string `json:"dirty_files,omitempty"`
	DeletedFiles  []string `json:"deleted_files,omitempty"`
	HasBundle     bool     `json:"has_bundle"`
	HasDirtyFiles bool     `json:"has_dirty_files"`
}

// Materialize clones the git repository into targetDir (or restores it from
// binding.CheckpointRef if resuming a hibernated session). Credentials remain
// strictly worker-side and are never written into targetDir or SandboxEnv.
func (p *GitProvider) Materialize(ctx context.Context, binding Binding, targetDir string) (*MaterializedWorkspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.Validate(binding); err != nil {
		return nil, err
	}
	spec, err := ParseGitURI(binding.URI)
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
	if err := os.MkdirAll(filepath.Dir(targetDir), 0o700); err != nil {
		return nil, fmt.Errorf("workspace: create git parent dir: %w", err)
	}
	maxBytes := p.effectiveMaxBytes(binding)

	ref := strings.TrimSpace(binding.CheckpointRef)
	if ref != "" {
		if p.checkpoints == nil {
			return nil, fmt.Errorf("%w: checkpoint store not configured for git resume", ErrCheckpointNotFound)
		}
		blob, err := p.checkpoints.Get(ctx, ref)
		if err != nil {
			return nil, err
		}
		if err := restoreGitCheckpoint(ctx, targetDir, blob, maxBytes); err != nil {
			return nil, err
		}
	} else if p.seedBundleFetcher != nil {
		bundlePath, cleanup, ferr := p.seedBundleFetcher(ctx, spec, binding)
		if ferr != nil {
			return nil, fmt.Errorf("workspace: fetch git seed bundle: %w", ferr)
		}
		if cleanup != nil {
			defer cleanup()
		}
		if err := cloneGitRepo(ctx, bundlePath, spec.Ref, targetDir, "", ""); err != nil {
			return nil, err
		}
	} else {
		cloneURL := spec.DefaultCloneURL()
		if p.resolveURL != nil {
			resolved, rerr := p.resolveURL(spec)
			if rerr != nil {
				return nil, fmt.Errorf("workspace: resolve git clone URL: %w", rerr)
			}
			cloneURL = resolved
		}
		proxyURL := p.egressProxyURL
		token := ""
		if proxyURL != "" {
			if p.egressTokenFunc != nil {
				etok, terr := p.egressTokenFunc(ctx, spec, binding)
				if terr != nil {
					return nil, fmt.Errorf("workspace: mint git egress token: %w", terr)
				}
				proxyURL, err = injectProxyCredentials(proxyURL, etok)
				if err != nil {
					return nil, err
				}
			}
		} else if p.requireEgress && isRemoteHTTPURL(cloneURL) {
			return nil, errors.New("workspace: git remote clone requires SeedBundleFetcher or EgressProxyURL (raw worker forge token bypass is forbidden)")
		} else {
			token = binding.Token.Reveal()
		}
		if err := cloneGitRepo(ctx, cloneURL, spec.Ref, targetDir, token, proxyURL); err != nil {
			return nil, err
		}
	}

	totalBytes, err := measureWorkingTreeBytes(targetDir, maxBytes)
	if err != nil {
		return nil, err
	}
	headSHA, _ := runGitOutput(ctx, targetDir, "rev-parse", "HEAD")

	mountPath := binding.MountPath
	if mountPath == "" {
		mountPath = "/workspace"
	}
	normBinding := binding
	normBinding.URI = spec.CanonicalURI()
	normBinding.Mode = mode
	normBinding.MountPath = mountPath
	// Strip the token from the exported Binding copy so callers inspecting
	// MaterializedWorkspace.Binding cannot accidentally leak it into a sandbox.
	normBinding.Token = secret.Token{}

	return &MaterializedWorkspace{
		Binding:       normBinding,
		LocalDir:      targetDir,
		TotalBytes:    totalBytes,
		ReadOnly:      mode == ModeReadOnly,
		MaxBytes:      maxBytes,
		CheckpointRef: ref,
		SandboxEnv: map[string]string{
			"AO_WORKSPACE_SCHEME": gitScheme,
			"AO_WORKSPACE_URI":    spec.CanonicalURI(),
			"AO_WORKSPACE_MOUNT":  mountPath,
			"AO_WORKSPACE_MODE":   string(mode),
		},
		ProviderMeta: map[string]string{
			"git_repo": spec.RepoPath(),
			"git_ref":  spec.Ref,
			"head_sha": strings.TrimSpace(headSHA),
		},
		token: binding.Token,
	}, nil
}

// Checkpoint captures the current git repository (bundle + any uncommitted/untracked
// working-tree edits) into the CheckpointStore so the session can hibernate and
// transparently resume on any worker.
func (p *GitProvider) Checkpoint(ctx context.Context, ws *MaterializedWorkspace) (*SyncResult, error) {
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
	totalBytes, err := measureWorkingTreeBytes(ws.LocalDir, maxBytes)
	if err != nil {
		return nil, err
	}

	blob, dirtyFiles, deletedFiles, headSHA, err := packGitCheckpoint(ctx, ws.LocalDir, ws.Binding.URI, maxBytes)
	if err != nil {
		return nil, err
	}

	res := &SyncResult{
		Uploaded:    dirtyFiles,
		Deleted:     deletedFiles,
		BytesSynced: totalBytes,
	}
	if p.checkpoints != nil {
		key := "git-" + strings.ReplaceAll(ws.ProviderMeta["git_repo"], "/", "-")
		if ws.Binding.SessionID != "" {
			key = "git-" + ws.Binding.SessionID
		}
		ref, err := p.checkpoints.Put(ctx, key, blob)
		if err != nil {
			return nil, err
		}
		ws.CheckpointRef = ref
		res.CheckpointRef = ref
	}
	if ws.ProviderMeta == nil {
		ws.ProviderMeta = map[string]string{}
	}
	ws.ProviderMeta["head_sha"] = headSHA
	ws.TotalBytes = totalBytes
	return res, nil
}

// Cleanup removes the worker-side git working copy and clears any in-memory token.
func (p *GitProvider) Cleanup(_ context.Context, ws *MaterializedWorkspace) error {
	if ws == nil {
		return nil
	}
	ws.token = secret.Token{}
	if ws.LocalDir != "" {
		if err := os.RemoveAll(ws.LocalDir); err != nil {
			return fmt.Errorf("workspace: cleanup git dir: %w", err)
		}
	}
	return nil
}

func cloneGitRepo(ctx context.Context, cloneURL, ref, targetDir, token, proxyURL string) error {
	args := []string{"clone", "--no-hardlinks"}
	if ref != "" {
		if err := validateSafeGitRef(ref); err != nil {
			return err
		}
		args = append(args, "--branch", ref, "--single-branch")
	}
	args = append(args, "--", cloneURL, targetDir)

	cmd := exec.CommandContext(ctx, "git", args...) // #nosec G204 -- args strictly validated
	cmd.Env = gitEnv(token, proxyURL)
	out, err := cmd.CombinedOutput()
	if err != nil {
		// Fallback: ref may be a commit SHA rather than a branch/tag name.
		if ref != "" {
			_ = os.RemoveAll(targetDir)
			cmd2 := exec.CommandContext(ctx, "git", "clone", "--no-hardlinks", "--", cloneURL, targetDir) // #nosec G204 -- validated
			cmd2.Env = gitEnv(token, proxyURL)
			if out2, err2 := cmd2.CombinedOutput(); err2 != nil {
				return fmt.Errorf("workspace: git clone failed: %w: %s", err2, strings.TrimSpace(string(out2)))
			}
			co := exec.CommandContext(ctx, "git", "-C", targetDir, "checkout", "--detach", ref) // #nosec G204 -- validated (no leading dash)
			co.Env = gitEnv("", "")
			if out3, err3 := co.CombinedOutput(); err3 != nil {
				return fmt.Errorf("workspace: git checkout %q failed: %w: %s", ref, err3, strings.TrimSpace(string(out3)))
			}
			return nil
		}
		return fmt.Errorf("workspace: git clone failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func validateSafeGitRef(ref string) error {
	if ref == "" || strings.HasPrefix(ref, "-") || strings.Contains(ref, "..") || !gitRefRe.MatchString(ref) {
		return fmt.Errorf("%w: invalid git ref %q", ErrInvalidURI, ref)
	}
	return nil
}

func isRemoteHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	return strings.EqualFold(u.Scheme, "http") || strings.EqualFold(u.Scheme, "https")
}

func injectProxyCredentials(rawProxyURL, token string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawProxyURL))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("workspace: invalid egress proxy URL %q", rawProxyURL)
	}
	if strings.TrimSpace(token) != "" {
		u.User = url.UserPassword("egress", strings.TrimSpace(token))
	}
	return u.String(), nil
}

func gitEnv(token, proxyURL string) []string {
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"HOME=/nonexistent",
	}
	type cfgPair struct{ k, v string }
	var pairs []cfgPair
	if token != "" {
		pairs = append(pairs, cfgPair{k: "http.extraheader", v: "Authorization: Bearer " + token})
	}
	if proxyURL != "" {
		pairs = append(pairs, cfgPair{k: "http.proxy", v: proxyURL})
	}
	if len(pairs) > 0 {
		env = append(env, fmt.Sprintf("GIT_CONFIG_COUNT=%d", len(pairs)))
		for i, p := range pairs {
			env = append(env,
				fmt.Sprintf("GIT_CONFIG_KEY_%d=%s", i, p.k),
				fmt.Sprintf("GIT_CONFIG_VALUE_%d=%s", i, p.v),
			)
		}
	}
	return env
}

func runGitOutput(ctx context.Context, dir string, args ...string) (string, error) {
	full := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", full...) // #nosec G204 -- fixed git subcommands
	cmd.Env = gitEnv("", "")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func measureWorkingTreeBytes(rootDir string, maxBytes int64) (int64, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return 0, err
	}
	evalRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return 0, err
	}
	var total int64
	err = filepath.WalkDir(evalRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == evalRoot {
			return nil
		}
		rel, _ := filepath.Rel(evalRoot, path)
		relSlash := filepath.ToSlash(rel)
		if relSlash == ".git" || strings.HasPrefix(relSlash, ".git/") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, relSlash)
		}
		if d.IsDir() {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		if info.Mode().IsRegular() {
			total += info.Size()
			if maxBytes > 0 && total > maxBytes {
				return fmt.Errorf("%w: %d bytes exceeds limit %d", ErrWorkspaceSizeLimitExceeded, total, maxBytes)
			}
		}
		return nil
	})
	return total, err
}

func packGitCheckpoint(ctx context.Context, repoDir, uri string, maxBytes int64) (blob []byte, dirtyFiles []string, deletedFiles []string, headSHA string, err error) {
	headOut, err := runGitOutput(ctx, repoDir, "rev-parse", "HEAD")
	if err != nil {
		return nil, nil, nil, "", err
	}
	headSHA = strings.TrimSpace(headOut)
	branchOut, _ := runGitOutput(ctx, repoDir, "symbolic-ref", "--short", "HEAD")
	branch := strings.TrimSpace(branchOut)

	bundleFile, err := os.CreateTemp("", "ao-git-bundle-*.bundle")
	if err != nil {
		return nil, nil, nil, "", err
	}
	bundlePath := bundleFile.Name()
	_ = bundleFile.Close()
	defer func() { _ = os.Remove(bundlePath) }()

	if _, err := runGitOutput(ctx, repoDir, "bundle", "create", bundlePath, "HEAD", "--all"); err != nil {
		return nil, nil, nil, "", err
	}
	bundleBytes, err := os.ReadFile(bundlePath) // #nosec G304 -- temp file we created
	if err != nil {
		return nil, nil, nil, "", err
	}

	// Capture dirty (modified, staged, untracked) and deleted files via porcelain status.
	statusOut, err := runGitOutput(ctx, repoDir, "status", "--porcelain=v1", "-uall")
	if err != nil {
		return nil, nil, nil, "", err
	}
	dirtySet := map[string]struct{}{}
	deletedSet := map[string]struct{}{}
	for line := range strings.SplitSeq(statusOut, "\n") {
		if len(line) < 4 {
			continue
		}
		code := line[:2]
		filePath := strings.TrimSpace(line[3:])
		if idx := strings.Index(filePath, " -> "); idx >= 0 {
			oldName := strings.Trim(filePath[:idx], `"`)
			newName := strings.Trim(filePath[idx+4:], `"`)
			if oldName != "" {
				deletedSet[oldName] = struct{}{}
			}
			filePath = newName
		}
		filePath = strings.Trim(filePath, `"`)
		if filePath == "" {
			continue
		}
		cleanRel, vErr := ValidateRelPath(filePath)
		if vErr != nil {
			return nil, nil, nil, "", vErr
		}
		if code[0] == 'D' || code[1] == 'D' {
			deletedSet[cleanRel] = struct{}{}
			delete(dirtySet, cleanRel)
		} else {
			dirtySet[cleanRel] = struct{}{}
		}
	}
	for f := range dirtySet {
		dirtyFiles = append(dirtyFiles, f)
	}
	for f := range deletedSet {
		deletedFiles = append(deletedFiles, f)
	}
	slices.Sort(dirtyFiles)
	slices.Sort(deletedFiles)

	manifest := gitCheckpointManifest{
		URI:           uri,
		HeadSHA:       headSHA,
		Branch:        branch,
		DirtyFiles:    dirtyFiles,
		DeletedFiles:  deletedFiles,
		HasBundle:     true,
		HasDirtyFiles: len(dirtyFiles) > 0,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return nil, nil, nil, "", err
	}

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)

	writeEntry := func(name string, data []byte) error {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(data))}); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}
	if err := writeEntry("manifest.json", manifestBytes); err != nil {
		return nil, nil, nil, "", err
	}
	if err := writeEntry("repo.bundle", bundleBytes); err != nil {
		return nil, nil, nil, "", err
	}
	var dirtyTotal int64
	for _, rel := range dirtyFiles {
		localPath, cerr := ConfineLocalPath(repoDir, rel)
		if cerr != nil {
			return nil, nil, nil, "", cerr
		}
		data, rerr := os.ReadFile(localPath) // #nosec G304 -- confined without symlinks
		if rerr != nil {
			return nil, nil, nil, "", rerr
		}
		dirtyTotal += int64(len(data))
		if maxBytes > 0 && dirtyTotal > maxBytes {
			return nil, nil, nil, "", fmt.Errorf("%w: dirty checkpoint files exceed %d bytes", ErrWorkspaceSizeLimitExceeded, maxBytes)
		}
		if err := writeEntry("files/"+rel, data); err != nil {
			return nil, nil, nil, "", err
		}
	}
	if err := tw.Close(); err != nil {
		return nil, nil, nil, "", err
	}
	if err := gw.Close(); err != nil {
		return nil, nil, nil, "", err
	}
	return buf.Bytes(), dirtyFiles, deletedFiles, headSHA, nil
}

func restoreGitCheckpoint(ctx context.Context, targetDir string, blob []byte, maxBytes int64) error {
	gr, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		return fmt.Errorf("workspace: decode git checkpoint gzip: %w", err)
	}
	defer func() { _ = gr.Close() }()

	var (
		manifest   gitCheckpointManifest
		hasMan     bool
		bundleData []byte
		dirtyData  = map[string][]byte{}
		dirtyTotal int64
	)
	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("workspace: read git checkpoint tar: %w", err)
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			return fmt.Errorf("%w: %q", ErrSymlinkRefused, hdr.Name)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		switch {
		case hdr.Name == "manifest.json":
			raw, rerr := io.ReadAll(io.LimitReader(tr, 4<<20))
			if rerr != nil {
				return rerr
			}
			if uerr := json.Unmarshal(raw, &manifest); uerr != nil {
				return fmt.Errorf("workspace: decode git checkpoint manifest: %w", uerr)
			}
			hasMan = true
		case hdr.Name == "repo.bundle":
			limit := maxBytes
			if limit <= 0 {
				limit = 256 << 20
			}
			raw, rerr := io.ReadAll(io.LimitReader(tr, limit+1))
			if rerr != nil {
				return rerr
			}
			if int64(len(raw)) > limit {
				return fmt.Errorf("%w: git checkpoint bundle exceeds limit", ErrWorkspaceSizeLimitExceeded)
			}
			bundleData = raw
		case strings.HasPrefix(hdr.Name, "files/"):
			rel := strings.TrimPrefix(hdr.Name, "files/")
			cleanRel, verr := ValidateRelPath(rel)
			if verr != nil {
				return verr
			}
			var raw []byte
			var rerr error
			if maxBytes > 0 {
				limit := maxBytes - dirtyTotal
				if limit < 0 {
					return fmt.Errorf("%w: git checkpoint files exceed limit", ErrWorkspaceSizeLimitExceeded)
				}
				raw, rerr = io.ReadAll(io.LimitReader(tr, limit+1))
				if rerr != nil {
					return rerr
				}
				if int64(len(raw)) > limit {
					return fmt.Errorf("%w: git checkpoint files exceed limit", ErrWorkspaceSizeLimitExceeded)
				}
			} else {
				raw, rerr = io.ReadAll(tr)
				if rerr != nil {
					return rerr
				}
			}
			dirtyTotal += int64(len(raw))
			dirtyData[cleanRel] = raw
		}
	}
	if !hasMan || len(bundleData) == 0 {
		return fmt.Errorf("%w: incomplete git checkpoint archive", ErrInvalidURI)
	}

	tmpBundle, err := os.CreateTemp("", "ao-git-restore-*.bundle")
	if err != nil {
		return err
	}
	bundlePath := tmpBundle.Name()
	if _, err := tmpBundle.Write(bundleData); err != nil {
		_ = tmpBundle.Close()
		_ = os.Remove(bundlePath)
		return err
	}
	_ = tmpBundle.Close()
	defer func() { _ = os.Remove(bundlePath) }()

	if manifest.Branch == "" && manifest.HeadSHA == "" {
		return fmt.Errorf("%w: checkpoint manifest requires branch or head_sha", ErrInvalidURI)
	}
	if manifest.Branch != "" {
		if err := validateSafeGitRef(manifest.Branch); err != nil {
			return fmt.Errorf("%w: invalid checkpoint branch %q", ErrInvalidURI, manifest.Branch)
		}
	}
	if manifest.HeadSHA != "" {
		if err := validateSafeGitRef(manifest.HeadSHA); err != nil {
			return fmt.Errorf("%w: invalid checkpoint head_sha %q", ErrInvalidURI, manifest.HeadSHA)
		}
	}
	if err := cloneGitRepo(ctx, bundlePath, manifest.Branch, targetDir, "", ""); err != nil {
		return err
	}
	if manifest.HeadSHA != "" && manifest.Branch == "" {
		if _, err := runGitOutput(ctx, targetDir, "checkout", "--detach", manifest.HeadSHA); err != nil {
			return err
		}
	}

	for _, rel := range manifest.DeletedFiles {
		dst, cerr := ConfineLocalPath(targetDir, rel)
		if cerr != nil {
			return cerr
		}
		_ = os.Remove(dst)
	}
	for rel, data := range dirtyData {
		dst, cerr := ConfineLocalPath(targetDir, rel)
		if cerr != nil {
			return cerr
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, 0o600); err != nil {
			return err
		}
	}
	return nil
}
