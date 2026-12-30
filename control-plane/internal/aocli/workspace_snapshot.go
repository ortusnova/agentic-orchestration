package aocli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var githubSlugSegmentRe = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func isValidGitHubSlugSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." || strings.Contains(seg, "..") {
		return false
	}
	return githubSlugSegmentRe.MatchString(seg)
}

func hasParentPathSegment(slashPath string) bool {
	for seg := range strings.SplitSeq(slashPath, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

// containsGitPathSegment rejects any ".git" path segment case-insensitively
// (defending case-insensitive filesystems like macOS APFS and Windows NTFS
// against ".GIT/hooks/..." injection).
func containsGitPathSegment(slashPath string) bool {
	for seg := range strings.SplitSeq(slashPath, "/") {
		trimmed := strings.TrimRight(seg, ". ")
		if strings.EqualFold(seg, ".git") || strings.EqualFold(trimmed, ".git") {
			return true
		}
	}
	return false
}

const (
	// DefaultMaxSnapshotUncompressedBytes is the default Tier 1 remote K8s
	// snapshot threshold (500 MiB uncompressed) when neither config.yml nor
	// ao-control specifies a custom limit.
	DefaultMaxSnapshotUncompressedBytes int64 = 500 << 20
	// DefaultMaxSnapshotCompressedBytes is the default compressed .tar.gz
	// upload cap (100 MiB) when neither config.yml nor ao-control specifies a
	// custom limit.
	DefaultMaxSnapshotCompressedBytes int64 = 100 << 20
	// DefaultTier1GitDepth is the default shallow Git pack depth for Tier 1
	// remote snapshots so repos with large commit histories stay compact.
	DefaultTier1GitDepth = 1
	// workspaceSnapshotPrefix matches the control-plane content-addressed prefix.
	workspaceSnapshotPrefix = "local-ws-"
)

// ErrTier1SnapshotTooLarge is returned (wrapped) when a local workspace exceeds
// the configured Tier 1 uncompressed or compressed snapshot cutoff, signaling
// callers in `workspace.tier: auto` mode to flip to a Tier 2 local CoW worker.
var ErrTier1SnapshotTooLarge = errors.New("workspace exceeds Tier 1 snapshot cutoff")

// WorkspaceCapabilities mirrors GET /api/v1/workspaces/capabilities from ao-control.
type WorkspaceCapabilities struct {
	Tier1MaxUncompressedBytes int64  `json:"tier1_max_uncompressed_bytes"`
	Tier1MaxCompressedBytes   int64  `json:"tier1_max_compressed_bytes"`
	Tier2Available            bool   `json:"tier2_available"`
	Tier2WorkerID             string `json:"tier2_worker_id,omitempty"`
	DeployEnv                 string `json:"deploy_env,omitempty"`
}

// PackWorkspaceOptions configures Tier 1 Host-RO workspace snapshot packing.
type PackWorkspaceOptions struct {
	MaxUncompressedBytes int64
	MaxCompressedBytes   int64
	OriginGitHubRepo     string
	// GitDepth sets shallow .git packing depth. Nil defaults to
	// DefaultTier1GitDepth (1); an explicit 0 packs the full sanitized .git dir.
	GitDepth *int
}

var defaultIgnoredDirs = map[string]struct{}{
	".git":         {},
	"node_modules": {},
	".venv":        {},
	"venv":         {},
	"__pycache__":  {},
	"target":       {},
	".next":        {},
	"dist":         {},
	"build":        {},
	".cache":       {},
}

// PackedWorkspaceSnapshot is a deterministic, .gitignore-filtered Host-RO
// archive of a local directory ready for Tier 1 remote sandbox seeding.
type PackedWorkspaceSnapshot struct {
	RootDir           string
	WorkspaceSlug     string
	SnapshotRef       string
	SHA256            string
	FileCount         int
	SkippedSymlinks   int
	UncompressedBytes int64
	CompressedBytes   int64
	Archive           []byte
}

// SyncedWorkspaceSnapshot summarizes an uploaded (or CAS-deduplicated) local
// workspace snapshot.
type SyncedWorkspaceSnapshot struct {
	RootDir           string
	WorkspaceURI      string
	SnapshotRef       string
	SHA256            string
	FileCount         int
	SkippedSymlinks   int
	UncompressedBytes int64
	CompressedBytes   int64
	Cached            bool
}

// WorkspaceSlugFromDir derives a valid scratch://<slug> workspace name from dir.
func WorkspaceSlugFromDir(dir string) string {
	base := filepath.Base(filepath.Clean(dir))
	var b strings.Builder
	for i := 0; i < len(base) && b.Len() < 60; i++ {
		c := base[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	slug := strings.Trim(b.String(), "._-")
	for strings.Contains(slug, "..") {
		slug = strings.ReplaceAll(slug, "..", "-")
	}
	if slug == "" {
		return "local"
	}
	return slug
}

// collectWorkspaceFiles lists relative POSIX file paths in absDir, using
// `git ls-files -co --exclude-standard -z` inside Git repositories (respecting
// .gitignore and including local dirty/untracked files) and falling back to a
// clean directory walk for non-Git directories.
func collectWorkspaceFiles(ctx context.Context, absDir string) ([]string, int, error) {
	if isGitWorkTree(ctx, absDir) {
		cmd := exec.CommandContext(ctx, "git", "-C", absDir, "ls-files", "-co", "--exclude-standard", "-z") // #nosec G204 -- fixed git arguments with validated directory
		out, err := cmd.Output()
		if err == nil {
			var files []string
			skippedSymlinks := 0
			for raw := range bytes.SplitSeq(out, []byte{0}) {
				if len(raw) == 0 {
					continue
				}
				rel := filepath.ToSlash(string(raw))
				if strings.HasPrefix(rel, "/") || hasParentPathSegment(rel) {
					continue
				}
				full := filepath.Join(absDir, filepath.FromSlash(rel))
				info, lerr := os.Lstat(full)
				if lerr != nil {
					// Deleted-but-tracked file in git index: omit from snapshot.
					continue
				}
				if info.Mode()&os.ModeSymlink != 0 {
					skippedSymlinks++
					continue
				}
				if !info.Mode().IsRegular() {
					continue
				}
				files = append(files, rel)
			}
			slices.Sort(files)
			return files, skippedSymlinks, nil
		}
	}

	var files []string
	skippedSymlinks := 0
	err := filepath.WalkDir(absDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == absDir {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			skippedSymlinks++
			return nil
		}
		if d.IsDir() {
			if _, skip := defaultIgnoredDirs[d.Name()]; skip {
				return filepath.SkipDir
			}
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return infoErr
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		rel, rerr := filepath.Rel(absDir, p)
		if rerr != nil {
			return rerr
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	slices.Sort(files)
	return files, skippedSymlinks, nil
}

func isGitWorkTree(ctx context.Context, absDir string) bool {
	cmd := exec.CommandContext(ctx, "git", "-C", absDir, "rev-parse", "--is-inside-work-tree") // #nosec G204 -- fixed git arguments with validated directory
	out, err := cmd.Output()
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

const sanitizedGitConfig = "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n\tlogallrefupdates = false\n"

// collectSanitizedGitFiles returns relative POSIX paths (under ".git/...")
// safe to include in a Tier 1 snapshot so git status/branch/diff/log work
// inside the sandbox without leaking .git/config credentials or .git/hooks.
func collectSanitizedGitFiles(absDir string) ([]string, bool) {
	gitDir := filepath.Join(absDir, ".git")
	info, err := os.Lstat(gitDir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, false
	}
	var out []string
	// Safe top-level metadata files (never raw config, hooks, or credential files).
	for _, name := range []string{"HEAD", "packed-refs", "index", "shallow", "commondir"} {
		full := filepath.Join(gitDir, name)
		fi, serr := os.Lstat(full)
		if serr == nil && fi.Mode().IsRegular() && fi.Mode()&os.ModeSymlink == 0 {
			out = append(out, ".git/"+name)
		}
	}
	// Safe subdirectories (refs, objects, info/exclude).
	for _, sub := range []string{"refs", "objects", "info"} {
		subDir := filepath.Join(gitDir, sub)
		if fi, serr := os.Lstat(subDir); serr != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if walkErr := filepath.WalkDir(subDir, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil {
				return wErr
			}
			if d.Type()&os.ModeSymlink != 0 || d.IsDir() {
				return nil
			}
			fi, ierr := d.Info()
			if ierr != nil {
				return ierr
			}
			if !fi.Mode().IsRegular() {
				return nil
			}
			rel, rerr := filepath.Rel(absDir, p)
			if rerr != nil {
				return rerr
			}
			out = append(out, filepath.ToSlash(rel))
			return nil
		}); walkErr != nil {
			continue
		}
	}
	slices.Sort(out)
	return out, true
}

// ParseGitHubRepoURL extracts "owner/repo" from a GitHub HTTPS or SSH remote
// URL (ignoring any embedded userinfo credentials). Returns "" for non-GitHub URLs.
func ParseGitHubRepoURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var pathPart string
	switch {
	case strings.HasPrefix(s, "git@github.com:"):
		pathPart = strings.TrimPrefix(s, "git@github.com:")
	case strings.HasPrefix(s, "ssh://"):
		u, err := url.Parse(s)
		if err != nil || !strings.EqualFold(u.Hostname(), "github.com") {
			return ""
		}
		pathPart = strings.TrimPrefix(u.Path, "/")
	case strings.HasPrefix(s, "https://"), strings.HasPrefix(s, "http://"):
		u, err := url.Parse(s)
		if err != nil || !strings.EqualFold(u.Hostname(), "github.com") {
			return ""
		}
		pathPart = strings.TrimPrefix(u.Path, "/")
	default:
		return ""
	}
	pathPart = strings.TrimSuffix(strings.Trim(pathPart, "/"), ".git")
	owner, repo, ok := strings.Cut(pathPart, "/")
	if !ok || strings.Contains(repo, "/") || !isValidGitHubSlugSegment(owner) || !isValidGitHubSlugSegment(repo) {
		return ""
	}
	return owner + "/" + repo
}

// DetectGitHubOriginRepo inspects `git -C dir remote get-url origin` and returns
// canonical "owner/repo" if origin points to github.com, or "" otherwise.
func DetectGitHubOriginRepo(ctx context.Context, dir string) string {
	absDir, err := filepath.Abs(strings.TrimSpace(dir))
	if err != nil {
		return ""
	}
	cmd := exec.CommandContext(ctx, "git", "-C", absDir, "remote", "get-url", "origin") // #nosec G204 -- fixed git binary with '--' safe dir
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return ParseGitHubRepoURL(string(out))
}

type sanitizedBranchTrack struct {
	Branch   string
	MergeRef string
}

func collectSanitizedBranchTracking(ctx context.Context, absDir string) []sanitizedBranchTrack {
	cmd := exec.CommandContext(ctx, "git", "-C", absDir, "for-each-ref", "--format=%(refname:short)\t%(upstream:remotename)\t%(upstream:remoteref)", "refs/heads/") // #nosec G204 -- fixed git binary inspecting local branch tracking refs
	out, err := cmd.Output()
	if err != nil {
		return nil
	}
	var tracks []sanitizedBranchTrack
	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 3 {
			continue
		}
		branch := strings.TrimSpace(parts[0])
		remote := strings.TrimSpace(parts[1])
		mergeRef := strings.TrimSpace(parts[2])
		if remote != "origin" || branch == "" || !strings.HasPrefix(mergeRef, "refs/heads/") {
			continue
		}
		if strings.ContainsAny(branch, "\"\r\n\\[]") || strings.ContainsAny(mergeRef, "\"\r\n\\[]") {
			continue
		}
		tracks = append(tracks, sanitizedBranchTrack{
			Branch:   branch,
			MergeRef: mergeRef,
		})
	}
	return tracks
}

func buildSanitizedGitConfig(originGitHubRepo string, tracks []sanitizedBranchTrack) string {
	repo := strings.TrimSpace(originGitHubRepo)
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || strings.Contains(name, "/") || !isValidGitHubSlugSegment(owner) || !isValidGitHubSlugSegment(name) {
		return sanitizedGitConfig
	}
	repo = owner + "/" + name
	var b strings.Builder
	b.WriteString(sanitizedGitConfig)
	fmt.Fprintf(&b, "[remote \"origin\"]\n\turl = https://github.com/%s.git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n", repo)
	for _, tr := range tracks {
		fmt.Fprintf(&b, "[branch \"%s\"]\n\tremote = origin\n\tmerge = %s\n", tr.Branch, tr.MergeRef)
	}
	return b.String()
}

// ParseForgeRepoFlags parses repeatable "--forge-repo owner/repo[:read|write]"
// flags, applying defaultAccess ("read" or "write") when the suffix is omitted.
func ParseForgeRepoFlags(rawFlags []string, defaultAccess string) ([]ForgeRepoSpec, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	defAcc := strings.ToLower(strings.TrimSpace(defaultAccess))
	if defAcc != "read" && defAcc != "write" {
		defAcc = "read"
	}
	out := make([]ForgeRepoSpec, 0, len(rawFlags))
	for _, item := range rawFlags {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		repoPart, accPart, hasColon := strings.Cut(trimmed, ":")
		acc := defAcc
		if hasColon {
			norm, err := NormalizeForgeAccess(accPart)
			if err != nil || norm == "off" {
				return nil, fmt.Errorf("invalid forge repo access in %q (want owner/repo:read or owner/repo:write)", item)
			}
			acc = norm
		}
		repoPart = strings.TrimSuffix(strings.TrimSpace(repoPart), ".git")
		owner, name, ok := strings.Cut(repoPart, "/")
		if !ok || strings.Contains(name, "/") || !isValidGitHubSlugSegment(owner) || !isValidGitHubSlugSegment(name) {
			return nil, fmt.Errorf("invalid forge repository %q (want owner/repo[:read|write])", item)
		}
		out = append(out, ForgeRepoSpec{
			Repository: owner + "/" + name,
			Access:     acc,
		})
	}
	return out, nil
}

// PackWorkspaceSnapshotWithOrigin creates a deterministic, content-addressed
// .tar.gz snapshot of dir (strictly read-only on the host), enforcing remote
// size thresholds fail-closed. For Git repositories, a sanitized .git directory
// (without raw .git/config credentials or hooks) is included; when
// originGitHubRepo is a non-empty "owner/repo", a clean credential-free HTTPS
// `remote "origin"` entry is added so sandboxed git commands can fetch/push
// through ao-egress -> nono.
func PackWorkspaceSnapshotWithOrigin(ctx context.Context, dir string, maxUncompressedBytes, maxCompressedBytes int64, originGitHubRepo string) (*PackedWorkspaceSnapshot, error) {
	return PackWorkspaceSnapshotWithOptions(ctx, dir, PackWorkspaceOptions{
		MaxUncompressedBytes: maxUncompressedBytes,
		MaxCompressedBytes:   maxCompressedBytes,
		OriginGitHubRepo:     originGitHubRepo,
	})
}

// prepareShallowGitSnapshot creates an ephemeral shallow bare clone of absDir's
// current branch at depth and synthesizes a deterministic index for HEAD so
// Tier 1 snapshots stay compact even when local .git/objects/pack is hundreds
// of MiB. Returns (rootDirForGitFiles, relGitFiles, cleanup, ok).
func prepareShallowGitSnapshot(ctx context.Context, absDir string, depth int, tracks []sanitizedBranchTrack) (string, []string, func(), bool) {
	if depth <= 0 {
		return "", nil, func() {}, false
	}
	// Verify HEAD resolves to a real commit (skip shallow clone on unborn repos).
	headOut, err := exec.CommandContext(ctx, "git", "-C", absDir, "rev-parse", "--verify", "HEAD").Output() // #nosec G204 -- fixed git binary
	if err != nil {
		return "", nil, func() {}, false
	}
	headSHA := strings.TrimSpace(string(headOut))
	if headSHA == "" {
		return "", nil, func() {}, false
	}

	branchName := ""
	if brOut, berr := exec.CommandContext(ctx, "git", "-C", absDir, "symbolic-ref", "--short", "HEAD").Output(); berr == nil { // #nosec G204 -- fixed git binary
		branchName = strings.TrimSpace(string(brOut))
	}

	tmpParent, err := os.MkdirTemp("", "ao-git-shallow-*")
	if err != nil {
		return "", nil, func() {}, false
	}
	cleanup := func() { _ = os.RemoveAll(tmpParent) }
	tmpGit := filepath.Join(tmpParent, ".git")

	cloneArgs := []string{"clone", "--bare", "--no-local", "--quiet", "--depth", strconv.Itoa(depth), "--single-branch"}
	if branchName != "" {
		cloneArgs = append(cloneArgs, "--branch", branchName)
	}
	cloneArgs = append(cloneArgs, "file://"+absDir, tmpGit)
	if cerr := exec.CommandContext(ctx, "git", cloneArgs...).Run(); cerr != nil { // #nosec G204 -- fixed git binary with local file:// source
		cleanup()
		return "", nil, func() {}, false
	}

	// Ensure HEAD points to the checked-out branch/commit and materialize a
	// loose ref under .git/refs/ so tar extractors always create .git/refs/
	// (required by Git to recognize the directory as a repository even when
	// git clone --bare stored refs in packed-refs).
	if branchName == "" {
		if err := os.WriteFile(filepath.Join(tmpGit, "HEAD"), []byte(headSHA+"\n"), 0o600); err != nil {
			cleanup()
			return "", nil, func() {}, false
		}
		if mkerr := os.MkdirAll(filepath.Join(tmpGit, "refs", "heads"), 0o700); mkerr != nil {
			cleanup()
			return "", nil, func() {}, false
		}
		if err := os.WriteFile(filepath.Join(tmpGit, "refs", "heads", ".keep"), nil, 0o600); err != nil {
			cleanup()
			return "", nil, func() {}, false
		}
	} else {
		dstHeadRef := filepath.Join(tmpGit, "refs", "heads", filepath.FromSlash(branchName))
		if mkerr := os.MkdirAll(filepath.Dir(dstHeadRef), 0o700); mkerr != nil {
			cleanup()
			return "", nil, func() {}, false
		}
		if err := os.WriteFile(dstHeadRef, []byte(headSHA+"\n"), 0o600); err != nil {
			cleanup()
			return "", nil, func() {}, false
		}
	}

	// Preserve origin remote-tracking refs for tracked branches whose upstream
	// commit is reachable in the shallow clone so `git rev-parse @{upstream}`
	// resolves inside the sandbox.
	for _, tr := range tracks {
		remoteBranch := strings.TrimPrefix(tr.MergeRef, "refs/heads/")
		if remoteBranch == "" {
			continue
		}
		refOut, rerr := exec.CommandContext(ctx, "git", "-C", absDir, "rev-parse", "--verify", "refs/remotes/origin/"+remoteBranch).Output() // #nosec G204 -- fixed git binary
		if rerr != nil {
			continue
		}
		remoteSHA := strings.TrimSpace(string(refOut))
		if remoteSHA == "" {
			continue
		}
		if exec.CommandContext(ctx, "git", "--git-dir", tmpGit, "cat-file", "-e", remoteSHA+"^{commit}").Run() != nil { // #nosec G204 -- fixed git binary
			continue
		}
		dstRef := filepath.Join(tmpGit, "refs", "remotes", "origin", filepath.FromSlash(remoteBranch))
		if mkerr := os.MkdirAll(filepath.Dir(dstRef), 0o700); mkerr == nil {
			if werr := os.WriteFile(dstRef, []byte(remoteSHA+"\n"), 0o600); werr != nil {
				continue
			}
		}
	}

	// Build a deterministic index matching HEAD without reading/modifying absDir.
	rtCmd := exec.CommandContext(ctx, "git", "--git-dir", tmpGit, "read-tree", "HEAD") // #nosec G204 -- fixed git binary
	rtCmd.Env = append(os.Environ(), "GIT_INDEX_FILE="+filepath.Join(tmpGit, "index"))
	if rterr := rtCmd.Run(); rterr != nil {
		cleanup()
		return "", nil, func() {}, false
	}

	gitFiles, ok := collectSanitizedGitFiles(tmpParent)
	if !ok || len(gitFiles) == 0 {
		cleanup()
		return "", nil, func() {}, false
	}
	return tmpParent, gitFiles, cleanup, true
}

// PackWorkspaceSnapshotWithOptions creates a deterministic, content-addressed
// .tar.gz snapshot of dir (strictly read-only on the host), honoring configured
// Tier 1 cutoffs and shallow Git depth.
func PackWorkspaceSnapshotWithOptions(ctx context.Context, dir string, opts PackWorkspaceOptions) (*PackedWorkspaceSnapshot, error) {
	maxUncompressedBytes := opts.MaxUncompressedBytes
	if maxUncompressedBytes <= 0 {
		maxUncompressedBytes = DefaultMaxSnapshotUncompressedBytes
	}
	maxCompressedBytes := opts.MaxCompressedBytes
	if maxCompressedBytes <= 0 {
		maxCompressedBytes = DefaultMaxSnapshotCompressedBytes
	}
	gitDepth := DefaultTier1GitDepth
	if opts.GitDepth != nil {
		gitDepth = *opts.GitDepth
	}
	originGitHubRepo := opts.OriginGitHubRepo

	absDir, err := filepath.Abs(strings.TrimSpace(dir))
	if err != nil {
		return nil, fmt.Errorf("resolve workspace path %q: %w", dir, err)
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return nil, fmt.Errorf("stat workspace %q: %w", absDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace %q is not a directory", absDir)
	}

	files, skippedSymlinks, err := collectWorkspaceFiles(ctx, absDir)
	if err != nil {
		return nil, fmt.Errorf("scan workspace %q: %w", absDir, err)
	}

	var (
		gitRoot   = absDir
		gitFiles  []string
		hasGitDir bool
		tracks    []sanitizedBranchTrack
	)
	if fi, gerr := os.Lstat(filepath.Join(absDir, ".git")); gerr == nil && fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
		hasGitDir = true
		if strings.TrimSpace(originGitHubRepo) != "" {
			tracks = collectSanitizedBranchTracking(ctx, absDir)
		}
		if gitDepth > 0 {
			if shallowRoot, shallowFiles, cleanup, ok := prepareShallowGitSnapshot(ctx, absDir, gitDepth, tracks); ok {
				defer cleanup()
				gitRoot = shallowRoot
				gitFiles = shallowFiles
			}
		}
		if len(gitFiles) == 0 {
			gitFiles, hasGitDir = collectSanitizedGitFiles(absDir)
		}
	}

	type packEntry struct {
		rel  string
		root string
	}
	allEntries := make([]packEntry, 0, len(files)+len(gitFiles))
	for _, rel := range files {
		allEntries = append(allEntries, packEntry{rel: rel, root: absDir})
	}
	for _, rel := range gitFiles {
		allEntries = append(allEntries, packEntry{rel: rel, root: gitRoot})
	}
	slices.SortFunc(allEntries, func(a, b packEntry) int {
		return strings.Compare(a.rel, b.rel)
	})

	var buf bytes.Buffer
	gw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	// Fixed header fields ensure deterministic gzip bytes -> stable SHA-256 CAS key.
	gw.ModTime = time.Unix(0, 0).UTC()
	gw.OS = 255
	tw := tar.NewWriter(gw)

	var uncompressed int64
	zeroTime := time.Unix(0, 0).UTC()
	if hasGitDir {
		cfgBytes := []byte(buildSanitizedGitConfig(originGitHubRepo, tracks))
		uncompressed += int64(len(cfgBytes))
		if err := tw.WriteHeader(&tar.Header{
			Name:     ".git/config",
			Mode:     0o600,
			Size:     int64(len(cfgBytes)),
			Typeflag: tar.TypeReg,
			ModTime:  zeroTime,
		}); err != nil {
			return nil, fmt.Errorf("write sanitized .git/config header: %w", err)
		}
		if _, err := tw.Write(cfgBytes); err != nil {
			return nil, fmt.Errorf("write sanitized .git/config: %w", err)
		}
	}
	for _, entry := range allEntries {
		rel := entry.rel
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		full := filepath.Join(entry.root, filepath.FromSlash(rel))
		fi, serr := os.Lstat(full)
		if serr != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
			continue
		}
		uncompressed += fi.Size()
		if uncompressed > maxUncompressedBytes {
			return nil, fmt.Errorf(
				"%w: workspace %q exceeds Tier 1 remote snapshot threshold (%d MiB uncompressed); start a Tier 2 local smolvm worker, raise workspace.tier1_max_uncompressed_mb in ~/.config/ao/config.yml, or add large artifacts to .gitignore",
				ErrTier1SnapshotTooLarge, absDir, maxUncompressedBytes/(1024*1024),
			)
		}
		fileMode := int64(0o600)
		if fi.Mode().Perm()&0o111 != 0 {
			fileMode = 0o700
		}
		hdr := &tar.Header{
			Name:     rel,
			Mode:     fileMode,
			Size:     fi.Size(),
			Typeflag: tar.TypeReg,
			ModTime:  zeroTime,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, fmt.Errorf("write tar header %q: %w", rel, err)
		}
		f, oerr := os.Open(full) // #nosec G304 -- path collected strictly beneath entry.root
		if oerr != nil {
			return nil, fmt.Errorf("open workspace file %q: %w", rel, oerr)
		}
		_, cerr := io.Copy(tw, io.LimitReader(f, fi.Size()))
		_ = f.Close()
		if cerr != nil {
			return nil, fmt.Errorf("archive workspace file %q: %w", rel, cerr)
		}
		if int64(buf.Len()) > maxCompressedBytes {
			return nil, fmt.Errorf(
				"%w: workspace %q exceeds Tier 1 compressed snapshot cap (%d MiB); start a Tier 2 local smolvm worker, raise workspace.tier1_max_compressed_mb in ~/.config/ao/config.yml (and ao-control -workspace-snapshot-max-bytes), or add large artifacts to .gitignore",
				ErrTier1SnapshotTooLarge, absDir, maxCompressedBytes/(1024*1024),
			)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	archive := buf.Bytes()
	if int64(len(archive)) > maxCompressedBytes {
		return nil, fmt.Errorf(
			"%w: workspace %q exceeds Tier 1 compressed snapshot cap (%d MiB); start a Tier 2 local smolvm worker, raise workspace.tier1_max_compressed_mb in ~/.config/ao/config.yml (and ao-control -workspace-snapshot-max-bytes), or add large artifacts to .gitignore",
			ErrTier1SnapshotTooLarge, absDir, maxCompressedBytes/(1024*1024),
		)
	}

	sum := sha256.Sum256(archive)
	shaHex := hex.EncodeToString(sum[:])
	return &PackedWorkspaceSnapshot{
		RootDir:           absDir,
		WorkspaceSlug:     WorkspaceSlugFromDir(absDir),
		SnapshotRef:       workspaceSnapshotPrefix + shaHex[:24],
		SHA256:            shaHex,
		FileCount:         len(files),
		SkippedSymlinks:   skippedSymlinks,
		UncompressedBytes: uncompressed,
		CompressedBytes:   int64(len(archive)),
		Archive:           archive,
	}, nil
}

// HeadWorkspaceSnapshot checks whether a content-addressed snapshot already
// exists in the caller's tenant store (CAS deduplication), returning existence,
// remote SHA-256 digest, and the server's canonical snapshot reference.
func (c *ControlPlaneClient) HeadWorkspaceSnapshot(ctx context.Context, ref string) (bool, string, string, error) {
	u := c.baseURL + "/api/v1/workspaces/snapshots/" + url.PathEscape(ref)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, http.NoBody)
	if err != nil {
		return false, "", "", err
	}
	c.applyHeaders(req, "application/json")
	resp, err := c.httpClient.Do(req) // #nosec G704 -- operator-configured control plane URL
	if err != nil {
		return false, "", "", err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return false, "", "", nil
	}
	if resp.StatusCode >= 400 {
		return false, "", "", c.checkResponseError(resp.StatusCode, []byte(resp.Status))
	}
	resolvedRef := strings.TrimSpace(resp.Header.Get("X-Snapshot-Ref"))
	if resolvedRef == "" {
		resolvedRef = ref
	}
	return true, strings.ToLower(strings.TrimSpace(resp.Header.Get("X-Content-SHA256"))), resolvedRef, nil
}

// UploadWorkspaceSnapshot uploads a .tar.gz snapshot archive to
// POST /api/v1/workspaces/snapshots with X-Content-SHA256 verification.
func (c *ControlPlaneClient) UploadWorkspaceSnapshot(ctx context.Context, archive []byte, shaHex string) (string, bool, error) {
	u := c.baseURL + "/api/v1/workspaces/snapshots"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(archive))
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Content-Type", "application/gzip")
	if shaHex != "" {
		req.Header.Set("X-Content-SHA256", shaHex)
	}
	c.applyHeaders(req, "application/json")
	resp, err := c.httpClient.Do(req) // #nosec G704 -- operator-configured control plane URL
	if err != nil {
		return "", false, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if rerr != nil {
		return "", false, rerr
	}
	if err := c.checkResponseError(resp.StatusCode, raw); err != nil {
		return "", false, err
	}
	var out struct {
		SnapshotRef string `json:"snapshot_ref"`
		Cached      bool   `json:"cached"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", false, fmt.Errorf("decode snapshot upload response: %w", err)
	}
	if strings.TrimSpace(out.SnapshotRef) == "" {
		return "", false, errors.New("control-plane returned empty snapshot_ref")
	}
	return out.SnapshotRef, out.Cached, nil
}

// DownloadWorkspaceSnapshot downloads a tenant-scoped snapshot or session
// checkpoint archive from GET /api/v1/workspaces/snapshots/{ref}.
func (c *ControlPlaneClient) DownloadWorkspaceSnapshot(ctx context.Context, ref string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSnapshotCompressedBytes
	}
	u := c.baseURL + "/api/v1/workspaces/snapshots/" + url.PathEscape(ref)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, err
	}
	c.applyHeaders(req, "application/gzip")
	resp, err := c.httpClient.Do(req) // #nosec G704 -- operator-configured control plane URL
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return nil, c.checkResponseError(resp.StatusCode, raw)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("downloaded snapshot exceeds limit (%d MiB)", maxBytes/(1024*1024))
	}
	if expected := strings.ToLower(strings.TrimSpace(resp.Header.Get("X-Content-SHA256"))); expected != "" {
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != expected {
			return nil, errors.New("downloaded snapshot failed SHA-256 integrity verification")
		}
	}
	return data, nil
}

// GetWorkspaceCapabilities queries GET /api/v1/workspaces/capabilities from
// ao-control to discover server-configured Tier 1 snapshot cutoffs and whether
// a matching Tier 2 local smolvm CoW worker is currently online for hostID.
func (c *ControlPlaneClient) GetWorkspaceCapabilities(ctx context.Context, hostID string) (WorkspaceCapabilities, error) {
	u := c.baseURL + "/api/v1/workspaces/capabilities"
	if trimmed := strings.TrimSpace(hostID); trimmed != "" {
		u += "?host_id=" + url.QueryEscape(trimmed)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return WorkspaceCapabilities{}, err
	}
	c.applyHeaders(req, "application/json")
	resp, err := c.httpClient.Do(req) // #nosec G704 -- operator-configured control plane URL
	if err != nil {
		return WorkspaceCapabilities{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return WorkspaceCapabilities{}, err
	}
	if resp.StatusCode >= 400 {
		return WorkspaceCapabilities{}, c.checkResponseError(resp.StatusCode, raw)
	}
	var caps WorkspaceCapabilities
	if err := json.Unmarshal(raw, &caps); err != nil {
		return WorkspaceCapabilities{}, fmt.Errorf("decode workspace capabilities: %w", err)
	}
	return caps, nil
}

// SyncLocalWorkspaceSnapshot packs dir (Host-RO), checks CAS HEAD deduplication,
// and uploads only on cache miss.
func (c *ControlPlaneClient) SyncLocalWorkspaceSnapshot(ctx context.Context, dir string) (*SyncedWorkspaceSnapshot, error) {
	return c.SyncLocalWorkspaceSnapshotWithOptions(ctx, dir, PackWorkspaceOptions{})
}

// SyncLocalWorkspaceSnapshotWithOrigin packs dir (optionally including a clean
// credential-free GitHub HTTPS origin remote in .git/config), checks CAS HEAD
// deduplication, and uploads only on cache miss.
func (c *ControlPlaneClient) SyncLocalWorkspaceSnapshotWithOrigin(ctx context.Context, dir, originGitHubRepo string) (*SyncedWorkspaceSnapshot, error) {
	return c.SyncLocalWorkspaceSnapshotWithOptions(ctx, dir, PackWorkspaceOptions{
		OriginGitHubRepo: originGitHubRepo,
	})
}

// SyncLocalWorkspaceSnapshotWithOptions packs dir with explicit Tier 1 cutoffs
// and Git depth, checks CAS HEAD deduplication, and uploads only on cache miss.
func (c *ControlPlaneClient) SyncLocalWorkspaceSnapshotWithOptions(ctx context.Context, dir string, opts PackWorkspaceOptions) (*SyncedWorkspaceSnapshot, error) {
	packed, err := PackWorkspaceSnapshotWithOptions(ctx, dir, opts)
	if err != nil {
		return nil, err
	}
	exists, remoteSHA, resolvedRef, headErr := c.HeadWorkspaceSnapshot(ctx, packed.SnapshotRef)
	if headErr == nil && exists && (remoteSHA == "" || remoteSHA == packed.SHA256) {
		return &SyncedWorkspaceSnapshot{
			RootDir:           packed.RootDir,
			WorkspaceURI:      "scratch://" + packed.WorkspaceSlug,
			SnapshotRef:       resolvedRef,
			SHA256:            packed.SHA256,
			FileCount:         packed.FileCount,
			SkippedSymlinks:   packed.SkippedSymlinks,
			UncompressedBytes: packed.UncompressedBytes,
			CompressedBytes:   packed.CompressedBytes,
			Cached:            true,
		}, nil
	}
	ref, cached, err := c.UploadWorkspaceSnapshot(ctx, packed.Archive, packed.SHA256)
	if err != nil {
		return nil, err
	}
	return &SyncedWorkspaceSnapshot{
		RootDir:           packed.RootDir,
		WorkspaceURI:      "scratch://" + packed.WorkspaceSlug,
		SnapshotRef:       ref,
		SHA256:            packed.SHA256,
		FileCount:         packed.FileCount,
		SkippedSymlinks:   packed.SkippedSymlinks,
		UncompressedBytes: packed.UncompressedBytes,
		CompressedBytes:   packed.CompressedBytes,
		Cached:            cached,
	}, nil
}

// ResolvedLocalWorkspace is the unified outcome of local workspace preparation
// across Tier 1 (remote CAS snapshot) and Tier 2 (client-local smolvm CoW).
type ResolvedLocalWorkspace struct {
	Tier            string // "remote-snapshot" or "local-cow"
	RootDir         string
	WorkspaceURI    string // "scratch://<slug>" or "local://<abs-path>"
	SnapshotRef     string // non-empty for Tier 1
	LocalCoWHost    string // non-empty for Tier 2
	Nested          bool   // true for Tier 2
	Tier2WorkerID   string
	FileCount       int
	CompressedBytes int64
	Cached          bool
}

func resolveEffectiveTier1Limits(wsCfg ResolvedWorkspaceConfig, caps WorkspaceCapabilities) (int64, int64) {
	maxUncomp := caps.Tier1MaxUncompressedBytes
	if wsCfg.Tier1MaxUncompressedByte > 0 {
		if maxUncomp <= 0 || wsCfg.Tier1MaxUncompressedByte < maxUncomp {
			maxUncomp = wsCfg.Tier1MaxUncompressedByte
		}
	}
	maxComp := caps.Tier1MaxCompressedBytes
	if wsCfg.Tier1MaxCompressedByte > 0 {
		if maxComp <= 0 || wsCfg.Tier1MaxCompressedByte < maxComp {
			maxComp = wsCfg.Tier1MaxCompressedByte
		}
	}
	return maxUncomp, maxComp
}

// ResolveLocalWorkspaceForSession prepares localDir for an interactive AO
// sandbox session. It queries ao-control's workspace capabilities (single
// source of truth for Tier 1 cutoffs and Tier 2 local smolvm worker presence),
// applies Tier 1 shallow-git snapshot packing when appropriate, and
// automatically flips to a Tier 2 local CoW smolvm mount when workspace.tier
// is "auto" and the repo exceeds the configured Tier 1 cutoff with a matching
// host worker online.
func ResolveLocalWorkspaceForSession(
	ctx context.Context,
	client *ControlPlaneClient,
	localDir string,
	originGitHubRepo string,
	wsCfg ResolvedWorkspaceConfig,
) (*ResolvedLocalWorkspace, error) {
	absDir, err := filepath.Abs(strings.TrimSpace(localDir))
	if err != nil {
		return nil, fmt.Errorf("resolve workspace path %q: %w", localDir, err)
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return nil, fmt.Errorf("stat workspace %q: %w", absDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace %q is not a directory", absDir)
	}

	tier := wsCfg.Tier
	if tier == "" {
		tier = "auto"
	}

	var caps WorkspaceCapabilities
	if client != nil {
		if fetched, cerr := client.GetWorkspaceCapabilities(ctx, wsCfg.HostID); cerr == nil {
			caps = fetched
		}
	}

	makeTier2 := func() *ResolvedLocalWorkspace {
		return &ResolvedLocalWorkspace{
			Tier:          "local-cow",
			RootDir:       absDir,
			WorkspaceURI:  "local://" + absDir,
			LocalCoWHost:  wsCfg.HostID,
			Nested:        true,
			Tier2WorkerID: caps.Tier2WorkerID,
		}
	}

	if tier == "local" {
		if !caps.Tier2Available || wsCfg.HostID == "" {
			return nil, fmt.Errorf(
				"workspace.tier=local requested for %q, but no Tier 2 local smolvm CoW worker is online for host_id %q; start worker-daemon on this host with backend=smolvm and local_cow.allowed_roots covering %q",
				absDir, wsCfg.HostID, absDir,
			)
		}
		return makeTier2(), nil
	}

	maxUncomp, maxComp := resolveEffectiveTier1Limits(wsCfg, caps)
	gitDepth := wsCfg.Tier1GitDepth
	packOpts := PackWorkspaceOptions{
		MaxUncompressedBytes: maxUncomp,
		MaxCompressedBytes:   maxComp,
		OriginGitHubRepo:     originGitHubRepo,
		GitDepth:             &gitDepth,
	}

	synced, err := client.SyncLocalWorkspaceSnapshotWithOptions(ctx, absDir, packOpts)
	if err == nil {
		return &ResolvedLocalWorkspace{
			Tier:            "remote-snapshot",
			RootDir:         synced.RootDir,
			WorkspaceURI:    synced.WorkspaceURI,
			SnapshotRef:     synced.SnapshotRef,
			FileCount:       synced.FileCount,
			CompressedBytes: synced.CompressedBytes,
			Cached:          synced.Cached,
		}, nil
	}

	if tier == "auto" && errors.Is(err, ErrTier1SnapshotTooLarge) {
		if caps.Tier2Available && wsCfg.HostID != "" {
			return makeTier2(), nil
		}
		return nil, fmt.Errorf(
			"%w (no Tier 2 local smolvm CoW worker is online for host_id %q to auto-flip; start worker-daemon on this host with local_cow.allowed_roots or adjust workspace.tier1_max_compressed_mb)",
			err, wsCfg.HostID,
		)
	}
	return nil, err
}

// WorkspaceDiffEntry describes one file difference between a host workspace
// and a sandbox checkpoint archive.
type WorkspaceDiffEntry struct {
	Path      string
	Status    string // "added", "modified", "deleted"
	HostBytes []byte
	NewBytes  []byte
	NewMode   os.FileMode
}

// WorkspaceDiff summarizes all changes produced inside a sandbox relative to a
// host directory (strictly read-only on the host).
type WorkspaceDiff struct {
	HostDir string
	Entries []WorkspaceDiffEntry
}

type archiveFileEntry struct {
	data []byte
	mode os.FileMode
}

func readSnapshotArchiveEntries(tarGz []byte, maxBytes int64) (map[string]archiveFileEntry, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSnapshotUncompressedBytes
	}
	gr, err := gzip.NewReader(bytes.NewReader(tarGz))
	if err != nil {
		return nil, fmt.Errorf("decode snapshot gzip: %w", err)
	}
	defer func() { _ = gr.Close() }()

	tr := tar.NewReader(gr)
	entries := make(map[string]archiveFileEntry)
	var total int64
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read snapshot tar: %w", err)
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			continue
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		rawName := strings.TrimPrefix(hdr.Name, "./")
		if rawName == "" || rawName == "." || strings.HasPrefix(rawName, "/") || strings.Contains(rawName, `\`) {
			return nil, fmt.Errorf("unsafe path in snapshot archive: %q", hdr.Name)
		}
		clean := path.Clean(rawName)
		if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
			return nil, fmt.Errorf("path escapes workspace in snapshot archive: %q", hdr.Name)
		}
		limit := maxBytes - total
		if limit < 0 {
			return nil, fmt.Errorf("snapshot archive exceeds %d MiB limit", maxBytes/(1024*1024))
		}
		data, rerr := io.ReadAll(io.LimitReader(tr, limit+1))
		if rerr != nil {
			return nil, rerr
		}
		total += int64(len(data))
		if total > maxBytes {
			return nil, fmt.Errorf("snapshot archive exceeds %d MiB limit", maxBytes/(1024*1024))
		}
		perm := os.FileMode(0o644)
		if hdr.Mode&0o111 != 0 {
			perm = 0o755
		}
		entries[clean] = archiveFileEntry{data: data, mode: perm}
	}
	return entries, nil
}

// DiffWorkspaceSnapshot compares a sandbox checkpoint archive against hostDir
// without modifying any host file.
func DiffWorkspaceSnapshot(ctx context.Context, hostDir string, snapshotTarGz []byte) (*WorkspaceDiff, error) {
	return DiffWorkspaceSnapshotWithLimit(ctx, hostDir, snapshotTarGz, 0)
}

// DiffWorkspaceSnapshotWithLimit compares a sandbox checkpoint archive against
// hostDir with an explicit uncompressed archive ceiling (0 uses the default).
func DiffWorkspaceSnapshotWithLimit(ctx context.Context, hostDir string, snapshotTarGz []byte, maxUncompressedBytes int64) (*WorkspaceDiff, error) {
	absDir, err := filepath.Abs(strings.TrimSpace(hostDir))
	if err != nil {
		return nil, err
	}
	sandboxFiles, err := readSnapshotArchiveEntries(snapshotTarGz, maxUncompressedBytes)
	if err != nil {
		return nil, err
	}
	hostRelList, _, err := collectWorkspaceFiles(ctx, absDir)
	if err != nil {
		return nil, err
	}
	hostSet := make(map[string]struct{}, len(hostRelList))
	for _, rel := range hostRelList {
		hostSet[rel] = struct{}{}
	}

	allPaths := make([]string, 0, len(hostSet)+len(sandboxFiles))
	seen := make(map[string]struct{}, len(hostSet)+len(sandboxFiles))
	for p := range hostSet {
		allPaths = append(allPaths, p)
		seen[p] = struct{}{}
	}
	for p := range sandboxFiles {
		if _, ok := seen[p]; !ok {
			allPaths = append(allPaths, p)
		}
	}
	slices.Sort(allPaths)

	hostRoot, err := os.OpenRoot(absDir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = hostRoot.Close() }()

	diff := &WorkspaceDiff{HostDir: absDir}
	for _, rel := range allPaths {
		// Never diff or overwrite host .git internals (case-insensitively) when applying sandbox edits.
		if containsGitPathSegment(rel) {
			continue
		}
		sbEntry, inSandbox := sandboxFiles[rel]
		_, inHost := hostSet[rel]
		switch {
		case inSandbox && !inHost:
			diff.Entries = append(diff.Entries, WorkspaceDiffEntry{
				Path:     rel,
				Status:   "added",
				NewBytes: sbEntry.data,
				NewMode:  sbEntry.mode,
			})
		case !inSandbox && inHost:
			hostData, rerr := hostRoot.ReadFile(rel)
			if rerr != nil {
				return nil, fmt.Errorf("read host file %q: %w", rel, rerr)
			}
			diff.Entries = append(diff.Entries, WorkspaceDiffEntry{
				Path:      rel,
				Status:    "deleted",
				HostBytes: hostData,
			})
		case inSandbox && inHost:
			hostData, rerr := hostRoot.ReadFile(rel)
			if rerr != nil {
				return nil, rerr
			}
			if !bytes.Equal(hostData, sbEntry.data) {
				diff.Entries = append(diff.Entries, WorkspaceDiffEntry{
					Path:      rel,
					Status:    "modified",
					HostBytes: hostData,
					NewBytes:  sbEntry.data,
					NewMode:   sbEntry.mode,
				})
			}
		}
	}
	return diff, nil
}

// FormatWorkspaceDiff renders a human-readable summary and line diff.
func FormatWorkspaceDiff(d *WorkspaceDiff, statOnly bool) string {
	if d == nil || len(d.Entries) == 0 {
		return "No changes between host workspace and sandbox checkpoint.\n"
	}
	var b strings.Builder
	for _, e := range d.Entries {
		switch e.Status {
		case "added":
			fmt.Fprintf(&b, "A %s\n", e.Path)
		case "modified":
			fmt.Fprintf(&b, "M %s\n", e.Path)
		case "deleted":
			fmt.Fprintf(&b, "D %s\n", e.Path)
		}
	}
	if statOnly {
		return b.String()
	}
	for _, e := range d.Entries {
		b.WriteString("\n")
		fmt.Fprintf(&b, "--- a/%s\n+++ b/%s\n", e.Path, e.Path)
		if !isLikelyText(e.HostBytes) || !isLikelyText(e.NewBytes) {
			fmt.Fprintf(&b, "(binary file: host=%d bytes, sandbox=%d bytes)\n", len(e.HostBytes), len(e.NewBytes))
			continue
		}
		if len(e.HostBytes) > 0 {
			for line := range strings.SplitSeq(strings.TrimSuffix(string(e.HostBytes), "\n"), "\n") {
				fmt.Fprintf(&b, "-%s\n", line)
			}
		}
		if len(e.NewBytes) > 0 {
			for line := range strings.SplitSeq(strings.TrimSuffix(string(e.NewBytes), "\n"), "\n") {
				fmt.Fprintf(&b, "+%s\n", line)
			}
		}
	}
	return b.String()
}

func isLikelyText(data []byte) bool {
	if len(data) == 0 {
		return true
	}
	if bytes.IndexByte(data, 0) >= 0 {
		return false
	}
	return utf8.Valid(data)
}

// ApplyWorkspaceDiff writes added/modified files and removes deleted files from
// diff into d.HostDir, strictly confined beneath d.HostDir via os.OpenRoot
// (kernel-enforced symlink & traversal confinement) with fail-closed .git
// case-insensitive blocking.
func ApplyWorkspaceDiff(d *WorkspaceDiff) (added, modified, deleted int, err error) {
	if d == nil || len(d.Entries) == 0 {
		return 0, 0, 0, nil
	}
	realRoot, err := filepath.EvalSymlinks(d.HostDir)
	if err != nil {
		realRoot = filepath.Clean(d.HostDir)
	}
	root, err := os.OpenRoot(realRoot)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("open workspace root %q: %w", realRoot, err)
	}
	defer func() { _ = root.Close() }()

	for _, e := range d.Entries {
		cleanRel := path.Clean(strings.TrimSpace(e.Path))
		if cleanRel == "" || cleanRel == "." || cleanRel == ".." ||
			strings.HasPrefix(cleanRel, "/") || strings.HasPrefix(cleanRel, "../") ||
			strings.Contains(cleanRel, `\`) || strings.ContainsRune(cleanRel, 0) {
			return added, modified, deleted, fmt.Errorf("refusing path outside workspace root: %q", e.Path)
		}
		if containsGitPathSegment(cleanRel) {
			return added, modified, deleted, fmt.Errorf("refusing to modify .git path: %q", e.Path)
		}
		// Reject any existing symlink at the target leaf fail-closed.
		if info, lerr := root.Lstat(cleanRel); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
			return added, modified, deleted, fmt.Errorf("refusing to follow symlink at %q", e.Path)
		}
		switch e.Status {
		case "added", "modified":
			if dir := path.Dir(cleanRel); dir != "." && dir != "" {
				if err := mkdirAllInWorkspaceRoot(root, dir, 0o750); err != nil {
					return added, modified, deleted, err
				}
			}
			perm := e.NewMode
			if perm == 0 {
				perm = 0o644
			}
			f, err := root.OpenFile(cleanRel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
			if err != nil {
				return added, modified, deleted, err
			}
			_, werr := f.Write(e.NewBytes)
			cerr := f.Close()
			if werr != nil {
				return added, modified, deleted, werr
			}
			if cerr != nil {
				return added, modified, deleted, cerr
			}
			if e.Status == "added" {
				added++
			} else {
				modified++
			}
		case "deleted":
			if err := root.Remove(cleanRel); err != nil && !errors.Is(err, os.ErrNotExist) {
				return added, modified, deleted, err
			}
			deleted++
		}
	}
	return added, modified, deleted, nil
}

func mkdirAllInWorkspaceRoot(root *os.Root, relDir string, perm os.FileMode) error {
	cleaned := path.Clean(relDir)
	if cleaned == "." || cleaned == "" {
		return nil
	}
	cur := ""
	for part := range strings.SplitSeq(cleaned, "/") {
		if part == "" || part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else {
			cur = cur + "/" + part
		}
		if info, lerr := root.Lstat(cur); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("refusing to traverse symlink directory %q", cur)
			}
			if !info.IsDir() {
				return fmt.Errorf("path component %q is not a directory", cur)
			}
			continue
		}
		if err := root.Mkdir(cur, perm); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	return nil
}
