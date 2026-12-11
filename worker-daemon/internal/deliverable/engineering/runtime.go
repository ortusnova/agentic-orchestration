// Package engineering implements the concrete, operator-deployed services the
// engineering Deliverable Adapter runs against: the signed
// plan-decisions-in-git story store, Git bundle workspaces, sandboxed smolvm
// sessions that never see a credential, CI/criteria/click-proof gate
// evidence, and GitHub branch/PR/merge delivery.
//
// Every service talks to Git, GitHub and the engine over a command or an HTTP
// client the caller supplies, so the adapter's four Hatchet steps run
// end-to-end in a test with no network and no credential.
package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// PlanStore is the signed plan-decisions-in-git store: a Git repository whose
// decisions/<story>/decision.json files are signed commits on its main
// branch. Its own history is its custody: a decision read here is one an
// operator signed and committed.
type PlanStore struct {
	// Dir is the store's checkout.
	Dir string
	// Remote is the Git URL the store is fetched from before every read,
	// when set. Empty reads the local checkout only.
	Remote string
	// Ref is the branch decisions must be on. Default: main.
	Ref string
	// Git is the git command. Default: git on PATH.
	Git string
	// Signer reports who signed the commit sha, and whether its signature
	// verifies: a worker host gives it `git verify-commit` and the release
	// signer's allowed key. A decision is approved only when its commit is
	// signed, and a decision file's own "signed_by" is never trusted.
	Signer func(ctx context.Context, storyID, sha string) (signer string, verified bool)
	// AllowedSignersFile optionally names a git gpg.ssh.allowedSignersFile
	// used to verify SSH commit signatures when Signer is nil.
	AllowedSignersFile string
	// Timeout bounds one checkout or read. Default: 30 seconds.
	Timeout time.Duration

	mu sync.Mutex
}

// DefaultPlanStoreRef is the branch a decision must be on to count.
const DefaultPlanStoreRef = "main"

// CheckStory reads a story's decision, fetching the store first when it has
// a remote, and returns it only as the store holds it: a story with no
// decision file is "draft", never approved.
func (s *PlanStore) CheckStory(ctx context.Context, storyID string) (StoryDecision, error) {
	if s == nil || s.Dir == "" {
		return StoryDecision{}, errors.New("engineering: the plan store has no directory")
	}
	if !validStoryID(storyID) {
		return StoryDecision{}, fmt.Errorf("engineering: %q is not a story id", storyID)
	}
	if !validBranchName(s.ref()) {
		return StoryDecision{}, fmt.Errorf("engineering: %q is not a valid plan store ref", s.ref())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Remote != "" {
		if strings.HasPrefix(s.Remote, "-") {
			return StoryDecision{}, fmt.Errorf("engineering: invalid plan store remote %q", s.Remote)
		}
		if _, err := os.Lstat(filepath.Join(s.Dir, ".git")); errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(s.Dir, 0o700); err != nil {
				return StoryDecision{}, fmt.Errorf("engineering: create plan store dir: %w", err)
			}
			if err := s.git(ctx, "init", "--quiet"); err != nil {
				return StoryDecision{}, fmt.Errorf("engineering: init the plan store: %w", err)
			}
		}
		if err := s.git(ctx, "fetch", "--quiet", "--no-tags", "--", s.Remote, "+"+s.ref()+":refs/heads/"+s.ref()); err != nil {
			return StoryDecision{}, fmt.Errorf("engineering: fetch the plan store: %w", err)
		}
		if err := s.git(ctx, "checkout", "--quiet", "--force", s.ref()); err != nil {
			return StoryDecision{}, fmt.Errorf("engineering: check out the plan store: %w", err)
		}
		if err := s.git(ctx, "reset", "--quiet", "--hard", "refs/heads/"+s.ref()); err != nil {
			return StoryDecision{}, fmt.Errorf("engineering: reset the plan store: %w", err)
		}
	}
	rel := filepath.Join("decisions", storyID, "decision.json")
	path := filepath.Join(s.Dir, rel)
	raw, err := readRegularFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return StoryDecision{StoryID: storyID, State: "draft"}, nil
		}
		return StoryDecision{}, fmt.Errorf("engineering: read %s: %w", rel, err)
	}
	var d StoryDecision
	if err := json.Unmarshal(raw, &d); err != nil {
		return StoryDecision{}, fmt.Errorf("engineering: decode %s: %w", rel, err)
	}
	if d.StoryID == "" {
		d.StoryID = storyID
	}
	if d.StoryID != storyID {
		return StoryDecision{}, fmt.Errorf("engineering: %s holds the decision of %s", rel, d.StoryID)
	}
	// Resolve commit SHA strictly from Git history; never trust commit_sha inside
	// decision.json, which could point at an unrelated signed commit.
	d.CommitSHA = ""
	if sha, lerr := s.gitOutput(ctx, "log", "-1", "--format=%H", "--", rel); lerr == nil {
		d.CommitSHA = strings.TrimSpace(sha)
	}
	// The signer is whoever signed the decision's commit, as this worker
	// verifies it; the file's own field is left out of the decision.
	d.SignedBy = ""
	if d.CommitSHA != "" {
		signerFn := s.Signer
		if signerFn == nil && s.AllowedSignersFile != "" {
			signerFn = func(c context.Context, _ string, sha string) (string, bool) {
				return s.verifySSHCommit(c, sha)
			}
		}
		if signerFn != nil {
			if signer, ok := signerFn(ctx, d.StoryID, d.CommitSHA); ok {
				d.SignedBy = signer
			}
		}
	}
	return d, nil
}

func (s *PlanStore) verifySSHCommit(ctx context.Context, sha string) (string, bool) {
	if s.AllowedSignersFile == "" || !validCommitRef(sha) {
		return "", false
	}
	out, err := s.gitOutput(ctx, "-c", "gpg.format=ssh", "-c", "gpg.ssh.allowedSignersFile="+s.AllowedSignersFile,
		"log", "-1", "--no-walk", "--format=%G?%x00%GS", sha, "--")
	if err != nil {
		return "", false
	}
	statusCode, signer, ok := strings.Cut(strings.TrimSpace(out), "\x00")
	if !ok || statusCode != "G" || strings.TrimSpace(signer) == "" {
		return "", false
	}
	return strings.TrimSpace(signer), true
}

func validCommitRef(sha string) bool {
	if len(sha) < 7 || len(sha) > 64 {
		return false
	}
	for i := range len(sha) {
		c := sha[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

var storyIDPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9._-]{0,127}$`)

func (s *PlanStore) ref() string {
	if s.Ref == "" {
		return DefaultPlanStoreRef
	}
	return s.Ref
}

func (s *PlanStore) git(ctx context.Context, argv ...string) error {
	_, err := s.gitOutput(ctx, argv...)
	return err
}

func (s *PlanStore) gitOutput(ctx context.Context, argv ...string) (string, error) {
	timeout := s.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	git := s.Git
	if git == "" {
		git = "git"
	}
	cmd := exec.CommandContext(cctx, git, append(hostGitArgs(s.Dir), argv...)...) // #nosec G204 -- the store's operator sets the path and ref
	var out, errOut strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w: %s", argv[0], err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// GitWorkspaces is the WorkspaceManager over a Git bundle fetched from the
// engine and a Git checkout on this host: the bundle seeds a working tree,
// the agent's commits are exported as a result bundle, and an earlier
// turn's snapshot restores byte for byte.
type GitWorkspaces struct {
	// Root holds one directory per workstream.
	Root string
	// Bundles fetches a named bundle: the workstream's seed before work,
	// and a resume snapshot when the input names one.
	Bundles BundleFetcher
	// Git is the git command. Default: git on PATH.
	Git string
	// Timeout bounds one bundle fetch or export. Default: 5 minutes.
	Timeout time.Duration
}

// BundleFetcher fetches a workstream's bundle into w: the seed an engine
// hands a run, or a snapshot a previous worker uploaded.
type BundleFetcher interface {
	FetchBundle(ctx context.Context, ws WorkstreamKey, snapshotRef string, w io.Writer) error
}

// WorkstreamKey names a workstream to the engine's bundle store.
// Repository is empty for the primary workstream bundle and names "owner/name"
// when fetching a declarative sibling repository bundle.
type WorkstreamKey struct {
	WorkstreamID string
	RunID        string
	Branch       string
	Repository   string
}

// SiblingBundleFetcher optionally fetches a declarative sibling repository's
// seed bundle into w.
type SiblingBundleFetcher interface {
	FetchSiblingBundle(ctx context.Context, ws WorkstreamKey, repo protocol.RunRepository, w io.Writer) error
}

// Bundles maps each workstream to its bundles through the worker's flows.
// It is what an operator wires; a test supplies its own.
type Bundles struct {
	// Seed fetches the workstream's seed bundle into w.
	Seed func(ctx context.Context, ws WorkstreamKey, w io.Writer) error
	// Snapshot fetches a named snapshot bundle into w.
	Snapshot func(ctx context.Context, ws WorkstreamKey, ref string, w io.Writer) error
	// SiblingSeed optionally fetches a sibling repository's seed bundle into w.
	// When nil, Seed is called with ws.Repository set to repo.Repo.
	SiblingSeed func(ctx context.Context, ws WorkstreamKey, repo protocol.RunRepository, w io.Writer) error
}

// FetchBundle implements BundleFetcher: a named snapshot when snapshotRef is
// set, the workstream's seed otherwise.
func (b Bundles) FetchBundle(ctx context.Context, ws WorkstreamKey, snapshotRef string, w io.Writer) error {
	if snapshotRef != "" {
		if b.Snapshot == nil {
			return fmt.Errorf("engineering: no snapshot store is configured for %q", snapshotRef)
		}
		return b.Snapshot(ctx, ws, snapshotRef, w)
	}
	if b.Seed == nil {
		return errors.New("engineering: no seed store is configured")
	}
	return b.Seed(ctx, ws, w)
}

// FetchSiblingBundle implements SiblingBundleFetcher for declarative sibling
// repositories.
func (b Bundles) FetchSiblingBundle(ctx context.Context, ws WorkstreamKey, repo protocol.RunRepository, w io.Writer) error {
	if b.SiblingSeed != nil {
		return b.SiblingSeed(ctx, ws, repo, w)
	}
	if b.Seed == nil {
		return errors.New("engineering: no seed store is configured")
	}
	ws.Repository = repo.Repo
	return b.Seed(ctx, ws, w)
}

// SeedBundle fetches the workstream's seed bundle into the workspace,
// checks out the branch it names, and returns the workspace and the
// branch's base commit.
func (g *GitWorkspaces) SeedBundle(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (string, string, error) {
	return g.prepareBundle(ctx, ws, spec, "")
}

// RestoreSnapshot restores an earlier turn's snapshot into the workspace
// and returns it: the snapshot's head is the branch's tip again, so the
// session continues where the other worker's machine stopped.
func (g *GitWorkspaces) RestoreSnapshot(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, snapshotRef string) (string, error) {
	if snapshotRef == "" {
		return "", errors.New("engineering: snapshot ref is required")
	}
	root, _, err := g.prepareBundle(ctx, ws, spec, snapshotRef)
	return root, err
}

func (g *GitWorkspaces) prepareBundle(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, snapshotRef string) (string, string, error) {
	if !validBranchName(spec.Branch) {
		return "", "", fmt.Errorf("engineering: invalid branch %q", spec.Branch)
	}
	if spec.BaseBranch != "" && !validBranchName(spec.BaseBranch) {
		return "", "", fmt.Errorf("engineering: invalid base_branch %q", spec.BaseBranch)
	}
	resolvedRepos, err := protocol.ResolveRepositories(spec.Repositories)
	if err != nil {
		return "", "", fmt.Errorf("engineering: invalid repositories: %w", err)
	}
	root, err := g.workdir(ws, spec)
	if err != nil {
		return "", "", err
	}
	kind := "seed"
	fallback := spec.ResumeSnapshotRef
	if snapshotRef != "" {
		kind = "snapshot"
		fallback = ""
	}
	key := WorkstreamKey{WorkstreamID: ws.WorkstreamID, RunID: ws.RunID, Branch: spec.Branch}
	bundle := filepath.Join(filepath.Dir(root), kind+".bundle") + g.unique(kind)
	defer func() { _ = os.Remove(bundle) }()
	if err := g.fetch(ctx, key, snapshotRef, bundle, fallback); err != nil {
		return "", "", err
	}
	base, err := g.seed(ctx, root, bundle, spec.Branch, spec.BaseBranch)
	if err != nil {
		return "", "", err
	}
	for _, repo := range resolvedRepos {
		if repo.IsPrimary {
			continue
		}
		if err := g.seedSiblingRepository(ctx, root, key, repo); err != nil {
			return "", "", err
		}
	}
	return root, base, nil
}

func (g *GitWorkspaces) seedSiblingRepository(ctx context.Context, root string, key WorkstreamKey, repo protocol.ResolvedRepository) error {
	target := filepath.Join(root, filepath.FromSlash(repo.RelMount))
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return fmt.Errorf("engineering: sibling %s dir: %w", repo.Repo, err)
	}
	if _, err := confineDir(root, parent); err != nil {
		return fmt.Errorf("engineering: sibling %s mount: %w", repo.Repo, err)
	}
	// Remove any stale directory before re-seeding (restoring dir write perms if read-only).
	if _, err := os.Lstat(target); err == nil {
		_ = makeTreeWritable(target)
		if err := os.RemoveAll(target); err != nil {
			return fmt.Errorf("engineering: clean sibling %s: %w", repo.Repo, err)
		}
	}
	if err := os.MkdirAll(target, 0o700); err != nil {
		return fmt.Errorf("engineering: sibling %s target: %w", repo.Repo, err)
	}
	if _, err := confineDir(root, target); err != nil {
		return fmt.Errorf("engineering: sibling %s target: %w", repo.Repo, err)
	}
	sibBundle := filepath.Join(filepath.Dir(root), "sibling-"+safe(repo.Name)+".bundle") + g.unique("sib")
	defer func() { _ = os.Remove(sibBundle) }()
	if err := g.fetchSibling(ctx, key, repo.RunRepository, sibBundle); err != nil {
		return fmt.Errorf("engineering: sibling %s: %w", repo.Repo, err)
	}
	if err := g.seedSiblingTree(ctx, target, sibBundle, repo.Ref); err != nil {
		return fmt.Errorf("engineering: sibling %s: %w", repo.Repo, err)
	}
	if err := appendGitExclude(root, "/"+repo.RelMount); err != nil {
		return fmt.Errorf("engineering: exclude sibling %s: %w", repo.Repo, err)
	}
	if repo.Access == protocol.RepoAccessRead {
		if err := makeTreeReadOnly(target); err != nil {
			return fmt.Errorf("engineering: enforce read-only sibling %s: %w", repo.Repo, err)
		}
	}
	return nil
}

func (g *GitWorkspaces) fetchSibling(ctx context.Context, key WorkstreamKey, repo protocol.RunRepository, path string) error {
	if g.Bundles == nil {
		return errors.New("no bundle store is configured")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) // #nosec G304 -- the manager's own root
	if err != nil {
		return err
	}
	key.Repository = repo.Repo
	if sf, ok := g.Bundles.(SiblingBundleFetcher); ok {
		err = sf.FetchSiblingBundle(ctx, key, repo, f)
	} else {
		err = g.Bundles.FetchBundle(ctx, key, "", f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("fetch sibling bundle: %w", err)
	}
	return nil
}

func (g *GitWorkspaces) seedSiblingTree(ctx context.Context, target, bundle, wantedRef string) error {
	if _, err := g.gitIn(ctx, target, "init", "--quiet"); err != nil {
		return err
	}
	heads, err := g.gitIn(ctx, target, "bundle", "list-heads", bundle)
	if err != nil {
		return fmt.Errorf("read sibling bundle: %w", err)
	}
	refs := map[string]string{}
	var branchNames []string
	for line := range strings.SplitSeq(heads, "\n") {
		sha, ref, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || sha == "" || ref == "" {
			continue
		}
		refs[ref] = sha
		if b, isBranch := strings.CutPrefix(ref, "refs/heads/"); isBranch {
			branchNames = append(branchNames, b)
		}
	}
	var (
		tip          string
		checkoutRef  string
		checkoutName string
	)
	if wantedRef != "" {
		switch {
		case refs["refs/heads/"+wantedRef] != "":
			tip = refs["refs/heads/"+wantedRef]
			checkoutName = wantedRef
		case refs["refs/tags/"+wantedRef] != "":
			tip = refs["refs/tags/"+wantedRef]
			checkoutRef = tip
		case refs[wantedRef] != "":
			tip = refs[wantedRef]
			if b, ok := strings.CutPrefix(wantedRef, "refs/heads/"); ok {
				checkoutName = b
			} else {
				checkoutRef = tip
			}
		default:
			for _, sha := range refs {
				if sha == wantedRef || (len(wantedRef) >= 7 && strings.HasPrefix(sha, wantedRef)) {
					tip = sha
					checkoutRef = sha
					break
				}
			}
		}
		if tip == "" {
			return fmt.Errorf("sibling bundle does not contain ref %q", wantedRef)
		}
	} else {
		if sha := refs["HEAD"]; sha != "" {
			tip = sha
			for _, b := range branchNames {
				if refs["refs/heads/"+b] == sha {
					checkoutName = b
					break
				}
			}
			if checkoutName == "" {
				checkoutRef = sha
			}
		} else if len(branchNames) == 1 {
			checkoutName = branchNames[0]
			tip = refs["refs/heads/"+checkoutName]
		} else {
			return errors.New("sibling bundle names no HEAD or single branch")
		}
	}

	if _, err := g.gitIn(ctx, target, "fetch", "--quiet", "--update-head-ok", bundle, "+refs/*:refs/*"); err != nil {
		return err
	}
	if checkoutName != "" {
		if _, err := g.gitIn(ctx, target, "checkout", "--quiet", "--force", "-B", checkoutName, tip); err != nil {
			return err
		}
	} else {
		if _, err := g.gitIn(ctx, target, "checkout", "--quiet", "--force", "--detach", checkoutRef); err != nil {
			return err
		}
	}
	if _, err := g.gitIn(ctx, target, "reset", "--quiet", "--hard"); err != nil {
		return err
	}
	_, err = g.gitIn(ctx, target, "clean", "-fdq")
	return err
}

func appendGitExclude(root, pattern string) error {
	infoDir := filepath.Join(root, ".git", "info")
	if err := os.MkdirAll(infoDir, 0o700); err != nil {
		return err
	}
	excludePath := filepath.Join(infoDir, "exclude")
	existing, _ := os.ReadFile(excludePath) // #nosec G304 -- workspace's own git info exclude
	for line := range strings.SplitSeq(string(existing), "\n") {
		if strings.TrimSpace(line) == pattern {
			return nil
		}
	}
	f, err := os.OpenFile(excludePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) // #nosec G304 -- workspace's own git info exclude
	if err != nil {
		return err
	}
	_, werr := fmt.Fprintln(f, pattern)
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	return werr
}

func makeTreeReadOnly(root string) error {
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	type entry struct {
		rel  string
		mode os.FileMode
	}
	var dirs []entry
	err = filepath.WalkDir(root, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if p == root {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return ierr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil || rel == "." {
			return rerr
		}
		roMode := info.Mode().Perm() &^ 0o222
		if d.IsDir() {
			dirs = append(dirs, entry{rel: rel, mode: roMode})
			return nil
		}
		return r.Chmod(rel, roMode) // #nosec G302 -- read-only sibling file mode strips write bits
	})
	if err != nil {
		return err
	}
	for _, d := range slices.Backward(dirs) {
		if err := r.Chmod(d.rel, d.mode); err != nil { // #nosec G302 -- read-only sibling dir mode strips write bits
			return err
		}
	}
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	return os.Chmod(root, info.Mode().Perm()&^0o222) // #nosec G302 -- read-only sibling root mode strips write bits
}

func makeTreeWritable(root string) error {
	r, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	_ = os.Chmod(root, 0o700) // #nosec G302 -- workspace root directory needs owner rwx for cleanup
	return filepath.WalkDir(root, func(p string, d os.DirEntry, werr error) error {
		if werr != nil || !d.IsDir() || p == root {
			return nil
		}
		if rel, rerr := filepath.Rel(root, p); rerr == nil && rel != "." {
			_ = r.Chmod(rel, 0o700) // #nosec G302 -- directory needs owner rwx for traversal and cleanup
		}
		return nil
	})
}

// Cleanup removes a prepared workspace directory and any sibling checkouts cleanly.
func (g *GitWorkspaces) Cleanup(root string) error {
	if root == "" {
		return nil
	}
	if g != nil && g.Root != "" {
		if _, err := confineDir(g.Root, root); err != nil {
			return err
		}
	}
	_ = makeTreeWritable(root)
	return os.RemoveAll(root)
}

func (g *GitWorkspaces) workdir(ws deliverable.WorkstreamContext, spec StorySpec) (string, error) {
	if g == nil || g.Root == "" {
		return "", errors.New("engineering: the workspace manager has no root")
	}
	name := firstNonEmpty(spec.StoryID, ws.WorkstreamID, ws.RunID)
	root := filepath.Join(g.Root, safe(name))
	if err := os.MkdirAll(root, 0o700); err != nil {
		return "", fmt.Errorf("engineering: workspace: %w", err)
	}
	return root, nil
}

var uniqueCounter struct {
	sync.Mutex
	n int
}

func (g *GitWorkspaces) unique(prefix string) string {
	uniqueCounter.Lock()
	uniqueCounter.n++
	n := uniqueCounter.n
	uniqueCounter.Unlock()
	return fmt.Sprintf("-%s-%d-%d", prefix, os.Getpid(), n)
}

func (g *GitWorkspaces) fetch(ctx context.Context, key WorkstreamKey, snapshotRef, path, fallback string) error {
	if g.Bundles == nil {
		return errors.New("engineering: no bundle store is configured")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) // #nosec G304 -- the manager's own root
	if err != nil {
		return fmt.Errorf("engineering: workspace: %w", err)
	}
	ref := snapshotRef
	if ref == "" {
		ref = fallback
	}
	err = g.Bundles.FetchBundle(ctx, key, ref, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("engineering: fetch bundle: %w", err)
	}
	return nil
}

// seed initializes the workspace from a bundle and checks out branch.
func (g *GitWorkspaces) seed(ctx context.Context, root, bundle, branch, baseBranch string) (string, error) {
	if _, err := g.gitIn(ctx, root, "init", "--quiet"); err != nil {
		return "", fmt.Errorf("engineering: seed the workspace: %w", err)
	}
	heads, err := g.gitIn(ctx, root, "bundle", "list-heads", bundle)
	if err != nil {
		return "", fmt.Errorf("engineering: read the bundle: %w", err)
	}
	refs := map[string]string{}
	for line := range strings.SplitSeq(heads, "\n") {
		sha, ref, ok := strings.Cut(strings.TrimSpace(line), " ")
		if ok {
			refs[ref] = sha
		}
	}
	tip := refs["refs/heads/"+branch]
	if tip == "" {
		tip = refs["HEAD"]
	}
	if tip == "" {
		return "", fmt.Errorf("engineering: the bundle names no %s or HEAD branch", branch)
	}
	for _, argv := range [][]string{
		{"fetch", "--quiet", "--update-head-ok", bundle, "+refs/*:refs/*"},
		{"checkout", "--quiet", "--force", "-B", branch, tip},
		{"reset", "--quiet", "--hard"},
		{"clean", "-fdq"},
		{"config", "user.name", "worker-daemon"},
		{"config", "user.email", "worker-daemon@localhost"},
	} {
		if _, err := g.gitIn(ctx, root, argv...); err != nil {
			return "", fmt.Errorf("engineering: seed the workspace: %w", err)
		}
	}
	base := refs["refs/heads/"+baseBranch]
	if base == "" {
		base = tip
	}
	return base, nil
}

func (g *GitWorkspaces) gitIn(ctx context.Context, dir string, argv ...string) (string, error) {
	timeout := g.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	git := g.Git
	if git == "" {
		git = "git"
	}
	args := append(hostGitArgs(dir), argv...)
	cmd := exec.CommandContext(cctx, git, args...) // #nosec G204 -- the workspace's operator sets the root
	var out, errOut strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w: %s", argv[0], err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// Head returns the workspace's checked-out commit.
func (g *GitWorkspaces) Head(ctx context.Context, root string) (string, error) {
	out, err := g.gitIn(ctx, root, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// Branch returns the workspace's checked-out branch.
func (g *GitWorkspaces) Branch(ctx context.Context, root string) (string, error) {
	out, err := g.gitIn(ctx, root, "symbolic-ref", "--short", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// Commit stages everything the agent changed and commits it, when there is
// something to commit, and returns the workspace's head.
func (g *GitWorkspaces) Commit(ctx context.Context, root, message string) (string, error) {
	if _, err := g.gitIn(ctx, root, "add", "-A"); err != nil {
		return "", err
	}
	cmd := []string{"diff", "--cached", "--quiet"}
	if _, err := g.gitIn(ctx, root, cmd...); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			return "", err
		}
	} else {
		return g.Head(ctx, root)
	}
	if message == "" {
		message = "worker-daemon commit"
	}
	if _, err := g.gitIn(ctx, root, "commit", "--quiet", "--no-verify", "-m", message); err != nil {
		return "", err
	}
	return g.Head(ctx, root)
}

// Export writes the workspace's branch into bundle as a Git bundle whose
// history reaches every commit, so another host can fetch it.
func (g *GitWorkspaces) Export(ctx context.Context, root, branch, bundle string) error {
	if !validBranchName(branch) {
		return fmt.Errorf("engineering: invalid branch %q", branch)
	}
	if bundle == "" || strings.HasPrefix(bundle, "-") {
		return fmt.Errorf("engineering: invalid bundle path %q", bundle)
	}
	_, err := g.gitIn(ctx, root, "bundle", "create", "--quiet", bundle, "refs/heads/"+branch)
	return err
}

func hostGitArgs(dir string) []string {
	args := []string{
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "protocol.ext.allow=never",
		"-c", "maintenance.auto=0",
		"-c", "gc.auto=0",
	}
	if dir != "" {
		args = append(args, "-C", dir)
	}
	return args
}

const maxDecisionBytes = 1 << 20

func readRegularFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", path)
	}
	f, err := os.Open(path) // #nosec G304 -- validated path and non-symlink regular file
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, maxDecisionBytes))
}

func confineDir(root, candidate string) (string, error) {
	if root == "" || candidate == "" {
		return "", errors.New("root and candidate directories are required")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = resolved
	}
	absCand, err := filepath.Abs(candidate)
	if err != nil {
		return "", err
	}
	resolvedCand, err := filepath.EvalSymlinks(absCand)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, resolvedCand)
	if err != nil {
		return "", err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace root", candidate)
	}
	return resolvedCand, nil
}

func safe(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.', c == '_':
		default:
			b[i] = '_'
		}
	}
	out := string(b)
	if out == "" || out == "." || out == ".." {
		return "workspace"
	}
	return out
}

func firstNonEmpty(vs ...string) string {
	for _, v := range vs {
		if v != "" {
			return v
		}
	}
	return ""
}
