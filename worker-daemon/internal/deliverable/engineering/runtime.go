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
	if !storyIDPattern.MatchString(storyID) {
		return StoryDecision{}, fmt.Errorf("engineering: %q is not a story id", storyID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Remote != "" {
		if err := s.git(ctx, "fetch", "--quiet", "--no-tags", s.Remote, s.ref()+":refs/heads/"+s.ref()); err != nil {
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
	raw, err := os.ReadFile(path) // #nosec G304 -- the story id is restricted to a DNS-like name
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
	if d.CommitSHA == "" {
		sha, err := s.gitOutput(ctx, "log", "-1", "--format=%H", "--", rel)
		if err == nil {
			d.CommitSHA = strings.TrimSpace(sha)
		}
	}
	// The signer is whoever signed the decision's commit, as this worker
	// verifies it; the file's own field is left out of the decision.
	d.SignedBy = ""
	if s.Signer != nil && d.CommitSHA != "" {
		if signer, ok := s.Signer(ctx, d.StoryID, d.CommitSHA); ok {
			d.SignedBy = signer
		}
	}
	return d, nil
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
	cmd := exec.CommandContext(cctx, git, append([]string{"-C", s.Dir}, argv...)...) // #nosec G204 -- the store's operator sets the path and ref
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
type WorkstreamKey struct {
	WorkstreamID string
	RunID        string
	Branch       string
}

// Bundles maps each workstream to its bundles through the worker's flows.
// It is what an operator wires; a test supplies its own.
type Bundles struct {
	// Seed fetches the workstream's seed bundle into w.
	Seed func(ctx context.Context, ws WorkstreamKey, w io.Writer) error
	// Snapshot fetches a named snapshot bundle into w.
	Snapshot func(ctx context.Context, ws WorkstreamKey, ref string, w io.Writer) error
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

// SeedBundle fetches the workstream's seed bundle into the workspace,
// checks out the branch it names, and returns the workspace and the
// branch's base commit.
func (g *GitWorkspaces) SeedBundle(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec) (string, string, error) {
	root, err := g.workdir(ws, spec)
	if err != nil {
		return "", "", err
	}
	key := WorkstreamKey{WorkstreamID: ws.WorkstreamID, RunID: ws.RunID, Branch: spec.Branch}
	bundle := filepath.Join(filepath.Dir(root), "seed.bundle") + g.unique("seed")
	if err := g.fetch(ctx, key, "", bundle, spec.ResumeSnapshotRef); err != nil {
		return "", "", err
	}
	base, err := g.seed(ctx, root, bundle, spec.Branch, spec.BaseBranch)
	if err != nil {
		return "", "", err
	}
	return root, base, nil
}

// RestoreSnapshot restores an earlier turn's snapshot into the workspace
// and returns it: the snapshot's head is the branch's tip again, so the
// session continues where the other worker's machine stopped.
func (g *GitWorkspaces) RestoreSnapshot(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, snapshotRef string) (string, error) {
	root, err := g.workdir(ws, spec)
	if err != nil {
		return "", err
	}
	key := WorkstreamKey{WorkstreamID: ws.WorkstreamID, RunID: ws.RunID, Branch: spec.Branch}
	bundle := filepath.Join(filepath.Dir(root), "snapshot.bundle") + g.unique("snapshot")
	if err := g.fetch(ctx, key, snapshotRef, bundle, ""); err != nil {
		return "", err
	}
	if _, err := g.seed(ctx, root, bundle, spec.Branch, spec.BaseBranch); err != nil {
		return "", err
	}
	return root, nil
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
	heads, err := g.git(ctx, "bundle", "list-heads", bundle)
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
		{"init", "--quiet"},
		{"fetch", "--quiet", "--update-head-ok", bundle, "+refs/*:refs/*"},
		{"checkout", "--quiet", "--force", "-B", branch, tip},
		{"reset", "--quiet", "--hard"},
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

func (g *GitWorkspaces) git(ctx context.Context, argv ...string) (string, error) {
	return g.gitIn(ctx, "", argv...)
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
	args := argv
	if dir != "" {
		args = append([]string{"-C", dir}, argv...)
	}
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
	if _, err := g.gitIn(ctx, root, "commit", "--quiet", "-m", message); err != nil {
		return "", err
	}
	return g.Head(ctx, root)
}

// Export writes the workspace's branch into bundle as a Git bundle whose
// history reaches every commit, so another host can fetch it.
func (g *GitWorkspaces) Export(ctx context.Context, root, branch, bundle string) error {
	_, err := g.gitIn(ctx, root, "bundle", "create", "--quiet", bundle, "refs/heads/"+branch)
	return err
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

var _ = slices.Equal[[]string]
