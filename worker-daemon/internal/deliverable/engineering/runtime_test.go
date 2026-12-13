package engineering

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

// git runs git in dir for a test, and fails the test on error.
func git(t *testing.T, dir string, argv ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "gc.auto=0", "-C", dir}, argv...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", argv, err, out)
	}
	return strings.TrimSpace(string(out))
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestApprovalAttestationValidation(t *testing.T) {
	valid := ApprovalAttestation{
		ApprovedBy: "operator@example.com",
		Roles:      []string{"operator", "approver"},
		AuthMethod: "webauthn",
		AuditID:    "audit-123",
		Status:     "approved",
	}
	if err := valid.ValidateApproved("ONS-1"); err != nil {
		t.Fatalf("valid attestation rejected: %v", err)
	}
	if !valid.IsApproved() || valid.IsRevoked() {
		t.Fatalf("expected IsApproved=true IsRevoked=false for %+v", valid)
	}
	for _, status := range []string{"rejected", "withdrawn", "canceled"} {
		rev := valid
		rev.Status = status
		if !rev.IsRevoked() || rev.IsApproved() {
			t.Fatalf("expected status %q to be revoked and not approved", status)
		}
		if err := rev.ValidateApproved("ONS-1"); !errors.Is(err, deliverable.ErrNotAuthorized) {
			t.Fatalf("status %q want ErrNotAuthorized, got %v", status, err)
		}
	}
	noRole := valid
	noRole.Roles = []string{"operator", "planner"}
	if err := noRole.ValidateApproved("ONS-1"); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("missing approver role want ErrNotAuthorized, got %v", err)
	}
}

// memoryBundles serves a seed bundle and, when asked, a resume snapshot of
// an earlier turn.
type memoryBundles struct {
	seed     []byte
	snapshot map[string][]byte

	mu      sync.Mutex
	fetched []string
}

func (m *memoryBundles) FetchBundle(_ context.Context, _ WorkstreamKey, snapshotRef string, w io.Writer) error {
	m.mu.Lock()
	m.fetched = append(m.fetched, snapshotRef)
	m.mu.Unlock()
	b := m.seed
	if snapshotRef != "" {
		var ok bool
		if b, ok = m.snapshot[snapshotRef]; !ok {
			return errors.New("no such snapshot " + snapshotRef)
		}
	}
	_, err := w.Write(b)
	return err
}

// seed is a repository with an issue branch that has one commit.
func seed(t *testing.T) []byte {
	t.Helper()
	src := t.TempDir()
	git(t, src, "init", "--quiet", "-b", "main")
	writeFile(t, filepath.Join(src, "README.md"), "hello\n")
	git(t, src, "add", "-A")
	git(t, src, "commit", "--quiet", "-m", "initial")
	git(t, src, "checkout", "--quiet", "-b", "sortie/ONS-1")
	writeFile(t, filepath.Join(src, "story.md"), "the story\n")
	git(t, src, "add", "-A")
	git(t, src, "commit", "--quiet", "-m", "story")
	bundle := filepath.Join(t.TempDir(), "seed.bundle")
	git(t, src, "bundle", "create", "--quiet", bundle, "refs/heads/main", "refs/heads/sortie/ONS-1")
	b, err := os.ReadFile(bundle) // #nosec G304 -- a test's own bundle
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestEngineeringAdapterRunsEndToEndOverGit drives the real engineering
// adapter through Hatchet's four steps: the RBAC approval attestation
// authorizes the story, the seeded bundle becomes a workspace, the session
// commits, the gates pass, and the pull request ships.
func TestEngineeringAdapterRunsEndToEndOverGit(t *testing.T) {
	bundles := &memoryBundles{seed: seed(t)}
	scm := &recordingSCM{}
	root := t.TempDir()
	adapter := &Adapter{
		Workspaces: &GitWorkspaces{Root: root, Bundles: bundles},
		Sessions:   &SandboxExecutor{},
		Gates:      &fixedGate{ev: GateEvidence{CIStatus: "passed", CriteriaPassed: true}},
		SCM:        scm,
	}
	reg := deliverable.NewRegistry()
	if err := reg.Register(adapter); err != nil {
		t.Fatal(err)
	}
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-1", RunID: "run-1", Deliverable: Kind, DeployEnv: "prod",
		WorkerID: "worker-prod",
		Input: mustJSON(t, StorySpec{
			StoryID: "ONS-1", Repository: "ortusnova/agentic-orchestration",
			Branch: "sortie/ONS-1", Title: "ship it", RequireCI: true, AutoMerge: true,
			Approval: approvedAttestation("audit-ons-1"),
		}),
	}
	out, err := deliverable.Run(context.Background(), reg, ws, nil)
	if err != nil {
		t.Fatalf("the engineering deliverable runs end-to-end: %v", err)
	}
	if out.Workspace.RootDir == "" || out.Workspace.Metadata["base_sha"] == "" || out.Workspace.Metadata["approval_audit_id"] != "audit-ons-1" {
		t.Fatalf("the workspace was seeded from the bundle with approval metadata: %+v", out.Workspace)
	}
	if out.Session.Metadata["head_sha"] == "" {
		t.Fatalf("the session committed: %+v", out.Session)
	}
	// The agent's work is on the branch, and the branch fetches from the
	// workspace's bundle into a fresh clone.
	exported := filepath.Join(t.TempDir(), "result.bundle")
	if err := adapter.Workspaces.(*GitWorkspaces).Export(context.Background(), out.Workspace.RootDir, "sortie/ONS-1", exported); err != nil {
		t.Fatal(err)
	}
	clone := t.TempDir()
	git(t, clone, "init", "--quiet")
	git(t, clone, "fetch", "--quiet", exported, "refs/heads/sortie/ONS-1")
	if head := git(t, clone, "rev-parse", "FETCH_HEAD"); head != out.Session.Metadata["head_sha"] {
		t.Fatalf("the returned bundle's tip is the session's head: want %s got %s", out.Session.Metadata["head_sha"], head)
	}
	if !out.Ship.Shipped || out.Ship.Metadata["merged"] != "true" {
		t.Fatalf("the adapter shipped and merged: %+v", out.Ship)
	}
	if scm.merged != 1 {
		t.Fatalf("the pull request merged once: %d", scm.merged)
	}
	if got := bundles.fetched; len(got) != 1 || got[0] != "" {
		t.Fatalf("the adapter fetched the seed exactly once: %v", got)
	}
}

// TestEngineeringAdapterRefusesUnapprovedStory checks fail-closed RBAC custody:
// a draft or unattested story never reaches a workspace.
func TestEngineeringAdapterRefusesUnapprovedStory(t *testing.T) {
	adapter := &Adapter{
		Workspaces: &GitWorkspaces{Root: t.TempDir(), Bundles: &memoryBundles{seed: seed(t)}},
		Sessions:   &SandboxExecutor{},
		Gates:      &fixedGate{},
		SCM:        &recordingSCM{},
	}
	reg := deliverable.NewRegistry()
	_ = reg.Register(adapter)
	ws := deliverable.WorkstreamContext{
		WorkstreamID: "ws-2", RunID: "run-2", Deliverable: Kind, DeployEnv: "prod",
		Input: mustJSON(t, StorySpec{
			StoryID: "ONS-2", Repository: "ortusnova/agentic-orchestration", Branch: "sortie/ONS-2",
			Approval: &ApprovalAttestation{Status: "draft"},
		}),
	}
	if _, err := deliverable.Run(context.Background(), reg, ws, nil); !errors.Is(err, deliverable.ErrNotAuthorized) {
		t.Fatalf("a draft story is not authorized, got %v", err)
	}
}

// TestSandboxExecutorMapsQuotaAndReadsStatus checks that the executor maps
// cp-egress's quota stop and the agent's status, and that a stopped session
// names no head.
func TestSandboxExecutorMapsQuotaAndReadsStatus(t *testing.T) {
	space := deliverable.Workspace{RootDir: seededWorkspace(t, "quota exceeded")}
	ws := deliverable.WorkstreamContext{WorkstreamID: "ws-3", RunID: "run-3"}
	spec := StorySpec{StoryID: "ONS-1", Branch: "sortie/ONS-1"}
	out, err := (&SandboxExecutor{}).RunSession(context.Background(), ws, spec, space)
	if err != nil {
		t.Fatalf("a quota stop is a result, not an error: %v", err)
	}
	if out.StopReason != "quota_exceeded" || out.HeadSHA != "" {
		t.Fatalf("the executor maps the quota stop: %+v", out)
	}
	space = deliverable.Workspace{RootDir: seededWorkspace(t, "done")}
	spec.Title = "the turn"
	out, err = (&SandboxExecutor{}).RunSession(context.Background(), ws, spec, space)
	if err != nil || out.HeadSHA == "" || out.StopReason != "" {
		t.Fatalf("a finished session commits and names its head: %+v %v", out, err)
	}
	// Uncommitted .sortie/status overrides committed HEAD:.sortie/status.
	uncommittedWS := seededWorkspace(t, "done")
	writeFile(t, filepath.Join(uncommittedWS, ".sortie", "status"), "quota_exceeded\n")
	out, err = (&SandboxExecutor{}).RunSession(context.Background(), ws, spec, deliverable.Workspace{RootDir: uncommittedWS})
	if err != nil || out.StopReason != "quota_exceeded" || out.HeadSHA != "" {
		t.Fatalf("uncommitted status must override committed done: %+v %v", out, err)
	}
	// Symlink .sortie/status pointing to host secrets must be rejected cleanly.
	symWS := seededWorkspace(t, "done")
	secretFile := filepath.Join(t.TempDir(), "host-secret")
	writeFile(t, secretFile, "TOP_SECRET_VALUE\n")
	_ = os.Remove(filepath.Join(symWS, ".sortie", "status"))
	if err := os.Symlink(secretFile, filepath.Join(symWS, ".sortie", "status")); err != nil {
		t.Fatal(err)
	}
	if _, err := (&SandboxExecutor{}).RunSession(context.Background(), ws, spec, deliverable.Workspace{RootDir: symWS}); err == nil || strings.Contains(err.Error(), "TOP_SECRET_VALUE") {
		t.Fatalf("symlink .sortie/status must fail without leaking target contents: %v", err)
	}
}

// seededWorkspace is a bundle's checkout with the agent's .sortie/status
// committed.
func seededWorkspace(t *testing.T, status string) string {
	t.Helper()
	root := t.TempDir()
	bundle := filepath.Join(t.TempDir(), "seed.bundle")
	if err := os.WriteFile(bundle, seed(t), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (&GitWorkspaces{Root: root, Bundles: &memoryBundles{seed: readBytes(t, bundle)}}).SeedBundle(context.Background(),
		deliverable.WorkstreamContext{WorkstreamID: "ws"}, StorySpec{StoryID: "ONS-1", Branch: "sortie/ONS-1", BaseBranch: "main"}); err != nil {
		t.Fatal(err)
	}
	wsDir := filepath.Join(root, "ONS-1")
	writeFile(t, filepath.Join(wsDir, ".sortie", "status"), status+"\n")
	git(t, wsDir, "add", "-A")
	git(t, wsDir, "commit", "--quiet", "-m", "status")
	return wsDir
}

func readBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path) // #nosec G304 -- a test's own file
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestGitWorkspacesRestoreSnapshot checks that a resume restores an earlier
// turn's snapshot instead of seeding again.
func TestGitWorkspacesRestoreSnapshot(t *testing.T) {
	bundles := &memoryBundles{
		seed:     seed(t),
		snapshot: map[string][]byte{"s3://snapshots/ws-1/turn-1.bundle": seed(t)},
	}
	g := &GitWorkspaces{Root: t.TempDir(), Bundles: bundles}
	root, err := g.RestoreSnapshot(context.Background(),
		deliverable.WorkstreamContext{WorkstreamID: "ws-1", RunID: "run-9", WorkerID: "worker-b"},
		StorySpec{StoryID: "ONS-1", Branch: "sortie/ONS-1"}, "s3://snapshots/ws-1/turn-1.bundle")
	if err != nil {
		t.Fatal(err)
	}
	if branch := git(t, root, "symbolic-ref", "--short", "HEAD"); branch != "sortie/ONS-1" {
		t.Fatalf("the restored workspace is on the story's branch, got %q", branch)
	}
	if len(bundles.fetched) != 1 || bundles.fetched[0] != "s3://snapshots/ws-1/turn-1.bundle" {
		t.Fatalf("the resume fetched its snapshot: %v", bundles.fetched)
	}
	// Temporary bundle files are cleaned up after SeedBundle / RestoreSnapshot.
	leftovers, err := filepath.Glob(filepath.Join(g.Root, "*.bundle*"))
	if err != nil || len(leftovers) != 0 {
		t.Fatalf("expected temporary bundles cleaned up, found %v (err=%v)", leftovers, err)
	}
	// Stale untracked files left in workspace are removed on re-seed.
	writeFile(t, filepath.Join(root, "stale-leftover.txt"), "stale\n")
	if _, _, err := g.SeedBundle(context.Background(), deliverable.WorkstreamContext{WorkstreamID: "ws-1"}, StorySpec{StoryID: "ONS-1", Branch: "sortie/ONS-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "stale-leftover.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale untracked file should be removed on re-seed, stat err=%v", err)
	}
	// Flag-injecting branch is rejected.
	if _, _, err := g.SeedBundle(context.Background(), deliverable.WorkstreamContext{WorkstreamID: "ws-1"}, StorySpec{StoryID: "ONS-1", Branch: "--upload-pack=evil"}); err == nil {
		t.Fatal("invalid branch must be rejected")
	}
}

type fixedGate struct{ ev GateEvidence }

func (f *fixedGate) Evaluate(context.Context, deliverable.WorkstreamContext, StorySpec, string) (GateEvidence, error) {
	return f.ev, nil
}

type recordingSCM struct {
	opened []string
	merged int
}

func (r *recordingSCM) EnsurePullRequest(_ context.Context, spec StorySpec, headSHA, _ string) (PullRequest, error) {
	r.opened = append(r.opened, spec.StoryID+"@"+headSHA)
	return PullRequest{Number: 7, URL: "https://github.com/" + spec.Repository + "/pull/7", HeadSHA: headSHA}, nil
}

func (r *recordingSCM) MergePullRequest(context.Context, StorySpec, PullRequest, string) (string, error) {
	r.merged++
	return "merge-sha", nil
}

// deliverableWorkstream is the adapter's WorkstreamContext.
type deliverableWorkstream = deliverable.WorkstreamContext

func workspaceAt(root string) deliverable.Workspace { return deliverable.Workspace{RootDir: root} }

func jsonNewDecoder(r io.Reader) *json.Decoder { return json.NewDecoder(r) }
