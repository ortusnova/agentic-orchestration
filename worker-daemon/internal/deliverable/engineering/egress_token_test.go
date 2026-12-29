package engineering

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
)

func TestResearchSpikeVerifyGateCompletesWithoutGitHubPR(t *testing.T) {
	cat, err := workclass.LoadPresets()
	if err != nil {
		t.Fatalf("LoadPresets: %v", err)
	}
	spike, ok := cat.Get(workclass.PresetResearchSpike)
	if !ok {
		t.Fatal("missing research-spike preset")
	}

	var egressCalls atomic.Int32
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		egressCalls.Add(1)
		http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
	}))
	defer egressSrv.Close()

	scm, err := NewEgressGitHubSCM(EgressGitHubConfig{
		EgressProxyURL: egressSrv.URL,
		BearerToken:    secret.New("should-not-be-called"),
	})
	if err != nil {
		t.Fatalf("NewEgressGitHubSCM: %v", err)
	}

	t.Run("same_worker_local_repo_zero_commits", func(t *testing.T) {
		egressCalls.Store(0)
		ws, spec, space := prepareStoryRepo(t)
		baseSHA := strings.TrimSpace(git(t, space.RootDir, "rev-parse", "HEAD"))
		spec.WorkClass = &spike
		ws.Input = mustJSON(t, spec)
		space.Metadata = map[string]string{
			"story_id":   spec.StoryID,
			"repository": spec.Repository,
			"branch":     spec.Branch,
			"base_sha":   baseSHA,
			"work_class": spike.ID,
		}

		adapter := &Adapter{
			Workspaces: &GitWorkspaces{Root: filepath.Dir(space.RootDir)},
			Gates:      &CIGate{SCM: scm},
			SCM:        scm,
			Diffs:      scm,
		}
		sess := deliverable.SessionResult{
			SessionID: "sess-spike-1",
			Summary:   "Completed research brief",
			Metadata:  map[string]string{"head_sha": baseSHA, "branch": spec.Branch},
		}
		gate, err := adapter.VerifyGate(context.Background(), ws, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate(research-spike): %v", err)
		}
		if !gate.Passed || gate.NeedsHuman {
			t.Fatalf("unexpected gate result: %+v", gate)
		}
		if gate.Evidence["protected_paths_clean"] != "true" || gate.Evidence["changed_files_count"] != "0" {
			t.Fatalf("unexpected gate evidence: %+v", gate.Evidence)
		}
		if got := egressCalls.Load(); got != 0 {
			t.Fatalf("expected 0 GitHub/egress calls for read-only research-spike, got %d", got)
		}
		ship, err := adapter.ShipDeliverable(context.Background(), ws, space, sess, gate)
		if err != nil {
			t.Fatalf("ShipDeliverable(research-spike): %v", err)
		}
		if ship.Shipped || ship.Metadata["ship_gate"] != string(workclass.GateReportOnly) {
			t.Fatalf("unexpected ship result: %+v", ship)
		}
	})

	t.Run("cross_worker_missing_local_checkout_zero_commits", func(t *testing.T) {
		egressCalls.Store(0)
		ws, spec, _ := prepareStoryRepo(t)
		const baseSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		spec.WorkClass = &spike
		ws.Input = mustJSON(t, spec)
		space := deliverable.Workspace{
			RootDir: filepath.Join(t.TempDir(), "not-on-this-pod"),
			Metadata: map[string]string{
				"story_id":   spec.StoryID,
				"repository": spec.Repository,
				"branch":     spec.Branch,
				"base_sha":   baseSHA,
				"work_class": spike.ID,
			},
		}

		adapter := &Adapter{
			Gates: &CIGate{SCM: scm},
			SCM:   scm,
			Diffs: scm,
		}
		sess := deliverable.SessionResult{
			SessionID: "sess-spike-cross",
			Metadata:  map[string]string{"head_sha": baseSHA, "branch": spec.Branch},
		}
		gate, err := adapter.VerifyGate(context.Background(), ws, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate(cross-worker research-spike): %v", err)
		}
		if !gate.Passed || gate.NeedsHuman {
			t.Fatalf("unexpected gate result: %+v", gate)
		}
		if got := egressCalls.Load(); got != 0 {
			t.Fatalf("expected 0 GitHub/egress calls for cross-worker zero-commit research-spike, got %d", got)
		}
	})

	t.Run("cross_worker_missing_local_checkout_with_git_workspaces_root", func(t *testing.T) {
		egressCalls.Store(0)
		ws, spec, _ := prepareStoryRepo(t)
		const baseSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		spec.WorkClass = &spike
		ws.Input = mustJSON(t, spec)
		// Simulate verify_gate landing on a second worker where neither the
		// workspaces root nor the remote worker's RootDir exists on disk.
		missingRoot := filepath.Join(t.TempDir(), "worker", "workspaces")
		space := deliverable.Workspace{
			RootDir: filepath.Join(missingRoot, "rtask-cross-worker"),
			Metadata: map[string]string{
				"story_id":   spec.StoryID,
				"repository": spec.Repository,
				"branch":     spec.Branch,
				"base_sha":   baseSHA,
				"work_class": spike.ID,
			},
		}

		adapter := &Adapter{
			Workspaces: &GitWorkspaces{Root: missingRoot},
			Gates:      &CIGate{SCM: scm},
			SCM:        scm,
			Diffs:      scm,
		}
		sess := deliverable.SessionResult{
			SessionID: "sess-spike-cross-gw",
			Metadata:  map[string]string{"head_sha": baseSHA, "branch": spec.Branch},
		}
		gate, err := adapter.VerifyGate(context.Background(), ws, space, sess)
		if err != nil {
			t.Fatalf("VerifyGate(cross-worker research-spike with GitWorkspaces): %v", err)
		}
		if !gate.Passed || gate.NeedsHuman {
			t.Fatalf("unexpected gate result: %+v", gate)
		}
		if got := egressCalls.Load(); got != 0 {
			t.Fatalf("expected 0 GitHub/egress calls, got %d", got)
		}

		// Path escape pointing at an existing directory outside gw.Root must still fail closed.
		escapedDir := t.TempDir()
		escapedSpace := space
		escapedSpace.RootDir = escapedDir
		if _, err := adapter.VerifyGate(context.Background(), ws, escapedSpace, sess); err == nil {
			t.Fatal("expected VerifyGate to fail closed when space.RootDir escapes gw.Root")
		}
	})

	t.Run("cross_worker_execute_session_rehydrates_missing_workspace", func(t *testing.T) {
		ws, spec, origSpace := prepareStoryRepo(t)
		spec.WorkClass = &spike
		ws.Input = mustJSON(t, spec)
		// Create a real git bundle from the prepared story repo so GitWorkspaces
		// rehydrates cleanly on a second worker that lacks origSpace.RootDir.
		bundlePath := filepath.Join(t.TempDir(), "seed.bundle")
		git(t, origSpace.RootDir, "bundle", "create", "-q", bundlePath, "--all")
		bundleData, err := os.ReadFile(bundlePath)
		if err != nil {
			t.Fatalf("read seed bundle: %v", err)
		}
		var fetchCalls atomic.Int32
		gw := &GitWorkspaces{
			Root: filepath.Join(t.TempDir(), "worker-b", "workspaces"),
			Bundles: stubBundleFetcherFunc(func(_ context.Context, _ WorkstreamKey, _ string, w io.Writer) error {
				fetchCalls.Add(1)
				_, werr := w.Write(bundleData)
				return werr
			}),
		}
		var observedRoot string
		stubSess := &stubCrossWorkerSessionExecutor{
			runFn: func(_ context.Context, _ deliverable.WorkstreamContext, _ StorySpec, sp deliverable.Workspace) (ExecutionOutput, error) {
				observedRoot = sp.RootDir
				if _, err := os.Stat(filepath.Join(sp.RootDir, ".git")); err != nil {
					return ExecutionOutput{}, fmt.Errorf("expected rehydrated .git in %s: %w", sp.RootDir, err)
				}
				return ExecutionOutput{
					SessionID: "sess-rehydrated",
					HeadSHA:   strings.TrimSpace(git(t, sp.RootDir, "rev-parse", "HEAD")),
					Branch:    spec.Branch,
				}, nil
			},
		}
		adapter := &Adapter{
			Workspaces: gw,
			Sessions:   stubSess,
		}
		remoteSpace := deliverable.Workspace{
			RootDir: filepath.Join(t.TempDir(), "remote-worker-only-checkout"),
		}
		res, err := adapter.ExecuteSession(context.Background(), ws, remoteSpace)
		if err != nil {
			t.Fatalf("ExecuteSession cross-worker rehydration failed: %v", err)
		}
		if fetchCalls.Load() != 1 {
			t.Fatalf("expected 1 SeedBundle rehydration fetch, got %d", fetchCalls.Load())
		}
		if !strings.HasPrefix(observedRoot, gw.Root) {
			t.Fatalf("RunSession saw RootDir=%q, want under %q", observedRoot, gw.Root)
		}
		if res.SessionID != "sess-rehydrated" {
			t.Fatalf("unexpected SessionID: %q", res.SessionID)
		}
	})

	t.Run("rogue_protected_path_edit_still_escalates_fail_closed", func(t *testing.T) {
		egressCalls.Store(0)
		ws, spec, space := prepareStoryRepo(t)
		baseSHA := strings.TrimSpace(git(t, space.RootDir, "rev-parse", "HEAD"))
		protectedFile := filepath.Join(space.RootDir, ".github", "CODEOWNERS")
		if err := os.MkdirAll(filepath.Dir(protectedFile), 0o750); err != nil {
			t.Fatal(err)
		}
		writeFile(t, protectedFile, "* @rogue\n")
		git(t, space.RootDir, "add", "-A")
		git(t, space.RootDir, "commit", "--quiet", "-m", "rogue protected edit")
		headSHA := strings.TrimSpace(git(t, space.RootDir, "rev-parse", "HEAD"))

		spec.WorkClass = &spike
		ws.Input = mustJSON(t, spec)
		space.Metadata = map[string]string{
			"story_id":   spec.StoryID,
			"repository": spec.Repository,
			"branch":     spec.Branch,
			"base_sha":   baseSHA,
			"work_class": spike.ID,
		}
		adapter := &Adapter{
			Workspaces: &GitWorkspaces{Root: filepath.Dir(space.RootDir)},
			Gates:      &CIGate{SCM: scm},
			SCM:        scm,
			Diffs:      scm,
		}
		sess := deliverable.SessionResult{
			SessionID: "sess-spike-rogue",
			Metadata:  map[string]string{"head_sha": headSHA, "branch": spec.Branch},
		}
		gate, err := adapter.VerifyGate(context.Background(), ws, space, sess)
		if _, ok := errors.AsType[*ArchBoundaryEscalationError](err); !ok {
			t.Fatalf("expected ArchBoundaryEscalationError, got err=%v gate=%+v", err, gate)
		}
		if !gate.NeedsHuman || gate.Passed {
			t.Fatalf("expected human escalation gate, got %+v", gate)
		}
		if got := egressCalls.Load(); got != 0 {
			t.Fatalf("expected local diff inspection without GitHub calls, got %d", got)
		}
	})
}

func TestControlPlaneEgressTokenMinterAndEgressSCMCONNECT(t *testing.T) {
	const controlSecret = "ctrl-worker-secret"

	type mintedGrant struct {
		Job    string
		Flow   string
		Repo   string
		Access string
	}
	var (
		mu          sync.Mutex
		minted      = map[string]mintedGrant{}
		mintCalls   int
		connectSeen []string
	)

	// Fake ao-control /api/v1/tokens/mint enforcing control bearer auth.
	cpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != controlPlaneTokenMintPath || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+controlSecret {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			Job          string `json:"job"`
			Attempt      uint64 `json:"attempt"`
			Flow         string `json:"flow"`
			WorkstreamID string `json:"workstream_id"`
			Forge        *struct {
				Repositories []struct {
					Repository  string            `json:"repository"`
					Access      string            `json:"access"`
					Permissions map[string]string `json:"permissions"`
				} `json:"repositories"`
			} `json:"forge"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Flow != "egress" || req.Job == "" || req.Attempt == 0 {
			http.Error(w, "invalid mint request", http.StatusBadRequest)
			return
		}
		repo, access := "", ""
		if req.Forge != nil && len(req.Forge.Repositories) > 0 {
			repo = req.Forge.Repositories[0].Repository
			access = req.Forge.Repositories[0].Access
		}
		mu.Lock()
		mintCalls++
		tok := "ao_tok_" + access + "_" + req.Job + "_" + string(rune('0'+mintCalls))
		minted[tok] = mintedGrant{Job: req.Job, Flow: req.Flow, Repo: repo, Access: access}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      tok,
			"expires_at": time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339),
		})
	}))
	defer cpSrv.Close()

	// Fake GitHub REST API behind the CONNECT egress proxy.
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/pulls"):
			_, _ = w.Write([]byte(`[{"number":77,"html_url":"https://github.com/ortusnova/agentic-orchestration/pull/77","head":{"sha":"deadbeef12345678"}}]`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/pulls/77/merge"):
			_, _ = w.Write([]byte(`{"sha":"merged9999999","merged":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ghSrv.Close()

	// Real HTTP CONNECT proxy mimicking cp-egress: rejects raw control token
	// with HTTP 407, admits only minted flow="egress" tokens.
	egressSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "CONNECT only", http.StatusMethodNotAllowed)
			return
		}
		auth := strings.TrimSpace(r.Header.Get("Proxy-Authorization"))
		tok := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		mu.Lock()
		grant, ok := minted[tok]
		connectSeen = append(connectSeen, tok)
		mu.Unlock()
		if !ok || grant.Flow != "egress" {
			http.Error(w, "the job token does not admit the egress flow", http.StatusProxyAuthRequired)
			return
		}
		up, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(r.Context(), "tcp", r.Host)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = up.Close()
			return
		}
		client, rw, err := hj.Hijack()
		if err != nil {
			_ = up.Close()
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 200 Connection established\r\n\r\n")
		_ = rw.Flush()
		done := make(chan struct{}, 2)
		go func() { _, _ = io.Copy(up, bufio.NewReader(rw)); done <- struct{}{} }()
		go func() { _, _ = io.Copy(client, up); done <- struct{}{} }()
		<-done
		_ = up.Close()
		_ = client.Close()
	}))
	defer egressSrv.Close()

	ctrlFile := filepath.Join(t.TempDir(), "control-token")
	writeFile(t, ctrlFile, controlSecret+"\n")

	minter := &ControlPlaneEgressTokenMinter{
		BaseURL:   cpSrv.URL,
		HTTP:      cpSrv.Client(),
		TokenFile: ctrlFile,
		WorkerID:  "agent-sandbox-worker",
	}
	scm, err := NewEgressGitHubSCM(EgressGitHubConfig{
		EgressProxyURL: egressSrv.URL,
		TokenFunc:      minter.TokenForContext,
		API:            ghSrv.URL,
	})
	if err != nil {
		t.Fatalf("NewEgressGitHubSCM: %v", err)
	}

	spec := StorySpec{
		StoryID:    "rtask-123",
		Repository: "ortusnova/agentic-orchestration",
		Branch:     "ao/rtask-123",
		BaseBranch: "main",
	}
	ctx := WithEgressScope(context.Background(), EgressScope{
		Job:          spec.StoryID,
		Attempt:      1,
		WorkstreamID: "ws-123",
		Repository:   spec.Repository,
	})

	// 1. Read calls mint a read-scoped flow="egress" token and cache it.
	pr, err := scm.FindPullRequest(ctx, spec)
	if err != nil {
		t.Fatalf("FindPullRequest (1): %v", err)
	}
	if pr.Number != 77 {
		t.Fatalf("PR number = %d, want 77", pr.Number)
	}
	if _, err := scm.FindPullRequest(ctx, spec); err != nil {
		t.Fatalf("FindPullRequest (2 cached): %v", err)
	}

	// 2. Write call mints a distinct write-scoped flow="egress" token (not reusing read token).
	mergeSHA, err := scm.MergePullRequest(ctx, spec, pr, "squash")
	if err != nil {
		t.Fatalf("MergePullRequest: %v", err)
	}
	if mergeSHA != "merged9999999" {
		t.Fatalf("mergeSHA = %q, want merged9999999", mergeSHA)
	}

	mu.Lock()
	gotMintCalls := mintCalls
	gotConnects := append([]string(nil), connectSeen...)
	mu.Unlock()
	if gotMintCalls != 2 {
		t.Fatalf("mintCalls = %d, want 2 (1 cached read + 1 write)", gotMintCalls)
	}
	if len(gotConnects) != 3 {
		t.Fatalf("connectSeen = %v, want 3 connects", gotConnects)
	}
	if gotConnects[0] != gotConnects[1] || !strings.Contains(gotConnects[0], "_read_") {
		t.Fatalf("expected first two read connects to share cached read token: %v", gotConnects)
	}
	if !strings.Contains(gotConnects[2], "_write_") {
		t.Fatalf("expected merge connect to use write-scoped token, got %v", gotConnects[2])
	}

	// 3. Pre-minted context token takes precedence without hitting /api/v1/tokens/mint.
	mu.Lock()
	minted["ao_tok_preminted"] = mintedGrant{Job: "rtask-123", Flow: "egress", Repo: spec.Repository, Access: "write"}
	mu.Unlock()
	preCtx := WithEgressToken(ctx, "ao_tok_preminted")
	if _, err := scm.FindPullRequest(preCtx, spec); err != nil {
		t.Fatalf("FindPullRequest(pre-minted): %v", err)
	}
	mu.Lock()
	if mintCalls != 2 {
		t.Fatalf("expected pre-minted token to avoid mint call, mintCalls = %d", mintCalls)
	}
	mu.Unlock()
}

type stubBundleFetcherFunc func(ctx context.Context, ws WorkstreamKey, snapshotRef string, w io.Writer) error

func (f stubBundleFetcherFunc) FetchBundle(ctx context.Context, ws WorkstreamKey, snapshotRef string, w io.Writer) error {
	return f(ctx, ws, snapshotRef, w)
}

type stubCrossWorkerSessionExecutor struct {
	runFn func(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (ExecutionOutput, error)
}

func (s *stubCrossWorkerSessionExecutor) RunSession(ctx context.Context, ws deliverable.WorkstreamContext, spec StorySpec, space deliverable.Workspace) (ExecutionOutput, error) {
	return s.runFn(ctx, ws, spec, space)
}
