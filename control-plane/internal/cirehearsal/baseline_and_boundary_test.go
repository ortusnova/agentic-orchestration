package cirehearsal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeCoordinatorDispatcher struct {
	mu          sync.Mutex
	workers     []WorkerInfo
	rehearsals  []DispatchRequest
	refreshes   []BaselineRefreshRequest
	refreshSeq  int
	refreshFail error
}

func (d *fakeCoordinatorDispatcher) DispatchCIRehearsal(_ context.Context, req DispatchRequest) (DispatchReceipt, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rehearsals = append(d.rehearsals, req)
	return DispatchReceipt{WorkflowRunID: "rehearsal-run-1", Accepted: true}, nil
}

func (d *fakeCoordinatorDispatcher) ListWorkers(_ context.Context) ([]WorkerInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]WorkerInfo, len(d.workers))
	copy(out, d.workers)
	return out, nil
}

func (d *fakeCoordinatorDispatcher) DispatchBaselineRefresh(_ context.Context, req BaselineRefreshRequest) (DispatchReceipt, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.refreshFail != nil {
		return DispatchReceipt{}, d.refreshFail
	}
	d.refreshSeq++
	d.refreshes = append(d.refreshes, req)
	return DispatchReceipt{WorkflowRunID: "refresh-run-" + req.WorkerID, Accepted: true}, nil
}

type fakeContentsGitHub struct {
	mu         sync.Mutex
	inner      *GitHubAppClient
	hashText   string
	etag       string
	lastIfNone string
	getCalls   int
	notModHits int
}

func (g *fakeContentsGitHub) ListOpenPullRequests(ctx context.Context, repo string) ([]PullRequest, error) {
	return g.inner.ListOpenPullRequests(ctx, repo)
}
func (g *fakeContentsGitHub) ListPullRequestFiles(ctx context.Context, repo string, prNumber int) ([]ChangedFile, error) {
	return g.inner.ListPullRequestFiles(ctx, repo, prNumber)
}
func (g *fakeContentsGitHub) CreateCheckRun(ctx context.Context, repo string, req CheckRunRequest) (CheckRun, error) {
	return g.inner.CreateCheckRun(ctx, repo, req)
}
func (g *fakeContentsGitHub) UpdateCheckRun(ctx context.Context, repo string, checkRunID int64, req CheckRunRequest) (CheckRun, error) {
	return g.inner.UpdateCheckRun(ctx, repo, checkRunID, req)
}
func (g *fakeContentsGitHub) ListCheckRuns(ctx context.Context, repo, headSHA, checkName string) ([]CheckRun, error) {
	return g.inner.ListCheckRuns(ctx, repo, headSHA, checkName)
}
func (g *fakeContentsGitHub) GetFileContent(_ context.Context, _, _, _, etag string) (string, string, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.getCalls++
	g.lastIfNone = etag
	if etag != "" && etag == g.etag {
		g.notModHits++
		return "", g.etag, true, nil
	}
	return g.hashText, g.etag, false, nil
}

func TestGitHubAppClientGetFileContentETagCaching(t *testing.T) {
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	var gotIfNoneMatches []string
	hashContent := "0123456789abcdef\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/4242/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "ghs_etag_tok",
				"expires_at": now.Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/infra/contents/.ci-base-os-hash":
			if r.URL.Query().Get("ref") != "master" {
				t.Errorf("ref = %q, want master", r.URL.Query().Get("ref"))
			}
			inm := r.Header.Get("If-None-Match")
			gotIfNoneMatches = append(gotIfNoneMatches, inm)
			if inm == `"etag-v1"` {
				w.Header().Set("ETag", `"etag-v1"`)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"etag-v1"`)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"encoding": "base64",
				"content":  base64.StdEncoding.EncodeToString([]byte(hashContent)),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	_ = privKey

	client, err := NewGitHubAppClient(GitHubAppConfig{
		AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: srv.URL, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	got, etag, notMod, err := client.GetFileContent(t.Context(), "acme/infra", "master", ".ci-base-os-hash", "")
	if err != nil || notMod || strings.TrimSpace(got) != "0123456789abcdef" || etag != `"etag-v1"` {
		t.Fatalf("first GetFileContent = (%q, %q, %v, %v)", got, etag, notMod, err)
	}

	got2, etag2, notMod2, err := client.GetFileContent(t.Context(), "acme/infra", "master", ".ci-base-os-hash", etag)
	if err != nil || !notMod2 || got2 != "" || etag2 != `"etag-v1"` {
		t.Fatalf("second GetFileContent = (%q, %q, %v, %v), want 304 Not Modified", got2, etag2, notMod2, err)
	}
	if len(gotIfNoneMatches) != 2 || gotIfNoneMatches[0] != "" || gotIfNoneMatches[1] != `"etag-v1"` {
		t.Fatalf("If-None-Match sequence = %v", gotIfNoneMatches)
	}
}

func TestHTTPHatchetDispatcherListWorkersAndDispatchBaselineRefresh(t *testing.T) {
	var gotRefreshBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/tenants/t1/worker":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rows": []map[string]any{
					{
						"metadata": map[string]any{"id": "w-uuid-1"},
						"name":     "worker-a",
						"status":   "ACTIVE",
						"labels": []map[string]any{
							{"key": "deploy_env", "value": "prod"},
							{"key": "worker_id", "value": "worker-a"},
							{"key": "nested", "value": "true"},
							{"key": "backend", "value": "smolvm"},
							{"key": "baseline_ci_base_os", "value": "1111222233334444"},
							{"key": "baseline_ci_base_compat", "value": "compat-nixos"},
							{"key": "baseline_ci_base_state", "value": "fresh"},
							{"key": "mem_gib", "value": 64},
						},
					},
					{
						"metadata": map[string]any{"id": "w-uuid-2"},
						"name":     "worker-offline",
						"status":   "INACTIVE",
						"labels": []map[string]any{
							{"key": "deploy_env", "value": "prod"},
							{"key": "nested", "value": "true"},
							{"key": "backend", "value": "smolvm"},
						},
					},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/stable/tenants/t1/workflow-runs/trigger":
			_ = json.NewDecoder(r.Body).Decode(&gotRefreshBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"workflowRunId": "refresh-run-99"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d, err := NewHTTPHatchetDispatcher(HatchetDispatcherConfig{
		BaseURL: srv.URL, Tenant: "t1", Token: "tok-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	workers, err := d.ListWorkers(t.Context())
	if err != nil || len(workers) != 2 {
		t.Fatalf("ListWorkers = (%+v, %v)", workers, err)
	}
	if !workers[0].IsNestedSmolvm("prod") || workers[0].WorkerID() != "worker-a" || workers[0].IntLabels["mem_gib"] != 64 {
		t.Fatalf("unexpected workers[0]: %+v", workers[0])
	}
	if workers[1].IsNestedSmolvm("prod") {
		t.Fatalf("INACTIVE worker must not be treated as online nested smolvm: %+v", workers[1])
	}

	receipt, err := d.DispatchBaselineRefresh(t.Context(), BaselineRefreshRequest{
		DeployEnv:         "prod",
		WorkerID:          "worker-a",
		TargetOSLayerHash: "aaaa1111bbbb2222",
		Baseline:          "ci-base",
		Mode:              RefreshModeBuild,
	})
	if err != nil || !receipt.Accepted || receipt.WorkflowRunID != "refresh-run-99" {
		t.Fatalf("DispatchBaselineRefresh = (%+v, %v)", receipt, err)
	}
	if gotRefreshBody["workflowName"] != RefreshWorkflowName {
		t.Fatalf("workflowName = %v, want %q", gotRefreshBody["workflowName"], RefreshWorkflowName)
	}
}

func TestBaselineCoordinationCompatCohortFanOutGatingAndCircuitBreaker(t *testing.T) {
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 55, HeadSHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	}
	ghSrv.filesByPR["acme/infra#55"] = []ChangedFile{{Filename: "lib/k8s/verify.sh"}}

	ghInner, err := NewGitHubAppClient(GitHubAppConfig{
		AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	const (
		oldOSHash      = "0000111122223333"
		newOSHash      = "abcd0123456789ef"
		poisonedOSHash = "deadbeef99999999"
	)

	ghWrap := &fakeContentsGitHub{
		inner:    ghInner,
		hashText: newOSHash + "\n",
		etag:     `"etag-hash-1"`,
	}

	mkWorker := func(id, osHash, compat, state string, mem int64) WorkerInfo {
		return WorkerInfo{
			ID:     id,
			Name:   id,
			Status: "ACTIVE",
			Labels: map[string]string{
				"deploy_env":              "prod",
				"worker_id":               id,
				"nested":                  "true",
				"backend":                 "smolvm",
				"baseline_ci_base_os":     osHash,
				"baseline_ci_base_compat": compat,
				"baseline_ci_base_state":  state,
			},
			IntLabels: map[string]int64{"mem_gib": mem, "cpu": 16},
		}
	}

	disp := &fakeCoordinatorDispatcher{
		workers: []WorkerInfo{
			mkWorker("nixos-big", oldOSHash, "compat-nixos", "fresh", 64),
			mkWorker("nixos-peer", oldOSHash, "compat-nixos", "fresh", 32),
			mkWorker("arch-big", oldOSHash, "compat-arch", "fresh", 64),
			mkWorker("arch-peer", oldOSHash, "compat-arch", "fresh", 32),
		},
	}

	poller, err := NewPoller(PollerConfig{
		DeployEnv:          "prod",
		Repositories:       []RepoConfig{{Repository: "acme/infra"}},
		GitHub:             ghWrap,
		Dispatcher:         disp,
		BaselineName:       "ci-base",
		BaselineHashRepo:   "acme/infra",
		BaselineHashRef:    "master",
		BaselineHashPath:   ".ci-base-os-hash",
		MaxRefreshFailures: 2,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sweep 1: zero online workers match target_os_layer_hash ->
	// - Dispatches strictly 1 "build" per compat cohort (nixos-big + arch-big, NOT peers!)
	// - Holds PR ci-rehearsal dispatch and parks Check Run in queued ("Warming ci-base...").
	rep1 := poller.PollOnce(t.Context())
	if len(rep1.Errors) != 0 {
		t.Fatalf("sweep 1 errors = %v", rep1.Errors)
	}
	if len(disp.rehearsals) != 0 {
		t.Fatalf("sweep 1 must hold PR ci-rehearsal dispatch while warming, got %d", len(disp.rehearsals))
	}
	if len(disp.refreshes) != 2 {
		t.Fatalf("sweep 1 refreshes = %+v, want strictly 1 builder per compat cohort (2 total)", disp.refreshes)
	}
	for _, r := range disp.refreshes {
		if r.Mode != RefreshModeBuild {
			t.Fatalf("cohort builder refresh mode = %q, want build", r.Mode)
		}
		if r.WorkerID != "nixos-big" && r.WorkerID != "arch-big" {
			t.Fatalf("expected largest worker per cohort as builder, got %q", r.WorkerID)
		}
	}
	if len(rep1.Results) != 1 || !rep1.Results[0].WaitingForBaseline || rep1.Results[0].CheckRun.Status != CheckStatusQueued || !strings.Contains(rep1.Results[0].CheckRun.Output.Title, "Warming ci-base") {
		t.Fatalf("expected queued Warming Check Run, got %+v", rep1.Results)
	}
	warmCRID := rep1.Results[0].CheckRun.ID

	// Sweep 2: nixos-big finishes and turns fresh at newOSHash (populating S3 for compat-nixos)!
	// - Fans out fast S3-pull (Mode: "pull") to nixos-peer (NOT arch-peer since arch-big is still warming)
	// - Unblocks waiting PR and dispatches ci-rehearsal with TargetOSLayerHash, reusing warmCRID!
	poller.RecordRefreshOutcome("nixos-big", newOSHash, true, "")
	disp.workers[0] = mkWorker("nixos-big", newOSHash, "compat-nixos", "fresh", 64)
	disp.workers[2] = mkWorker("arch-big", oldOSHash, "compat-arch", "warming", 64)

	rep2 := poller.PollOnce(t.Context())
	if len(rep2.Errors) != 0 {
		t.Fatalf("sweep 2 errors = %v", rep2.Errors)
	}
	if ghWrap.notModHits < 1 {
		t.Fatalf("expected ETag 304 Not Modified cache hit on sweep 2, got %d", ghWrap.notModHits)
	}
	if len(disp.refreshes) != 3 || disp.refreshes[2].WorkerID != "nixos-peer" || disp.refreshes[2].Mode != RefreshModePull {
		t.Fatalf("sweep 2 should fan out S3-pull to nixos-peer only, got refreshes=%+v", disp.refreshes)
	}
	if len(disp.rehearsals) != 1 || disp.rehearsals[0].TargetOSLayerHash != newOSHash {
		t.Fatalf("sweep 2 rehearsals = %+v, want 1 rehearsal carrying target_os_layer_hash", disp.rehearsals)
	}
	if disp.rehearsals[0].CheckRunID != warmCRID {
		t.Fatalf("expected waiting Check Run ID %d to be reused (zero duplicate Check Runs), got %d", warmCRID, disp.rehearsals[0].CheckRunID)
	}

	// Circuit breaker test: poisoned hash advances, fails 2 consecutive refreshes -> fails closed on waiting PR!
	ghWrap.hashText = poisonedOSHash + "\n"
	ghWrap.etag = `"etag-hash-2"`
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 56, HeadSHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
	}
	ghSrv.filesByPR["acme/infra#56"] = []ChangedFile{{Filename: "lib/k8s/verify.sh"}}
	disp.workers = []WorkerInfo{mkWorker("nixos-big", newOSHash, "compat-nixos", "fresh", 64)}

	poller.RecordRefreshOutcome("nixos-big", poisonedOSHash, false, "seed build failed: bad kernel")
	poller.RecordRefreshOutcome("nixos-big", poisonedOSHash, false, "seed build failed: bad kernel")
	beforeRefreshes := len(disp.refreshes)

	rep3 := poller.PollOnce(t.Context())
	if len(disp.refreshes) != beforeRefreshes {
		t.Fatalf("tripped circuit breaker must stop dispatching rebuilds: before=%d after=%d", beforeRefreshes, len(disp.refreshes))
	}
	if len(rep3.Results) != 1 || rep3.Results[0].CheckRun.Status != CheckStatusCompleted || rep3.Results[0].CheckRun.Conclusion != ConclusionFailure {
		t.Fatalf("tripped circuit breaker must fail waiting PR Check Run closed: %+v", rep3.Results)
	}
	if !strings.Contains(rep3.Results[0].CheckRun.Output.Text, "bad kernel") {
		t.Fatalf("expected refresh error in Check Run output: %+v", rep3.Results[0].CheckRun.Output)
	}

	// Recovery test: once an online worker advertises poisonedOSHash as fresh
	// (e.g., via another HA replica or manual recovery), the stale in-memory
	// circuit breaker must auto-clear and unblock new PRs.
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 57, HeadSHA: "cccccccccccccccccccccccccccccccccccccccc"},
	}
	ghSrv.filesByPR["acme/infra#57"] = []ChangedFile{{Filename: "lib/k8s/verify.sh"}}
	disp.workers = []WorkerInfo{
		mkWorker("nixos-big", poisonedOSHash, "compat-nixos", "fresh", 64),
		mkWorker("nixos-peer", newOSHash, "compat-nixos", "fresh", 32),
	}
	beforeRehearsals := len(disp.rehearsals)
	beforePulls := len(disp.refreshes)

	rep4 := poller.PollOnce(t.Context())
	if len(rep4.Errors) != 0 {
		t.Fatalf("sweep 4 errors after worker recovered fresh = %v", rep4.Errors)
	}
	if len(disp.rehearsals) != beforeRehearsals+1 || disp.rehearsals[beforeRehearsals].TargetOSLayerHash != poisonedOSHash {
		t.Fatalf("expected recovered worker to clear stale circuit breaker and dispatch rehearsal, got rehearsals=%+v", disp.rehearsals)
	}
	if len(disp.refreshes) != beforePulls+1 || disp.refreshes[beforePulls].WorkerID != "nixos-peer" || disp.refreshes[beforePulls].Mode != RefreshModePull {
		t.Fatalf("expected cleared breaker to resume S3-pull fan-out to stale peer, got refreshes=%+v", disp.refreshes)
	}
}

func TestBoundaryPathsScopingCompletesSuccessNonDeadlockingAndGatesBoundaries(t *testing.T) {
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	aoBoundaries := []string{
		"control-plane/images/**",
		".dockerignore",
		".containerignore",
		"go.work",
		"go.work.sum",
		"control-plane/cmd/ao-control/**",
		"control-plane/internal/cirehearsal/**",
		"worker-daemon/cmd/worker-daemon/**",
		"worker-daemon/internal/{config,daemon,hatchet,hostinfo,machine,deliverable/cirehearsal}/**",
		"pkg/workclass/**",
		"deploy/**",
	}

	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	ghSrv.prsByRepo["acme/platform"] = []PullRequest{
		{Number: 101, HeadSHA: "1111111111111111111111111111111111111111"},
		{Number: 102, HeadSHA: "2222222222222222222222222222222222222222"},
		{Number: 103, HeadSHA: "3333333333333333333333333333333333333333"},
	}
	// PR #101: routine API handler + Svelte UI change -> outside BoundaryPaths -> immediate success!
	ghSrv.filesByPR["acme/platform#101"] = []ChangedFile{
		{Filename: "control-plane/internal/api/http/stories.go"},
		{Filename: "workbench/frontend/src/App.svelte"},
	}
	// PR #102: touches brace-expanded boundary path worker-daemon/internal/hatchet/labels.go -> full rehearsal!
	ghSrv.filesByPR["acme/platform#102"] = []ChangedFile{
		{Filename: "worker-daemon/internal/hatchet/labels.go"},
	}
	// PR #103: touches pkg/workclass -> full rehearsal!
	ghSrv.filesByPR["acme/platform#103"] = []ChangedFile{
		{Filename: "pkg/workclass/evaluator.go"},
	}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID: "777", InstallationID: 4242, PrivateKeyPEM: keyPEM, BaseURL: ghSrv.server.URL, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	disp := &fakeCoordinatorDispatcher{}
	poller, err := NewPoller(PollerConfig{
		DeployEnv: "prod",
		Repositories: []RepoConfig{{
			Repository:    "acme/platform",
			BoundaryPaths: aoBoundaries,
		}},
		GitHub:     ghClient,
		Dispatcher: disp,
		Now:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	rep := poller.PollOnce(t.Context())
	if len(rep.Errors) != 0 {
		t.Fatalf("PollOnce errors = %v", rep.Errors)
	}
	if len(rep.Results) != 3 {
		t.Fatalf("Results len = %d, want 3", len(rep.Results))
	}

	// PR #101: skipped outside BoundaryPaths with exact non-deadlocking conclusion=success + exact title.
	r101 := rep.Results[0]
	if !r101.SkippedOutsideBoundary || r101.Dispatched {
		t.Fatalf("PR #101 should skip outside BoundaryPaths without dispatch: %+v", r101)
	}
	if r101.CheckRun.Status != CheckStatusCompleted || r101.CheckRun.Conclusion != ConclusionSuccess {
		t.Fatalf("PR #101 CheckRun = %+v, want completed/success", r101.CheckRun)
	}
	if r101.CheckRun.Output == nil || r101.CheckRun.Output.Title != SkippedOutsideBoundaryTitle {
		t.Fatalf("PR #101 CheckRun title = %+v, want %q", r101.CheckRun.Output, SkippedOutsideBoundaryTitle)
	}

	// PR #102 & #103: both dispatched full warm-vm rehearsal.
	if !rep.Results[1].Dispatched || !rep.Results[2].Dispatched || len(disp.rehearsals) != 2 {
		t.Fatalf("expected PR #102 and #103 to dispatch warm-vm, got rehearsals=%d results=%+v", len(disp.rehearsals), rep.Results[1:])
	}

	// Empty BoundaryPaths fails closed (all non-docs files require rehearsal).
	clsEmpty := ClassifyChangedFilesWithBoundary([]ChangedFile{{Filename: "control-plane/internal/api/http/stories.go"}}, nil)
	if !clsEmpty.NeedsRehearsal {
		t.Fatalf("empty BoundaryPaths must fail closed: %+v", clsEmpty)
	}
}

func TestPollerAdoptsOrphanedInProgressCheckRunAfterRestart(t *testing.T) {
	now := time.Date(2026, 12, 19, 14, 0, 0, 0, time.UTC)
	privKey, keyPEM := generateTestRSAKeyPEM(t)
	ghSrv := newFakeGitHubServer(t, &privKey.PublicKey, func() time.Time { return now })
	defer ghSrv.server.Close()

	sha := "dddddddddddddddddddddddddddddddddddddddd"
	ghSrv.prsByRepo["acme/infra"] = []PullRequest{
		{Number: 499, Title: "Wakeup retry", HeadSHA: sha, HeadRef: "fix/wakeup", BaseRef: "master"},
	}
	ghSrv.filesByPR["acme/infra#499"] = []ChangedFile{{Filename: "scripts/vmhost/guest-cluster-wakeup.sh"}}

	ghClient, err := NewGitHubAppClient(GitHubAppConfig{
		AppID:          "777",
		InstallationID: 4242,
		PrivateKeyPEM:  keyPEM,
		BaseURL:        ghSrv.server.URL,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a Check Run left in_progress with ExternalID when an earlier
	// ao-control pod terminated mid-rehearsal while Hatchet finished on the worker.
	orphanCR, err := ghClient.CreateCheckRun(t.Context(), "acme/infra", CheckRunRequest{
		Name:       CheckRunName,
		HeadSHA:    sha,
		Status:     CheckStatusInProgress,
		ExternalID: "bee2b33d-8930-4158-a5bd-502519990ee5",
		DetailsURL: "https://hatchet.example.test/runs/bee2b33d-8930-4158-a5bd-502519990ee5",
	})
	if err != nil {
		t.Fatal(err)
	}

	var waited []string
	disp := &fakeDispatcher{
		waitFn: func(_ context.Context, runID string) (RehearsalOutcome, error) {
			waited = append(waited, runID)
			return RehearsalOutcome{
				Conclusion:   ConclusionSuccess,
				Summary:      "warm-vm passed on worker-nested-01",
				DetailsText:  "6689 passed",
				WorkerID:     "worker-nested-01",
				BaselineHash: "415d28283cf769e6",
			}, nil
		},
	}

	restartedPoller, err := NewPoller(PollerConfig{
		DeployEnv:    "prod",
		Repositories: []RepoConfig{{Repository: "acme/infra"}},
		GitHub:       ghClient,
		Dispatcher:   disp,
		Waiter:       disp,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	rep := restartedPoller.PollOnce(t.Context())
	if len(rep.Errors) != 0 {
		t.Fatalf("PollOnce errors = %v", rep.Errors)
	}
	if len(disp.requests) != 0 {
		t.Fatalf("adopting orphaned check run must not dispatch a duplicate workflow, got %d dispatches", len(disp.requests))
	}
	if len(ghSrv.createCalls) != 1 {
		t.Fatalf("adopting orphaned check run must not create a duplicate check run, got %d creates", len(ghSrv.createCalls))
	}
	if len(waited) != 1 || waited[0] != "bee2b33d-8930-4158-a5bd-502519990ee5" {
		t.Fatalf("waited workflow IDs = %v, want orphaned ExternalID", waited)
	}
	if len(rep.Results) != 1 || rep.Results[0].CheckRun.ID != orphanCR.ID || rep.Results[0].CheckRun.Status != CheckStatusCompleted || rep.Results[0].CheckRun.Conclusion != ConclusionSuccess {
		t.Fatalf("expected orphaned check run %d completed/success, got %+v", orphanCR.ID, rep.Results)
	}
}
