package cirehearsal

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubLifecycleGH struct {
	mu                    sync.Mutex
	prs                   []PullRequest
	files                 []ChangedFile
	updated               []CheckRunRequest
	blockCompletedUpdates bool
	completedUpdateCalls  atomic.Int32
}

func (g *stubLifecycleGH) ListOpenPullRequests(context.Context, string) ([]PullRequest, error) {
	return g.prs, nil
}

func (g *stubLifecycleGH) ListPullRequestFiles(context.Context, string, int) ([]ChangedFile, error) {
	return g.files, nil
}

func (g *stubLifecycleGH) CreateCheckRun(_ context.Context, _ string, req CheckRunRequest) (CheckRun, error) {
	return CheckRun{ID: 101, Name: req.Name, Status: req.Status}, nil
}

func (g *stubLifecycleGH) UpdateCheckRun(ctx context.Context, _ string, id int64, req CheckRunRequest) (CheckRun, error) {
	if req.Status == CheckStatusCompleted {
		g.completedUpdateCalls.Add(1)
		if g.blockCompletedUpdates {
			<-ctx.Done()
			return CheckRun{}, ctx.Err()
		}
	}
	g.mu.Lock()
	g.updated = append(g.updated, req)
	g.mu.Unlock()
	return CheckRun{ID: id, Name: req.Name, Status: req.Status, Conclusion: req.Conclusion}, nil
}

type stubLifecycleDispatcher struct{}

func (stubLifecycleDispatcher) DispatchCIRehearsal(context.Context, DispatchRequest) (DispatchReceipt, error) {
	return DispatchReceipt{WorkflowRunID: "wf-run-1", Accepted: true}, nil
}

func (stubLifecycleDispatcher) DispatchBaselineRefresh(context.Context, BaselineRefreshRequest) (DispatchReceipt, error) {
	return DispatchReceipt{WorkflowRunID: "wf-refresh-1", Accepted: true}, nil
}

type blockingWaiter struct {
	started   chan string
	cancelled atomic.Int32
	panicOn   string
}

func (w *blockingWaiter) WaitCIRehearsal(ctx context.Context, runID string) (RehearsalOutcome, error) {
	if w.panicOn != "" && runID == w.panicOn {
		panic("simulated waiter panic")
	}
	select {
	case w.started <- runID:
	default:
	}
	<-ctx.Done()
	w.cancelled.Add(1)
	return RehearsalOutcome{}, ctx.Err()
}

func TestPoller_AsyncWaitCancelledAndDrainedOnClose(t *testing.T) {
	t.Parallel()

	gh := &stubLifecycleGH{
		files:                 []ChangedFile{{Filename: "control-plane/main.go"}},
		blockCompletedUpdates: true,
	}
	waiter := &blockingWaiter{started: make(chan string, 4)}
	p, err := NewPoller(PollerConfig{
		DeployEnv:         "test",
		Repositories:      []RepoConfig{{Repository: "org/repo"}},
		GitHub:            gh,
		Dispatcher:        stubLifecycleDispatcher{},
		RefreshDispatcher: stubLifecycleDispatcher{},
		Waiter:            waiter,
		AsyncWait:         true,
		RehearsalTimeout:  30 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}

	// 1. Trigger a PR rehearsal with AsyncWait=true.
	_, err = p.Trigger(context.Background(), TriggerRequest{
		Repository: "org/repo",
		PRNumber:   42,
		HeadSHA:    "0123456789abcdef0123456789abcdef01234567",
	})
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	// 2. Also dispatch an async baseline refresh (90m wait timeout).
	ok := p.dispatchTrackedRefresh(context.Background(), BaselineRefreshRequest{
		DeployEnv:         "test",
		WorkerID:          "worker-1",
		TargetOSLayerHash: "sha256:abc",
		Baseline:          DefaultBaselineName,
		Mode:              RefreshModeBuild,
	})
	if !ok {
		t.Fatal("dispatchTrackedRefresh returned false")
	}

	// Wait until both background goroutines are actively blocked inside WaitCIRehearsal.
	for range 2 {
		select {
		case <-waiter.started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background waiters to start")
		}
	}

	// Close() MUST cancel both waiters immediately and drain them cleanly.
	done := make(chan struct{})
	go func() {
		p.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Poller.Close() blocked instead of cancelling in-flight async waiters")
	}

	if got := waiter.cancelled.Load(); got != 2 {
		t.Fatalf("cancelled waiters = %d, want 2", got)
	}
	if got := gh.completedUpdateCalls.Load(); got != 0 {
		t.Fatalf("Close() triggered %d completed UpdateCheckRun calls, want 0 (must leave in-flight Check Run in_progress for adoption)", got)
	}

	p.mu.Lock()
	remainingWaits := len(p.activeWaits)
	p.mu.Unlock()
	if remainingWaits != 0 {
		t.Fatalf("activeWaits leaked %d entries after Close()", remainingWaits)
	}

	p.baselineMu.Lock()
	remainingRefresh := len(p.refreshInFlight)
	p.baselineMu.Unlock()
	if remainingRefresh != 0 {
		t.Fatalf("refreshInFlight leaked %d entries after Close()", remainingRefresh)
	}
}

func TestPoller_AsyncWaitPanicRecovery(t *testing.T) {
	t.Parallel()

	gh := &stubLifecycleGH{
		files:                 []ChangedFile{{Filename: "control-plane/main.go"}},
		blockCompletedUpdates: true,
	}
	waiter := &blockingWaiter{
		started: make(chan string, 2),
		panicOn: "wf-run-1",
	}
	p, err := NewPoller(PollerConfig{
		DeployEnv:    "test",
		Repositories: []RepoConfig{{Repository: "org/repo"}},
		GitHub:       gh,
		Dispatcher:   stubLifecycleDispatcher{},
		Waiter:       waiter,
		AsyncWait:    true,
	})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}

	_, err = p.Trigger(context.Background(), TriggerRequest{
		Repository: "org/repo",
		PRNumber:   7,
		HeadSHA:    "fedcba9876543210fedcba9876543210fedcba98",
	})
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	done := make(chan struct{})
	go func() {
		p.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Poller.Wait() did not return after panicking waiter")
	}

	p.mu.Lock()
	remainingWaits := len(p.activeWaits)
	p.mu.Unlock()
	if remainingWaits != 0 {
		t.Fatalf("activeWaits leaked %d entries after panic recovery", remainingWaits)
	}
	p.Close()
}
