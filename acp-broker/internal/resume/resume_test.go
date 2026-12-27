package resume

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

type fakeHarness struct {
	supportsLoad  bool
	loadedSession string
	loadedDir     string
	handoffPrompt string
	handoffDir    string
}

func (f *fakeHarness) SupportsSessionLoad() bool { return f.supportsLoad }

func (f *fakeHarness) LoadSession(_ context.Context, sessionID, workspaceDir string) error {
	f.loadedSession = sessionID
	f.loadedDir = workspaceDir
	return nil
}

func (f *fakeHarness) StartFreshWithHandoff(_ context.Context, workstreamID, workspaceDir, handoffPrompt string) (string, error) {
	f.handoffDir = workspaceDir
	f.handoffPrompt = handoffPrompt
	return "resumed-" + workstreamID, nil
}

func initTestRepo(ctx context.Context, t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "worker-a-repo")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test Agent"},
		{"config", "user.email", "agent@example.com"},
	} {
		if _, err := runGit(ctx, dir, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, dir, "add", "README.md"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, dir, "commit", "-m", "init"); err != nil {
		t.Fatal(err)
	}
	// Feature branch + committed work + uncommitted edit in progress.
	if _, err := runGit(ctx, dir, "checkout", "-b", "feat/cross-host"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "feature.txt"), []byte("committed step 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, dir, "add", "feature.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, dir, "commit", "-m", "feat: step 1"); err != nil {
		t.Fatal(err)
	}
	// Uncommitted work-in-progress edit before worker A is interrupted.
	if err := os.WriteFile(filepath.Join(dir, "feature.txt"), []byte("committed step 1\nwip edit from worker A\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestTwoWorkerCrossHostRehydration(t *testing.T) {
	ctx := context.Background()

	t.Run("acp_session_load_worker_a_to_worker_b", func(t *testing.T) {
		tStore, err := transcript.NewFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		sStore, err := NewFileSnapshotStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		workerADir := initTestRepo(ctx, t)

		// Worker A starts session and records transcript + workspace checkpoint.
		if err := tStore.SaveMetadata(ctx, transcript.Metadata{
			WorkstreamID:        "ws-migrate-1",
			SessionID:           "sess-a1",
			Harness:             "opencode",
			SupportsSessionLoad: true,
			LastWorkerID:        "worker-a",
		}); err != nil {
			t.Fatal(err)
		}
		if err := tStore.Append(ctx, "ws-migrate-1", "sess-a1",
			transcript.Event{Kind: transcript.KindPrompt, WorkerID: "worker-a", Summary: "Add feature.txt"},
			transcript.Event{Kind: transcript.KindDecision, WorkerID: "worker-a", Summary: "Keep stdlib-only"},
		); err != nil {
			t.Fatal(err)
		}
		snap, err := Checkpoint(ctx, tStore, sStore, "ws-migrate-1", "sess-a1", "worker-a", workerADir)
		if err != nil {
			t.Fatalf("Checkpoint on worker-a failed: %v", err)
		}
		if !snap.HasDirtyDiff || snap.Branch != "feat/cross-host" {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}

		// Simulate worker A host loss.
		if err := os.RemoveAll(workerADir); err != nil {
			t.Fatal(err)
		}

		// Worker B rehydrates into a fresh directory via ACP session/load.
		workerBDir := filepath.Join(t.TempDir(), "worker-b-repo")
		driver := &fakeHarness{supportsLoad: true}
		res, err := Rehydrate(ctx, tStore, sStore, "ws-migrate-1", "sess-a1", "worker-b", "", workerBDir, driver)
		if err != nil {
			t.Fatalf("Rehydrate on worker-b failed: %v", err)
		}
		if res.Mode != ModeSessionLoad || res.SessionID != "sess-a1" || res.PreviousWorkerID != "worker-a" {
			t.Fatalf("unexpected rehydrate result: %+v", res)
		}
		if driver.loadedSession != "sess-a1" || driver.loadedDir != workerBDir {
			t.Fatalf("session/load not invoked on worker B: %+v", driver)
		}

		// Verify Worker B has both the committed history and Worker A's uncommitted WIP edit!
		content, err := os.ReadFile(filepath.Join(workerBDir, "feature.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "committed step 1\nwip edit from worker A\n" {
			t.Fatalf("restored workspace content mismatch: %q", string(content))
		}
	})

	t.Run("canonical_handoff_replay_fallback_worker_a_to_worker_b", func(t *testing.T) {
		tStore, err := transcript.NewFileStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		sStore, err := NewFileSnapshotStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		workerADir := initTestRepo(ctx, t)

		if err := tStore.SaveMetadata(ctx, transcript.Metadata{
			WorkstreamID:        "ws-migrate-2",
			SessionID:           "sess-a2",
			Harness:             "claude-code",
			SupportsSessionLoad: false,
			LastWorkerID:        "worker-a",
		}); err != nil {
			t.Fatal(err)
		}
		if err := tStore.Append(ctx, "ws-migrate-2", "sess-a2",
			transcript.Event{Kind: transcript.KindDecision, WorkerID: "worker-a", Summary: "Use CNPG Postgres without RabbitMQ"},
		); err != nil {
			t.Fatal(err)
		}
		if _, err := Checkpoint(ctx, tStore, sStore, "ws-migrate-2", "sess-a2", "worker-a", workerADir); err != nil {
			t.Fatal(err)
		}
		_ = os.RemoveAll(workerADir)

		workerBDir := filepath.Join(t.TempDir(), "worker-b-fallback")
		driver := &fakeHarness{supportsLoad: false}
		res, err := Rehydrate(ctx, tStore, sStore, "ws-migrate-2", "sess-a2", "worker-b", "", workerBDir, driver)
		if err != nil {
			t.Fatalf("fallback Rehydrate failed: %v", err)
		}
		if res.Mode != ModeHandoffReplay || res.SessionID != "resumed-ws-migrate-2" {
			t.Fatalf("unexpected fallback result: %+v", res)
		}
		for _, want := range []string{
			"workstream.id: ws-migrate-2",
			"previous_worker: worker-a",
			"Use CNPG Postgres without RabbitMQ",
			"M feature.txt",
		} {
			if !strings.Contains(driver.handoffPrompt, want) {
				t.Errorf("handoff prompt missing %q:\n%s", want, driver.handoffPrompt)
			}
		}
		content, err := os.ReadFile(filepath.Join(workerBDir, "feature.txt"))
		if err != nil {
			t.Fatal(err)
		}
		if string(content) != "committed step 1\nwip edit from worker A\n" {
			t.Fatalf("restored workspace content mismatch: %q", string(content))
		}

		// Confirm central transcript recorded the worker-a -> worker-b handoff event.
		updated, err := tStore.Load(ctx, "ws-migrate-2", "sess-a2")
		if err != nil {
			t.Fatal(err)
		}
		if updated.Metadata.LastWorkerID != "worker-b" {
			t.Fatalf("LastWorkerID = %q, want worker-b", updated.Metadata.LastWorkerID)
		}
	})
}
