package resume

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

func TestGitRepository_FindsTheTopLevelOfAWorktree(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	sub := t.TempDir()
	// A linked worktree, the way smol-builder gives each session one.
	if _, err := runGit(ctx, repo, "worktree", "add", "-b", "linked", sub, "HEAD"); err != nil {
		t.Fatal(err)
	}
	if got := GitRepository(ctx, sub); got == "" || got == sub {
		t.Errorf("GitRepository(%q) = %q, want the worktree's own repository", sub, got)
	}
	if got := GitRepository(ctx, sub); got != GitRepository(ctx, sub) {
		t.Errorf("GitRepository is not stable: %q", got)
	}
	if got := GitRepository(ctx, t.TempDir()); got != "" {
		t.Errorf("GitRepository of a directory outside any repository = %q, want empty", got)
	}
}

func TestStore_RecordsTheKindItIsGiven(t *testing.T) {
	ctx := context.Background()
	transcripts, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := initTestRepo(t)
	snap, bundle, dirty, err := Capture(ctx, "ws-kind", "sess-kind", "worker-a", repo)
	if err != nil {
		t.Fatal(err)
	}
	if snap.HeadSHA == "" || snap.Branch != "feat/cross-host" || len(bundle) == 0 || len(dirty) == 0 || !strings.Contains(snap.DiffSummary, "feature.txt") {
		t.Fatalf("capture lost the repository state: %+v", snap)
	}
	stored, err := Store(ctx, transcripts, snapshots, snap, bundle, dirty, "checkpoint_interrupt")
	if err != nil {
		t.Fatal(err)
	}
	got, err := transcripts.Load(ctx, "ws-kind", "sess-kind")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metadata.WorkspaceSnapshotRef != stored.Ref || got.Metadata.WorkspaceHeadSHA != snap.HeadSHA || got.Metadata.LastWorkerID != "worker-a" {
		t.Fatalf("metadata after Store = %+v", got.Metadata)
	}
	if len(got.Events) != 1 || got.Events[0].Kind != "checkpoint_interrupt" || !strings.Contains(got.Events[0].Summary, "interrupt") {
		t.Fatalf("events after Store = %+v", got.Events)
	}
}

func TestRehydrate_UsesTheGivenSnapshotReference(t *testing.T) {
	ctx := context.Background()
	transcripts, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := initTestRepo(t)
	if err := transcripts.SaveMetadata(ctx, transcript.Metadata{WorkstreamID: "ws-ref", SessionID: "sess-ref", LastWorkerID: "worker-a"}); err != nil {
		t.Fatal(err)
	}
	first, err := Checkpoint(ctx, transcripts, snapshots, "ws-ref", "sess-ref", "worker-a", repo)
	if err != nil {
		t.Fatal(err)
	}
	// A later edit is checkpointed again: the transcript now names the second.
	if err := writeFile(repo, "feature.txt", "later\n"); err != nil {
		t.Fatal(err)
	}
	second, err := Checkpoint(ctx, transcripts, snapshots, "ws-ref", "sess-ref", "worker-a", repo)
	if err != nil {
		t.Fatal(err)
	}
	if first.Ref == second.Ref {
		t.Fatal("two checkpoints share one ref")
	}

	target := t.TempDir() + "/restored"
	res, err := Rehydrate(ctx, transcripts, snapshots, "ws-ref", "sess-ref", "worker-b", first.Ref, target, &fakeHarness{})
	if err != nil {
		t.Fatal(err)
	}
	if res.SnapshotRef != first.Ref {
		t.Fatalf("rehydrated %q, want the referenced %q", res.SnapshotRef, first.Ref)
	}
	content, err := readFile(target, "feature.txt")
	if err != nil {
		t.Fatal(err)
	}
	if content != "committed step 1\nwip edit from worker A\n" {
		t.Fatalf("restored %q, want the first checkpoint's edit", content)
	}

	if _, err := Rehydrate(ctx, transcripts, snapshots, "ws-ref", "sess-ref", "worker-b", "ws-ref/sess-ref/missing", target+"-2", &fakeHarness{}); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("Rehydrate of a missing ref = %v, want ErrSnapshotNotFound", err)
	}
	if _, err := Rehydrate(ctx, transcripts, snapshots, "ws-ref", "sess-ref", "worker-b", "../escape/ref", target+"-3", &fakeHarness{}); err == nil {
		t.Fatal("Rehydrate accepted a ref that escapes the store")
	}
}

func TestHTTPSnapshotStore_RefusesAMalformedBody(t *testing.T) {
	for _, tc := range []struct{ name, contentType, body string }{
		{"json without a bundle", "application/json", `{"snapshot":{"ref":"ws/sess/s"}}`},
		{"multipart without a bundle", "multipart/form-data; boundary=xyz", "--xyz\r\nContent-Disposition: form-data; name=\"metadata\"; filename=\"metadata\"\r\n\r\n{}\r\n--xyz--\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			store := &HTTPSnapshotStore{BaseURL: srv.URL, Client: srv.Client()}
			if _, _, _, err := store.Get(context.Background(), "ws/sess/s"); err == nil {
				t.Fatal("Get accepted a snapshot without a git bundle")
			}
		})
	}
}

func writeFile(dir, name, content string) error {
	return os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600)
}

func readFile(dir, name string) (string, error) {
	data, err := os.ReadFile(filepath.Join(dir, name))
	return string(data), err
}
