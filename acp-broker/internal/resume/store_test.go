package resume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestGitRepository_FindsTheTopLevelOfAWorktree(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(ctx, t)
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
	repo := initTestRepo(ctx, t)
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
	repo := initTestRepo(ctx, t)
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

func TestHTTPSnapshotStore_MultipartAndBoundsAndRefChecks(t *testing.T) {
	t.Run("multipart round trip fills empty ref", func(t *testing.T) {
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		metaBytes, _ := json.Marshal(Snapshot{WorkstreamID: "ws", SessionID: "sess", WorkerID: "worker-a"})
		for _, p := range []struct {
			name string
			data []byte
		}{
			{"metadata", metaBytes},
			{"bundle", []byte("BUNDLE")},
			{"dirty", []byte("DIFF")},
		} {
			w, err := mw.CreateFormFile(p.name, p.name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(p.data); err != nil {
				t.Fatal(err)
			}
		}
		_ = mw.Close()
		ct := mw.FormDataContentType()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", ct)
			_, _ = w.Write(body.Bytes())
		}))
		defer srv.Close()

		store := &HTTPSnapshotStore{BaseURL: srv.URL, Client: srv.Client()}
		snap, bundle, dirty, err := store.Get(context.Background(), "ws/sess/snap-1")
		if err != nil {
			t.Fatalf("Get multipart failed: %v", err)
		}
		if snap.Ref != "ws/sess/snap-1" || string(bundle) != "BUNDLE" || string(dirty) != "DIFF" || !snap.HasDirtyDiff {
			t.Fatalf("unexpected multipart result: snap=%+v bundle=%q dirty=%q", snap, bundle, dirty)
		}
	})

	t.Run("readSnapshotBody rejects oversized multipart part instead of truncating", func(t *testing.T) {
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		w, _ := mw.CreateFormFile("bundle", "bundle")
		_, _ = w.Write([]byte("12345678901")) // 11 bytes > limit 10
		_ = mw.Close()
		resp := &http.Response{
			Header: http.Header{"Content-Type": {mw.FormDataContentType()}},
			Body:   http.NoBody,
		}
		resp.Body = newReadCloser(body.Bytes())
		if _, _, _, err := readSnapshotBody(resp, "ws/sess/snap-1", []string{"ws", "sess", "snap-1"}, 10); err == nil {
			t.Fatal("expected oversized multipart part to error")
		}
	})

	t.Run("rejects mismatched metadata ref and workstream", func(t *testing.T) {
		for _, badSnap := range []Snapshot{
			{Ref: "other/sess/snap-1", WorkstreamID: "ws", SessionID: "sess"},
			{Ref: "ws/sess/snap-1", WorkstreamID: "other", SessionID: "sess"},
			{Ref: "ws/sess/snap-1", WorkstreamID: "ws", SessionID: "other"},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"snapshot": badSnap, "bundle": []byte("B")})
			}))
			store := &HTTPSnapshotStore{BaseURL: srv.URL, Client: srv.Client()}
			_, _, _, err := store.Get(context.Background(), "ws/sess/snap-1")
			srv.Close()
			if err == nil {
				t.Fatalf("accepted mismatched snapshot metadata: %+v", badSnap)
			}
		}
	})

	t.Run("masks secret in ErrStatus body", func(t *testing.T) {
		const tok = "snap-err-secret-token"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "denied "+tok, http.StatusForbidden)
		}))
		defer srv.Close()
		store := &HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New(tok), Client: srv.Client(), Redactor: secret.NewRedactor(tok)}
		_, _, _, err := store.Get(context.Background(), "ws/sess/snap-1")
		if err == nil || strings.Contains(err.Error(), tok) {
			t.Fatalf("ErrStatus leaked token: %v", err)
		}
	})
}

type bytesReadCloser struct {
	*bytes.Reader
}

func (bytesReadCloser) Close() error { return nil }

func newReadCloser(b []byte) *bytesReadCloser {
	return &bytesReadCloser{Reader: bytes.NewReader(b)}
}

// staticSnapshotStore returns a caller-crafted snapshot, bundle, and patch
// for testing Rehydrate's validation against untrusted store metadata.
type staticSnapshotStore struct {
	snap   Snapshot
	bundle []byte
	dirty  []byte
}

func (s *staticSnapshotStore) Put(_ context.Context, _ Snapshot, _, _ []byte) (string, error) {
	return s.snap.Ref, nil
}

func (s *staticSnapshotStore) Get(_ context.Context, _ string) (Snapshot, []byte, []byte, error) {
	return s.snap, s.bundle, s.dirty, nil
}

func TestRehydrate_RejectsCrossWorkstreamAndUnsafeGitInputs(t *testing.T) {
	ctx := context.Background()
	transcripts, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := initTestRepo(ctx, t)
	if err := transcripts.SaveMetadata(ctx, transcript.Metadata{WorkstreamID: "ws-1", SessionID: "sess-1"}); err != nil {
		t.Fatal(err)
	}
	if err := transcripts.SaveMetadata(ctx, transcript.Metadata{WorkstreamID: "ws-2", SessionID: "sess-2"}); err != nil {
		t.Fatal(err)
	}
	snap, bundle, dirty, err := Capture(ctx, "ws-2", "sess-2", "worker-a", repo)
	if err != nil {
		t.Fatal(err)
	}
	ref2, err := snapshots.Put(ctx, snap, bundle, dirty)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Rehydrate(ctx, transcripts, snapshots, "ws-1", "sess-1", "worker-b", ref2, filepath.Join(t.TempDir(), "out"), &fakeHarness{}); err == nil {
		t.Fatal("Rehydrate accepted a snapshot ref from another workstream")
	}

	// Reject option injection in Branch / HeadSHA and unsafe paths in dirty patch.
	for _, tc := range []struct {
		name  string
		snap  Snapshot
		patch []byte
	}{
		{
			name: "branch leading dash",
			snap: Snapshot{Ref: "ws-1/sess-1/s1", WorkstreamID: "ws-1", SessionID: "sess-1", Branch: "--orphan=evil", HeadSHA: snap.HeadSHA},
		},
		{
			name: "invalid head sha",
			snap: Snapshot{Ref: "ws-1/sess-1/s1", WorkstreamID: "ws-1", SessionID: "sess-1", Branch: "main", HeadSHA: "--orphan=evil"},
		},
		{
			name:  "case variant .GIT hook in patch",
			snap:  Snapshot{Ref: "ws-1/sess-1/s1", WorkstreamID: "ws-1", SessionID: "sess-1", Branch: snap.Branch, HeadSHA: snap.HeadSHA},
			patch: []byte("diff --git a/.GIT/hooks/post-checkout b/.GIT/hooks/post-checkout\nnew file mode 100755\n--- /dev/null\n+++ b/.GIT/hooks/post-checkout\n@@ -0,0 +1 @@\n+#!/bin/sh\necho pwn\n"),
		},
		{
			name:  "traversal in patch",
			snap:  Snapshot{Ref: "ws-1/sess-1/s1", WorkstreamID: "ws-1", SessionID: "sess-1", Branch: snap.Branch, HeadSHA: snap.HeadSHA},
			patch: []byte("diff --git a/../escape b/../escape\nnew file mode 100644\n--- /dev/null\n+++ b/../escape\n@@ -0,0 +1 @@\n+pwn\n"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &staticSnapshotStore{snap: tc.snap, bundle: bundle, dirty: tc.patch}
			target := filepath.Join(t.TempDir(), "restored")
			if _, err := Rehydrate(ctx, transcripts, st, "ws-1", "sess-1", "worker-b", "ws-1/sess-1/s1", target, &fakeHarness{}); err == nil {
				t.Fatalf("%s: Rehydrate succeeded; want rejection", tc.name)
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
