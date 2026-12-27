package broker_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

// crossHostWorkstream and crossHostSession key the transcripts and
// snapshots of the two workers below.
const (
	crossHostWorkstream = "ws-crosshost"
	crossHostSession    = "sess-crosshost"
)

// crossHostHarness is the resume.HarnessDriver of a broker that records
// which rehydration path it took, standing in for cmd/acp-broker's driver.
type crossHostHarness struct {
	supportsLoad bool
	loaded       []string
	handoffs     []string
}

func (h *crossHostHarness) SupportsSessionLoad() bool { return h.supportsLoad }

func (h *crossHostHarness) LoadSession(_ context.Context, sessionID, workspaceDir string) error {
	h.loaded = append(h.loaded, sessionID+"@"+workspaceDir)
	return nil
}

func (h *crossHostHarness) StartFreshWithHandoff(_ context.Context, workstreamID, _, handoff string) (string, error) {
	h.handoffs = append(h.handoffs, handoff)
	return workstreamID + "-restored", nil
}

// startCrossHostWorkerA opens worker A's journal: the session's metadata in
// the central transcript, and checkpoints of repo into snapshots.
func startCrossHostWorkerA(t *testing.T, transcripts transcript.Store, snapshots resume.SnapshotStore, repo string, supportsLoad bool) *broker.Journal {
	t.Helper()
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: transcripts, Snapshots: snapshots,
		WorkstreamID: crossHostWorkstream, SessionID: crossHostSession, WorkerID: "worker-a",
		Locator: repo, Harness: resume.ModeHandoffReplay, SupportsSessionLoad: supportsLoad,
	})
	if err != nil {
		t.Fatal(err)
	}
	return journal
}

// startCrossHostWorkerB opens worker B's journal over the workspace ref was
// restored into.
func startCrossHostWorkerB(t *testing.T, transcripts transcript.Store, snapshots resume.SnapshotStore, dir, ref string, supportsLoad bool) *broker.Journal {
	t.Helper()
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: transcripts, Snapshots: snapshots,
		WorkstreamID: crossHostWorkstream, SessionID: crossHostSession, WorkerID: "worker-b",
		Locator: dir, Restored: ref,
		Harness: resume.ModeHandoffReplay, SupportsSessionLoad: supportsLoad,
	})
	if err != nil {
		t.Fatal(err)
	}
	return journal
}

// waitCentral waits until the central transcript matches, and returns it.
func waitCentral(t *testing.T, transcripts transcript.Store, match func(transcript.Session) bool) transcript.Session {
	t.Helper()
	var last transcript.Session
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := transcripts.Load(t.Context(), crossHostWorkstream, crossHostSession)
		if err == nil {
			last = got
			if match(got) {
				return got
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("central transcript never matched: %+v: %v", last.Metadata, centralEventNames(last))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestBroker_TwoWorkersHandOffAcrossBothRehydrationPaths is the two-worker
// round trip at the broker loop: worker A streams its canonical transcript
// and checkpoints its workspace, and worker B restores both and continues
// with session/load or the canonical handoff replay.
func TestBroker_TwoWorkersHandOffAcrossBothRehydrationPaths(t *testing.T) {
	for _, tc := range []struct {
		name         string
		supportsLoad bool
		mode         string
	}{
		{"acp_session_load", true, resume.ModeSessionLoad},
		{"canonical_handoff_replay", false, resume.ModeHandoffReplay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			transcripts, err := transcript.NewFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			// Worker A records a turn, its tool call, and a decision, then
			// is interrupted: its journal takes the final checkpoint.
			workA := initGitRepo(t)
			journalA := startCrossHostWorkerA(t, transcripts, snapshots, workA, tc.supportsLoad)
			sA := startBroker(t, broker.Config{Journal: journalA, SupportsSessionLoad: tc.supportsLoad})
			initialize(t, sA, false)
			startDriverTurn(t, sA, 2)
			sA.agent.send(toolUpdate("tool_call", "call-1", map[string]any{"title": "Edit README", "status": "completed"}))
			sA.agent.send(agentText("README now says wip"))
			sA.agent.send(endTurn(2))
			sA.driver.next()
			interrupted := waitCentral(t, transcripts, func(s transcript.Session) bool {
				return s.Metadata.WorkspaceSnapshotRef != "" && hasStop(s, "worker-a")
			})
			journalA.Close(context.Background(), true)
			sA.cancel()
			// A key decision the session made before it was interrupted.
			if err := transcripts.Append(context.Background(), crossHostWorkstream, crossHostSession,
				transcript.Event{Kind: transcript.KindDecision, Summary: "Keep the stdlib only"}); err != nil {
				t.Fatal(err)
			}
			if interrupted.Metadata.LastWorkerID != "worker-a" || interrupted.Metadata.SupportsSessionLoad != tc.supportsLoad {
				t.Fatalf("worker-a metadata = %+v", interrupted.Metadata)
			}
			ref := interrupted.Metadata.WorkspaceSnapshotRef
			if ref == "" {
				t.Fatal("worker A recorded no workspace snapshot")
			}
			stored, bundle, dirty, err := snapshots.Get(t.Context(), ref)
			if err != nil || len(bundle) == 0 || stored.WorkerID != "worker-a" || !strings.Contains(string(dirty), "wip") {
				t.Fatalf("worker-a snapshot %+v: bundle %d bytes, dirty %q, err %v", stored, len(bundle), dirty, err)
			}

			// Worker B has none of worker A's disk.
			if err := os.RemoveAll(workA); err != nil {
				t.Fatal(err)
			}
			workB := filepath.Join(t.TempDir(), "worker-b-workspace")
			harness := &crossHostHarness{supportsLoad: tc.supportsLoad}
			restored, err := resume.Rehydrate(t.Context(), transcripts, snapshots, crossHostWorkstream, crossHostSession, "worker-b", ref, workB, harness)
			if err != nil {
				t.Fatalf("rehydrate on worker-b: %v", err)
			}
			if restored.Mode != tc.mode || restored.PreviousWorkerID != "worker-a" {
				t.Fatalf("worker-b rehydration = %+v, want %s from worker-a", restored, tc.mode)
			}
			if tc.supportsLoad && len(harness.loaded) != 1 || !tc.supportsLoad && len(harness.handoffs) != 1 {
				t.Fatalf("rehydration harness = %+v, want the %s path alone", harness, tc.mode)
			}
			if got, err := os.ReadFile(filepath.Join(workB, "README.md")); err != nil || string(got) != "initial\nwip\n" {
				t.Fatalf("worker-b workspace = %q, err %v, want worker A's edit", got, err)
			}

			journalB := startCrossHostWorkerB(t, transcripts, snapshots, workB, restored.SnapshotRef, tc.supportsLoad)
			sB := startBroker(t, broker.Config{Journal: journalB, SupportsSessionLoad: tc.supportsLoad, ReplayPrompt: restored.HandoffPrompt})
			var turn map[string]any
			if tc.supportsLoad {
				// The driver resumes under the same ID: session/load, and no
				// handoff prompt.
				openSession(t, sB, "session/load")

				turn = sendPrompt(t, sB, "continue where worker A stopped")
				if texts := promptTexts(turn); len(texts) != 1 || texts[0] != "continue where worker A stopped" {
					t.Fatalf("session/load prompt blocks = %q, want the driver's text only", texts)
				}
			} else {
				// The driver starts a fresh session: the canonical handoff is
				// its first prompt block.
				openSession(t, sB, "session/new")

				turn = sendPrompt(t, sB, "continue where worker A stopped")
				texts := promptTexts(turn)
				if len(texts) != 2 || !strings.HasPrefix(texts[0], "# Cross-Machine Session Handoff") || texts[1] != "continue where worker A stopped" {
					t.Fatalf("replay prompt blocks = %q, want the handoff then the driver's text", texts)
				}
				for _, want := range []string{"workstream.id: " + crossHostWorkstream, "previous_worker: worker-a", "Keep the stdlib only", "README now says wip", "Edit README"} {
					if !strings.Contains(texts[0], want) {
						t.Errorf("handoff prompt missing %q:\n%s", want, texts[0])
					}
				}
			}
			sB.agent.send(endTurn(turn["id"]))
			for {
				if m := sB.driver.next(); m["id"] == turn["id"] {
					break
				}
			}
			sB.cancel()
			<-sB.b.Done()
			journalB.Close(context.Background(), false)

			// Worker B's turn continues the same canonical transcript, and its
			// own turn-boundary checkpoint names the worker B snapshot.
			final := waitCentral(t, transcripts, func(s transcript.Session) bool {
				return hasStop(s, "worker-b") &&
					s.Metadata.LastWorkerID == "worker-b" &&
					s.Metadata.WorkspaceSnapshotRef != "" && s.Metadata.WorkspaceSnapshotRef != ref
			})
			var sawA, sawB, sawStop bool
			for _, ev := range final.Events {
				sawA = sawA || ev.WorkerID == "worker-a"
				sawB = sawB || ev.WorkerID == "worker-b"
				sawStop = sawStop || (ev.Kind == transcript.KindStop && ev.WorkerID == "worker-b")
			}
			if !sawA || !sawB || !sawStop {
				t.Fatalf("the transcript lacks one worker's history: %v", centralEventNames(final))
			}
			if final.Metadata.WorkspaceSnapshotRef == "" || final.Metadata.WorkspaceSnapshotRef == ref ||
				!strings.HasPrefix(final.Metadata.WorkspaceSnapshotRef, crossHostWorkstream+"/") {
				t.Fatalf("worker-b metadata = %+v, want worker B's own checkpoint under the workstream", final.Metadata)
			}
			workerBSnapshot, _, _, err := snapshots.Get(t.Context(), final.Metadata.WorkspaceSnapshotRef)
			if err != nil || workerBSnapshot.WorkerID != "worker-b" {
				t.Fatalf("worker-b checkpoint %+v, err %v", workerBSnapshot, err)
			}
		})
	}
}

// hasStop reports whether s holds a turn stop recorded by worker.
func hasStop(s transcript.Session, worker string) bool {
	for _, ev := range s.Events {
		if ev.Kind == transcript.KindStop && ev.WorkerID == worker {
			return true
		}
	}
	return false
}

// centralEventNames lists the kinds and workers of a session's events, for
// a failure message.
func centralEventNames(s transcript.Session) []string {
	out := make([]string, len(s.Events))
	for i, ev := range s.Events {
		out[i] = ev.Kind + "@" + ev.WorkerID
	}
	return out
}

// centralStoreAPI serves the central transcript and snapshot APIs of one
// shared store, behind the bearer token both clients present.
type centralStoreAPI struct {
	token       string
	mu          sync.Mutex
	transcripts *transcript.FileStore
	snapshots   *resume.FileSnapshotStore
}

func (c *centralStoreAPI) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+c.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/snapshots") {
		c.serveSnapshot(w, r)
		return
	}
	c.serveTranscript(w, r)
}

func (c *centralStoreAPI) serveSnapshot(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots":
		if err := r.ParseMultipartForm(64 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		part := func(name string) []byte {
			f, _, err := r.FormFile(name)
			if err != nil {
				return nil
			}
			defer f.Close() //nolint:errcheck // test fixture
			data, _ := io.ReadAll(f)
			return data
		}
		var snap resume.Snapshot
		if err := json.Unmarshal(part("metadata"), &snap); err != nil {
			http.Error(w, "metadata: "+err.Error(), http.StatusBadRequest)
			return
		}
		c.mu.Lock()
		ref, err := c.snapshots.Put(r.Context(), snap, part("bundle"), part("dirty"))
		c.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"ref": ref})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/snapshots/"):
		ref := strings.TrimPrefix(r.URL.Path, "/v1/snapshots/")
		c.mu.Lock()
		snap, bundle, dirty, err := c.snapshots.Get(r.Context(), ref)
		c.mu.Unlock()
		if errors.Is(err, resume.ErrSnapshotNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"snapshot": snap, "bundle": bundle, "dirty": dirty})
	default:
		http.NotFound(w, r)
	}
}

func (c *centralStoreAPI) serveTranscript(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 4 || parts[0] != "v1" || parts[1] != "workstreams" || parts[3] != "sessions" {
		http.NotFound(w, r)
		return
	}
	wsID := parts[2]
	if len(parts) == 4 && r.Method == http.MethodGet {
		list, err := c.transcripts.ListByWorkstream(r.Context(), wsID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"sessions": list})
		return
	}
	if len(parts) < 5 {
		http.NotFound(w, r)
		return
	}
	sessID := parts[4]
	switch {
	case len(parts) == 6 && parts[5] == "metadata" && r.Method == http.MethodPut:
		var meta transcript.Metadata
		if err := json.NewDecoder(r.Body).Decode(&meta); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := c.transcripts.SaveMetadata(r.Context(), meta); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 6 && parts[5] == "events" && r.Method == http.MethodPost:
		var body struct {
			Events []transcript.Event `json:"events"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := c.transcripts.Append(r.Context(), wsID, sessID, body.Events...); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 5 && r.Method == http.MethodGet:
		s, err := c.transcripts.Load(r.Context(), wsID, sessID)
		if errors.Is(err, transcript.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	default:
		http.NotFound(w, r)
	}
}

// TestBroker_TwoWorkersHandOffThroughTheHTTPStore runs the same round trip
// with the central transcript and snapshots crossing a shared store over
// HTTP behind a bearer token, on the canonical handoff replay path.
func TestBroker_TwoWorkersHandOffThroughTheHTTPStore(t *testing.T) {
	t.Parallel()

	const token = "central-token"
	backendTranscripts, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	backendSnapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	central := &centralStoreAPI{token: token, transcripts: backendTranscripts, snapshots: backendSnapshots}
	srv := httptest.NewServer(http.HandlerFunc(central.serveHTTP))
	t.Cleanup(srv.Close)
	transcripts := &transcript.HTTPStore{BaseURL: srv.URL, Token: secret.New(token), Client: srv.Client()}
	snapshots := &resume.HTTPSnapshotStore{BaseURL: srv.URL, Token: secret.New(token), Client: srv.Client()}

	// Worker A checkpoints its workspace into the shared store.
	workA := initGitRepo(t)
	journalA := startCrossHostWorkerA(t, transcripts, snapshots, workA, false)
	sA := startBroker(t, broker.Config{Journal: journalA})
	initialize(t, sA, false)
	startDriverTurn(t, sA, 2)
	sA.agent.send(agentText("README now says wip"))
	sA.agent.send(endTurn(2))
	sA.driver.next()
	interrupted := waitCentral(t, transcripts, func(s transcript.Session) bool {
		return s.Metadata.WorkspaceSnapshotRef != "" && hasStop(s, "worker-a")
	})
	journalA.Close(context.Background(), true)
	sA.cancel()
	if err := transcripts.Append(context.Background(), crossHostWorkstream, crossHostSession,
		transcript.Event{Kind: transcript.KindDecision, Summary: "Keep the HTTP store multipart"}); err != nil {
		t.Fatal(err)
	}
	ref := interrupted.Metadata.WorkspaceSnapshotRef
	if parts := strings.Split(ref, "/"); len(parts) != 3 || parts[0] != crossHostWorkstream || parts[1] != crossHostSession {
		t.Fatalf("snapshot ref = %q, want a three-segment ref under the session", ref)
	}

	// Worker B restores across the wire and replays the canonical handoff.
	if err := os.RemoveAll(workA); err != nil {
		t.Fatal(err)
	}
	workB := filepath.Join(t.TempDir(), "worker-b-workspace")
	restored, err := resume.Rehydrate(t.Context(), transcripts, snapshots, crossHostWorkstream, crossHostSession, "worker-b", ref, workB, &crossHostHarness{})
	if err != nil {
		t.Fatalf("rehydrate on worker-b over HTTP: %v", err)
	}
	if restored.Mode != resume.ModeHandoffReplay || restored.PreviousWorkerID != "worker-a" {
		t.Fatalf("worker-b rehydration = %+v", restored)
	}
	if got, err := os.ReadFile(filepath.Join(workB, "README.md")); err != nil || string(got) != "initial\nwip\n" {
		t.Fatalf("worker-b workspace = %q, err %v", got, err)
	}
	if !strings.Contains(restored.HandoffPrompt, "Keep the HTTP store multipart") {
		t.Fatalf("handoff prompt lost the prior decision:\n%s", restored.HandoffPrompt)
	}
	journalB := startCrossHostWorkerB(t, transcripts, snapshots, workB, restored.SnapshotRef, false)
	sB := startBroker(t, broker.Config{Journal: journalB, ReplayPrompt: restored.HandoffPrompt})
	openSession(t, sB, "session/new")
	turn := sendPrompt(t, sB, "continue")
	if texts := promptTexts(turn); len(texts) != 2 || !strings.HasPrefix(texts[0], "# Cross-Machine Session Handoff") {
		t.Fatalf("worker-b prompt blocks = %q, want the handoff first", texts)
	}
	sB.agent.send(endTurn(turn["id"]))
	for {
		if m := sB.driver.next(); m["id"] == turn["id"] {
			break
		}
	}
	sB.cancel()
	<-sB.b.Done()
	journalB.Close(context.Background(), false)
	final := waitCentral(t, transcripts, func(s transcript.Session) bool {
		return hasStop(s, "worker-b") && s.Metadata.LastWorkerID == "worker-b" &&
			s.Metadata.WorkspaceSnapshotRef != "" && s.Metadata.WorkspaceSnapshotRef != ref
	})
	if !strings.HasPrefix(final.Metadata.WorkspaceSnapshotRef, crossHostWorkstream+"/") {
		t.Fatalf("worker-b metadata = %+v, want worker B's own checkpoint under the workstream", final.Metadata)
	}
}
