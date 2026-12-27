package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

func TestResumeFromFlags_OffByDefault(t *testing.T) {
	cfg, err := resumeFromFlags(brokerFlags{}, "/w")
	if err != nil || cfg != nil {
		t.Fatalf("resumeFromFlags with no flags = %+v, %v; want nil, nil", cfg, err)
	}
}

func TestResumeFromFlags_ValidatesTheConfiguration(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("store-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badPEM := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(badPEM, []byte("not-a-pem\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := brokerFlags{transcriptStore: dir + "/transcripts", snapshotStore: dir + "/snapshots", resumeWorkstream: "ws-1"}

	for _, tc := range []struct {
		name    string
		flags   brokerFlags
		wantErr string
	}{
		{"resume flags alone", brokerFlags{resumeWorkstream: "ws-1"}, "-transcript-store or -snapshot-store"},
		{"token alone", brokerFlags{resumeTokenFile: token}, "-resume-token-file needs"},
		{"snapshot alone", brokerFlags{resumeSnapshot: "ws/sess/one"}, "-resume-snapshot needs -snapshot-store"},
		{"snapshot without transcript store", brokerFlags{snapshotStore: dir + "/s", resumeWorkstream: "ws", resumeSession: "s", resumeSnapshot: "ws/s/one"}, "-resume-snapshot needs -transcript-store"},
		{"snapshot outside workstream", brokerFlags{transcriptStore: dir + "/t", snapshotStore: dir + "/s", resumeWorkstream: "ws", resumeSession: "s", resumeSnapshot: "other/s/one"}, "outside ws/s"},
		{"http store without a token", brokerFlags{transcriptStore: "https://store.example", resumeWorkstream: "w"}, "-resume-token-file"},
		{"http store with credentials", brokerFlags{transcriptStore: "https://user:pass@store.example", resumeWorkstream: "w", resumeTokenFile: token}, "no credentials"},
		{"a non-http URL", brokerFlags{transcriptStore: "s3://bucket/transcripts", resumeWorkstream: "w", resumeTokenFile: token}, "http or https URL, or a directory"},
		{"no workstream", brokerFlags{transcriptStore: dir + "/t"}, "-resume-workstream"},
		{"unsafe workstream", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "../ws"}, "want letters"},
		{"unsafe worker", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws", resumeWorker: "a/b"}, "want letters"},
		{"unknown harness", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws", resumeHarness: "magic"}, "want acp_session_load or canonical_handoff_replay"},
		{"traversing snapshot ref", brokerFlags{transcriptStore: dir + "/t", snapshotStore: dir + "/s", resumeWorkstream: "ws", resumeSession: "s", resumeSnapshot: "ws/../../etc"}, "want WORKSTREAM/SESSION/SNAPSHOT"},
		{"half an mTLS pair", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws", resumeClientCert: dir + "/c.pem"}, "go together"},
		{"bad resume CA", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws", resumeCA: badPEM}, "-resume-ca"},
		{"missing resume client cert", brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws", resumeClientCert: filepath.Join(dir, "missing.pem"), resumeClientKey: badPEM}, "-resume-client-cert/-resume-client-key"},
		{"snapshots need a session", brokerFlags{snapshotStore: dir + "/s", resumeWorkstream: "ws"}, "-resume-session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := resumeFromFlags(tc.flags, "/w"); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("resumeFromFlags = %v, want an error mentioning %q", err, tc.wantErr)
			}
		})
	}

	// The accepted configuration fills in what it can.
	cfg, err := resumeFromFlags(brokerFlags{
		transcriptStore: base.transcriptStore, snapshotStore: base.snapshotStore, resumeWorkstream: "ws-1",
		resumeSession: "sess-1", resumeWorker: "worker-b", resumeHarness: "acp_session_load", resumeTokenFile: token,
	}, "/w")
	if err != nil {
		t.Fatalf("resumeFromFlags = %v", err)
	}
	if cfg.sessionID != "sess-1" || cfg.workerID != "worker-b" || cfg.harness != resume.ModeSessionLoad ||
		cfg.token.Expose() != "store-token" || cfg.transcripts.kind != storeFile || cfg.snapshots.kind != storeFile {
		t.Fatalf("configuration = %+v", cfg)
	}
	// A transcript store alone needs no session ID.
	cfg, err = resumeFromFlags(brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws"}, "/w")
	if err != nil || cfg.sessionID != DefaultResumeSessionID || cfg.harness != DefaultResumeHarness {
		t.Fatalf("transcript-only configuration = %+v, err %v", cfg, err)
	}

	// The host name is the default worker ID.
	home, _ := os.Hostname()
	cfg, err = resumeFromFlags(brokerFlags{transcriptStore: dir + "/t", resumeWorkstream: "ws"}, "/w")
	if err != nil || (safeResumeValue.MatchString(home) && cfg.workerID != home) || !safeResumeValue.MatchString(cfg.workerID) {
		t.Fatalf("default worker = %+v (host %q), err %v", cfg, home, err)
	}
}

// centralHTTPStore serves the transcript and snapshot APIs of one shared
// store, behind the bearer token both clients present.
type centralHTTPStore struct {
	token       string
	mu          sync.Mutex
	transcripts *transcript.FileStore
	snapshots   *resume.FileSnapshotStore
}

func (c *centralHTTPStore) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+c.token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/snapshots") {
			c.serveSnapshot(w, r)
			return
		}
		c.serveTranscript(w, r)
	})
}

func (c *centralHTTPStore) serveSnapshot(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/snapshots":
		if err := r.ParseMultipartForm(64 << 20); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var snap resume.Snapshot
		meta, _, err := r.FormFile("metadata")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		raw, _ := io.ReadAll(meta)
		if err := json.Unmarshal(raw, &snap); err != nil {
			http.Error(w, "metadata: "+err.Error(), http.StatusBadRequest)
			return
		}
		read := func(name string) []byte {
			f, _, err := r.FormFile(name)
			if err != nil {
				return nil
			}
			defer f.Close() //nolint:errcheck // test fixture
			data, _ := io.ReadAll(f)
			return data
		}
		c.mu.Lock()
		ref, err := c.snapshots.Put(r.Context(), snap, read("bundle"), read("dirty"))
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

func (c *centralHTTPStore) serveTranscript(w http.ResponseWriter, r *http.Request) {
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

// startCentral starts the shared store and returns its URL.
func startCentral(t *testing.T) (url string, store *centralHTTPStore, closeFn func()) {
	t.Helper()
	transcripts, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store = &centralHTTPStore{token: "central-token", transcripts: transcripts, snapshots: snapshots}
	srv := httptest.NewServer(store.handler())
	return srv.URL, store, srv.Close
}

func writeTokenFile(t *testing.T, dir, token string) string {
	t.Helper()
	path := filepath.Join(dir, "resume-token")
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOpenResumption_WorkerAStoresWorkerBRestoresViaSessionLoad(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	url, central, closeFn := startCentral(t)
	defer closeFn()
	tokenFile := writeTokenFile(t, t.TempDir(), central.token)

	workA := initResumeRepo(t)
	cfgA, err := resumeFromFlags(brokerFlags{
		transcriptStore: url, snapshotStore: url, resumeWorkstream: "ws-move", resumeSession: "sess-1",
		resumeWorker: "worker-a", resumeHarness: "acp_session_load", resumeTokenFile: tokenFile,
	}, workA)
	if err != nil {
		t.Fatal(err)
	}
	a, err := openResumption(ctx, cfgA, nil, discardLogger())
	if err != nil {
		t.Fatalf("open on worker-a: %v", err)
	}
	if a.journal == nil || a.restore != nil {
		t.Fatalf("worker-a opened %+v, want a journal and no restore", a)
	}
	makeEdits(t, workA)
	// A final checkpoint stands in for the interrupted turn.
	a.close(true)

	sess, err := central.transcripts.Load(ctx, "ws-move", "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.Metadata.WorkspaceSnapshotRef == "" || sess.Metadata.LastWorkerID != "worker-a" || !sess.Metadata.SupportsSessionLoad {
		t.Fatalf("worker-a metadata = %+v", sess.Metadata)
	}
	ref := sess.Metadata.WorkspaceSnapshotRef
	if !strings.HasPrefix(ref, "ws-move/sess-1/") {
		t.Fatalf("snapshot ref = %q", ref)
	}

	// Worker B has none of worker A's disk.
	if err := os.RemoveAll(workA); err != nil {
		t.Fatal(err)
	}
	workB := filepath.Join(t.TempDir(), "worker-b-work")
	cfgB, err := resumeFromFlags(brokerFlags{
		transcriptStore: url, snapshotStore: url, resumeWorkstream: "ws-move", resumeSession: "sess-1",
		resumeWorker: "worker-b", resumeHarness: "acp_session_load", resumeTokenFile: tokenFile, resumeSnapshot: ref,
	}, workB)
	if err != nil {
		t.Fatal(err)
	}
	b, err := openResumption(ctx, cfgB, nil, discardLogger())
	if err != nil {
		t.Fatalf("open on worker-b: %v", err)
	}
	if b.restore == nil || b.restore.Mode != resume.ModeSessionLoad || b.journal == nil {
		t.Fatalf("worker-b opened %+v", b)
	}
	if b.harness.handoffPrompt() != "" {
		t.Fatalf("a session/load resume carries a handoff prompt: %q", b.harness.handoffPrompt())
	}
	if got := readResumeFile(t, workB); got != "committed step 1\nwip edit from worker A\n" {
		t.Fatalf("worker-b workspace = %q, want worker A's committed and uncommitted work", got)
	}
	b.close(false)

	after, err := central.transcripts.Load(ctx, "ws-move", "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if after.Metadata.LastWorkerID != "worker-b" {
		t.Fatalf("LastWorkerID after the handoff = %q, want worker-b", after.Metadata.LastWorkerID)
	}
}

func TestOpenResumption_WorkerBReplaysTheCanonicalHandoff(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	url, central, closeFn := startCentral(t)
	defer closeFn()
	tokenFile := writeTokenFile(t, t.TempDir(), central.token)

	workA := initResumeRepo(t)
	cfgA, err := resumeFromFlags(brokerFlags{
		transcriptStore: url, snapshotStore: url, resumeWorkstream: "ws-replay", resumeSession: "sess-2",
		resumeWorker: "worker-a", resumeHarness: "canonical_handoff_replay", resumeTokenFile: tokenFile,
	}, workA)
	if err != nil {
		t.Fatal(err)
	}
	a, err := openResumption(ctx, cfgA, nil, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if err := central.transcripts.Append(ctx, "ws-replay", "sess-2",
		transcript.Event{Kind: transcript.KindDecision, WorkerID: "worker-a", Summary: "Keep the stdlib only"}); err != nil {
		t.Fatal(err)
	}
	makeEdits(t, workA)
	a.close(true)
	sess, err := central.transcripts.Load(ctx, "ws-replay", "sess-2")
	if err != nil {
		t.Fatal(err)
	}
	if sess.Metadata.SupportsSessionLoad {
		t.Fatalf("a replay harness recorded supports_session_load: %+v", sess.Metadata)
	}
	_ = os.RemoveAll(workA)

	workB := filepath.Join(t.TempDir(), "worker-b-replay")
	cfgB, err := resumeFromFlags(brokerFlags{
		transcriptStore: url, snapshotStore: url, resumeWorkstream: "ws-replay", resumeSession: "sess-2",
		resumeWorker: "worker-b", resumeHarness: "canonical_handoff_replay", resumeTokenFile: tokenFile,
		resumeSnapshot: sess.Metadata.WorkspaceSnapshotRef,
	}, workB)
	if err != nil {
		t.Fatal(err)
	}
	b, err := openResumption(ctx, cfgB, nil, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	if b.restore == nil || b.restore.Mode != resume.ModeHandoffReplay {
		t.Fatalf("worker-b restore = %+v, want a canonical handoff replay", b.restore)
	}
	handoff := b.harness.handoffPrompt()
	for _, want := range []string{
		"workstream.id: ws-replay", "session.id: sess-2", "previous_worker: worker-a",
		"Keep the stdlib only", "M feature.txt",
	} {
		if !strings.Contains(handoff, want) {
			t.Errorf("handoff prompt missing %q:\n%s", want, handoff)
		}
	}
	if got := readResumeFile(t, workB); got != "committed step 1\nwip edit from worker A\n" {
		t.Fatalf("worker-b workspace = %q", got)
	}
	b.close(false)
}

// initResumeRepo is worker A's workspace: one commit, then a branch with
// committed work and an uncommitted edit.
func initResumeRepo(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(shortTempDir(t), "worker-a")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test Agent"},
		{"config", "user.email", "agent@example.com"},
	} {
		runResumeGit(t, dir, args...)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runResumeGit(t, dir, "add", "README.md")
	runResumeGit(t, dir, "commit", "-m", "init")
	runResumeGit(t, dir, "checkout", "-b", "feat/cross-host")
	return dir
}

// makeEdits is worker A's committed and uncommitted work at the moment it
// is interrupted.
func makeEdits(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "feature.txt"), []byte("committed step 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runResumeGit(t, dir, "add", "feature.txt")
	runResumeGit(t, dir, "commit", "-m", "feat: step 1")
	if err := os.WriteFile(filepath.Join(dir, "feature.txt"), []byte("committed step 1\nwip edit from worker A\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// runResumeGit runs git in dir, failing the test on error.
func runResumeGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

// readResumeFile reads the feature file of a restored workspace.
func readResumeFile(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "feature.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// discardLogger logs nothing.
func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// TestResumeDocsMentionTheFlags keeps the flags and the guide together.
func TestResumeDocsMentionTheFlags(t *testing.T) {
	guide, err := os.ReadFile(filepath.Join("..", "..", "docs", "guide.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, flagName := range []string{
		"-transcript-store", "-snapshot-store", "-resume-workstream", "-resume-session",
		"-resume-worker", "-resume-harness", "-resume-snapshot", "-resume-token-file",
	} {
		if !strings.Contains(string(guide), flagName) {
			t.Errorf("docs/guide.md does not document %s", flagName)
		}
	}
}
