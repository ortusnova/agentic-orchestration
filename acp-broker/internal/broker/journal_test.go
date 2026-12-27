package broker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/resume"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

const (
	testWorkstream = "ws-journal"
	testSession    = "sess-journal"
	testWorker     = "worker-a"
)

// testJournal returns a journal for a broker test, recording into its own
// stores.
func testJournal(t *testing.T) (*broker.Journal, transcript.Store) {
	t.Helper()
	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, WorkstreamID: testWorkstream, SessionID: testSession,
		WorkerID: testWorker, Locator: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return journal, store
}

// waitFor polls cond for up to two seconds.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the condition")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// loaded waits until the transcript holds at least n events.
func loaded(t *testing.T, store transcript.Store, n int) transcript.Session {
	t.Helper()
	var last transcript.Session
	waitFor(t, func() bool {
		s, err := store.Load(t.Context(), testWorkstream, testSession)
		if err != nil {
			return false
		}
		last = s
		return len(s.Events) >= n
	})
	return last
}

// kinds lists the kinds of a transcript's events.
func kinds(s transcript.Session) []string {
	out := make([]string, len(s.Events))
	for i, ev := range s.Events {
		out[i] = ev.Kind
	}
	return out
}

// initGitRepo is a workspace with one commit and one uncommitted edit.
func initGitRepo(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "workspace")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.name", "Test Agent"},
		{"config", "user.email", "agent@example.com"},
	} {
		if err := gitIn(t, dir, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := gitIn(t, dir, "add", "README.md"); err != nil {
		t.Fatal(err)
	}
	if err := gitIn(t, dir, "commit", "-m", "init"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("initial\nwip\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func gitIn(t *testing.T, dir string, args ...string) error {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("git %v: %w: %s", args, err, out)
	}
	return nil
}

// wipPatch is the workspace's uncommitted diff, as a checkpoint records it:
// the bytes of git's patch, without the trailing newline a shell strips.
func wipPatch(t *testing.T, dir string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", "diff", "--binary", "HEAD")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

func TestJournal_StreamsCanonicalEventsFromTheLoop(t *testing.T) {
	t.Parallel()

	journal, store := testJournal(t)
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)

	startDriverTurn(t, s, 2)
	s.agent.send(toolUpdate("tool_call", "call-1", map[string]any{"title": "Run tests", "status": "pending"}))
	s.agent.send(toolUpdate("tool_call_update", "call-1", map[string]any{"status": "completed"}))
	s.agent.send(agentText("All tests pass"))
	s.agent.send(endTurn(2))
	s.driver.next()

	got := loaded(t, store, 4)
	// The driver's prompt carries no text blocks; it is still recorded.
	if got.Metadata.WorkstreamID != testWorkstream || got.Metadata.LastWorkerID != testWorker {
		t.Fatalf("metadata = %+v", got.Metadata)
	}
	want := []string{
		transcript.KindToolCall, transcript.KindToolResult,
		transcript.KindAssistant, transcript.KindStop,
	}
	if strings.Join(kinds(got), ",") != strings.Join(want, ",") {
		t.Fatalf("events = %v, want %v", kinds(got), want)
	}
	if !strings.Contains(got.Events[0].Summary, "Run tests") {
		t.Fatalf("tool call lost its title: %q", got.Events[0].Summary)
	}
	var result struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(got.Events[1].Payload, &result) != nil || result.Status != "completed" {
		t.Fatalf("tool result = %q %s, want its completed status", got.Events[1].Summary, got.Events[1].Payload)
	}
	if !strings.Contains(got.Events[2].Summary, "All tests pass") {
		t.Fatalf("assistant event lost its text: %q", got.Events[2].Summary)
	}
	if !strings.Contains(got.Events[3].Summary, "end_turn") {
		t.Fatalf("stop event lost its reason: %q", got.Events[3].Summary)
	}
	for _, ev := range got.Events {
		if ev.WorkerID != testWorker {
			t.Fatalf("event %d carries worker %q, want %q", ev.Seq, ev.WorkerID, testWorker)
		}
	}

	// A human prompt is recorded with its text, before its turn's stop.
	s.b.Do(broker.Command{Op: "interrupt"})
	s.b.Do(broker.Command{Op: "prompt", Text: "also update the docs"})
	human := s.agent.nextWhere(isMethod("session/prompt"))
	s.agent.send(endTurn(human["id"]))
	s.b.Do(broker.Command{Op: "handback"})
	got = loaded(t, store, 6)
	if got.Events[4].Kind != transcript.KindPrompt || got.Events[4].Summary != "also update the docs" || got.Events[5].Kind != transcript.KindStop {
		t.Fatalf("human turn events = %v %q %q", kinds(got)[4:], got.Events[4].Summary, got.Events[5].Summary)
	}
}

func TestJournal_RecordsSessionMetadataAsTheAgentReports(t *testing.T) {
	t.Parallel()

	journal, store := testJournal(t)
	t.Cleanup(func() { journal.Close(context.Background(), false) })
	driverInR, driverInW := io.Pipe()
	driverOutR, driverOutW := io.Pipe()
	agentInR, agentInW := io.Pipe()
	agentOutR, agentOutW := io.Pipe()
	b := broker.New(broker.Config{
		DriverIn: driverInR, DriverOut: driverOutW, AgentIn: agentInW, AgentOut: agentOutR,
		Journal: journal, ReplayPrompt: "HANDOFF",
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = b.Run(ctx) }()
	driver := newEndpoint(t, driverOutR, driverInW)
	agent := newEndpoint(t, agentInR, agentOutW)

	driver.send(map[string]any{"jsonrpc": "2.0", "id": 100, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	agent.nextWhere(isMethod("initialize"))
	agent.send(map[string]any{"jsonrpc": "2.0", "id": 100, "result": map[string]any{"agentInfo": map[string]any{"name": "opencode", "version": "9.9"}}})
	driver.next()
	driver.send(map[string]any{"jsonrpc": "2.0", "id": 101, "method": "session/load", "params": map[string]any{"sessionId": "sess-journal", "cwd": "/w"}})
	agent.nextWhere(isMethod("session/load"))
	agent.send(map[string]any{"jsonrpc": "2.0", "id": 101, "result": map[string]any{"sessionId": "sess-journal"}})
	driver.next()
	driver.send(map[string]any{"jsonrpc": "2.0", "id": 102, "method": "session/prompt", "params": map[string]any{"sessionId": "sess-journal"}})
	agent.nextWhere(isMethod("session/prompt"))
	agent.send(map[string]any{"jsonrpc": "2.0", "id": 102, "result": map[string]any{"stopReason": "end_turn"}})
	driver.next()

	var meta transcript.Metadata
	waitFor(t, func() bool {
		got, err := store.Load(context.Background(), testWorkstream, testSession)
		meta = got.Metadata
		return err == nil && meta.Harness == "opencode 9.9"
	})
	if !meta.SupportsSessionLoad || meta.LastWorkerID != testWorker || meta.SessionID != testSession || meta.WorkstreamID != testWorkstream {
		t.Fatalf("metadata = %+v", meta)
	}
}

func TestJournal_CheckpointsAtTurnBoundaries(t *testing.T) {
	t.Parallel()

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	repo := initGitRepo(t)
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, Snapshots: snapshots,
		WorkstreamID: testWorkstream, SessionID: testSession, WorkerID: testWorker, Locator: repo,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)

	startDriverTurn(t, s, 2)
	s.agent.send(endTurn(2))
	s.driver.next()

	var meta transcript.Metadata
	waitFor(t, func() bool {
		got, err := store.Load(context.Background(), testWorkstream, testSession)
		meta = got.Metadata
		return err == nil && meta.WorkspaceSnapshotRef != ""
	})
	if meta.WorkspaceHeadSHA == "" || meta.LastWorkerID != testWorker {
		t.Fatalf("metadata after a turn = %+v", meta)
	}
	stored, bundle, dirty, err := snapshots.Get(t.Context(), meta.WorkspaceSnapshotRef)
	if err != nil || len(bundle) == 0 || string(dirty) != wipPatch(t, repo) || stored.Branch != "main" || stored.WorkerID != testWorker {
		t.Fatalf("stored snapshot %+v: bundle %d bytes, dirty %q, err %v", stored, len(bundle), dirty, err)
	}
	// A checkpoint event names the ref the metadata points at.
	found := false
	waitFor(t, func() bool {
		got, err := store.Load(context.Background(), testWorkstream, testSession)
		if err != nil {
			return false
		}
		for _, ev := range got.Events {
			if ev.Kind == transcript.KindCheckpoint && strings.Contains(ev.Summary, meta.WorkspaceSnapshotRef) {
				found = true
			}
		}
		return found
	})
}

func TestJournal_CloseCheckpointsAGracefulInterrupt(t *testing.T) {
	t.Parallel()

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, Snapshots: snapshots,
		WorkstreamID: "ws-int", SessionID: "sess-int", WorkerID: testWorker, Locator: initGitRepo(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	journal.Close(context.Background(), true)

	got, err := store.Load(t.Context(), "ws-int", "sess-int")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Events) == 0 || got.Events[len(got.Events)-1].Kind != transcript.KindCheckpointInterrupted {
		t.Fatalf("events = %v, want a final %s event", kinds(got), transcript.KindCheckpointInterrupted)
	}
	if got.Metadata.WorkspaceSnapshotRef == "" {
		t.Fatalf("metadata after the interrupt = %+v", got.Metadata)
	}
	if _, _, dirty, err := snapshots.Get(t.Context(), got.Metadata.WorkspaceSnapshotRef); err != nil || len(dirty) == 0 {
		t.Fatalf("interrupt checkpoint: dirty %q, err %v", dirty, err)
	}
}

func TestJournal_CloseWithoutAnInterruptWritesNoInterruptCheckpoint(t *testing.T) {
	t.Parallel()

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, Snapshots: snapshots,
		WorkstreamID: "ws-fin", SessionID: "sess-fin", WorkerID: testWorker, Locator: initGitRepo(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	journal.Close(context.Background(), false)
	got, err := store.Load(t.Context(), "ws-fin", "sess-fin")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Events) != 0 || got.Metadata.WorkspaceSnapshotRef != "" {
		t.Fatalf("a finished session took a checkpoint: %v %+v", kinds(got), got.Metadata)
	}
}

func TestJournal_OutsideGitRecordsTheSessionWithoutCheckpoints(t *testing.T) {
	t.Parallel()

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, Snapshots: snapshots,
		WorkstreamID: "ws-nogit", SessionID: "sess-nogit", WorkerID: testWorker, Locator: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)
	startDriverTurn(t, s, 2)
	s.agent.send(agentText("no workspace here"))
	s.agent.send(endTurn(2))
	s.driver.next()
	waitFor(t, func() bool {
		got, err := store.Load(context.Background(), "ws-nogit", "sess-nogit")
		return err == nil && len(got.Events) >= 2
	})
	journal.Close(context.Background(), true)
	got, err := store.Load(t.Context(), "ws-nogit", "sess-nogit")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metadata.WorkspaceSnapshotRef != "" {
		t.Fatalf("a session outside Git recorded a checkpoint: %+v", got.Metadata)
	}
}

func TestJournal_RecordsADecisionTheSessionMade(t *testing.T) {
	t.Parallel()

	journal, store := testJournal(t)
	t.Cleanup(func() { journal.Close(context.Background(), false) })
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)
	startDriverTurn(t, s, 2)
	s.agent.send(permissionRequest("p1"))
	s.b.Do(broker.Command{Op: "permit", ID: "p1", Option: "allow-once"})
	s.agent.nextWhere(func(m map[string]any) bool { return m["id"] == "p1" })
	s.agent.send(endTurn(2))
	s.driver.next()

	got := loaded(t, store, 1)
	var decision *transcript.Event
	for i := range got.Events {
		if got.Events[i].Kind == transcript.KindDecision {
			decision = &got.Events[i]
		}
	}
	if decision == nil {
		t.Fatalf("events = %v, want a recorded decision", kinds(got))
	}
	if !strings.Contains(decision.Summary, "Write progress.txt") || !strings.Contains(decision.Summary, "selected") {
		t.Fatalf("decision = %q, want the tool the session decided about and its outcome", decision.Summary)
	}
	// The decision is what a cross-host handoff replays, so it reaches the
	// canonical handoff prompt.
	if handoff := transcript.RenderHandoffPrompt(got, ""); !strings.Contains(handoff, "## Prior Decisions") || !strings.Contains(handoff, "Write progress.txt") {
		t.Fatalf("the handoff prompt lost the decision:\n%s", handoff)
	}
}

func TestJournal_ReportsACancelledAnswerAsCancelled(t *testing.T) {
	t.Parallel()

	journal, store := testJournal(t)
	t.Cleanup(func() { journal.Close(context.Background(), false) })
	s := startBroker(t, broker.Config{Journal: journal})
	ve := viewerEvents{t, s.b.Attach()}
	initialize(t, s, false)
	startDriverTurn(t, s, 2)
	s.agent.send(permissionRequest("p1"))
	ve.nextWhere(eventType("permission"))
	s.b.Do(broker.Command{Op: "cancel"})
	ve.nextWhere(eventType("permission_resolved"))
	s.agent.send(endTurn(2))

	got := loaded(t, store, 1)
	var decision string
	for _, ev := range got.Events {
		if ev.Kind == transcript.KindDecision {
			decision = ev.Summary
		}
	}
	if !strings.Contains(decision, "cancelled") {
		t.Fatalf("decision = %q, want the cancelled answer reported as cancelled", decision)
	}
}

func TestJournal_RefusesAnIncompleteConfiguration(t *testing.T) {
	t.Parallel()

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]broker.JournalConfig{
		"no store":      {WorkstreamID: "w", SessionID: "s", Locator: "/w"},
		"no workstream": {Transcripts: store, SessionID: "s", Locator: "/w"},
		"no session":    {Transcripts: store, WorkstreamID: "w", Locator: "/w"},
		"no locator":    {Transcripts: store, WorkstreamID: "w", SessionID: "s"},
	} {
		if _, err := broker.NewJournal(t.Context(), cfg); err == nil {
			t.Errorf("%s: NewJournal accepted %+v", name, cfg)
		}
	}
}

func TestJournal_MasksRegisteredSecretsInEventsAndHandoffs(t *testing.T) {
	t.Parallel()

	const secretVal = "journalMaskSecret-88f9e0a1"
	redactor := secret.NewRedactor(secretVal)

	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, WorkstreamID: testWorkstream, SessionID: testSession,
		WorkerID: testWorker, Locator: t.TempDir(), Redactor: redactor,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { journal.Close(context.Background(), false) })
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)

	// Driver prompt carrying a secret, plus tool call, assistant message, and permission decision.
	s.driver.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": "s1", "prompt": []map[string]string{{"type": "text", "text": "use token " + secretVal}}},
	})
	s.agent.nextWhere(isMethod("session/prompt"))
	s.agent.send(toolUpdate("tool_call", "call-sec", map[string]any{"title": "curl -H " + secretVal, "status": "completed"}))
	s.agent.send(agentText("reply with " + secretVal))
	s.agent.send(map[string]any{
		"jsonrpc": "2.0", "id": "psec", "method": "session/request_permission",
		"params": map[string]any{
			"toolCall": map[string]any{"title": "run " + secretVal},
			"options":  []map[string]string{{"optionId": "allow-once", "name": "Allow", "kind": "allow_once"}},
		},
	})
	s.b.Do(broker.Command{Op: "permit", ID: "psec", Option: "allow-once"})
	s.agent.nextWhere(func(m map[string]any) bool { return m["id"] == "psec" })
	s.agent.send(endTurn(2))
	s.driver.next()

	got := loaded(t, store, 6)
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secretVal) {
		t.Fatalf("transcript leaked secret: %s", raw)
	}
	if !strings.Contains(string(raw), secret.Redacted) {
		t.Fatalf("transcript did not contain redaction marker: %s", raw)
	}
	handoff := transcript.RenderHandoffPrompt(got, "")
	if strings.Contains(handoff, secretVal) {
		t.Fatalf("handoff leaked secret:\n%s", handoff)
	}
}

type blockingMetaStore struct {
	transcript.Store
	block   atomic.Bool
	release chan struct{}
}

func (b *blockingMetaStore) SaveMetadata(ctx context.Context, meta transcript.Metadata) error {
	if b.block.Load() {
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.Store.SaveMetadata(ctx, meta)
}

func TestJournal_SessionOpenedDoesNotBlockBrokerAndPreservesRestoredSHA(t *testing.T) {
	t.Parallel()

	inner, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const wantSHA = "0123456789abcdef0123456789abcdef01234567"
	const wantRef = "ws-r/sess-r/snap-1"
	if err := inner.SaveMetadata(t.Context(), transcript.Metadata{
		WorkstreamID: "ws-r", SessionID: "sess-r",
		WorkspaceSnapshotRef: wantRef, WorkspaceHeadSHA: wantSHA,
	}); err != nil {
		t.Fatal(err)
	}

	store := &blockingMetaStore{Store: inner, release: make(chan struct{})}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, WorkstreamID: "ws-r", SessionID: "sess-r",
		WorkerID: "worker-b", Locator: t.TempDir(),
		Restored: wantRef, RestoredHeadSHA: wantSHA,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-store.release:
		default:
			close(store.release)
		}
		journal.Close(context.Background(), false)
	})

	got, err := inner.Load(t.Context(), "ws-r", "sess-r")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metadata.WorkspaceHeadSHA != wantSHA || got.Metadata.WorkspaceSnapshotRef != wantRef {
		t.Fatalf("NewJournal clobbered restored metadata: %+v", got.Metadata)
	}

	// Block SaveMetadata while the broker opens the session; the relay must not stall.
	store.block.Store(true)
	s := startBroker(t, broker.Config{Journal: journal})
	initialize(t, s, false)
	startDriverTurn(t, s, 2)
	s.agent.send(endTurn(2))
	s.driver.next()
	close(store.release)
}

func TestJournal_CloseHonorsContextDeadline(t *testing.T) {
	t.Parallel()

	inner, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snapshots, err := resume.NewFileSnapshotStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	store := &blockingMetaStore{Store: inner, release: release}
	journal, err := broker.NewJournal(t.Context(), broker.JournalConfig{
		Transcripts: store, Snapshots: snapshots,
		WorkstreamID: "ws-dl", SessionID: "sess-dl", WorkerID: "worker-a",
		Locator: initGitRepo(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.block.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	journal.Close(ctx, true)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Journal.Close took %v, ignored ctx deadline", elapsed)
	}
}
