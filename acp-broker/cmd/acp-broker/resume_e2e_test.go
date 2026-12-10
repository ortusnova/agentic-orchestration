package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

// resumedAgent starts a broker process running the replay agent with flags,
// in work, logging under dir.
func resumedAgent(t *testing.T, dir, work string, flags []string) *brokerProcess {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(dir, "agent-input")
	args := append(flags, "--", exe, "fake-agent-replay", record)
	cmd := exec.Command(exe, args...)
	cmd.Env = append(os.Environ(), "ACP_BROKER_TEST_ROLE=broker", "XDG_RUNTIME_DIR="+dir, "SORTIE_SESSION_PURPOSE=work")
	cmd.Dir = work
	setProcessGroup(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		killProcessGroup(cmd)
		_ = cmd.Wait()
	})
	return &brokerProcess{cmd: cmd, stdin: stdin, stdout: bufio.NewReader(stdout), record: record}
}

// nextMessage returns the next JSON message the broker wrote to the driver.
func (p *brokerProcess) nextMessage(t *testing.T) map[string]any {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		line, err := p.stdout.ReadString('\n')
		if err != nil {
			t.Fatalf("driver read: %v", err)
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			return m
		}
	}
	t.Fatal("the broker sent the driver nothing")
	return nil
}

// openSession runs initialize and session/new through the broker.
func (p *brokerProcess) openSession(t *testing.T) {
	t.Helper()
	p.sendLine(t, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}`)
	if m := p.nextMessage(t); m["id"] != float64(1) {
		t.Fatalf("initialize answer = %v", m)
	}
	p.sendLine(t, `{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w"}}`)
	if m := p.nextMessage(t); m["id"] != float64(2) {
		t.Fatalf("session/new answer = %v", m)
	}
}

// prompt sends one prompt and returns the text of every agent message the
// driver saw before the answer.
func (p *brokerProcess) prompt(t *testing.T, id int, text string) []string {
	t.Helper()
	params, _ := json.Marshal(map[string]any{"sessionId": "sess-fake", "prompt": []map[string]string{{"type": "text", "text": text}}})
	p.sendLine(t, `{"jsonrpc":"2.0","id":`+strconv.Itoa(id)+`,"method":"session/prompt","params":`+string(params)+`}`)
	var chunks []string
	for {
		m := p.nextMessage(t)
		if m["method"] == "session/update" {
			raw, _ := json.Marshal(m["params"])
			var update struct {
				Update struct {
					Content struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"update"`
			}
			if json.Unmarshal(raw, &update) == nil {
				chunks = append(chunks, update.Update.Content.Text)
			}
			continue
		}
		if m["id"] == float64(id) {
			return chunks
		}
	}
}

// terminate sends SIGTERM, as a worker losing its run would, and waits for
// the broker to exit.
func (p *brokerProcess) terminate(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	p.exitCode(t)
}

// waitTranscript waits until the central transcript matches.
func waitTranscript(t *testing.T, store transcript.Store, match func(transcript.Session) bool) transcript.Session {
	t.Helper()
	var last transcript.Session
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := store.Load(t.Context(), "ws-e2e", "sess-e2e")
		if err == nil {
			last = got
			if match(got) {
				return got
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("central transcript never matched: %+v", last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestResume_TwoWorkersHandOffThroughTheCentralStore runs the story through
// the broker binary: worker A records its canonical transcript and workspace
// checkpoint, a SIGTERM checkpoints its last edits, and worker B restores
// both into a fresh checkout and replays the handoff as its first prompt.
func TestResume_TwoWorkersHandOffThroughTheCentralStore(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses Unix sockets, signals, and process groups")
	}
	url, central, closeFn := startCentral(t)
	defer closeFn()
	tokenFile := writeTokenFile(t, shortTempDir(t), "central-token")
	storeFlags := []string{
		"-transcript-store", url, "-snapshot-store", url, "-resume-token-file", tokenFile,
		"-resume-workstream", "ws-e2e", "-resume-session", "sess-e2e",
	}

	workA := initResumeRepo(t)
	flagsA := append([]string{"-resume-worker", "worker-a", "-resume-harness", "canonical_handoff_replay"}, storeFlags...)
	pA := resumedAgent(t, shortTempDir(t), workA, flagsA)
	pA.openSession(t)
	echo := pA.prompt(t, 3, "work on feature.txt")
	if len(echo) != 1 || echo[0] != "work on feature.txt" {
		t.Fatalf("worker-a turn echoed %q", echo)
	}
	// Worker A's work up to its interruption: a commit and an uncommitted
	// edit, checkpointed by the SIGTERM handler.
	sess := waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		for _, ev := range s.Events {
			if ev.Kind == transcript.KindStop {
				return true
			}
		}
		return false
	})
	if sess.Metadata.LastWorkerID != "worker-a" || sess.Metadata.SupportsSessionLoad {
		t.Fatalf("worker-a metadata = %+v", sess.Metadata)
	}
	makeEdits(t, workA)
	pA.terminate(t)
	sess = waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		return s.Metadata.WorkspaceSnapshotRef != "" &&
			s.Events[len(s.Events)-1].Kind == transcript.KindCheckpointInterrupted
	})
	ref := sess.Metadata.WorkspaceSnapshotRef
	// The snapshot holds worker A's uncommitted edit.
	current, _, dirty, err := central.snapshots.Get(t.Context(), ref)
	if err != nil || current.WorkerID != "worker-a" || !strings.Contains(string(dirty), "wip edit from worker A") {
		t.Fatalf("worker-a checkpoint %+v: dirty %q, err %v", current, dirty, err)
	}

	// Worker B has none of worker A's disk, and restores from the store.
	if err := os.RemoveAll(workA); err != nil {
		t.Fatal(err)
	}
	workB := filepath.Join(shortTempDir(t), "sandbox")
	if err := os.MkdirAll(workB, 0o700); err != nil {
		t.Fatal(err)
	}
	flagsB := append([]string{"-resume-worker", "worker-b", "-resume-harness", "canonical_handoff_replay", "-resume-snapshot", ref}, storeFlags...)
	pB := resumedAgent(t, shortTempDir(t), workB, flagsB)
	waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		return s.Metadata.LastWorkerID == "worker-b" && len(s.Events) > 0
	})
	if got := readResumeFile(t, workB); got != "committed step 1\nwip edit from worker A\n" {
		t.Fatalf("worker-b workspace = %q, want worker A's edits", got)
	}
	pB.openSession(t)
	echo = pB.prompt(t, 4, "continue where worker A stopped")
	if len(echo) != 1 || !strings.HasPrefix(echo[0], "# Cross-Machine Session Handoff") {
		t.Fatalf("worker-b first prompt = %q, want the canonical handoff", echo)
	}
	for _, want := range []string{"workstream.id: ws-e2e", "previous_worker: worker-a", "work on feature.txt"} {
		if !strings.Contains(echo[0], want) {
			t.Errorf("handoff prompt missing %q:\n%s", want, echo[0])
		}
	}
	_ = pB.stdin.Close()
	waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		return s.Metadata.LastWorkerID == "worker-b"
	})
	_ = pB.exitCode(t)

	// The central transcript holds both workers' history.
	final, err := central.transcripts.Load(t.Context(), "ws-e2e", "sess-e2e")
	if err != nil {
		t.Fatal(err)
	}
	var sawA, sawB bool
	for _, ev := range final.Events {
		sawA = sawA || ev.WorkerID == "worker-a"
		sawB = sawB || ev.WorkerID == "worker-b"
	}
	if !sawA || !sawB {
		t.Fatalf("the transcript lacks one worker's events: %v", eventsOf(final))
	}
	// The resume left the broker's other plumbing alone: a real snapshot
	// store ref is three safe segments and the metadata names it.
	if parts := strings.Split(final.Metadata.WorkspaceSnapshotRef, "/"); len(parts) != 3 {
		t.Fatalf("metadata snapshot ref = %q", final.Metadata.WorkspaceSnapshotRef)
	}
}

// TestResume_WithoutTheFlagsRelaysAsBefore leaves the default broker free of
// resumption: no store is named, so nothing is written anywhere and the
// agent's answers reach the driver unchanged.
func TestResume_WithoutTheFlagsRelaysAsBefore(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses Unix sockets")
	}
	dir := shortTempDir(t)
	p := resumedAgent(t, dir, dir, nil)
	p.openSession(t)
	echo := p.prompt(t, 3, "plain relay")
	if len(echo) != 1 || echo[0] != "plain relay" {
		t.Fatalf("default broker echoed %q", echo)
	}
	_ = p.stdin.Close()
	p.exitCode(t)
	// No transcript, snapshot, or other store file appeared near the run:
	// only the run's own registry, socket, log, and agent record.
	for _, pattern := range []string{"v1", "snapshots", "transcripts", "*.ndjson", "meta.json"} {
		if found, _ := filepath.Glob(filepath.Join(dir, pattern)); len(found) != 0 {
			t.Errorf("a default broker left %v", found)
		}
	}
}

func eventsOf(s transcript.Session) []string {
	out := make([]string, len(s.Events))
	for i, ev := range s.Events {
		out[i] = fmt.Sprintf("%s@%s", ev.Kind, ev.WorkerID)
	}
	return out
}

// TestResume_WorkerBLoadsTheSessionUnderItsOwnID runs the story's other
// rehydration path through the broker binary: worker A checkpoints, and
// worker B restores the workspace and resumes with the agent's own
// session/load, whose session ID survives onto the new host.
func TestResume_WorkerBLoadsTheSessionUnderItsOwnID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses Unix sockets, signals, and process groups")
	}
	url, central, closeFn := startCentral(t)
	defer closeFn()
	tokenFile := writeTokenFile(t, shortTempDir(t), "central-token")
	storeFlags := []string{
		"-transcript-store", url, "-snapshot-store", url, "-resume-token-file", tokenFile,
		"-resume-workstream", "ws-e2e", "-resume-session", "sess-e2e",
	}

	// Worker A records a turn and is interrupted.
	workA := initResumeRepo(t)
	pA := resumedAgent(t, shortTempDir(t), workA, append([]string{
		"-resume-worker", "worker-a", "-resume-harness", "acp_session_load",
	}, storeFlags...))
	pA.openSession(t)
	if echo := pA.prompt(t, 3, "work on feature.txt"); len(echo) != 1 || echo[0] != "work on feature.txt" {
		t.Fatalf("worker-a turn echoed %q", echo)
	}
	waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		for _, ev := range s.Events {
			if ev.Kind == transcript.KindStop {
				return true
			}
		}
		return false
	})
	makeEdits(t, workA)
	pA.terminate(t)
	sess := waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		seenStop, ref := false, ""
		for _, ev := range s.Events {
			if ev.Kind == transcript.KindStop {
				seenStop = true
			}
			if ev.Kind == transcript.KindCheckpointInterrupted {
				if i := strings.Index(ev.Summary, crossHostResumeRefPrefix); i >= 0 {
					ref = strings.Fields(ev.Summary[i:])[0]
				}
			}
		}
		return seenStop && ref != "" && s.Metadata.WorkspaceSnapshotRef == ref
	})
	ref := sess.Metadata.WorkspaceSnapshotRef

	// Worker B has none of worker A's disk: it starts in the empty directory
	// the restore fills.
	if err := os.RemoveAll(workA); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(shortTempDir(t), "worker-b")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	pB := resumedAgent(t, shortTempDir(t), parent, append([]string{
		"-resume-worker", "worker-b",
		"-resume-harness", "acp_session_load",
		"-resume-snapshot", ref,
	}, storeFlags...))
	waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		for _, ev := range s.Events {
			if strings.Contains(ev.Summary, "rehydrated from worker-a onto worker-b") {
				return true
			}
		}
		return false
	})
	if got := readResumeFile(t, parent); got != "committed step 1\nwip edit from worker A\n" {
		t.Fatalf("worker-b workspace = %q, want worker A's edits", got)
	}
	pB.openSession(t)
	// The agent loads the session under its own ID, so the driver's prompt
	// arrives unchanged: no handoff context is replayed.
	if echo := pB.prompt(t, 4, "continue where worker A stopped"); len(echo) != 1 || echo[0] != "continue where worker A stopped" {
		t.Fatalf("worker-b first prompt echoed %q, want the driver's text alone", echo)
	}
	_ = pB.stdin.Close()
	waitTranscript(t, central.transcripts, func(s transcript.Session) bool {
		for _, ev := range s.Events {
			if ev.Kind == transcript.KindPrompt && ev.WorkerID == "worker-b" {
				return true
			}
		}
		return false
	})
	_ = pB.exitCode(t)
}
