package broker

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

func TestJournalDropsTheOldestEventWhenItsQueueIsFull(t *testing.T) {
	store := newFileStore(t)
	j := NewJournalOffline(JournalConfig{
		Transcripts: store, WorkstreamID: "w", SessionID: "s", Locator: t.TempDir(),
		Events: 1, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	})
	defer j.Close(context.Background(), false)
	j.record(transcript.Event{Kind: transcript.KindPrompt, Summary: "first"})
	j.record(transcript.Event{Kind: transcript.KindStop, Summary: "second"})
	j.Close(context.Background(), false)
	got, err := store.Load(context.Background(), "w", "s")
	if err != nil {
		t.Fatal(err)
	}
	var summaries []string
	for _, ev := range got.Events {
		summaries = append(summaries, ev.Summary)
	}
	if strings.Join(summaries, ",") != "second" {
		t.Fatalf("events = %v, want the newest event alone", summaries)
	}
}

func TestJournalRetriesAFailedWrite(t *testing.T) {
	store := newFileStore(t)
	j := NewJournalOffline(JournalConfig{
		Transcripts: &flaky{t: t, Store: store}, WorkstreamID: "w", SessionID: "s", Locator: t.TempDir(),
		Retries: 2,
	})
	j.record(transcript.Event{Kind: transcript.KindPrompt, Summary: "after a retry"})
	j.Close(context.Background(), false)
	if err := j.Broken(); err != nil {
		t.Fatalf("journal broke after a retry: %v", err)
	}
	got, err := store.Load(context.Background(), "w", "s")
	if err != nil || len(got.Events) != 1 {
		t.Fatalf("events = %+v, err %v", got.Events, err)
	}
}

// newFileStore is a FileStore in a test's temporary directory.
func newFileStore(t *testing.T) *transcript.FileStore {
	t.Helper()
	store, err := transcript.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store
}
