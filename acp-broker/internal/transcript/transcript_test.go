package transcript

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestFileStoreRoundTripAndDeterministicHandoff(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	meta := Metadata{
		WorkstreamID:         "ws-42",
		SessionID:            "sess-001",
		Harness:              "claude-code",
		SupportsSessionLoad:  false,
		LastWorkerID:         "worker-a",
		WorkspaceSnapshotRef: "s3://snapshots/ws-42/turn-2.bundle",
		WorkspaceHeadSHA:     "deadbeef1234",
	}
	if err := store.SaveMetadata(ctx, meta); err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2026, 12, 8, 16, 30, 0, 0, time.UTC)
	events := []Event{
		{Seq: 1, Timestamp: ts, Kind: KindPrompt, WorkerID: "worker-a", Summary: "Implement Hatchet worker registration"},
		{Seq: 2, Timestamp: ts.Add(time.Second), Kind: KindDecision, WorkerID: "worker-a", Summary: "Use stdlib HTTP/2 over Pomerium downstream_mtls", Payload: json.RawMessage(`{"decision":"D2"}`)},
		{Seq: 3, Timestamp: ts.Add(2 * time.Second), Kind: KindToolResult, WorkerID: "worker-a", Summary: "go test -race passed (12/12)"},
	}
	if err := store.Append(ctx, "ws-42", "sess-001", events...); err != nil {
		t.Fatal(err)
	}

	got, err := store.Load(ctx, "ws-42", "sess-001")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metadata.WorkstreamID != "ws-42" || got.Metadata.SessionID != "sess-001" ||
		got.Metadata.EventCount != 3 || got.Metadata.LastSeq != 3 || got.Metadata.WorkspaceHeadSHA != "deadbeef1234" {
		t.Fatalf("unexpected metadata round-trip: %+v", got.Metadata)
	}
	if len(got.Events) != 3 || got.Events[1].Kind != KindDecision || string(got.Events[1].Payload) != `{"decision":"D2"}` {
		t.Fatalf("unexpected events round-trip: %+v", got.Events)
	}

	// Verify NDJSON encode/decode parity.
	var buf bytes.Buffer
	if err := EncodeNDJSON(&buf, got.Events); err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeNDJSON(&buf)
	if err != nil || len(decoded) != 3 || decoded[2].Summary != events[2].Summary {
		t.Fatalf("NDJSON round-trip mismatch: decoded=%+v err=%v", decoded, err)
	}

	// Verify digest determinism.
	d1, err := got.Digest()
	if err != nil {
		t.Fatal(err)
	}
	d2, err := got.Digest()
	if err != nil || d1 == "" || d1 != d2 {
		t.Fatalf("digest not deterministic: %q vs %q (err=%v)", d1, d2, err)
	}

	// Verify handoff prompt includes workstream, decisions, timeline, and diff.
	handoff := RenderHandoffPrompt(got, "M worker-daemon/internal/hatchet/hatchet.go")
	for _, want := range []string{
		"workstream.id: ws-42",
		"session.id: sess-001",
		"previous_worker: worker-a",
		"Use stdlib HTTP/2 over Pomerium downstream_mtls",
		"go test -race passed (12/12)",
		"M worker-daemon/internal/hatchet/hatchet.go",
	} {
		if !strings.Contains(handoff, want) {
			t.Errorf("handoff prompt missing %q:\n%s", want, handoff)
		}
	}

	// Verify ListByWorkstream and missing lookup.
	listed, err := store.ListByWorkstream(ctx, "ws-42")
	if err != nil || len(listed) != 1 || listed[0].SessionID != "sess-001" {
		t.Fatalf("ListByWorkstream = %+v, err=%v", listed, err)
	}
	if _, err := store.Load(ctx, "ws-42", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing session should return ErrNotFound, got %v", err)
	}

	// Reject path traversal IDs.
	if err := store.SaveMetadata(ctx, Metadata{WorkstreamID: "../escape", SessionID: "s1"}); err == nil {
		t.Fatalf("path traversal workstream_id must be rejected")
	}
}

func TestHTTPStoreRoundTrip(t *testing.T) {
	backing, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const tok = "central-store-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+tok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		// /v1/workstreams/{ws}/sessions[/{sid}[/metadata|/events]]
		if len(parts) < 4 || parts[0] != "v1" || parts[1] != "workstreams" || parts[3] != "sessions" {
			http.NotFound(w, r)
			return
		}
		wsID := parts[2]
		if len(parts) == 4 && r.Method == http.MethodGet {
			list, err := backing.ListByWorkstream(r.Context(), wsID)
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
			var meta Metadata
			if err := json.NewDecoder(r.Body).Decode(&meta); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := backing.SaveMetadata(r.Context(), meta); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case len(parts) == 6 && parts[5] == "events" && r.Method == http.MethodPost:
			var body struct {
				Events []Event `json:"events"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := backing.Append(r.Context(), wsID, sessID, body.Events...); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case len(parts) == 5 && r.Method == http.MethodGet:
			s, err := backing.Load(r.Context(), wsID, sessID)
			if errors.Is(err, ErrNotFound) {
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
	}))
	defer srv.Close()

	client := &HTTPStore{BaseURL: srv.URL, Token: secret.New(tok), Client: srv.Client()}
	ctx := context.Background()
	if err := client.SaveMetadata(ctx, Metadata{
		WorkstreamID:        "ws-http",
		SessionID:           "sess-9",
		Harness:             "opencode",
		SupportsSessionLoad: true,
		LastWorkerID:        "worker-a",
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.Append(ctx, "ws-http", "sess-9",
		Event{Seq: 1, Kind: KindPrompt, WorkerID: "worker-a", Summary: "Run tests"},
	); err != nil {
		t.Fatal(err)
	}
	s, err := client.Load(ctx, "ws-http", "sess-9")
	if err != nil {
		t.Fatal(err)
	}
	if !s.Metadata.SupportsSessionLoad || len(s.Events) != 1 || s.Events[0].Summary != "Run tests" {
		t.Fatalf("unexpected HTTPStore session: %+v", s)
	}
	list, err := client.ListByWorkstream(ctx, "ws-http")
	if err != nil || len(list) != 1 {
		t.Fatalf("HTTPStore list = %+v err=%v", list, err)
	}
}

func TestHTTPStore_RefusesRedirectsAndBoundsResponses(t *testing.T) {
	const token = "transcript-secret-token"
	redactor := secret.NewRedactor(token)

	var leaked bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked = true
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()

	store := &HTTPStore{BaseURL: redirector.URL, Token: secret.New(token), Client: redirector.Client(), Redactor: redactor}
	if _, err := store.Load(context.Background(), "ws", "sess"); err == nil {
		t.Fatal("Load followed a cross-origin redirect")
	}
	if leaked {
		t.Fatal("Authorization reached redirect target")
	}

	// Empty Append is a no-op without hitting the wire.
	if err := store.Append(context.Background(), "ws", "sess"); err != nil {
		t.Fatalf("empty Append returned error: %v", err)
	}

	// Error response masks registered secrets and redacts URL userinfo.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad token: "+token, http.StatusBadRequest)
	}))
	defer errSrv.Close()
	withUser := strings.Replace(errSrv.URL, "http://", "http://user:pwsecret@", 1)
	errStore := &HTTPStore{BaseURL: withUser, Token: secret.New(token), Client: errSrv.Client(), Redactor: redactor}
	_, err := errStore.Load(context.Background(), "ws", "sess")
	if err == nil {
		t.Fatal("expected HTTP 400 error")
	}
	if strings.Contains(err.Error(), token) || strings.Contains(err.Error(), "pwsecret") {
		t.Fatalf("error leaked credentials: %v", err)
	}
}
