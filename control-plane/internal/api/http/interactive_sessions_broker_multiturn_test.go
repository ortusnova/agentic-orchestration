package apihttp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

func TestForwardPromptToBrokerMultiTurnUsesLastEventID(t *testing.T) {
	t.Parallel()

	type brokerRec struct {
		seq  int64
		data string
	}

	var (
		mu           sync.Mutex
		history      []brokerRec
		nextSeq      int64
		lastEventIDs []string
		subscribers  []chan brokerRec
		promptsSeen  []string
	)
	broadcast := func(ev map[string]any) {
		mu.Lock()
		nextSeq++
		seq := nextSeq
		ev["seq"] = seq
		raw, _ := json.Marshal(ev)
		rec := brokerRec{seq: seq, data: string(raw)}
		history = append(history, rec)
		subs := append([]chan brokerRec(nil), subscribers...)
		mu.Unlock()
		for _, ch := range subs {
			select {
			case ch <- rec:
			default:
			}
		}
	}

	brokerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/events":
			lastIDHeader := r.Header.Get("Last-Event-ID")
			var after int64
			if lastIDHeader != "" {
				after, _ = strconv.ParseInt(lastIDHeader, 10, 64)
			}
			ch := make(chan brokerRec, 32)
			mu.Lock()
			lastEventIDs = append(lastEventIDs, lastIDHeader)
			for _, rec := range history {
				if rec.seq > after {
					ch <- rec
				}
			}
			subscribers = append(subscribers, ch)
			mu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = fmt.Fprint(w, ": connected\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			for {
				select {
				case <-r.Context().Done():
					return
				case rec := <-ch:
					_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", rec.seq, rec.data)
					if flusher != nil {
						flusher.Flush()
					}
				}
			}

		case r.Method == http.MethodPost && r.URL.Path == "/commands":
			var cmd struct {
				Op   string `json:"op"`
				Text string `json:"text"`
			}
			_ = json.NewDecoder(r.Body).Decode(&cmd)
			mu.Lock()
			promptsSeen = append(promptsSeen, cmd.Text)
			turnNum := len(promptsSeen)
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"type":"state","floor":"human"}`)

			go func() {
				broadcast(map[string]any{
					"type": "update",
					"update": map[string]any{
						"sessionUpdate": "agent_message_chunk",
						"content": map[string]any{
							"type": "text",
							"text": fmt.Sprintf("reply-%d for %s", turnNum, cmd.Text),
						},
					},
				})
				broadcast(map[string]any{
					"type":   "result",
					"op":     "prompt",
					"result": map[string]any{"stopReason": "end_turn"},
				})
			}()

		default:
			http.NotFound(w, r)
		}
	}))
	defer brokerSrv.Close()

	st, err := store.Open(context.Background(), store.Config{})
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	mgr, err := NewInteractiveSessionManager(InteractiveSessionConfig{
		Store:        st,
		BrokerClient: brokerSrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewInteractiveSessionManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	sess := domain.Session{
		ID:        "isess-multiturn",
		BrokerURL: brokerSrv.URL,
	}

	// Turn 1
	var turn1Chunks []string
	res1, err := mgr.ForwardPromptToBroker(t.Context(), sess, "first question", func(upd map[string]any) {
		if c, ok := upd["content"].(map[string]any); ok {
			turn1Chunks = append(turn1Chunks, asString(c["text"]))
		}
	})
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if res1["output"] != "reply-1 for first question" {
		t.Fatalf("turn 1 output = %q, want reply-1 for first question", res1["output"])
	}

	// Turn 2 MUST send Last-Event-ID from Turn 1 and receive ONLY Turn 2's response!
	var turn2Chunks []string
	res2, err := mgr.ForwardPromptToBroker(t.Context(), sess, "second question", func(upd map[string]any) {
		if c, ok := upd["content"].(map[string]any); ok {
			turn2Chunks = append(turn2Chunks, asString(c["text"]))
		}
	})
	if err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	if res2["output"] != "reply-2 for second question" {
		t.Fatalf("turn 2 output = %q, want reply-2 for second question", res2["output"])
	}
	if len(turn2Chunks) != 1 || turn2Chunks[0] != "reply-2 for second question" {
		t.Fatalf("turn 2 chunks = %v, want only reply-2 (no Turn 1 replay)", turn2Chunks)
	}

	mu.Lock()
	gotIDs := append([]string(nil), lastEventIDs...)
	mu.Unlock()
	if len(gotIDs) != 2 || gotIDs[0] != "" || gotIDs[1] != "2" {
		t.Fatalf("Last-Event-ID headers across turns = %v, want [\"\" \"2\"]", gotIDs)
	}
}
