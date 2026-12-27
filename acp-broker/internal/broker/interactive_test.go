package broker_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/telemetry"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/telemetry/otlp"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transport"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func TestHumanFirstInteractiveModeDirectPromptAndOTLP(t *testing.T) {
	t.Parallel()

	agentInR, agentInW := io.Pipe()
	agentOutR, agentOutW := io.Pipe()
	defer func() { _ = agentInR.Close() }()
	defer func() { _ = agentOutR.Close() }()

	var (
		mu         sync.Mutex
		otlpBodies [][]byte
		gotInit    bool
		gotNew     bool
		gotPrompt  bool
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		otlpBodies = append(otlpBodies, body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	exporter := otlp.New(otlp.Config{
		Endpoint: collector.URL,
		Encoder:  otlp.Encoder{ServiceVersion: "test"},
	})
	expCtx, expCancel := context.WithCancel(context.Background())
	expDone := make(chan struct{})
	go func() {
		defer close(expDone)
		exporter.Run(expCtx)
	}()

	recorder := telemetry.NewRecorder(telemetry.Options{
		Labels: telemetry.Labels{
			SessionMode: telemetry.SessionModeInteractive,
		},
		Content: true,
		Emit:    exporter.Enqueue,
	})

	// Fake headless ACP agent speaking line-delimited JSON-RPC.
	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		defer func() { _ = agentOutW.Close() }()
		dec := json.NewDecoder(agentInR)
		enc := json.NewEncoder(agentOutW)
		for {
			var msg map[string]any
			if err := dec.Decode(&msg); err != nil {
				return
			}
			method, _ := msg["method"].(string)
			id := msg["id"]
			switch method {
			case "initialize":
				mu.Lock()
				gotInit = true
				mu.Unlock()
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"result": map[string]any{
						"protocolVersion": 1,
						"agentInfo":       map[string]string{"name": "fake-interactive", "version": "1.0"},
					},
				})
			case "session/new":
				mu.Lock()
				gotNew = true
				mu.Unlock()
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"result": map[string]any{
						"sessionId": "int-sess-1",
					},
				})
			case "session/prompt":
				mu.Lock()
				gotPrompt = true
				mu.Unlock()
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": "int-sess-1",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]string{"type": "text", "text": "hello interactive human"},
						},
					},
				})
				_ = enc.Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"result": map[string]any{
						"stopReason": "end_turn",
					},
				})
			}
		}
	}()

	b := broker.New(broker.Config{
		AgentIn:       agentInW,
		AgentOut:      agentOutR,
		SessionMode:   telemetry.SessionModeInteractive,
		BootstrapCWD:  "/workspace",
		HandbackGrace: 20 * time.Millisecond,
		Telemetry:     recorder,
	})

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- b.Run(ctx) }()

	// Wait for headless interactive bootstrap to establish sessionId.
	deadline := time.Now().Add(3 * time.Second)
	var st broker.Event
	for time.Now().Before(deadline) {
		st = b.State()
		if st.SessionID == "int-sess-1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st.SessionID != "int-sess-1" {
		t.Fatalf("expected bootstrapped sessionId int-sess-1, got %+v", st)
	}
	if st.Floor != broker.FloorHuman {
		t.Fatalf("human-first mode must start with FloorHuman, got %q", st.Floor)
	}
	if st.SessionMode != telemetry.SessionModeInteractive {
		t.Fatalf("expected sessionMode=%q, got %q", telemetry.SessionModeInteractive, st.SessionMode)
	}

	// Handback must be rejected in human-first mode.
	hb := b.Do(broker.Command{Op: "handback"})
	if hb.Type != "error" {
		t.Fatalf("expected error on handback in human-first mode, got %+v", hb)
	}

	// Serve HTTP /events and /commands and verify direct prompt without prior interrupt.
	httpTransport, err := transport.NewHTTP(b, transport.HTTPConfig{Token: secret.New("viewer-secret")})
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}
	srv := httptest.NewServer(httpTransport.Handler())
	defer srv.Close()

	// Viewer joins and immediately disconnects; floor must STAY FloorHuman past HandbackGrace.
	v := b.Attach()
	v.Close()
	time.Sleep(60 * time.Millisecond)
	if after := b.State(); after.Floor != broker.FloorHuman {
		t.Fatalf("floor changed after viewer left in human-first mode: got %q", after.Floor)
	}

	// Send direct human prompt over POST /commands without calling interrupt first.
	req, err := http.NewRequest(http.MethodPost, srv.URL+"/commands", strings.NewReader(`{"op":"prompt","text":"hello sandbox"}`))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer viewer-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /commands: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /commands status = %d, want 200", resp.StatusCode)
	}

	// Wait for prompt completion, then stop and flush OTLP traces.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := gotPrompt
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)

	cancel()
	if err := <-runErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("broker Run returned unexpected error: %v", err)
	}
	_ = agentInW.Close()
	<-agentDone

	expCancel()
	<-expDone
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer flushCancel()
	exporter.Flush(flushCtx)

	mu.Lock()
	defer mu.Unlock()
	if !gotInit || !gotNew || !gotPrompt {
		t.Fatalf("expected initialize=%v session/new=%v session/prompt=%v", gotInit, gotNew, gotPrompt)
	}
	foundInteractiveAttr := false
	for _, raw := range otlpBodies {
		if strings.Contains(string(raw), `"key":"session.mode"`) && strings.Contains(string(raw), `"stringValue":"interactive"`) {
			foundInteractiveAttr = true
			break
		}
	}
	if !foundInteractiveAttr {
		t.Fatalf("expected exported OTLP trace to carry session.mode=interactive; got %d payloads", len(otlpBodies))
	}
}
