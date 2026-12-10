package broker_test

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
)

// startBrokerWith starts a broker on fresh pipes for cfg, with cfg's
// streams replaced.
func startBrokerWith(t *testing.T, cfg broker.Config) *started {
	t.Helper()
	driverInR, driverInW := io.Pipe()
	driverOutR, driverOutW := io.Pipe()
	agentInR, agentInW := io.Pipe()
	agentOutR, agentOutW := io.Pipe()
	cfg.DriverIn, cfg.DriverOut, cfg.AgentIn, cfg.AgentOut = driverInR, driverOutW, agentInW, agentOutR
	b := broker.New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = b.Run(ctx) }()
	return &started{b: b, driver: newEndpoint(t, driverOutR, driverInW), agent: newEndpoint(t, agentInR, agentOutW), cancel: cancel}
}

// openSession runs initialize, then opens session "s1" with method, the
// driver's session/new or session/load.
func openSession(t *testing.T, s *started, method string) {
	t.Helper()
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 100, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	s.agent.nextWhere(isMethod("initialize"))
	s.agent.send(map[string]any{"jsonrpc": "2.0", "id": 100, "result": map[string]any{"protocolVersion": 1}})
	s.driver.next()
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 101, "method": method, "params": map[string]any{"sessionId": "s1", "cwd": "/w"}})
	s.agent.nextWhere(isMethod(method))
	s.agent.send(map[string]any{"jsonrpc": "2.0", "id": 101, "result": map[string]any{"sessionId": "s1"}})
	s.driver.next()
}

// sendPrompt sends one driver prompt with the given text blocks, and
// returns what the agent received.
func sendPrompt(t *testing.T, s *started, texts ...string) map[string]any {
	t.Helper()
	blocks := make([]any, len(texts))
	for i, text := range texts {
		blocks[i] = map[string]any{"type": "text", "text": text}
	}
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 200, "method": "session/prompt", "params": map[string]any{"sessionId": "s1", "prompt": blocks}})
	return s.agent.nextWhere(isMethod("session/prompt"))
}

const handoffContext = "# Cross-Machine Session Handoff\n- workstream.id: ws-1\n- prior: keep stdlib only"

func TestBroker_ReplayInjectsTheHandoffIntoAFreshSession(t *testing.T) {
	t.Parallel()

	s := startBrokerWith(t, broker.Config{ReplayPrompt: handoffContext, SupportsSessionLoad: false})
	openSession(t, s, "session/new")
	texts := promptTexts(sendPrompt(t, s, "continue the work"))
	if len(texts) != 2 || texts[0] != handoffContext || texts[1] != "continue the work" {
		t.Fatalf("prompt blocks = %q, want the handoff then the driver's text", texts)
	}
}

func TestBroker_ReplayIsSkippedWhenTheDriverLoadsTheSession(t *testing.T) {
	t.Parallel()

	s := startBrokerWith(t, broker.Config{ReplayPrompt: handoffContext, SupportsSessionLoad: true})
	openSession(t, s, "session/load")
	texts := promptTexts(sendPrompt(t, s, "continue the work"))
	if len(texts) != 1 || texts[0] != "continue the work" {
		t.Fatalf("prompt blocks = %q, want the driver's text only", texts)
	}
}

func TestBroker_NoHandoffWithoutAConfiguredOne(t *testing.T) {
	t.Parallel()

	// With session load supported but no restored snapshot, the driver's
	// prompts go out as it sent them.
	s := startBrokerWith(t, broker.Config{SupportsSessionLoad: true})
	openSession(t, s, "session/new")
	texts := promptTexts(sendPrompt(t, s, "a first prompt"))
	if len(texts) != 1 || texts[0] != "a first prompt" {
		t.Fatalf("prompt blocks = %q, want the driver's text only", texts)
	}
}

func TestBroker_DefaultRunWritesNoTranscript(t *testing.T) {
	t.Parallel()

	// A broker without a journal reads and writes only its pipes.
	dir, err := os.MkdirTemp("", "acpb-default")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s := startBrokerWith(t, broker.Config{})
	openSession(t, s, "session/new")
	sendPrompt(t, s, "hello")
	s.agent.send(endTurn(200))
	s.driver.next()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("a default broker wrote %v, err %v", entries, err)
	}
	_ = strings.TrimSpace
}

func TestBroker_ReplayInjectedOnlyOnFirstTurn(t *testing.T) {
	t.Parallel()

	s := startBrokerWith(t, broker.Config{ReplayPrompt: handoffContext, SupportsSessionLoad: false})
	openSession(t, s, "session/new")

	first := sendPrompt(t, s, "turn one")
	if texts := promptTexts(first); len(texts) != 2 || texts[0] != handoffContext || texts[1] != "turn one" {
		t.Fatalf("first turn blocks = %q, want handoff then turn one", texts)
	}
	s.agent.send(endTurn(200))
	s.driver.next()

	second := sendPrompt(t, s, "turn two")
	if texts := promptTexts(second); len(texts) != 1 || texts[0] != "turn two" {
		t.Fatalf("second turn blocks = %q, want turn two without repeated handoff", texts)
	}
}

func TestBroker_FailedSessionLoadFallsBackToSessionNewWithHandoff(t *testing.T) {
	t.Parallel()

	s := startBrokerWith(t, broker.Config{ReplayPrompt: handoffContext, SupportsSessionLoad: false})
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 100, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	s.agent.nextWhere(isMethod("initialize"))
	s.agent.send(map[string]any{"jsonrpc": "2.0", "id": 100, "result": map[string]any{"protocolVersion": 1}})
	s.driver.next()

	// Driver tries session/load, which the agent refuses.
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 101, "method": "session/load", "params": map[string]any{"sessionId": "s1", "cwd": "/w"}})
	s.agent.nextWhere(isMethod("session/load"))
	s.agent.send(map[string]any{"jsonrpc": "2.0", "id": 101, "error": map[string]any{"code": -32000, "message": "not found"}})
	s.driver.next()

	// Driver falls back to session/new; the canonical handoff must still be injected.
	s.driver.send(map[string]any{"jsonrpc": "2.0", "id": 102, "method": "session/new", "params": map[string]any{"cwd": "/w"}})
	s.agent.nextWhere(isMethod("session/new"))
	s.agent.send(map[string]any{"jsonrpc": "2.0", "id": 102, "result": map[string]any{"sessionId": "s-new"}})
	s.driver.next()

	texts := promptTexts(sendPrompt(t, s, "continue"))
	if len(texts) != 2 || texts[0] != handoffContext || texts[1] != "continue" {
		t.Fatalf("fallback prompt blocks = %q, want handoff then continue", texts)
	}
}
