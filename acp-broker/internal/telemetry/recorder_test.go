package telemetry

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRecorderNilSafety(t *testing.T) {
	t.Parallel()

	var r *Recorder
	if got := r.ContentMax(); got != DefaultContentMax {
		t.Fatalf("nil ContentMax() = %d, want %d", got, DefaultContentMax)
	}
	if got := r.OutsideTurn(); got != 0 {
		t.Fatalf("nil OutsideTurn() = %d, want 0", got)
	}
	// None of these may panic on a nil receiver.
	r.SetSession("s1", "agent", "1.0")
	r.SetModel("claude-sonnet-4")
	r.TurnStarted("k1", OriginDriver, nil, 0)
	r.TurnInterrupted()
	r.SteerAnswered(1, nil, nil)
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call"}`))
	r.TurnEnded("k1", nil, nil)
	r.Stop()
}

func TestParseTraceParent(t *testing.T) {
	t.Parallel()

	tid, pid, ok := ParseTraceParent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	if !ok {
		t.Fatal("expected valid traceparent to parse")
	}
	if hex.EncodeToString(tid[:]) != "4bf92f3577b34da6a3ce929d0e0e4736" || hex.EncodeToString(pid[:]) != "00f067aa0ba902b7" {
		t.Fatalf("parsed ids mismatch: trace=%x parent=%x", tid, pid)
	}

	for _, bad := range []string{
		"",
		"not-a-traceparent",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
		"zz-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4bf92f-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f0-01",
	} {
		if _, _, ok := ParseTraceParent(bad); ok {
			t.Errorf("ParseTraceParent(%q) succeeded, want false", bad)
		}
	}
}

func TestRecorderTurnLifecycleToolsContentTraceParentAndSteer(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	var emitted []Span
	const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	r := NewRecorder(Options{
		Labels: Labels{
			WorkstreamID: "ws-100",
			JobID:        "job-100",
			DeployEnv:    "prod",
			TenantID:     "acme",
			Issue:        "ONS-100",
			Rule:         "implement",
			ChainID:      "ch-1",
			DispatchID:   "disp-1",
			Attempt:      "3",
			SessionMode:  SessionModeAutonomous,
		},
		TraceParent: tp,
		Content:     true,
		ContentMax:  64,
		Now:         func() time.Time { return now },
		Emit:        func(sp Span) { emitted = append(emitted, sp) },
	})
	if r.ContentMax() != 64 {
		t.Fatalf("ContentMax = %d, want 64", r.ContentMax())
	}
	r.SetSession("sess-1", "opencode", "1.2.3")
	r.SetModel("anthropic/claude-sonnet-4")

	// Updates arriving before any turn increment OutsideTurn.
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"orphan"}`))
	r.Update(json.RawMessage(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"orphan"}}`))
	r.Update(json.RawMessage(`not-json`))
	if r.OutsideTurn() != 2 {
		t.Fatalf("OutsideTurn = %d, want 2", r.OutsideTurn())
	}

	// Start a turn with text + non-text prompt blocks.
	r.TurnStarted("req-1", OriginDriver, json.RawMessage(`{
		"prompt": [
			{"type":"text","text":"Fix the bug"},
			{"type":"image","text":""}
		]
	}`), 0)

	// Steer event on the active turn.
	now = now.Add(time.Second)
	r.SteerAnswered(2, json.RawMessage(`{"outcome":"injected"}`), nil)
	r.SteerAnswered(1, nil, json.RawMessage(`{"message":"busy"}`))

	// Agent message chunks.
	r.Update(json.RawMessage(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Working on it."}}`))

	// Tool 1: completed with rawInput and content text blocks.
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Read file","kind":"read","status":"pending","rawInput":{"path":"a.go"}}`))
	now = now.Add(time.Second)
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed","content":[{"content":{"type":"text","text":"file body"}}]}`))

	// Tool 2: failed with rawOutput.
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"t2","title":"Run tests","kind":"execute","status":"failed","rawOutput":{"exit":1}}`))

	// Tool 3: left unfinished when turn ends.
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"t3","title":"Hanging cmd","kind":"execute","status":"running"}`))
	// Invalid/empty toolCallId ignored.
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","title":"no id"}`))

	// End unknown turn key is a no-op.
	r.TurnEnded("unknown-key", nil, nil)

	// End turn with usage & stopReason.
	now = now.Add(2 * time.Second)
	r.TurnEnded("req-1", json.RawMessage(`{
		"stopReason":"end_turn",
		"usage":{
			"inputTokens":100,
			"outputTokens":50,
			"cachedReadTokens":20,
			"cachedWriteTokens":10,
			"totalTokens":180,
			"thoughtTokens":5
		}
	}`), nil)

	if len(emitted) != 4 {
		t.Fatalf("emitted %d spans, want 4 (t1, t2, unfinished t3, turn)", len(emitted))
	}

	turn := emitted[3]
	if turn.Kind != KindTurn || turn.Unfinished || turn.StopReason != "end_turn" {
		t.Fatalf("unexpected turn span: %+v", turn)
	}
	if hex.EncodeToString(turn.TraceID[:]) != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		hex.EncodeToString(turn.ParentID[:]) != "00f067aa0ba902b7" {
		t.Fatalf("turn did not inherit W3C traceparent: trace=%x parent=%x", turn.TraceID, turn.ParentID)
	}
	if turn.Session.Labels.WorkstreamID != "ws-100" || turn.Session.Labels.JobID != "job-100" ||
		turn.Session.Labels.DeployEnv != "prod" || turn.Session.Labels.TenantID != "acme" {
		t.Fatalf("turn canonical labels mismatch: %+v", turn.Session.Labels)
	}
	if turn.Input != "Fix the bug\n\n[image]" || turn.Output != "Working on it." {
		t.Fatalf("turn content mismatch: input=%q output=%q", turn.Input, turn.Output)
	}
	if turn.Usage == nil || *turn.Usage.Input != 100 || *turn.Usage.Output != 50 || *turn.Usage.Reasoning != 5 {
		t.Fatalf("turn usage mismatch: %+v", turn.Usage)
	}
	if len(turn.SteerEvents) != 2 || turn.SteerEvents[0].Outcome != "injected" || turn.SteerEvents[1].Error != "busy" {
		t.Fatalf("steer events mismatch: %+v", turn.SteerEvents)
	}

	// Verify tool spans inherit turn's TraceID and SpanID as ParentID.
	if emitted[0].CallID != "t1" || emitted[0].Output != "file body" || emitted[0].ParentID != turn.SpanID || emitted[0].TraceID != turn.TraceID {
		t.Fatalf("tool 1 mismatch: %+v", emitted[0])
	}
	if emitted[1].CallID != "t2" || emitted[1].Error != "tool call failed" || emitted[1].Output != `{"exit":1}` {
		t.Fatalf("tool 2 mismatch: %+v", emitted[1])
	}
	if emitted[2].CallID != "t3" || !emitted[2].Unfinished {
		t.Fatalf("tool 3 should be marked unfinished: %+v", emitted[2])
	}
}

func TestRecorderMaxToolsPerTurnTruncationInterruptAndStop(t *testing.T) {
	t.Parallel()

	var emitted []Span
	r := NewRecorder(Options{
		Content:    true,
		ContentMax: 10,
		Emit:       func(sp Span) { emitted = append(emitted, sp) },
	})

	// Test MaxToolsPerTurn cap.
	r.TurnStarted("cap-turn", OriginHuman, json.RawMessage(`{"prompt":[{"type":"text","text":"`+strings.Repeat("x", 1000)+`"}]}`), 0)
	for i := range MaxToolsPerTurn + 5 {
		msg := fmt.Sprintf(`{"sessionUpdate":"tool_call","toolCallId":"tool-%d","status":"completed"}`, i)
		r.Update(json.RawMessage(msg))
	}
	// Additional message chunks after truncation keep OutputCut=true.
	r.Update(json.RawMessage(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + strings.Repeat("y", 1000) + `"}}`))
	r.Update(json.RawMessage(`{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"more"}}`))

	r.TurnInterrupted()
	r.TurnEnded("cap-turn", nil, json.RawMessage(`"raw-error-string"`))

	turn := emitted[len(emitted)-1]
	if turn.ToolsDropped != 5 {
		t.Fatalf("ToolsDropped = %d, want 5", turn.ToolsDropped)
	}
	if turn.CancelledFor != CancelledForInterrupt || turn.Error != `"raw-error-string"` {
		t.Fatalf("interrupt/error mismatch: %+v", turn)
	}
	if !turn.InputCut || !turn.OutputCut {
		t.Fatalf("expected InputCut and OutputCut to be true: in=%v out=%v", turn.InputCut, turn.OutputCut)
	}

	// Test Stop() ends open turns and open tools as Unfinished.
	emitted = nil
	r.TurnStarted("stop-turn", OriginSteer, nil, 3)
	r.Update(json.RawMessage(`{"sessionUpdate":"tool_call","toolCallId":"open-tool","status":"running"}`))
	r.Stop()

	if len(emitted) != 2 {
		t.Fatalf("Stop() emitted %d spans, want 2 (unfinished tool + unfinished turn)", len(emitted))
	}
	if !emitted[0].Unfinished || emitted[0].Kind != KindTool || !emitted[1].Unfinished || emitted[1].Kind != KindTurn || emitted[1].SteerCount != 3 {
		t.Fatalf("Stop() spans unexpected: %+v", emitted)
	}
}
