package broker

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/secrets"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

// Session update kinds the canonical transcript records.
const (
	updateAgentMessage   = "agent_message_chunk"
	updateToolCall       = "tool_call"
	updateToolCallUpdate = "tool_call_update"
)

// clipText bounds the text of one transcript summary.
const clipText = 200

// noteUpdate appends the canonical events a session update carries: an
// assistant message chunk, a tool call, or the result of one. It only
// records; the relay above it is unaffected.
func (b *Broker) noteUpdate(update json.RawMessage) {
	if b.cfg.Journal == nil {
		return
	}
	var u struct {
		Kind       string `json:"sessionUpdate"`
		ToolCallID string `json:"toolCallId"`
		Title      string `json:"title"`
		Status     string `json:"status"`
		Content    struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal(update, &u) != nil {
		return
	}
	switch u.Kind {
	case updateAgentMessage:
		if u.Content.Type != "text" || strings.TrimSpace(u.Content.Text) == "" {
			return
		}
		b.cfg.Journal.record(transcript.Event{Kind: transcript.KindAssistant, Summary: clip(secrets.Mask(u.Content.Text))})
	case updateToolCall:
		if u.ToolCallID == "" {
			return
		}
		if u.Title != "" {
			b.toolCalls[u.ToolCallID] = u.Title
		}
		maskedID := secrets.Mask(u.ToolCallID)
		maskedTitle := secrets.Mask(u.Title)
		maskedStatus := secrets.Mask(u.Status)
		summary := fmt.Sprintf("tool %s: %s", maskedID, clip(maskedTitle))
		b.cfg.Journal.record(transcript.Event{
			Kind: transcript.KindToolCall, Summary: strings.TrimRight(summary, ": "),
			Payload: toolPayload(maskedID, maskedTitle, maskedStatus),
		})
		b.noteToolResult(u.ToolCallID, u.Status)
	case updateToolCallUpdate:
		if u.ToolCallID != "" && u.Title != "" {
			b.toolCalls[u.ToolCallID] = u.Title
		}
		b.noteToolResult(u.ToolCallID, u.Status)
	}
}

// noteToolResult records the end of a tool call, with the last title it was
// reported under.
func (b *Broker) noteToolResult(id, status string) {
	if status != "completed" && status != "failed" {
		return
	}
	title := b.toolCalls[id]
	delete(b.toolCalls, id)
	maskedID := secrets.Mask(id)
	maskedTitle := secrets.Mask(title)
	maskedStatus := secrets.Mask(status)
	summary := fmt.Sprintf("tool %s %s", maskedID, maskedStatus)
	if maskedTitle != "" {
		summary = fmt.Sprintf("tool %s: %s", maskedID, clip(maskedTitle))
	}
	b.cfg.Journal.record(transcript.Event{
		Kind: transcript.KindToolResult, Summary: summary,
		Payload: toolPayload(maskedID, maskedTitle, maskedStatus),
	})
}

// toolPayload is the canonical payload of a tool call or its result.
func toolPayload(id, title, status string) json.RawMessage {
	payload, _ := json.Marshal(map[string]string{"tool_call_id": id, "title": title, "status": status})
	return payload
}
