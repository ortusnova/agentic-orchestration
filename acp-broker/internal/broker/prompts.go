package broker

import "encoding/json"

// promptBlocks returns the text of every block of a session/prompt params
// object.
func promptBlocks(params []byte) []string {
	var p struct {
		Prompt []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"prompt"`
	}
	if json.Unmarshal(params, &p) != nil {
		return nil
	}
	blocks := make([]string, 0, len(p.Prompt))
	for _, block := range p.Prompt {
		if block.Type == "text" {
			blocks = append(blocks, block.Text)
		}
	}
	return blocks
}

// promptPayload is the canonical payload of a recorded prompt.
func promptPayload(blocks []string) json.RawMessage {
	payload, _ := json.Marshal(map[string]any{"prompt": blocks})
	return payload
}
