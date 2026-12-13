package aocli

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// ErrStopStream can be returned by a ParseSSE callback to cleanly halt
// streaming without surfacing an error.
var ErrStopStream = errors.New("stop stream")

// SSEEvent represents one parsed Server-Sent Event frame.
type SSEEvent struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
	Raw   string `json:"-"`
	ID    string `json:"id,omitempty"`
}

// ParseSSE reads Server-Sent Events from r and invokes handle for each
// complete event. It uses bufio.Reader so arbitrarily large lines are handled
// without bufio.Scanner's 64 KiB token limit.
func ParseSSE(r io.Reader, handle func(SSEEvent) error) error {
	br := bufio.NewReader(r)
	eventName := "message"
	eventID := ""
	var dataLines []string

	flush := func() error {
		if len(dataLines) == 0 {
			eventName = "message"
			eventID = ""
			return nil
		}
		raw := strings.Join(dataLines, "\n")
		var parsed any
		if raw == "" {
			parsed = map[string]any{}
		} else if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			parsed = raw
		}
		ev := SSEEvent{
			Event: eventName,
			Data:  parsed,
			Raw:   raw,
			ID:    eventID,
		}
		eventName = "message"
		eventID = ""
		dataLines = nil
		return handle(ev)
	}

	for {
		line, err := br.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if line != "" {
			line = strings.TrimSuffix(line, "\n")
			line = strings.TrimSuffix(line, "\r")
			if line == "" {
				if ferr := flush(); ferr != nil {
					return ferr
				}
			} else if !strings.HasPrefix(line, ":") {
				field, value, hasColon := strings.Cut(line, ":")
				if hasColon && strings.HasPrefix(value, " ") {
					value = value[1:]
				}
				switch field {
				case "event":
					if value == "" {
						eventName = "message"
					} else {
						eventName = value
					}
				case "id":
					eventID = value
				case "data":
					dataLines = append(dataLines, value)
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return flush()
		}
	}
}
