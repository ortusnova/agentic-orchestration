package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

const maxSandboxAgentLineBytes = 4 << 20

// runSandboxAgent serves a minimal, credential-free ACP JSON-RPC 2.0 stdio
// agent inside hardened gVisor sandboxes (ao-sandbox) where LLM inference is
// routed centrally rather than via host-local CLI keys. It completes headless
// acp-broker initialize and session/new bootstrap cleanly and stays alive
// until stdin closes or a termination signal arrives.
func runSandboxAgent(_ []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	if err := serveSandboxAgent(ctx, os.Stdin, os.Stdout, os.Getenv("AO_SESSION_ID")); err != nil {
		return 1
	}
	return 0
}

func serveSandboxAgent(ctx context.Context, r io.Reader, w io.Writer, defaultSessionID string) error {
	lines := make(chan []byte, 4)
	readErrCh := make(chan error, 1)
	go func() {
		defer close(lines)
		br := bufio.NewReader(r)
		for {
			line, err := readBoundedLine(br, maxSandboxAgentLineBytes)
			if len(line) > 0 {
				select {
				case lines <- line:
				case <-ctx.Done():
					readErrCh <- nil
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					readErrCh <- nil
				} else {
					readErrCh <- err
				}
				return
			}
		}
	}()

	sessionID := strings.TrimSpace(defaultSessionID)
	if sessionID == "" {
		sessionID = newSandboxSessionID()
	}

	writeMsg := func(msg any) error {
		b, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		_, err = w.Write(b)
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case raw, ok := <-lines:
			if !ok {
				return <-readErrCh
			}
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) == 0 {
				continue
			}
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if err := json.Unmarshal(trimmed, &req); err != nil {
				continue
			}
			hasID := len(bytes.TrimSpace(req.ID)) > 0 && string(bytes.TrimSpace(req.ID)) != "null"

			switch req.Method {
			case "initialize":
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"protocolVersion": 1,
							"agentInfo": map[string]string{
								"name":    "ao-sandbox-agent",
								"version": "1.0",
							},
						},
					}); err != nil {
						return err
					}
				}
			case "session/new":
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"sessionId": sessionID,
						},
					}); err != nil {
						return err
					}
				}
			case "session/load":
				var p struct {
					SessionID string `json:"sessionId"`
				}
				if json.Unmarshal(req.Params, &p) == nil && strings.TrimSpace(p.SessionID) != "" {
					sessionID = strings.TrimSpace(p.SessionID)
				}
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{},
					}); err != nil {
						return err
					}
				}
			case "session/prompt":
				if err := writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sessionID,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content": map[string]string{
								"type": "text",
								"text": "Interactive sandbox session is active and ready.",
							},
						},
					},
				}); err != nil {
					return err
				}
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"stopReason": "end_turn",
						},
					}); err != nil {
						return err
					}
				}
			case "session/cancel", "session/close":
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result":  map[string]any{},
					}); err != nil {
						return err
					}
				}
			default:
				if hasID {
					if err := writeMsg(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"error": map[string]any{
							"code":    -32601,
							"message": "method not found: " + req.Method,
						},
					}); err != nil {
						return err
					}
				}
			}
		}
	}
}

func readBoundedLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var out []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(out)+len(frag) > maxBytes {
			return nil, errors.New("acp-broker: sandbox-agent input line too large")
		}
		out = append(out, frag...)
		if err == nil {
			return out, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return out, err
	}
}

func newSandboxSessionID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "sb-session"
	}
	return "sb-" + hex.EncodeToString(b[:])
}
