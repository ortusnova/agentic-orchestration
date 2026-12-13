package aocli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ACPProxyOptions configures RunACPProxy.
type ACPProxyOptions struct {
	WSURL        string
	Headers      http.Header
	Secrets      []string
	Timeout      time.Duration
	DrainTimeout time.Duration
	Stdin        io.Reader
	Stdout       io.Writer
}

// RunACPProxy runs the bidirectional stdio NDJSON <-> WebSocket /api/v1/acp
// proxy shim for editors and acp-ui.
func RunACPProxy(ctx context.Context, opts ACPProxyOptions) error {
	drainTimeout := opts.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = 2 * time.Second
	}
	ws, err := DialWS(ctx, opts.WSURL, WSConfig{
		Headers:          opts.Headers,
		Timeout:          opts.Timeout,
		HandshakeSecrets: opts.Secrets,
	})
	if err != nil {
		return err
	}
	defer func() { _ = ws.Close() }()

	var (
		mu         sync.Mutex
		pendingIDs = map[string]struct{}{}
		stdinEOF   bool
	)
	allDrained := make(chan struct{})
	var drainOnce sync.Once
	markDrained := func() {
		drainOnce.Do(func() { close(allDrained) })
	}

	wsDone := make(chan error, 1)
	stdinDone := make(chan error, 1)

	// Pump WebSocket -> stdout.
	go func() {
		for {
			msg, err := ws.RecvText()
			if err != nil {
				if errors.Is(err, io.EOF) {
					wsDone <- nil
				} else {
					wsDone <- err
				}
				return
			}
			cleaned := strings.TrimRight(msg, "\r\n")
			if _, werr := io.WriteString(opts.Stdout, cleaned+"\n"); werr != nil {
				wsDone <- werr
				return
			}
			var parsed map[string]any
			if json.Unmarshal([]byte(cleaned), &parsed) == nil {
				idVal, hasID := parsed["id"]
				_, hasResult := parsed["result"]
				_, hasError := parsed["error"]
				if hasID && idVal != nil && (hasResult || hasError) {
					if key := canonicalJSONKey(idVal); key != "" {
						mu.Lock()
						delete(pendingIDs, key)
						done := stdinEOF && len(pendingIDs) == 0
						mu.Unlock()
						if done {
							markDrained()
							wsDone <- nil
							return
						}
					}
				}
			}
		}
	}()

	// Pump stdin -> WebSocket.
	go func() {
		br := bufio.NewReader(opts.Stdin)
		for {
			line, err := br.ReadString('\n')
			if line != "" {
				text := strings.TrimSpace(line)
				if text != "" {
					var parsed map[string]any
					if json.Unmarshal([]byte(text), &parsed) == nil {
						idVal, hasID := parsed["id"]
						_, hasMethod := parsed["method"]
						if hasID && idVal != nil && hasMethod {
							if key := canonicalJSONKey(idVal); key != "" {
								mu.Lock()
								pendingIDs[key] = struct{}{}
								mu.Unlock()
							}
						}
					}
					if serr := ws.SendText(text); serr != nil {
						stdinDone <- serr
						return
					}
				}
			}
			if err != nil {
				mu.Lock()
				stdinEOF = true
				done := len(pendingIDs) == 0
				mu.Unlock()
				if done {
					markDrained()
				}
				if errors.Is(err, io.EOF) {
					stdinDone <- nil
				} else {
					stdinDone <- err
				}
				return
			}
		}
	}()

	select {
	case <-ctx.Done():
		_ = ws.Close()
		return ctx.Err()
	case err := <-wsDone:
		_ = ws.Close()
		return err
	case err := <-stdinDone:
		if err != nil {
			_ = ws.Close()
			return err
		}
		// Wait briefly for in-flight JSON-RPC replies to drain before closing.
		timer := time.NewTimer(drainTimeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			_ = ws.Close()
			return ctx.Err()
		case <-allDrained:
		case werr := <-wsDone:
			_ = ws.Close()
			return werr
		case <-timer.C:
		}
		_ = ws.Close()
		return nil
	}
}

func canonicalJSONKey(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}
