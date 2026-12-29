package e2e

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestProbeInteractiveProviderFallback_WireProtocolEndToEnd(t *testing.T) {
	const ctrlTok = "ctrl-e2e-fb-tok"
	var (
		revoked   atomic.Bool
		tunnelMu  sync.Mutex
		tunnelCon io.ReadWriteCloser
		tunnelRdr *bufio.Reader
	)

	fakeControl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ctrlTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/v1/tokens/mint":
			var mintReq map[string]any
			if err := json.NewDecoder(r.Body).Decode(&mintReq); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			if tid, _ := mintReq["tenant_id"].(string); strings.TrimSpace(tid) == "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_request","message":"tokens: invalid request: tenant_id is required"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "sess-mint-tok"})
		case "/api/v1/tokens/revoke":
			revoked.Store(true)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"revoked":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeControl.Close()

	// Helper to send one tunnel frame from gateway -> probe tunnel client.
	writeTunFrame := func(w io.Writer, typ byte, sid uint32, payload []byte) error {
		var hdr [acpTunnelHeaderBytes]byte
		hdr[0] = typ
		binary.BigEndian.PutUint32(hdr[1:5], sid)
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(payload)))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if len(payload) > 0 {
			_, err := w.Write(payload)
			return err
		}
		return nil
	}
	readTunFrame := func(r io.Reader) (byte, uint32, []byte, error) {
		var hdr [acpTunnelHeaderBytes]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return 0, 0, nil, err
		}
		n := binary.BigEndian.Uint32(hdr[5:9])
		var payload []byte
		if n > 0 {
			payload = make([]byte, n)
			if _, err := io.ReadFull(r, payload); err != nil {
				return 0, 0, nil, err
			}
		}
		return hdr[0], binary.BigEndian.Uint32(hdr[1:5]), payload, nil
	}

	// Simulate an HTTP MCP tools/call over the preserved reverse tunnel!
	callTunnelReadFile := func() (string, error) {
		tunnelMu.Lock()
		c := tunnelCon
		br := tunnelRdr
		tunnelMu.Unlock()
		if c == nil || br == nil {
			return "", io.EOF
		}
		const sid uint32 = 2
		if err := writeTunFrame(c, acpFrameOpen, sid, nil); err != nil {
			return "", err
		}
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_file","arguments":{"path":"/workspace/sentinel.txt"}}}`
		httpReq := "POST / HTTP/1.1\r\nHost: sandbox\r\nContent-Type: application/json\r\nContent-Length: " +
			itoa(len(body)) + "\r\nConnection: close\r\n\r\n" + body
		if err := writeTunFrame(c, acpFrameData, sid, []byte(httpReq)); err != nil {
			return "", err
		}
		var respBuf strings.Builder
		for {
			typ, gotSID, payload, err := readTunFrame(br)
			if err != nil {
				return "", err
			}
			if gotSID != sid {
				continue
			}
			if typ == acpFrameData {
				respBuf.Write(payload)
			}
			if typ == acpFrameClose || typ == acpFrameReset {
				break
			}
		}
		return respBuf.String(), nil
	}

	fakeACP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ctrlTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/acp/status":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"breaker":{"state":"closed"}}`))
		case "/v1/sandbox/tunnel":
			conn, rw, err := http.NewResponseController(w).Hijack()
			if err != nil {
				return
			}
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: ortus-sandbox-tunnel/1\r\n\r\n")
			_ = rw.Flush()
			tunnelMu.Lock()
			tunnelCon = conn
			tunnelRdr = rw.Reader
			tunnelMu.Unlock()
			// Keep connection open until test cleanup closes the server/client.
			select {}
		case "/v1/acp/session":
			conn, rw, err := http.NewResponseController(w).Hijack()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			if r.Header.Get("X-Ortus-Probe-Fallback") == "quota_exceeded" {
				_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: acp-gateway-stdio/1\r\n" +
					"X-ACP-Provider: agy\r\nX-ACP-Adapter: acp-sub\r\nX-ACP-Fallback-Harness: pi-http\r\n" +
					"X-ACP-Fallback-Provider: deepinfra\r\nX-ACP-Fallback-Adapter: pi-http\r\nX-ACP-Fallback-Model: build\r\n\r\n")
				_, _ = rw.WriteString(`{"jsonrpc":"2.0","method":"gateway/fallback","params":{"stop_cause":"quota_exceeded","fallback_provider":"deepinfra","fallback_adapter":"pi-http","fallback_model":"build","sandbox_preserved":true,"probe":true}}` + "\n")
				_ = rw.Flush()
				return
			}
			if r.Header.Get("X-Ortus-Provider") != "deepinfra" || r.Header.Get("X-Session-Token") != "sess-mint-tok" {
				_, _ = rw.WriteString("HTTP/1.1 400 Bad Request\r\nContent-Length: 11\r\n\r\nbad headers")
				_ = rw.Flush()
				return
			}
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: acp-gateway-stdio/1\r\n" +
				"X-ACP-Provider: deepinfra\r\nX-ACP-Adapter: pi-http\r\nX-ACP-Model: build\r\n\r\n")
			_ = rw.Flush()

			for {
				line, rerr := rw.ReadString('\n')
				if rerr != nil {
					return
				}
				switch {
				case strings.Contains(line, `"method":"initialize"`):
					_, _ = rw.WriteString(`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}` + "\n")
				case strings.Contains(line, `"method":"session/new"`):
					_, _ = rw.WriteString(`{"jsonrpc":"2.0","id":2,"result":{"sessionId":"pi-fb-1"}}` + "\n")
				case strings.Contains(line, `"method":"session/prompt"`):
					rawMCP, terr := callTunnelReadFile()
					if terr != nil {
						_, _ = rw.WriteString(`{"jsonrpc":"2.0","id":3,"error":{"code":-32000,"message":"tunnel failed"}}` + "\n")
					} else {
						// Stream the reply across small token chunks (matching real pi-http SSE)
						// so the probe must reassemble agent_message_chunk deltas rather than
						// matching raw NDJSON lines.
						const chunkSize = 5
						for i := 0; i < len(rawMCP); i += chunkSize {
							end := min(i+chunkSize, len(rawMCP))
							_, _ = rw.WriteString(`{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":` + jsonQuote(rawMCP[i:end]) + `}}}}` + "\n")
						}
						_, _ = rw.WriteString(`{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}` + "\n")
					}
				case strings.Contains(line, `"method":"session/close"`):
					_, _ = rw.WriteString(`{"jsonrpc":"2.0","id":4,"result":{}}` + "\n")
					_ = rw.Flush()
					return
				}
				_ = rw.Flush()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer func() {
		tunnelMu.Lock()
		if tunnelCon != nil {
			_ = tunnelCon.Close()
		}
		tunnelMu.Unlock()
		fakeACP.Close()
	}()

	r, err := NewRunner(Config{
		Env:              "metal",
		AuthMode:         "bearer",
		ControlURL:       fakeControl.URL,
		ACPURL:           fakeACP.URL,
		ControlTokenFile: writeTempToken(t, ctrlTok),
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	res, err := probeInteractiveProviderFallback(context.Background(), r, FlowSpec{ID: "flow.interactive.provider_fallback"})
	if err != nil {
		t.Fatalf("probeInteractiveProviderFallback: %v", err)
	}
	if !strings.Contains(res.Detail, "agy -> deepinfra (pi-http, model=build)") {
		t.Fatalf("unexpected detail: %q", res.Detail)
	}
	if !revoked.Load() {
		t.Fatal("expected minted session token to be revoked in defer")
	}
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func jsonQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
