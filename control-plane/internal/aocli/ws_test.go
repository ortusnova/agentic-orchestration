package aocli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Minimal RFC 6455 test server helper using Hijacker (pure stdlib).
func writeServerWSFrame(w io.Writer, fin bool, opcode byte, payload []byte) error {
	b0 := opcode & 0x0F
	if fin {
		b0 |= 0x80
	}
	hdr := []byte{b0}
	n := len(payload)
	switch {
	case n < 126:
		hdr = append(hdr, byte(n))
	case n < 65536:
		hdr = append(hdr, 126, 0, 0)
		binary.BigEndian.PutUint16(hdr[len(hdr)-2:], uint16(n))
	default:
		hdr = append(hdr, 127, 0, 0, 0, 0, 0, 0, 0, 0)
		binary.BigEndian.PutUint64(hdr[len(hdr)-8:], uint64(n))
	}
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func readClientWSFrame(r *bufio.Reader) (byte, []byte, error) {
	var head [2]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return 0, nil, err
	}
	opcode := head[0] & 0x0F
	masked := (head[1] & 0x80) != 0
	length := uint64(head[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	data := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, data); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range data {
				data[i] ^= mask[i%4]
			}
		}
	}
	return opcode, data, nil
}

func TestACPProxyWebSocketRoundTripWithAuthPingAndFragmentation(t *testing.T) {
	var gotAuth string
	var gotPath string
	pongReceived := make(chan string, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
		if secKey == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		accept := computeWSAccept(secKey)
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: " + accept + "\r\n\r\n")
		_ = rw.Flush()

		// Send a server ping first to verify automatic pong handling.
		_ = writeServerWSFrame(conn, true, wsOpPing, []byte("hb"))

		for {
			op, data, err := readClientWSFrame(rw.Reader)
			if err != nil {
				return
			}
			switch op {
			case wsOpPong:
				select {
				case pongReceived <- string(data):
				default:
				}
			case wsOpClose:
				_ = writeServerWSFrame(conn, true, wsOpClose, nil)
				return
			case wsOpText:
				var req map[string]any
				if json.Unmarshal(data, &req) != nil {
					continue
				}
				reply, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      req["id"],
					"result": map[string]any{
						"echo_method": req["method"],
					},
				})
				// Send as two fragmented frames to exercise continuation reassembly.
				mid := len(reply) / 2
				_ = writeServerWSFrame(conn, false, wsOpText, reply[:mid])
				_ = writeServerWSFrame(conn, true, wsOpContinuation, reply[mid:])
			}
		}
	}))
	defer srv.Close()

	wsURL, err := DeriveACPWSURL(srv.URL)
	if err != nil {
		t.Fatalf("DeriveACPWSURL: %v", err)
	}
	if !strings.HasSuffix(wsURL, "/api/v1/acp") {
		t.Fatalf("expected /api/v1/acp suffix, got %q", wsURL)
	}

	hdrs := http.Header{}
	hdrs.Set("Authorization", "Bearer test-acp-tok")

	stdinData := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n" +
		`{"jsonrpc":"2.0","id":"req-2","method":"session/prompt","params":{"text":"hello"}}` + "\n"
	var stdout bytes.Buffer

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = RunACPProxy(ctx, ACPProxyOptions{
		WSURL:        wsURL,
		Headers:      hdrs,
		Stdin:        strings.NewReader(stdinData),
		Stdout:       &stdout,
		DrainTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("RunACPProxy: %v", err)
	}

	if gotAuth != "Bearer test-acp-tok" {
		t.Fatalf("expected Bearer auth header, got %q", gotAuth)
	}
	if gotPath != "/api/v1/acp" {
		t.Fatalf("expected /api/v1/acp path, got %q", gotPath)
	}

	select {
	case p := <-pongReceived:
		if p != "hb" {
			t.Fatalf("expected pong payload 'hb', got %q", p)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("expected automatic pong reply to server ping")
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSON-RPC responses, got %d: %q", len(lines), stdout.String())
	}
	var r1, r2 map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &r1); err != nil {
		t.Fatalf("decode line 0: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &r2); err != nil {
		t.Fatalf("decode line 1: %v", err)
	}
	if r1["result"].(map[string]any)["echo_method"] != "initialize" {
		t.Fatalf("unexpected response 1: %+v", r1)
	}
	if r2["result"].(map[string]any)["echo_method"] != "session/prompt" {
		t.Fatalf("unexpected response 2: %+v", r2)
	}
}

func TestDialWSRejectsUnauthorizedWithStatusError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srv.Close()

	wsURL, _ := DeriveACPWSURL(srv.URL)
	_, err := DialWS(context.Background(), wsURL, WSConfig{})
	var statusErr *WSStatusError
	if !errors.As(err, &statusErr) {
		t.Fatalf("expected WSStatusError, got %T: %v", err, err)
	}
	if statusErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", statusErr.StatusCode)
	}
}

func TestRunACPProxyBidirectionalPermissionRequestAndResponse(t *testing.T) {
	permOutcomeCh := make(chan string, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Sec-WebSocket-Key")
		rc := http.NewResponseController(w)
		conn, rw, err := rc.Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer func() { _ = conn.Close() }()

		accept := computeWSAccept(key)
		_, _ = io.WriteString(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+accept+"\r\n\r\n")
		_ = rw.Flush()

		for {
			op, data, err := readClientWSFrame(rw.Reader)
			if err != nil {
				return
			}
			if op == wsOpClose {
				_ = writeServerWSFrame(conn, true, wsOpClose, nil)
				return
			}
			if op != wsOpText {
				continue
			}
			var msg map[string]any
			if json.Unmarshal(data, &msg) != nil {
				continue
			}
			switch msg["method"] {
			case "session/prompt":
				// Server sends a server->client JSON-RPC request before completing prompt.
				permReq := `{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{"sessionId":"s1"}}`
				_ = writeServerWSFrame(conn, true, wsOpText, []byte(permReq))
			case nil:
				if msg["id"] == "perm-1" {
					res := msg["result"].(map[string]any)
					out := res["outcome"].(map[string]any)
					permOutcomeCh <- fmt.Sprint(out["optionId"])
					promptRes := `{"jsonrpc":"2.0","id":1,"result":{"stopReason":"end_turn"}}`
					_ = writeServerWSFrame(conn, true, wsOpText, []byte(promptRes))
				}
			}
		}
	}))
	defer srv.Close()

	wsURL, err := DeriveACPWSURL(srv.URL)
	if err != nil {
		t.Fatalf("DeriveACPWSURL: %v", err)
	}

	stdinR, stdinW := io.Pipe()
	stdoutR, stdoutW := io.Pipe()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	proxyErrCh := make(chan error, 1)
	go func() {
		proxyErrCh <- RunACPProxy(ctx, ACPProxyOptions{
			WSURL:        wsURL,
			Stdin:        stdinR,
			Stdout:       stdoutW,
			DrainTimeout: 2 * time.Second,
		})
		_ = stdoutW.Close()
	}()

	// Send session/prompt, read server->client session/request_permission, send response, read prompt result.
	if _, err := io.WriteString(stdinW, `{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"sessionId":"s1","prompt":"hi"}}`+"\n"); err != nil {
		t.Fatalf("write prompt: %v", err)
	}
	br := bufio.NewReader(stdoutR)
	line1, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read perm request: %v", err)
	}
	var permMsg map[string]any
	if err := json.Unmarshal([]byte(line1), &permMsg); err != nil {
		t.Fatalf("decode perm request: %v", err)
	}
	if permMsg["method"] != "session/request_permission" || permMsg["id"] != "perm-1" {
		t.Fatalf("unexpected server request: %+v", permMsg)
	}

	if _, err := io.WriteString(stdinW, `{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}`+"\n"); err != nil {
		t.Fatalf("write perm response: %v", err)
	}
	_ = stdinW.Close()

	line2, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read prompt result: %v", err)
	}
	var resMsg map[string]any
	if err := json.Unmarshal([]byte(line2), &resMsg); err != nil {
		t.Fatalf("decode prompt result: %v", err)
	}
	if resMsg["id"] != float64(1) || resMsg["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("unexpected prompt result: %+v", resMsg)
	}

	if gotOpt := <-permOutcomeCh; gotOpt != "allow-once" {
		t.Fatalf("server received optionId = %q, want allow-once", gotOpt)
	}
	if err := <-proxyErrCh; err != nil {
		t.Fatalf("RunACPProxy returned error: %v", err)
	}
}
