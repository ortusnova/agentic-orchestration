package intake

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// testWSConn is a minimal RFC 6455 server-side connection helper for httptest
// mock servers.
type testWSConn struct {
	conn net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
}

func upgradeTestWS(t *testing.T, w http.ResponseWriter, r *http.Request) *testWSConn {
	t.Helper()
	secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if secKey == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
		return nil
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return nil
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		t.Errorf("hijack failed: %v", err)
		return nil
	}
	accept := computeWebSocketAccept(secKey)
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := io.WriteString(conn, resp); err != nil {
		_ = conn.Close()
		t.Errorf("write 101 response: %v", err)
		return nil
	}
	return &testWSConn{conn: conn, br: rw.Reader}
}

func (s *testWSConn) close() { _ = s.conn.Close() }

func (s *testWSConn) writeFrame(fin bool, opcode WSMessageType, masked bool, payload []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()

	b0 := byte(opcode)
	if fin {
		b0 |= 0x80
	}
	n := len(payload)
	var hdr []byte
	maskBit := byte(0)
	if masked {
		maskBit = 0x80
	}
	switch {
	case n <= 125:
		hdr = []byte{b0, maskBit | byte(n)}
	case n <= 65535:
		hdr = make([]byte, 4)
		hdr[0] = b0
		hdr[1] = maskBit | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
	default:
		hdr = make([]byte, 10)
		hdr[0] = b0
		hdr[1] = maskBit | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
	}
	if masked {
		maskKey := []byte{0x12, 0x34, 0x56, 0x78}
		hdr = append(hdr, maskKey...)
		out := make([]byte, n)
		for i := range n {
			out[i] = payload[i] ^ maskKey[i%4]
		}
		payload = out
	}
	if _, err := s.conn.Write(hdr); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := s.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (s *testWSConn) writeText(text string) error {
	return s.writeFrame(true, WSTextMessage, false, []byte(text))
}

func (s *testWSConn) readClientFrame() (WSMessageType, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(s.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode := WSMessageType(hdr[0] & 0x0f)
	masked := (hdr[1] & 0x80) != 0
	if !masked {
		return 0, nil, errors.New("client frame was not masked")
	}
	var payloadLen uint64
	switch lenByte := hdr[1] & 0x7f; lenByte {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(s.br, ext[:]); err != nil {
			return 0, nil, err
		}
		payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(s.br, ext[:]); err != nil {
			return 0, nil, err
		}
		payloadLen = binary.BigEndian.Uint64(ext[:])
	default:
		payloadLen = uint64(lenByte)
	}
	var maskKey [4]byte
	if _, err := io.ReadFull(s.br, maskKey[:]); err != nil {
		return 0, nil, err
	}
	payload := make([]byte, int(payloadLen))
	if _, err := io.ReadFull(s.br, payload); err != nil {
		return 0, nil, err
	}
	for i := range payload {
		payload[i] ^= maskKey[i%4]
	}
	return opcode, payload, nil
}

func httpToWSURL(raw string) string {
	if rest, ok := strings.CutPrefix(raw, "https://"); ok {
		return "wss://" + rest
	}
	return "ws://" + strings.TrimPrefix(raw, "http://")
}

func TestWSClientRoundTripFragmentsPingAndClose(t *testing.T) {
	pongCh := make(chan string, 1)
	echoCh := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws := upgradeTestWS(t, w, r)
		if ws == nil {
			return
		}
		defer ws.close()

		// 1. Send a fragmented text message with an interleaved Ping frame.
		if err := ws.writeFrame(false, WSTextMessage, false, []byte("hello ")); err != nil {
			return
		}
		if err := ws.writeFrame(true, wsOpPing, false, []byte("ping-1")); err != nil {
			return
		}
		if err := ws.writeFrame(true, wsOpContinuation, false, []byte("world")); err != nil {
			return
		}

		// Read auto-pong followed by client echo.
		for range 2 {
			op, data, err := ws.readClientFrame()
			if err != nil {
				return
			}
			switch op {
			case wsOpPong:
				pongCh <- string(data)
			case WSTextMessage:
				echoCh <- string(data)
			}
		}

		// Send RFC 6455 Close frame.
		closePayload := make([]byte, 2+len("bye"))
		binary.BigEndian.PutUint16(closePayload[:2], WSCloseGoingAway)
		copy(closePayload[2:], "bye")
		_ = ws.writeFrame(true, wsOpClose, false, closePayload)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := DialWS(ctx, httpToWSURL(srv.URL), WSConfig{ReadLimit: 4096})
	if err != nil {
		t.Fatalf("DialWS failed: %v", err)
	}
	defer func() { _ = conn.Close(WSCloseNormalClosure, "") }()

	msgType, payload, err := conn.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("ReadMessage failed: %v", err)
	}
	if msgType != WSTextMessage || string(payload) != "hello world" {
		t.Fatalf("got (%v, %q), want (text, %q)", msgType, string(payload), "hello world")
	}

	if err := conn.WriteMessage(ctx, WSTextMessage, []byte("ack-from-client")); err != nil {
		t.Fatalf("WriteMessage failed: %v", err)
	}

	select {
	case got := <-pongCh:
		if got != "ping-1" {
			t.Fatalf("pong payload = %q, want ping-1", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for automatic pong")
	}

	select {
	case got := <-echoCh:
		if got != "ack-from-client" {
			t.Fatalf("client echo = %q, want ack-from-client", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client text frame")
	}

	_, _, err = conn.ReadMessage(ctx)
	var closeErr *WSCloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("expected *WSCloseError, got %v", err)
	}
	if closeErr.Code != WSCloseGoingAway || closeErr.Reason != "bye" {
		t.Fatalf("close error = (%d, %q), want (1001, bye)", closeErr.Code, closeErr.Reason)
	}
}

func TestWSClientTLSAndMediumPayload(t *testing.T) {
	big := bytes.Repeat([]byte("a"), 2000) // exercises 16-bit extended payload length (126)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws := upgradeTestWS(t, w, r)
		if ws == nil {
			return
		}
		defer ws.close()

		_ = ws.writeFrame(true, WSBinaryMessage, false, big)
		op, data, err := ws.readClientFrame()
		if err != nil {
			return
		}
		if op == WSBinaryMessage && bytes.Equal(data, big) {
			_ = ws.writeText("ok")
		}
	}))
	defer srv.Close()

	tlsCfg := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := DialWS(ctx, httpToWSURL(srv.URL), WSConfig{TLSConfig: tlsCfg})
	if err != nil {
		t.Fatalf("DialWS wss failed: %v", err)
	}
	defer func() { _ = conn.Close(WSCloseNormalClosure, "") }()

	mt, got, err := conn.ReadMessage(ctx)
	if err != nil || mt != WSBinaryMessage || !bytes.Equal(got, big) {
		t.Fatalf("binary read failed: mt=%v len=%d err=%v", mt, len(got), err)
	}
	if err := conn.WriteMessage(ctx, WSBinaryMessage, big); err != nil {
		t.Fatalf("binary write failed: %v", err)
	}
	_, ack, err := conn.ReadMessage(ctx)
	if err != nil || string(ack) != "ok" {
		t.Fatalf("ack read = (%q, %v), want ok", string(ack), err)
	}
}

func TestWSClientReadLimitAndProtocolFailClosed(t *testing.T) {
	t.Run("rejects_oversized_frame", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ws := upgradeTestWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()
			_ = ws.writeText(strings.Repeat("x", 128))
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		conn, err := DialWS(ctx, httpToWSURL(srv.URL), WSConfig{ReadLimit: 64})
		if err != nil {
			t.Fatalf("DialWS: %v", err)
		}
		defer func() { _ = conn.Close(WSCloseNormalClosure, "") }()

		_, _, err = conn.ReadMessage(ctx)
		if !errors.Is(err, ErrWSMessageTooLarge) {
			t.Fatalf("err = %v, want ErrWSMessageTooLarge", err)
		}
	})

	t.Run("rejects_masked_server_frame", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ws := upgradeTestWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()
			_ = ws.writeFrame(true, WSTextMessage, true, []byte("bad"))
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		conn, err := DialWS(ctx, httpToWSURL(srv.URL), WSConfig{})
		if err != nil {
			t.Fatalf("DialWS: %v", err)
		}
		defer func() { _ = conn.Close(WSCloseNormalClosure, "") }()

		_, _, err = conn.ReadMessage(ctx)
		if !errors.Is(err, ErrWSProtocol) {
			t.Fatalf("err = %v, want ErrWSProtocol", err)
		}
	})

	t.Run("rejects_bad_sec_websocket_accept", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hj := w.(http.Hijacker)
			conn, _, err := hj.Hijack()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: invalid\r\n\r\n")
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := DialWS(ctx, httpToWSURL(srv.URL), WSConfig{})
		if !errors.Is(err, ErrWSProtocol) {
			t.Fatalf("err = %v, want ErrWSProtocol", err)
		}
	})
}
