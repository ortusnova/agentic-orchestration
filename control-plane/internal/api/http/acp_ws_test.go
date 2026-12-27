package apihttp

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

type testWSClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialTestACPWS(t *testing.T, baseURL string, headers http.Header) (*testWSClient, int, error) {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, 0, err
	}
	conn, err := net.DialTimeout("tcp", u.Host, 3*time.Second)
	if err != nil {
		return nil, 0, err
	}
	keyBytes := make([]byte, 16)
	_, _ = rand.Read(keyBytes)
	secKey := base64.StdEncoding.EncodeToString(keyBytes)

	var sb strings.Builder
	sb.WriteString("GET " + PathACPWebSocket + " HTTP/1.1\r\n")
	sb.WriteString("Host: " + u.Host + "\r\n")
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	sb.WriteString("Sec-WebSocket-Key: " + secKey + "\r\n")
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, vals := range headers {
		for _, v := range vals {
			sb.WriteString(k + ": " + v + "\r\n")
		}
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, resp.StatusCode, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != computeACPWSAccept(secKey) {
		_ = conn.Close()
		return nil, resp.StatusCode, fmt.Errorf("bad Sec-WebSocket-Accept %q", got)
	}
	return &testWSClient{conn: conn, br: br}, resp.StatusCode, nil
}

func (c *testWSClient) writeMaskedFrame(fin bool, opcode byte, payload []byte) error {
	var hdr [14]byte
	if fin {
		hdr[0] = 0x80 | (opcode & 0x0F)
	} else {
		hdr[0] = opcode & 0x0F
	}
	n := len(payload)
	var offset int
	switch {
	case n < 126:
		hdr[1] = 0x80 | byte(n)
		offset = 2
	case n <= 0xFFFF:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		offset = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		offset = 10
	}
	mask := hdr[offset : offset+4]
	_, _ = rand.Read(mask)
	offset += 4

	masked := make([]byte, n)
	for i := range n {
		masked[i] = payload[i] ^ mask[i&3]
	}
	if _, err := c.conn.Write(hdr[:offset]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

func (c *testWSClient) sendJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.writeMaskedFrame(true, wsOpcodeText, b)
}

func (c *testWSClient) readFrame() (byte, []byte, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	opcode := hdr[0] & 0x0F
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	payload := make([]byte, int(length))
	if length > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return 0, nil, err
		}
	}
	return opcode, payload, nil
}

func (c *testWSClient) recvJSON(t *testing.T) map[string]any {
	t.Helper()
	op, payload, err := c.readFrame()
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if op != wsOpcodeText {
		t.Fatalf("expected text frame, got opcode 0x%x", op)
	}
	var out map[string]any
	if err := json.Unmarshal(payload, &out); err != nil {
		t.Fatalf("unmarshal WS JSON %q: %v", string(payload), err)
	}
	return out
}

func (c *testWSClient) Close() error {
	_ = c.writeMaskedFrame(true, wsOpcodeClose, []byte{0x03, 0xe8})
	return c.conn.Close()
}

func TestACPWebSocketAuthAndCSRFProtection(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 13, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Unauthenticated upgrade rejected with 401.
	_, status, err := dialTestACPWS(t, srv.URL, http.Header{})
	if err == nil || status != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated WS, got status=%d err=%v", status, err)
	}

	// 2. Cross-origin Authentik proxy WS upgrade rejected with 403 csrf_forbidden.
	crossOrigin := http.Header{
		"X-authentik-username": {"alice"},
		"X-authentik-groups":   {"eng"},
		"Origin":               {"https://evil.example"},
	}
	_, status, err = dialTestACPWS(t, srv.URL, crossOrigin)
	if err == nil || status != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin WS upgrade, got status=%d err=%v", status, err)
	}

	// 3. Missing Origin on Authentik proxy WS upgrade rejected with 403.
	missingOrigin := http.Header{
		"X-authentik-username": {"alice"},
		"X-authentik-groups":   {"eng"},
	}
	_, status, err = dialTestACPWS(t, srv.URL, missingOrigin)
	if err == nil || status != http.StatusForbidden {
		t.Fatalf("expected 403 for proxy WS missing Origin, got status=%d err=%v", status, err)
	}

	// 4. Non-cookie Bearer token (like `ao acp-proxy`) connects cleanly without Origin.
	ws, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-alice"},
	})
	if err != nil {
		t.Fatalf("expected Bearer WS upgrade to succeed: %v", err)
	}
	defer func() { _ = ws.Close() }()

	if err := ws.sendJSON(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}}); err != nil {
		t.Fatalf("send initialize: %v", err)
	}
	reply := ws.recvJSON(t)
	res, _ := reply["result"].(map[string]any)
	if res["principal"] != "user:alice" || res["sessionMode"] != SessionModeInteractive {
		t.Fatalf("unexpected initialize result: %+v", reply)
	}
}

func TestACPWebSocketFullTurnStreamingResumeCancelAndIsolation(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 13, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)

	// Custom promptRunner that supports cancellation when prompt contains "slow".
	mgr.promptRunner = func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error) {
		if strings.Contains(promptText, "slow") {
			onUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "working..."}})
			<-ctx.Done()
			return nil, ctx.Err()
		}
		onUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "echo:" + promptText}})
		return map[string]any{"stopReason": "end_turn", "output": "echo:" + promptText}, nil
	}

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	aliceHeaders := http.Header{
		"X-authentik-username":     {"alice"},
		"X-authentik-groups":       {"eng"},
		DefaultProxyTenantIDHeader: {string(testTenantID)},
		"Origin":                   {srv.URL},
	}
	wsAlice, _, err := dialTestACPWS(t, srv.URL, aliceHeaders)
	if err != nil {
		t.Fatalf("dial alice WS: %v", err)
	}
	defer func() { _ = wsAlice.Close() }()

	// Verify Ping -> Pong control frame handling.
	if err := wsAlice.writeMaskedFrame(true, wsOpcodePing, []byte("ping-1")); err != nil {
		t.Fatalf("send ping: %v", err)
	}
	op, pongPayload, err := wsAlice.readFrame()
	if err != nil || op != wsOpcodePong || string(pongPayload) != "ping-1" {
		t.Fatalf("expected Pong 'ping-1', got op=0x%x payload=%q err=%v", op, string(pongPayload), err)
	}

	// Send fragmented session/new request to verify RFC 6455 continuation frames.
	newPayload := `{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"profile":"standard","workspaceUri":"scratch://alice"}}`
	if err := wsAlice.writeMaskedFrame(false, wsOpcodeText, []byte(newPayload[:32])); err != nil {
		t.Fatalf("send frag 1: %v", err)
	}
	if err := wsAlice.writeMaskedFrame(true, wsOpcodeContinuation, []byte(newPayload[32:])); err != nil {
		t.Fatalf("send frag 2: %v", err)
	}
	newResp := wsAlice.recvJSON(t)
	newRes, _ := newResp["result"].(map[string]any)
	sid := asString(newRes["sessionId"])
	if sid == "" {
		t.Fatalf("expected sessionId from session/new, got %+v", newResp)
	}

	// session/prompt streams session/update + final result.
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": sid,
			"prompt":    []map[string]any{{"type": "text", "text": "hello acp"}},
		},
	}); err != nil {
		t.Fatalf("send prompt: %v", err)
	}
	msg1 := wsAlice.recvJSON(t)
	msg2 := wsAlice.recvJSON(t)
	if msg1["method"] != "session/update" {
		t.Fatalf("expected first frame to be session/update notification, got %+v", msg1)
	}
	pRes, _ := msg2["result"].(map[string]any)
	if msg2["id"] != float64(3) || pRes["stopReason"] != "end_turn" {
		t.Fatalf("expected final prompt result for id=3, got %+v", msg2)
	}

	// Concurrent slow prompt + session/cancel.
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": sid, "prompt": "slow task"},
	}); err != nil {
		t.Fatalf("send slow prompt: %v", err)
	}
	// Wait for initial streaming update before cancelling.
	slowUpd := wsAlice.recvJSON(t)
	if slowUpd["method"] != "session/update" {
		t.Fatalf("expected slow streaming update, got %+v", slowUpd)
	}
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "session/cancel",
		"params":  map[string]any{"sessionId": sid},
	}); err != nil {
		t.Fatalf("send cancel: %v", err)
	}
	// Receive both cancel result (id=5) and cancelled prompt result (id=4) in either order.
	gotByID := map[float64]map[string]any{}
	for len(gotByID) < 2 {
		m := wsAlice.recvJSON(t)
		if id, ok := m["id"].(float64); ok {
			gotByID[id] = m
		}
	}
	if gotByID[4]["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("expected cancelled prompt result, got %+v", gotByID[4])
	}

	// Cross-user isolation: Bob cannot load Alice's session over WS.
	wsBob, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"X-authentik-username":     {"bob"},
		"X-authentik-groups":       {"eng"},
		DefaultProxyTenantIDHeader: {string(testTenantID)},
		"Origin":                   {srv.URL},
	})
	if err != nil {
		t.Fatalf("dial bob WS: %v", err)
	}
	defer func() { _ = wsBob.Close() }()

	if err := wsBob.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "session/load",
		"params":  map[string]any{"sessionId": sid},
	}); err != nil {
		t.Fatalf("bob session/load: %v", err)
	}
	bobErr := wsBob.recvJSON(t)
	errObj, _ := bobErr["error"].(map[string]any)
	if errObj == nil || errObj["code"] != float64(-32003) {
		t.Fatalf("expected JSON-RPC -32003 session_forbidden for bob, got %+v", bobErr)
	}

	// Hibernate Alice's session and verify session/load auto-resumes & replays history!
	if _, err := mgr.Hibernate(context.Background(), testOperatorAlice(), sid); err != nil {
		t.Fatalf("Hibernate: %v", err)
	}
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "session/load",
		"params":  map[string]any{"sessionId": sid},
	}); err != nil {
		t.Fatalf("alice session/load: %v", err)
	}
	replayed := 0
	var loadResp map[string]any
	for range 10 {
		m := wsAlice.recvJSON(t)
		if m["method"] == "session/update" {
			replayed++
			continue
		}
		if m["id"] == float64(6) {
			loadResp = m
			break
		}
	}
	if replayed == 0 || loadResp == nil || loadResp["result"].(map[string]any)["resumed"] != true {
		t.Fatalf("expected replayed updates (%d) and resumed=true, got %+v", replayed, loadResp)
	}
}

type fakeACPStream struct {
	mu     sync.Mutex
	inCh   chan []byte
	outCh  chan []byte
	closed atomic.Bool
}

func newFakeACPStream() *fakeACPStream {
	return &fakeACPStream{
		inCh:  make(chan []byte, 16),
		outCh: make(chan []byte, 16),
	}
}

func (f *fakeACPStream) Send(ctx context.Context, frame []byte) error {
	if f.closed.Load() {
		return errors.New("stream closed")
	}
	cp := append([]byte(nil), frame...)
	select {
	case f.inCh <- cp:
		// Echo an upstream session/update and JSON-RPC result back to client.
		var msg map[string]any
		if json.Unmarshal(cp, &msg) == nil {
			params, _ := msg["params"].(map[string]any)
			sid := extractRPCParamSessionID(params)
			upd, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": sid,
					"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "from-upstream"}},
				},
			})
			res, _ := json.Marshal(rpcResultFrame(msg["id"], map[string]any{"stopReason": "end_turn", "upstream": true}))
			f.outCh <- upd
			f.outCh <- res
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeACPStream) Recv(ctx context.Context) ([]byte, error) {
	select {
	case b, ok := <-f.outCh:
		if !ok {
			return nil, io.EOF
		}
		return b, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeACPStream) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.CompareAndSwap(false, true) {
		close(f.outCh)
	}
	return nil
}

type fakeACPDialer struct {
	mu      sync.Mutex
	streams []*fakeACPStream
}

func (d *fakeACPDialer) DialSession(_ context.Context, _ domain.Session, _ domain.Principal) (ACPStream, error) {
	st := newFakeACPStream()
	d.mu.Lock()
	d.streams = append(d.streams, st)
	d.mu.Unlock()
	return st, nil
}

func TestACPWebSocketUpstreamStreamBridgeAndCleanShutdown(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 13, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)
	dialer := &fakeACPDialer{}

	alice := testOperatorAlice()
	created, err := mgr.Create(context.Background(), alice, CreateSessionRequest{
		SessionID:    "isess-bridge-1",
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{
		Manager: mgr,
		Dialer:  dialer,
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	baseGoroutines := runtime.NumGoroutine()

	ws, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-alice"},
	})
	if err != nil {
		t.Fatalf("dial WS: %v", err)
	}

	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      42,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": created.Session.ID, "prompt": "via upstream"},
	}); err != nil {
		t.Fatalf("send prompt: %v", err)
	}
	upd := ws.recvJSON(t)
	res := ws.recvJSON(t)
	if upd["method"] != "session/update" {
		t.Fatalf("expected upstream session/update, got %+v", upd)
	}
	if res["id"] != float64(42) || res["result"].(map[string]any)["upstream"] != true {
		t.Fatalf("expected upstream result for id=42, got %+v", res)
	}

	// Close client WS and verify upstream stream is closed and goroutines settle cleanly.
	_ = ws.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		dialer.mu.Lock()
		allClosed := len(dialer.streams) == 1 && dialer.streams[0].closed.Load()
		dialer.mu.Unlock()
		if allClosed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	dialer.mu.Lock()
	if len(dialer.streams) != 1 || !dialer.streams[0].closed.Load() {
		dialer.mu.Unlock()
		t.Fatal("expected upstream ACPStream to be closed on WS disconnect")
	}
	dialer.mu.Unlock()

	// Sanity check goroutines didn't grow unbounded.
	time.Sleep(20 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > baseGoroutines+4 {
		t.Fatalf("potential goroutine leak: before=%d after=%d", baseGoroutines, after)
	}
}
