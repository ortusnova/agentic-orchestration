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
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/authtest"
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

func TestACPWebSocketInitializeNegotiationAndCapabilities(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 13, 0, 0, 0, time.UTC))
	mgr, _, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ws, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-alice"},
	})
	if err != nil {
		t.Fatalf("dial WS: %v", err)
	}
	defer func() { _ = ws.Close() }()

	// Client requesting ACP v2 preview negotiates cleanly down to supported v1.
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": 2,
			"clientInfo":      map[string]any{"name": "t3code", "version": "0.1.0"},
		},
	}); err != nil {
		t.Fatalf("send initialize: %v", err)
	}
	reply := ws.recvJSON(t)
	res, _ := reply["result"].(map[string]any)
	if res["protocolVersion"] != float64(1) {
		t.Fatalf("protocolVersion = %v, want 1", res["protocolVersion"])
	}
	caps, _ := res["agentCapabilities"].(map[string]any)
	if caps["loadSession"] != true {
		t.Fatalf("expected loadSession=true, got %+v", caps)
	}
	sessCaps, _ := caps["sessionCapabilities"].(map[string]any)
	for _, capKey := range []string{"list", "resume", "close"} {
		if _, ok := sessCaps[capKey].(map[string]any); !ok {
			t.Fatalf("expected sessionCapabilities.%s object, got %+v", capKey, sessCaps)
		}
	}
	promptCaps, _ := caps["promptCapabilities"].(map[string]any)
	if promptCaps["text"] != true || promptCaps["embeddedContext"] != true {
		t.Fatalf("unexpected promptCapabilities: %+v", promptCaps)
	}
	if authMethods, ok := res["authMethods"].([]any); !ok || len(authMethods) != 0 {
		t.Fatalf("expected empty authMethods slice, got %#v", res["authMethods"])
	}
}

func TestACPWebSocketSessionListCWDFilterCursorUsageAndLifecycle(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 13, 0, 0, 0, time.UTC))
	mgr, st, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	mgr.allowedModelsFn = func(_ context.Context, _ domain.Principal, _ string) ([]string, error) {
		return []string{"openai/gpt-5", "anthropic/claude-sonnet-4"}, nil
	}
	auth := newTestSessionAuthenticator(t)

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ws, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-alice"},
	})
	if err != nil {
		t.Fatalf("dial WS: %v", err)
	}
	defer func() { _ = ws.Close() }()

	// 1. session/new accepts cwd, title, mcpServers, and returns entitled model options.
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "session/new",
		"params": map[string]any{
			"sessionId":  "isess-fe-1",
			"cwd":        "/home/dev/myrepo",
			"title":      "Refactor ACP client",
			"mcpServers": []map[string]any{{"name": "local-ignored", "command": "npx"}},
		},
	}); err != nil {
		t.Fatalf("send session/new 1: %v", err)
	}
	new1 := ws.recvJSON(t)
	new1Res, _ := new1["result"].(map[string]any)
	if new1Res["sessionId"] != "isess-fe-1" {
		t.Fatalf("unexpected session/new 1 result: %+v", new1)
	}
	if opts, _ := new1Res["configOptions"].([]any); len(opts) == 0 {
		t.Fatalf("expected configOptions in session/new, got %+v", new1Res)
	} else {
		modelOpt, _ := opts[0].(map[string]any)
		modelItems, _ := modelOpt["options"].([]any)
		if len(modelItems) < 2 {
			t.Fatalf("expected entitled model options from allowedModelsFn, got %+v", modelOpt)
		}
	}

	// 2. Second session with no explicit title auto-derives title from first prompt,
	//    and handles embeddedContext resource blocks cleanly.
	clk.Advance(time.Minute)
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"sessionId": "isess-fe-2",
			"cwd":       "/home/dev/other-repo",
		},
	}); err != nil {
		t.Fatalf("send session/new 2: %v", err)
	}
	_ = ws.recvJSON(t)

	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": "isess-fe-2",
			"prompt": []map[string]any{
				{"type": "text", "text": "Inspect the websocket handler"},
				{"type": "resource", "resource": map[string]any{"uri": "file:///acp_ws.go", "text": "package apihttp"}},
			},
		},
	}); err != nil {
		t.Fatalf("send session/prompt: %v", err)
	}
	_ = ws.recvJSON(t) // session/update
	promptReply := ws.recvJSON(t)
	if promptReply["id"] != float64(3) {
		t.Fatalf("expected prompt result id=3, got %+v", promptReply)
	}

	// Record usage against isess-fe-2 to verify per-session usage in session/list.
	if err := st.WithTx(context.Background(), testTenantID, func(repos store.Repos) error {
		_, rerr := repos.Metering.RecordUsage(context.Background(), domain.UsageRecord{
			SessionID:    "isess-fe-2",
			Provider:     "openai",
			Model:        "openai/gpt-5",
			BillingMode:  "api",
			InputTokens:  500,
			OutputTokens: 250,
			CostUSD:      0.042,
			RecordedAt:   clk.Now(),
		})
		return rerr
	}); err != nil {
		t.Fatalf("RecordUsage: %v", err)
	}

	// 3. session/list with limit=1 returns RFC3339 updatedAt, real cwd, derived title, usage, and nextCursor.
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "session/list",
		"params":  map[string]any{"limit": 1},
	}); err != nil {
		t.Fatalf("send session/list page 1: %v", err)
	}
	list1 := ws.recvJSON(t)
	list1Res, _ := list1["result"].(map[string]any)
	nextCursor := asString(list1Res["nextCursor"])
	if nextCursor == "" {
		t.Fatalf("expected nextCursor when limit=1 and 2 sessions exist, got %+v", list1Res)
	}
	page1Sessions, _ := list1Res["sessions"].([]any)
	if len(page1Sessions) != 1 {
		t.Fatalf("expected 1 session on page 1, got %d", len(page1Sessions))
	}
	firstItem := page1Sessions[0].(map[string]any)
	if firstItem["sessionId"] != "isess-fe-2" {
		t.Fatalf("expected newest session isess-fe-2 first, got %+v", firstItem)
	}
	if firstItem["cwd"] != "/home/dev/other-repo" {
		t.Fatalf("cwd = %v, want /home/dev/other-repo", firstItem["cwd"])
	}
	if firstItem["title"] != "Inspect the websocket handler" {
		t.Fatalf("derived title = %q, want 'Inspect the websocket handler'", firstItem["title"])
	}
	if _, perr := time.Parse(time.RFC3339, asString(firstItem["updatedAt"])); perr != nil {
		t.Fatalf("updatedAt %q is not RFC3339: %v", firstItem["updatedAt"], perr)
	}
	usageObj, _ := firstItem["usage"].(map[string]any)
	if usageObj["totalTokens"] != float64(750) {
		t.Fatalf("expected usage.totalTokens=750, got %+v", usageObj)
	}

	// Fetch page 2 via cursor.
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "session/list",
		"params":  map[string]any{"limit": 1, "cursor": nextCursor},
	}); err != nil {
		t.Fatalf("send session/list page 2: %v", err)
	}
	list2 := ws.recvJSON(t)
	list2Res, _ := list2["result"].(map[string]any)
	if _, hasMore := list2Res["nextCursor"]; hasMore {
		t.Fatalf("expected no nextCursor on final page, got %+v", list2Res)
	}
	page2Sessions, _ := list2Res["sessions"].([]any)
	if len(page2Sessions) != 1 || page2Sessions[0].(map[string]any)["sessionId"] != "isess-fe-1" {
		t.Fatalf("unexpected page 2 sessions: %+v", page2Sessions)
	}

	// Filter session/list by cwd (with trailing slash normalization).
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "session/list",
		"params":  map[string]any{"cwd": "/home/dev/myrepo/"},
	}); err != nil {
		t.Fatalf("send session/list cwd filter: %v", err)
	}
	listFiltered := ws.recvJSON(t)
	filtSessions, _ := listFiltered["result"].(map[string]any)["sessions"].([]any)
	if len(filtSessions) != 1 || filtSessions[0].(map[string]any)["sessionId"] != "isess-fe-1" {
		t.Fatalf("expected only isess-fe-1 for cwd filter, got %+v", filtSessions)
	}

	// 4. session/close hibernates isess-fe-2 cleanly; session/resume reopens WITHOUT replaying history;
	//    session/load replays BOTH user_message_chunk and agent_message_chunk.
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "session/close",
		"params":  map[string]any{"sessionId": "isess-fe-2"},
	}); err != nil {
		t.Fatalf("send session/close: %v", err)
	}
	closeResp := ws.recvJSON(t)
	closeRes, _ := closeResp["result"].(map[string]any)
	if closeRes["closed"] != true || closeRes["status"] != string(domain.SessionStatusHibernated) {
		t.Fatalf("unexpected session/close result: %+v", closeResp)
	}

	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      8,
		"method":  "session/resume",
		"params":  map[string]any{"sessionId": "isess-fe-2"},
	}); err != nil {
		t.Fatalf("send session/resume: %v", err)
	}
	// First frame MUST be the session/resume result (no history replay).
	resumeResp := ws.recvJSON(t)
	if resumeResp["id"] != float64(8) || resumeResp["result"].(map[string]any)["resumed"] != true {
		t.Fatalf("expected immediate session/resume response without replay, got %+v", resumeResp)
	}

	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      9,
		"method":  "session/load",
		"params":  map[string]any{"sessionId": "isess-fe-2"},
	}); err != nil {
		t.Fatalf("send session/load: %v", err)
	}
	var sawUserChunk, sawAgentChunk bool
	var loadResp map[string]any
	for range 10 {
		m := ws.recvJSON(t)
		if m["method"] == "session/update" {
			upd := m["params"].(map[string]any)["update"].(map[string]any)
			switch upd["sessionUpdate"] {
			case "user_message_chunk":
				sawUserChunk = true
			case "agent_message_chunk":
				sawAgentChunk = true
			}
			continue
		}
		if m["id"] == float64(9) {
			loadResp = m
			break
		}
	}
	if !sawUserChunk || !sawAgentChunk || loadResp == nil {
		t.Fatalf("expected both user_message_chunk (%v) and agent_message_chunk (%v) replay before loadResp (%+v)", sawUserChunk, sawAgentChunk, loadResp)
	}
}

func TestACPWebSocketBidirectionalPermissionAuditAndProtectedPathGuard(t *testing.T) {
	type permitCmd struct {
		ID     string
		Option string
	}

	var (
		mu             sync.Mutex
		nextSeq        int64
		subscribers    []chan string
		permCh         = make(chan permitCmd, 8)
		permToolPath   string
		permReqID      string
		permPromptText string
	)
	broadcast := func(ev map[string]any) {
		mu.Lock()
		nextSeq++
		seq := nextSeq
		ev["seq"] = seq
		raw, _ := json.Marshal(ev)
		frame := fmt.Sprintf("id: %d\ndata: %s\n\n", seq, raw)
		subs := append([]chan string(nil), subscribers...)
		mu.Unlock()
		for _, ch := range subs {
			select {
			case ch <- frame:
			default:
			}
		}
	}

	brokerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/events":
			ch := make(chan string, 32)
			mu.Lock()
			subscribers = append(subscribers, ch)
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = fmt.Fprint(w, ": connected\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-ch:
					_, _ = fmt.Fprint(w, frame)
					if flusher != nil {
						flusher.Flush()
					}
				}
			}

		case r.Method == http.MethodPost && r.URL.Path == "/commands":
			var cmd struct {
				Op     string `json:"op"`
				Text   string `json:"text"`
				ID     string `json:"id"`
				Option string `json:"option"`
			}
			_ = json.NewDecoder(r.Body).Decode(&cmd)
			w.Header().Set("Content-Type", "application/json")
			switch cmd.Op {
			case "prompt":
				mu.Lock()
				reqID := permReqID
				toolPath := permToolPath
				permPromptText = cmd.Text
				mu.Unlock()
				_, _ = fmt.Fprint(w, `{"type":"state","floor":"human"}`)
				go func() {
					broadcast(map[string]any{
						"type": "permission",
						"id":   reqID,
						"request": map[string]any{
							"toolCall": map[string]any{
								"toolCallId": "tc-" + reqID,
								"title":      "Edit " + toolPath,
								"kind":       "edit",
								"locations":  []map[string]any{{"path": toolPath}},
							},
							"options": []map[string]any{
								{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
								{"optionId": "reject-once", "name": "Reject once", "kind": "reject_once"},
							},
						},
					})
					decision := <-permCh
					broadcast(map[string]any{
						"type": "update",
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "permit=" + decision.Option},
						},
					})
					broadcast(map[string]any{
						"type":   "result",
						"op":     "prompt",
						"result": map[string]any{"stopReason": "end_turn"},
					})
				}()
			case "permit":
				permCh <- permitCmd{ID: cmd.ID, Option: cmd.Option}
				_, _ = fmt.Fprint(w, `{"type":"permission_resolved"}`)
			default:
				_, _ = fmt.Fprint(w, `{"type":"state"}`)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer brokerSrv.Close()

	clk := newTestSessionClock(time.Date(2026, 4, 15, 14, 0, 0, 0, time.UTC))
	mgr, st, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	mgr.brokerClient = brokerSrv.Client()
	// Also test production-style PromptRunner calling ForwardPromptToBroker so
	// context-propagated OnPermission bridging is exercised end-to-end.
	mgr.SetPromptRunner(func(ctx context.Context, sess domain.Session, promptText string, onUpdate func(map[string]any)) (map[string]any, error) {
		return mgr.ForwardPromptToBroker(ctx, sess, promptText, onUpdate)
	})
	auth := newTestSessionAuthenticator(t)

	alice := testOperatorAlice()
	created, err := mgr.Create(context.Background(), alice, CreateSessionRequest{
		SessionID:    "isess-perm-ws",
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := mgr.HandleBrokerCallback(authtest.ContextWithTenantID(context.Background(), testTenantID), created.Session.ID, BrokerCallbackRequest{
		BrokerURL: brokerSrv.URL,
		State:     "running",
	}); err != nil {
		t.Fatalf("HandleBrokerCallback: %v", err)
	}

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsAlice, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-alice"},
	})
	if err != nil {
		t.Fatalf("dial alice WS: %v", err)
	}
	defer func() { _ = wsAlice.Close() }()

	// 1. Unknown/forged JSON-RPC response ID fails closed (-32602).
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "forged-999",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}},
	}); err != nil {
		t.Fatalf("send forged response: %v", err)
	}
	forgedErr := wsAlice.recvJSON(t)
	if forgedErr["error"].(map[string]any)["code"] != float64(-32602) {
		t.Fatalf("expected -32602 for forged response ID, got %+v", forgedErr)
	}

	// 2. Normal workspace permission answered by session owner (operator):
	//    audits ApprovalRecord in approval_audit + forwards permit to broker + completes turn.
	mu.Lock()
	permReqID = "perm-normal-1"
	permToolPath = "src/main.go"
	mu.Unlock()
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": created.Session.ID, "prompt": "edit main.go"},
	}); err != nil {
		t.Fatalf("send prompt 1: %v", err)
	}
	permFrame := wsAlice.recvJSON(t)
	if permFrame["method"] != "session/request_permission" || permFrame["id"] != "perm-normal-1" {
		t.Fatalf("expected session/request_permission id=perm-normal-1, got %+v", permFrame)
	}

	// Unadvertised optionId fails closed (-32602) and keeps permission pending.
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "perm-normal-1",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "bogus-option"}},
	}); err != nil {
		t.Fatalf("send bogus option: %v", err)
	}
	bogusErr := wsAlice.recvJSON(t)
	if bogusErr["error"].(map[string]any)["code"] != float64(-32602) {
		t.Fatalf("expected -32602 for unadvertised optionId, got %+v", bogusErr)
	}

	// Valid allow-once unblocks the broker and completes the turn.
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "perm-normal-1",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}},
	}); err != nil {
		t.Fatalf("send allow-once response: %v", err)
	}
	upd1 := wsAlice.recvJSON(t)
	res1 := wsAlice.recvJSON(t)
	if upd1["method"] != "session/update" || res1["id"] != float64(10) {
		t.Fatalf("expected update + prompt result, got upd=%+v res=%+v", upd1, res1)
	}
	if res1["result"].(map[string]any)["output"] != "permit=allow-once" {
		t.Fatalf("expected broker to receive allow-once, got %+v", res1)
	}
	mu.Lock()
	gotPrompt := permPromptText
	mu.Unlock()
	if gotPrompt != "edit main.go" {
		t.Fatalf("broker prompt text = %q, want edit main.go", gotPrompt)
	}

	// 3. Protected path (.github/workflows/deploy.yml): operator MUST be denied
	//    (-32003 approver_required), and can still cancel it cleanly.
	mu.Lock()
	permReqID = "perm-protected-1"
	permToolPath = ".github/workflows/deploy.yml"
	mu.Unlock()
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      11,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": created.Session.ID, "prompt": "edit .github/workflows/deploy.yml"},
	}); err != nil {
		t.Fatalf("send prompt 2: %v", err)
	}
	permFrame2 := wsAlice.recvJSON(t)
	if permFrame2["method"] != "session/request_permission" || permFrame2["id"] != "perm-protected-1" {
		t.Fatalf("expected session/request_permission id=perm-protected-1, got %+v", permFrame2)
	}
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "perm-protected-1",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}},
	}); err != nil {
		t.Fatalf("send operator allow on protected path: %v", err)
	}
	protErr := wsAlice.recvJSON(t)
	protErrObj, _ := protErr["error"].(map[string]any)
	if protErrObj == nil || protErrObj["code"] != float64(-32003) {
		t.Fatalf("expected -32003 approver_required for protected path, got %+v", protErr)
	}

	// Operator cancels the protected-path permission cleanly.
	if err := wsAlice.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "perm-protected-1",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "cancelled"}},
	}); err != nil {
		t.Fatalf("send cancel on protected path: %v", err)
	}
	_ = wsAlice.recvJSON(t) // session/update
	res2 := wsAlice.recvJSON(t)
	if res2["id"] != float64(11) || res2["result"].(map[string]any)["output"] != "permit=cancel" {
		t.Fatalf("expected broker to receive cancel, got %+v", res2)
	}

	// 4. Approver CAN approve a permission targeting a protected path.
	wsApprover, _, err := dialTestACPWS(t, srv.URL, http.Header{
		"Authorization": {"Bearer op-bearer-admin"},
	})
	if err != nil {
		t.Fatalf("dial approver WS: %v", err)
	}
	defer func() { _ = wsApprover.Close() }()

	mu.Lock()
	permReqID = "perm-protected-2"
	permToolPath = ".github/workflows/deploy.yml"
	mu.Unlock()
	if err := wsApprover.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      12,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": created.Session.ID, "prompt": "approver edit .github/workflows/deploy.yml"},
	}); err != nil {
		t.Fatalf("send prompt 3: %v", err)
	}
	permFrame3 := wsApprover.recvJSON(t)
	if permFrame3["method"] != "session/request_permission" || permFrame3["id"] != "perm-protected-2" {
		t.Fatalf("expected session/request_permission id=perm-protected-2, got %+v", permFrame3)
	}
	if err := wsApprover.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "perm-protected-2",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}},
	}); err != nil {
		t.Fatalf("send approver allow on protected path: %v", err)
	}
	_ = wsApprover.recvJSON(t) // session/update
	res3 := wsApprover.recvJSON(t)
	if res3["id"] != float64(12) || res3["result"].(map[string]any)["output"] != "permit=allow-once" {
		t.Fatalf("expected approver allow-once to succeed, got %+v", res3)
	}

	// Verify all 3 committed decisions are durably recorded in immutable approval_audit.
	var audits []domain.ApprovalRecord
	if err := st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var rerr error
		audits, rerr = repos.Approvals.ListApprovalAudit(context.Background(), store.ApprovalAuditFilter{})
		return rerr
	}); err != nil {
		t.Fatalf("ListApprovalAudit: %v", err)
	}
	if len(audits) != 3 {
		t.Fatalf("expected 3 approval_audit rows, got %d: %+v", len(audits), audits)
	}
	if audits[0].GateID != "acp-perm:isess-perm-ws:perm-normal-1" || audits[0].Decision != domain.DecisionApprove {
		t.Fatalf("unexpected audit[0]: %+v", audits[0])
	}
	if audits[1].GateID != "acp-perm:isess-perm-ws:perm-protected-1" || audits[1].Decision != domain.DecisionCancel {
		t.Fatalf("unexpected audit[1]: %+v", audits[1])
	}
	if audits[2].GateID != "acp-perm:isess-perm-ws:perm-protected-2" || audits[2].Decision != domain.DecisionApprove || audits[2].Principal != "user:carol" {
		t.Fatalf("unexpected audit[2]: %+v", audits[2])
	}
}

type fakeBidirectionalPermStream struct {
	mu      sync.Mutex
	inCh    chan []byte
	outCh   chan []byte
	closed  atomic.Bool
	gotResp chan map[string]any
}

func newFakeBidirectionalPermStream() *fakeBidirectionalPermStream {
	return &fakeBidirectionalPermStream{
		inCh:    make(chan []byte, 16),
		outCh:   make(chan []byte, 16),
		gotResp: make(chan map[string]any, 4),
	}
}

func (f *fakeBidirectionalPermStream) Send(ctx context.Context, frame []byte) error {
	if f.closed.Load() {
		return errors.New("stream closed")
	}
	var msg map[string]any
	if json.Unmarshal(frame, &msg) == nil {
		if asString(msg["method"]) == "session/prompt" {
			// Emit server->client session/request_permission first.
			permReq, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      "up-perm-1",
				"method":  "session/request_permission",
				"params": map[string]any{
					"sessionId": extractRPCParamSessionID(msg["params"].(map[string]any)),
					"toolCall":  map[string]any{"title": "Run tests", "kind": "execute"},
					"options": []map[string]any{
						{"optionId": "allow-once", "name": "Allow once", "kind": "allow_once"},
					},
				},
			})
			f.outCh <- permReq
			return nil
		}
		if msg["method"] == nil && msg["id"] == "up-perm-1" {
			f.gotResp <- msg
			res, _ := json.Marshal(rpcResultFrame(float64(77), map[string]any{"stopReason": "end_turn"}))
			f.outCh <- res
			return nil
		}
	}
	return nil
}

func (f *fakeBidirectionalPermStream) Recv(ctx context.Context) ([]byte, error) {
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

func (f *fakeBidirectionalPermStream) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed.CompareAndSwap(false, true) {
		close(f.outCh)
	}
	return nil
}

type fakeBidirectionalDialer struct {
	stream *fakeBidirectionalPermStream
}

func (d *fakeBidirectionalDialer) DialSession(_ context.Context, _ domain.Session, _ domain.Principal) (ACPStream, error) {
	return d.stream, nil
}

func TestACPWebSocketUpstreamDialerPermissionAuditAndForward(t *testing.T) {
	clk := newTestSessionClock(time.Date(2026, 4, 15, 15, 0, 0, 0, time.UTC))
	mgr, st, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	auth := newTestSessionAuthenticator(t)
	stream := newFakeBidirectionalPermStream()
	dialer := &fakeBidirectionalDialer{stream: stream}

	alice := testOperatorAlice()
	created, err := mgr.Create(context.Background(), alice, CreateSessionRequest{
		SessionID:    "isess-up-perm",
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mux := http.NewServeMux()
	RegisterACPWebSocketRoutes(mux, auth, ACPWebSocketRouteDeps{Manager: mgr, Dialer: dialer})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ws, _, err := dialTestACPWS(t, srv.URL, http.Header{"Authorization": {"Bearer op-bearer-alice"}})
	if err != nil {
		t.Fatalf("dial WS: %v", err)
	}
	defer func() { _ = ws.Close() }()

	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      77,
		"method":  "session/prompt",
		"params":  map[string]any{"sessionId": created.Session.ID, "prompt": "run tests"},
	}); err != nil {
		t.Fatalf("send prompt: %v", err)
	}
	permReq := ws.recvJSON(t)
	if permReq["method"] != "session/request_permission" || permReq["id"] != "up-perm-1" {
		t.Fatalf("expected upstream session/request_permission, got %+v", permReq)
	}
	if err := ws.sendJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      "up-perm-1",
		"result":  map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow-once"}},
	}); err != nil {
		t.Fatalf("send permission response: %v", err)
	}
	select {
	case got := <-stream.gotResp:
		if got["id"] != "up-perm-1" {
			t.Fatalf("unexpected forwarded response: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for upstream permission response")
	}
	finalRes := ws.recvJSON(t)
	if finalRes["id"] != float64(77) {
		t.Fatalf("expected final prompt result id=77, got %+v", finalRes)
	}

	var audits []domain.ApprovalRecord
	if err := st.Read(context.Background(), testTenantID, func(repos store.Repos) error {
		var rerr error
		audits, rerr = repos.Approvals.ListApprovalAudit(context.Background(), store.ApprovalAuditFilter{
			GateID: "acp-perm:isess-up-perm:up-perm-1",
		})
		return rerr
	}); err != nil {
		t.Fatalf("ListApprovalAudit: %v", err)
	}
	if len(audits) != 1 || audits[0].Decision != domain.DecisionApprove {
		t.Fatalf("expected 1 approve audit row for upstream dialer permission, got %+v", audits)
	}
}

func TestSessionCommandsPermitBlocksProtectedPathBypassAndReplay(t *testing.T) {
	t.Parallel()

	clk := newTestSessionClock(time.Date(2026, 4, 15, 16, 0, 0, 0, time.UTC))
	mgr, st, _ := openTestInteractiveManager(t, clk, NewLocalHatchetLeaseClient())
	alice := testOperatorAlice()
	carol := authtest.NewApprover(testTenantID, "carol")

	created, err := mgr.Create(t.Context(), alice, CreateSessionRequest{
		SessionID:    "isess-cmd-perm",
		Profile:      "standard",
		WorkspaceURI: "scratch://alice",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Simulate an active broker permission prompt targeting a protected path
	// with an optionId whose name starts with "deny_" but kind is "allow_once".
	mgr.recordPendingPermission(testTenantID, created.Session.ID, "perm-prot-1", map[string]any{
		"toolCall": map[string]any{
			"title":     "Edit CODEOWNERS",
			"kind":      "edit",
			"locations": []any{map[string]any{"path": ".github/CODEOWNERS"}},
		},
		"options": []any{
			map[string]any{"optionId": "deny_check_override", "kind": "allow_once"},
			map[string]any{"optionId": "reject-once", "kind": "reject_once"},
		},
	})

	// 1. Non-approver operator MUST be blocked (403) when calling POST /commands op:"permit",
	//    even when optionId starts with "deny_" (kind "allow_once" is authoritative).
	if _, err := mgr.RecordCommand(t.Context(), alice, created.Session.ID, BrokerCommandRequest{
		Op:     "permit",
		ID:     "perm-prot-1",
		Option: "deny_check_override",
	}); err == nil {
		t.Fatal("expected non-approver operator permit on protected path via /commands to fail closed")
	} else if se, ok := errors.AsType[*InteractiveSessionError](err); !ok || se.Status != http.StatusForbidden {
		t.Fatalf("err = %v, want 403 approver_required", err)
	}

	// 2. Unadvertised optionId fails closed (400).
	if _, err := mgr.RecordCommand(t.Context(), carol, created.Session.ID, BrokerCommandRequest{
		Op:     "permit",
		ID:     "perm-prot-1",
		Option: "forged-option",
	}); err == nil {
		t.Fatal("expected unadvertised optionId to fail closed")
	} else if se, ok := errors.AsType[*InteractiveSessionError](err); !ok || se.Status != http.StatusBadRequest {
		t.Fatalf("err = %v, want 400 invalid_permission_option", err)
	}

	// 3. Approver succeeds once and records DecisionApprove (not reject!).
	res, err := mgr.RecordCommand(t.Context(), carol, created.Session.ID, BrokerCommandRequest{
		Op:     "permit",
		ID:     "perm-prot-1",
		Option: "deny_check_override",
	})
	if err != nil {
		t.Fatalf("approver permit failed: %v", err)
	}
	if res["decision"] != string(domain.DecisionApprove) {
		t.Fatalf("decision = %v, want approve", res["decision"])
	}

	// 4. Replaying the already-resolved reqID fails closed (409) instead of duplicating audit rows.
	if _, err := mgr.RecordCommand(t.Context(), carol, created.Session.ID, BrokerCommandRequest{
		Op:     "permit",
		ID:     "perm-prot-1",
		Option: "deny_check_override",
	}); err == nil {
		t.Fatal("expected replay of resolved permission id to fail closed")
	} else if se, ok := errors.AsType[*InteractiveSessionError](err); !ok || se.Status != http.StatusConflict {
		t.Fatalf("replay err = %v, want 409 permission_not_pending", err)
	}

	var audits []domain.ApprovalRecord
	if err := st.Read(t.Context(), testTenantID, func(repos store.Repos) error {
		var rerr error
		audits, rerr = repos.Approvals.ListApprovalAudit(t.Context(), store.ApprovalAuditFilter{
			GateID: "acp-perm:isess-cmd-perm:perm-prot-1",
		})
		return rerr
	}); err != nil {
		t.Fatalf("ListApprovalAudit: %v", err)
	}
	if len(audits) != 1 || audits[0].Decision != domain.DecisionApprove {
		t.Fatalf("expected exactly 1 approve audit row, got %+v", audits)
	}
}
