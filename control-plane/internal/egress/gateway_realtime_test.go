package egress

import (
	"bufio"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Sec-WebSocket-Accept requires SHA-1
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

func wsAcceptKey(key string) string {
	h := sha1.New() // #nosec G401 -- RFC 6455 Sec-WebSocket-Accept
	_, _ = io.WriteString(h, key+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// TestGatewayRealtimeWebSocketProxy proves GET /v1/llm/realtime authenticates
// callers, enforces WebSocket upgrade and alias resolution fail-closed, strips
// caller Authorization, rewrites ?model=<alias> to the upstream model ID, and
// relays RFC 6455 101 Switching Protocols + bidirectional frames.
func TestGatewayRealtimeWebSocketProxy(t *testing.T) {
	var (
		mu        sync.Mutex
		gotPath   string
		gotQuery  url.Values
		gotAuth   string
		gotClient string
	)
	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotQuery = r.URL.Query()
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()

		key := r.Header.Get("Sec-WebSocket-Key")
		if key == "" || !isWebSocketUpgrade(r) {
			http.Error(w, "missing ws upgrade", http.StatusBadRequest)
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
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\n" +
			"Connection: Upgrade\r\n" +
			"Sec-WebSocket-Accept: " + wsAcceptKey(key) + "\r\n\r\n")
		// Send a server greeting payload immediately after 101, then read one line from client.
		_, _ = rw.WriteString("session.created\n")
		_ = rw.Flush()
		line, _ := rw.ReadString('\n')
		mu.Lock()
		gotClient = strings.TrimSpace(line)
		mu.Unlock()
		_, _ = rw.WriteString("echo:" + strings.TrimSpace(line) + "\n")
		_ = rw.Flush()
	}))
	t.Cleanup(upSrv.Close)

	cfg := mustParseGateway(t, `{
	  "backends": {
	    "gpu_voice": {"base_url": "`+upSrv.URL+`/v1", "transport": "direct", "allow_http": true, "billing_mode": "local"}
	  },
	  "aliases": {
	    "voice": [{"backend": "gpu_voice", "model": "lfm3-audio-2b"}]
	  }
	}`)
	env := newGatewayEnv(t, cfg, nil, nil)
	tok := env.sortie.mintWithWorkstream("ONS-VOICE-1", "ws-voice")

	// 1. Unauthenticated request fails closed 401.
	unauthReq, _ := http.NewRequest(http.MethodGet, env.gate.URL+GatewayRealtimePath+"?model=voice", nil)
	unauthResp, err := http.DefaultClient.Do(unauthReq)
	if err != nil {
		t.Fatalf("unauth GET: %v", err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", unauthResp.StatusCode)
	}

	// 2. Plain HTTP GET without Upgrade: websocket returns 426 Upgrade Required.
	noWSReq, _ := http.NewRequest(http.MethodGet, env.gate.URL+GatewayRealtimePath+"?model=voice", nil)
	noWSReq.Header.Set("Authorization", "Bearer "+tok)
	noWSResp, err := http.DefaultClient.Do(noWSReq)
	if err != nil {
		t.Fatalf("no-ws GET: %v", err)
	}
	_ = noWSResp.Body.Close()
	if noWSResp.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("no-ws status = %d, want 426", noWSResp.StatusCode)
	}

	// 3. Unknown alias fails closed 400 before dialing upstream.
	badAliasReq, _ := http.NewRequest(http.MethodGet, env.gate.URL+GatewayRealtimePath+"?model=lfm3-audio-2b", nil)
	badAliasReq.Header.Set("Authorization", "Bearer "+tok)
	badAliasReq.Header.Set("Upgrade", "websocket")
	badAliasReq.Header.Set("Connection", "Upgrade")
	badAliasResp, err := http.DefaultClient.Do(badAliasReq)
	if err != nil {
		t.Fatalf("bad-alias GET: %v", err)
	}
	_ = badAliasResp.Body.Close()
	if badAliasResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("raw upstream model status = %d, want 400", badAliasResp.StatusCode)
	}

	// 4. Valid authenticated WebSocket upgrade relays 101 + bidirectional traffic.
	gateURL, err := url.Parse(env.gate.URL)
	if err != nil {
		t.Fatalf("parse gate url: %v", err)
	}
	conn, err := net.Dial("tcp", gateURL.Host)
	if err != nil {
		t.Fatalf("dial gate: %v", err)
	}
	defer func() { _ = conn.Close() }()

	wsKey := "dGhlIHNhbXBsZSBub25jZQ=="
	rawReq := "GET " + GatewayRealtimePath + "?model=voice&intent=conversation HTTP/1.1\r\n" +
		"Host: " + gateURL.Host + "\r\n" +
		"Authorization: Bearer " + tok + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + wsKey + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("write ws upgrade: %v", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read ws upgrade response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("ws upgrade status = %d, want 101", resp.StatusCode)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != wsAcceptKey(wsKey) {
		t.Fatalf("Sec-WebSocket-Accept = %q, want %q", got, wsAcceptKey(wsKey))
	}

	greeting, err := br.ReadString('\n')
	if err != nil || strings.TrimSpace(greeting) != "session.created" {
		t.Fatalf("greeting = %q (err=%v), want session.created", greeting, err)
	}
	if _, err := io.WriteString(conn, "ping-audio\n"); err != nil {
		t.Fatalf("write client frame: %v", err)
	}
	echo, err := br.ReadString('\n')
	if err != nil || strings.TrimSpace(echo) != "echo:ping-audio" {
		t.Fatalf("echo = %q (err=%v), want echo:ping-audio", echo, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/v1/realtime" {
		t.Fatalf("upstream path = %q, want /v1/realtime", gotPath)
	}
	if gotQuery.Get("model") != "lfm3-audio-2b" || gotQuery.Get("intent") != "conversation" {
		t.Fatalf("upstream query = %v, want model=lfm3-audio-2b&intent=conversation", gotQuery)
	}
	if gotAuth != "" {
		t.Fatalf("caller Authorization leaked upstream: %q", gotAuth)
	}
	if gotClient != "ping-audio" {
		t.Fatalf("upstream received %q, want ping-audio", gotClient)
	}
}
