package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1" // #nosec G505 -- test-only RFC 6455 handshake helper
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/intake"
)

type mockWSConn struct {
	conn net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
}

func acceptMockWS(t *testing.T, w http.ResponseWriter, r *http.Request) *mockWSConn {
	t.Helper()
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return nil
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return nil
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return nil
	}
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, err = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+accept+"\r\n\r\n")
	if err != nil {
		_ = conn.Close()
		return nil
	}
	return &mockWSConn{conn: conn, br: rw.Reader}
}

func (m *mockWSConn) close() { _ = m.conn.Close() }

func (m *mockWSConn) writeText(text string) error {
	m.wmu.Lock()
	defer m.wmu.Unlock()
	payload := []byte(text)
	n := len(payload)
	var hdr []byte
	switch {
	case n <= 125:
		hdr = []byte{0x81, byte(n)}
	case n <= 65535:
		hdr = make([]byte, 4)
		hdr[0] = 0x81
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
	default:
		hdr = make([]byte, 10)
		hdr[0] = 0x81
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
	}
	if _, err := m.conn.Write(hdr); err != nil {
		return err
	}
	_, err := m.conn.Write(payload)
	return err
}

func (m *mockWSConn) drainClientFrame() error {
	var hdr [2]byte
	if _, err := io.ReadFull(m.br, hdr[:]); err != nil {
		return err
	}
	var length uint64
	switch b := hdr[1] & 0x7f; b {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(m.br, ext[:]); err != nil {
			return err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(m.br, ext[:]); err != nil {
			return err
		}
		length = binary.BigEndian.Uint64(ext[:])
	default:
		length = uint64(b)
	}
	var mask [4]byte
	if _, err := io.ReadFull(m.br, mask[:]); err != nil {
		return err
	}
	buf := make([]byte, int(length))
	if _, err := io.ReadFull(m.br, buf); err != nil {
		return err
	}
	return nil
}

func writeTempSecret(t *testing.T, dir, name, val string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(val+"\n"), 0o600); err != nil {
		t.Fatalf("write secret %s: %v", name, err)
	}
	return p
}

func TestWorkstreamIntakeOutboundOnlyZeroPublicIngress(t *testing.T) {
	dir := t.TempDir()
	hatchetTokFile := writeTempSecret(t, dir, "hatchet-token", "hatchet-secret-1")
	slackAppFile := writeTempSecret(t, dir, "slack-app-token", "xapp-test-1")
	slackBotFile := writeTempSecret(t, dir, "slack-bot-token", "xoxb-test-1")
	discordBotFile := writeTempSecret(t, dir, "discord-bot-token", "discord-test-1")

	wcPath := filepath.Join(dir, "workclasses.json")
	if err := os.WriteFile(wcPath, []byte(`{"version":"v1","node":"test-node"}`), 0o600); err != nil {
		t.Fatalf("write workclasses.json: %v", err)
	}

	// Mock Hatchet REST API.
	var (
		hatchetMu   sync.Mutex
		hatchetReqs []map[string]any
		hatchetCh   = make(chan map[string]any, 16)
	)
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer hatchet-secret-1" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		hatchetMu.Lock()
		hatchetReqs = append(hatchetReqs, body)
		n := len(hatchetReqs)
		hatchetMu.Unlock()
		select {
		case hatchetCh <- body:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"workflowRunId": fmt.Sprintf("run-%d", n)})
	}))
	defer hatchetSrv.Close()

	// Mock Slack Socket Mode server.
	slackCBCh := make(chan map[string]any, 16)
	var slackSrv *httptest.Server
	slackSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/apps.connections.open":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":  true,
				"url": "ws://" + strings.TrimPrefix(slackSrv.URL, "http://") + "/ws",
			})
		case "/api/chat.postMessage":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			slackCBCh <- body
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/ws":
			ws := acceptMockWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()
			_ = ws.writeText(`{"type":"hello"}`)
			// Valid ops-triage mention
			_ = ws.writeText(`{"envelope_id":"s-1","type":"events_api","payload":{"event_id":"SE1","event":{"type":"app_mention","channel":"C1","user":"U1","text":"<@UBOT> workclass:ops-triage check api errors","ts":"100.1"}}}`)
			_ = ws.drainClientFrame()
			// Duplicate on same thread
			_ = ws.writeText(`{"envelope_id":"s-2","type":"events_api","payload":{"event_id":"SE2","event":{"type":"app_mention","channel":"C1","user":"U2","text":"<@UBOT> workclass:ops-triage bump","ts":"100.2","thread_ts":"100.1"}}}`)
			_ = ws.drainClientFrame()
			// Disallowed autonomous-feature manual trigger
			_ = ws.writeText(`{"envelope_id":"s-3","type":"events_api","payload":{"event_id":"SE3","event":{"type":"app_mention","channel":"C1","user":"U3","text":"<@UBOT> workclass:autonomous-feature trigger:manual bypass","ts":"100.3"}}}`)
			_ = ws.drainClientFrame()
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer slackSrv.Close()

	// Mock Discord Gateway server.
	discordCBCh := make(chan map[string]any, 16)
	var discordSrv *httptest.Server
	discordSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v10/gateway/bot":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"url": "ws://" + strings.TrimPrefix(discordSrv.URL, "http://") + "/gw",
			})
		case "/api/v10/channels/D1/messages":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			discordCBCh <- body
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"r1"}`))
		case "/gw":
			ws := acceptMockWS(t, w, r)
			if ws == nil {
				return
			}
			defer ws.close()
			_ = ws.writeText(`{"op":10,"d":{"heartbeat_interval":5000}}`)
			_ = ws.drainClientFrame() // Identify
			_ = ws.writeText(`{"op":0,"s":1,"t":"READY","d":{"session_id":"ds1","user":{"id":"777","username":"bot"}}}`)
			// Valid research-spike mention
			_ = ws.writeText(`{"op":0,"s":2,"t":"MESSAGE_CREATE","d":{"id":"dm1","channel_id":"D1","guild_id":"G1","content":"<@777> workclass:research-spike compare index layouts","author":{"id":"du1","username":"bob"},"mentions":[{"id":"777"}]}}`)
			// Disallowed arch-boundary mention
			_ = ws.writeText(`{"op":0,"s":3,"t":"MESSAGE_CREATE","d":{"id":"dm2","channel_id":"D1","guild_id":"G1","content":"<@777> workclass:arch-boundary bypass","author":{"id":"du1","username":"bob"},"mentions":[{"id":"777"}]}}`)
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer discordSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	readyCh := make(chan string, 1)
	var stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- runWithSignals(ctx, []string{
			"-workclasses", wcPath,
			"-hatchet-url", hatchetSrv.URL,
			"-hatchet-tenant", "test-tenant",
			"-hatchet-token-file", hatchetTokFile,
			"-slack-app-token-file", slackAppFile,
			"-slack-bot-token-file", slackBotFile,
			"-slack-api-url", slackSrv.URL + "/api",
			"-slack-bot-user-id", "UBOT",
			"-slack-reconnect-base", "20ms",
			"-discord-bot-token-file", discordBotFile,
			"-discord-api-url", discordSrv.URL + "/api/v10",
			"-discord-reconnect-base", "20ms",
		}, &stderr, make(chan os.Signal, 1), func(addr string) {
			readyCh <- addr
		})
	}()

	select {
	case addr := <-readyCh:
		if addr != "" {
			t.Fatalf("expected zero inbound ports (empty listen addr), got %q", addr)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for service ready; stderr=%s", stderr.String())
	}

	// Expect 3 Slack callbacks (submitted, deduplicated, rejected) and 2 Discord callbacks (submitted, rejected).
	for i := range 3 {
		select {
		case <-slackCBCh:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for slack callback %d; stderr=%s", i+1, stderr.String())
		}
	}
	for i := range 2 {
		select {
		case <-discordCBCh:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for discord callback %d; stderr=%s", i+1, stderr.String())
		}
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("runWithSignals failed: %v\nstderr:\n%s", err, stderr.String())
	}

	hatchetMu.Lock()
	defer hatchetMu.Unlock()
	if len(hatchetReqs) != 2 {
		t.Fatalf("hatchet submissions = %d, want 2 (1 Slack ops-triage + 1 Discord research-spike)", len(hatchetReqs))
	}
}

func TestWorkstreamIntakeMCPWebhooksAndSIGHUP(t *testing.T) {
	dir := t.TempDir()
	hatchetTokFile := writeTempSecret(t, dir, "hatchet-token", "hatchet-secret-2")
	mcpTokFile := writeTempSecret(t, dir, "mcp-token", "mcp-secret-2")
	hmacSecret := "webhook-hmac-secret-2"
	hmacSecretFile := writeTempSecret(t, dir, "hmac-secret", hmacSecret)

	wcPath := filepath.Join(dir, "workclasses.json")
	if err := os.WriteFile(wcPath, []byte(`{"version":"v1","node":"test-node"}`), 0o600); err != nil {
		t.Fatalf("write workclasses.json: %v", err)
	}

	var (
		hatchetMu    sync.Mutex
		hatchetCount int
	)
	hatchetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hatchetMu.Lock()
		hatchetCount++
		n := hatchetCount
		hatchetMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"workflowRunId": fmt.Sprintf("run-%d", n)})
	}))
	defer hatchetSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sighupCh := make(chan os.Signal, 2)
	readyCh := make(chan string, 1)
	var stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- runWithSignals(ctx, []string{
			"-listen", "127.0.0.1:0",
			"-workclasses", wcPath,
			"-hatchet-url", hatchetSrv.URL,
			"-hatchet-tenant", "test-tenant",
			"-hatchet-token-file", hatchetTokFile,
			"-mcp-token-file", mcpTokFile,
			"-webhook-enabled",
			"-webhook-secret-file", hmacSecretFile,
			"-webhook-bridge", "both",
		}, &stderr, sighupCh, func(addr string) {
			readyCh <- addr
		})
	}()

	var baseURL string
	select {
	case addr := <-readyCh:
		baseURL = "http://" + addr
	case <-ctx.Done():
		t.Fatalf("timed out waiting for HTTP listener; stderr=%s", stderr.String())
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. Health check.
	resp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", resp.StatusCode)
	}

	// 2. Unauthenticated MCP call rejected fail-closed.
	mcpPost := func(token, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, baseURL+"/mcp/intake", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		r, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Body.Close() }()
		b, _ := io.ReadAll(r.Body)
		return r.StatusCode, b
	}

	status, _ := mcpPost("", `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if status != http.StatusUnauthorized {
		t.Fatalf("unauth MCP status = %d, want 401", status)
	}

	// 3. Authenticated MCP submit_workstream + get_workstream_intake_status.
	status, b := mcpPost("mcp-secret-2", `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"submit_workstream","arguments":{"workclass":"ops-triage","title":"Inspect cluster alerts","channel_id":"cli","thread_id":"th-1"}}}`)
	if status != http.StatusOK {
		t.Fatalf("MCP submit status = %d body=%s", status, string(b))
	}
	var rpcOut struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(b, &rpcOut); err != nil || len(rpcOut.Result.Content) != 1 {
		t.Fatalf("unexpected MCP response: %s", string(b))
	}
	var subRes intake.IntakeResult
	if err := json.Unmarshal([]byte(rpcOut.Result.Content[0].Text), &subRes); err != nil {
		t.Fatalf("decode IntakeResult: %v", err)
	}

	status, b = mcpPost("mcp-secret-2", fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_workstream_intake_status","arguments":{"workstream_id":%q}}}`, subRes.WorkstreamID))
	if status != http.StatusOK || !strings.Contains(string(b), subRes.WorkstreamID) {
		t.Fatalf("MCP get status = %d body=%s", status, string(b))
	}

	// 4. Opt-in HMAC-SHA256 Teams webhook: valid -> 202, replay -> 401, tampered -> 401.
	teamsBody := []byte(`{"id":"tm-1","channel_id":"teams-1","thread_id":"t-1","workclass":"ops-triage","text":"Check ingress latency"}`)
	tsHdr, sigHdr := intake.SignWebhook(hmacSecret, time.Now().UTC(), "nonce-cli-1", teamsBody)

	postWebhook := func(path string, body []byte, ts, nonce, sig string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, baseURL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(intake.DefaultWebhookTimestampHeader, ts)
		req.Header.Set(intake.DefaultWebhookNonceHeader, nonce)
		req.Header.Set(intake.DefaultWebhookSignatureHeader, sig)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}

	status, b = postWebhook("/webhooks/teams", teamsBody, tsHdr, "nonce-cli-1", sigHdr)
	if status != http.StatusAccepted {
		t.Fatalf("teams webhook status = %d body=%s, want 202", status, string(b))
	}
	// Replay must fail closed with 401.
	status, b = postWebhook("/webhooks/teams", teamsBody, tsHdr, "nonce-cli-1", sigHdr)
	if status != http.StatusUnauthorized || !strings.Contains(string(b), string(intake.ErrCodeReplayDetected)) {
		t.Fatalf("replayed webhook = %d %s, want 401 replay_detected", status, string(b))
	}
	// Tampered body must fail closed with 401.
	status, b = postWebhook("/webhooks/teams", append(teamsBody, ' '), tsHdr, "nonce-cli-2", sigHdr)
	if status != http.StatusUnauthorized {
		t.Fatalf("tampered webhook = %d %s, want 401", status, string(b))
	}

	// 5. SIGHUP reloads workclasses.json with a newly added support WorkClass.
	updatedOverlay := `{
		"version": "v1",
		"node": "test-node",
		"workclasses": {
			"support-desk": {
				"description": "Customer support triage workclass",
				"deliverable_adapter": "support",
				"triggers": ["manual", "webhook"],
				"lifecycle": ["prepare_workspace", "execute_session", "verify_gate", "ship_deliverable"],
				"gates": {"pre_execute": "auto", "ship": "report_only"},
				"verification_bar": {},
				"scope": {
					"repos": [],
					"protected_paths": [
						"**/workclass*.json",
						"**/workclass*.yaml",
						"**/workclass*.yml",
						"control-plane/internal/workclass/**",
						".github/workflows/**",
						".forgejo/workflows/**",
						"**/nono/**"
					]
				},
				"budget": {
					"max_usd": 5,
					"max_wall_clock": "30m",
					"max_retries": 2,
					"max_open_prs": 1,
					"max_spawn_depth": 1,
					"concurrency": 2
				},
				"escalation": {
					"on_failure": "notify",
					"on_budget_exceed": "halt",
					"on_policy_denial": "halt"
				}
			}
		}
	}`
	if err := os.WriteFile(wcPath, []byte(updatedOverlay), 0o600); err != nil {
		t.Fatalf("update workclasses.json: %v", err)
	}
	sighupCh <- syscall.SIGHUP

	// Poll briefly until SIGHUP reload takes effect.
	reloaded := false
	for range 40 {
		status, b = mcpPost("mcp-secret-2", `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"submit_workstream","arguments":{"workclass":"support-desk","title":"Answer billing question","channel_id":"support","thread_id":"sup-1"}}}`)
		if status == http.StatusOK {
			reloaded = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !reloaded {
		t.Fatalf("expected support-desk workclass to become active after SIGHUP; last=%d %s", status, string(b))
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("runWithSignals failed: %v\nstderr:\n%s", err, stderr.String())
	}

	hatchetMu.Lock()
	defer hatchetMu.Unlock()
	if hatchetCount != 3 {
		t.Fatalf("hatchetCount = %d, want 3 (1 MCP ops-triage + 1 Teams webhook + 1 reloaded support-desk)", hatchetCount)
	}
}
