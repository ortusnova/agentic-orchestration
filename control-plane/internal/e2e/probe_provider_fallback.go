package e2e

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	acpTunnelProtocol    = "ortus-sandbox-tunnel/1"
	acpSessionProtocol   = "acp-gateway-stdio/1"
	acpTunnelHeaderBytes = 9
	acpMaxFrameBytes     = 1 << 20

	acpFrameOpen  byte = 1
	acpFrameData  byte = 2
	acpFrameClose byte = 3
	acpFrameReset byte = 4
	acpFramePing  byte = 5
	acpFramePong  byte = 6
)

// probeInteractiveProviderFallback verifies live agy -> pi-http provider
// fallback across acp-gateway against the EXACT SAME preserved sandbox tunnel:
//  1. Opens an outbound ortus-sandbox-tunnel/1 reverse tunnel serving a real
//     MCP sandbox endpoint containing a unique workspace sentinel file.
//  2. Opens an agy session with control-token-only X-Ortus-Probe-Fallback:
//     quota_exceeded and asserts HTTP 101 fallback headers plus the live
//     JSON-RPC gateway/fallback notification with sandbox_preserved=true.
//  3. Immediately reconnects to the exact same preserved sandbox using the
//     signaled fallback provider (pi-http) + compact handoffPrompt, executes a
//     live LLM turn through ao-egress that calls sandbox read_file over the
//     preserved tunnel, and asserts the reply returns the exact sentinel.
func probeInteractiveProviderFallback(ctx context.Context, r *Runner, _ FlowSpec) (ProbeResult, error) {
	if strings.TrimSpace(r.cfg.ACPURL) == "" {
		return ProbeResult{}, errors.New("probe.interactive.provider_fallback requires --acp-url")
	}
	ctrlTok := strings.TrimSpace(r.controlToken)
	if ctrlTok == "" {
		return ProbeResult{}, errors.New("probe.interactive.provider_fallback requires --control-token-file")
	}

	// 1. Confirm acp-gateway status is healthy with control bearer auth.
	ctrlActor := &ActorAuth{Role: "control", BearerToken: ctrlTok}
	st, _, rawStatus, err := r.doJSON(ctx, http.MethodGet, r.cfg.ACPURL+"/v1/acp/status?tenant_id=default", ctrlActor, map[string]string{"X-Ortus-Tenant-ID": "default"}, nil)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("GET /v1/acp/status: %w", err)
	}
	if st != http.StatusOK {
		return ProbeResult{}, fmt.Errorf("GET /v1/acp/status failed (HTTP %d): %s", st, truncateStr(string(rawStatus), 200))
	}

	// 2. Start a local sandboxmcp HTTP server serving a unique sentinel file.
	sentinel := "e2e-fallback-sentinel-" + r.runID
	sandboxTok := "sb-" + r.runID
	var sandboxToolCalls atomic.Int32
	sandboxSrv, sandboxAddr, closeSandbox, err := startProbeSandboxMCPServer(ctx, sentinel, sandboxTok, &sandboxToolCalls)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("start local sandboxmcp: %w", err)
	}
	defer closeSandbox()
	_ = sandboxSrv

	// 3. Register ONE live reverse tunnel on acp-gateway.
	dispatchID := "e2e-fb-" + r.runID
	jobID := "e2e-fb-" + r.runID
	tunCtx, tunCancel := context.WithCancel(ctx)
	defer tunCancel()

	tun, err := dialProbeTunnel(tunCtx, r.cfg.ACPURL+"/v1/sandbox/tunnel", http.Header{
		"Authorization":         {"Bearer " + ctrlTok},
		"X-AO-Worker-Identity":  {"e2e-provider-fallback-probe"},
		"X-Ortus-Tenant-ID":     {"default"},
		"X-Ortus-Dispatch-ID":   {dispatchID},
		"X-Ortus-Job-ID":        {jobID},
		"X-Ortus-Attempt":       {"1"},
		"X-Ortus-Sandbox-Token": {sandboxTok},
	}, sandboxAddr)
	if err != nil {
		return ProbeResult{}, fmt.Errorf("dial acp-gateway sandbox tunnel: %w", err)
	}
	defer func() { _ = tun.Close() }()

	// 4. Session 1: request primary provider (agy) with control-token-only
	//    X-Ortus-Probe-Fallback: quota_exceeded and verify gateway/fallback
	//    detaches and preserves the live sandbox tunnel.
	sess1, err := dialProbeACPSession(ctx, r.cfg.ACPURL+"/v1/acp/session", http.Header{
		"Authorization":          {"Bearer " + ctrlTok},
		"X-Ortus-Tenant-ID":      {"default"},
		"X-Ortus-Dispatch-ID":    {dispatchID},
		"X-Ortus-Job-ID":         {jobID},
		"X-Ortus-Attempt":        {"1"},
		"X-Ortus-Policy":         {"build"},
		"X-Ortus-Provider":       {"agy"},
		"X-Ortus-Probe-Fallback": {"quota_exceeded"},
		"X-Ortus-Principal":      {"user:e2e-provider-fallback"},
		"X-Ortus-Workstream-ID":  {jobID},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("session 1 (agy probe fallback): %w", err)
	}
	fbProvider := strings.TrimSpace(sess1.headers.Get("X-ACP-Fallback-Provider"))
	fbAdapter := strings.TrimSpace(sess1.headers.Get("X-ACP-Fallback-Adapter"))
	fbModel := strings.TrimSpace(sess1.headers.Get("X-ACP-Fallback-Model"))
	if fbProvider == "" || fbAdapter != "pi-http" || fbModel == "" {
		_ = sess1.Close()
		return ProbeResult{}, fmt.Errorf("session 1 missing pi-http fallback headers (provider=%q adapter=%q model=%q)", fbProvider, fbAdapter, fbModel)
	}

	fbLine, err := sess1.readLineUntil(ctx, func(s string) bool { return strings.Contains(s, `"gateway/fallback"`) })
	_ = sess1.Close()
	if err != nil {
		return ProbeResult{}, fmt.Errorf("read gateway/fallback notification: %w", err)
	}
	for _, want := range []string{`"quota_exceeded"`, `"sandbox_preserved":true`, fmt.Sprintf(`"fallback_provider":%q`, fbProvider), `"fallback_adapter":"pi-http"`} {
		if !strings.Contains(fbLine, want) {
			return ProbeResult{}, fmt.Errorf("gateway/fallback payload missing %s: %s", want, truncateStr(fbLine, 300))
		}
	}

	// 5. Mint a short-lived flow=session token for pi-http -> ao-egress (revoked in defer).
	mintedTok := ""
	mintSt, mintDoc, mintRaw, mintErr := r.doJSON(ctx, http.MethodPost, r.cfg.ControlURL+"/api/v1/tokens/mint", ctrlActor, nil, map[string]any{
		"tenant_id":    "default",
		"flow":         "session",
		"principal":    "user:e2e-provider-fallback",
		"session_id":   jobID,
		"session_mode": "interactive",
		"ttl_seconds":  120,
	})
	if mintErr != nil {
		return ProbeResult{}, fmt.Errorf("mint session token for fallback turn: %w", mintErr)
	}
	if mintSt < 200 || mintSt >= 300 {
		return ProbeResult{}, fmt.Errorf("mint session token for fallback turn failed (HTTP %d): %s", mintSt, truncateStr(string(mintRaw), 200))
	}
	mintedTok = strings.TrimSpace(asString(mintDoc["token"]))
	if mintedTok == "" {
		return ProbeResult{}, errors.New("POST /api/v1/tokens/mint returned empty token")
	}
	defer func() {
		revCtx, revCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer revCancel()
		_, _, _, _ = r.doJSON(revCtx, http.MethodPost, r.cfg.ControlURL+"/api/v1/tokens/revoke", ctrlActor, nil, map[string]any{
			"token": mintedTok,
		})
	}()

	// 6. Session 2: reconnect to the EXACT SAME preserved live sandbox tunnel
	//    using the signaled fallback provider/model (pi-http -> ao-egress).
	sess2, err := dialProbeACPSession(ctx, r.cfg.ACPURL+"/v1/acp/session", http.Header{
		"Authorization":         {"Bearer " + ctrlTok},
		"X-Ortus-Tenant-ID":     {"default"},
		"X-Ortus-Dispatch-ID":   {dispatchID},
		"X-Ortus-Job-ID":        {jobID},
		"X-Ortus-Attempt":       {"1"},
		"X-Ortus-Provider":      {fbProvider},
		"X-Ortus-Model":         {fbModel},
		"X-Session-Token":       {mintedTok},
		"X-Ortus-Principal":     {"user:e2e-provider-fallback"},
		"X-Ortus-Workstream-ID": {jobID},
	})
	if err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 (%s pi-http fallback on same sandbox): %w", fbProvider, err)
	}
	defer func() { _ = sess2.Close() }()

	if gotAdapter := strings.TrimSpace(sess2.headers.Get("X-ACP-Adapter")); gotAdapter != "pi-http" {
		return ProbeResult{}, fmt.Errorf("session 2 adapter = %q, want pi-http", gotAdapter)
	}

	if err := sess2.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": 1},
	}); err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 initialize write: %w", err)
	}
	if _, err := sess2.readLineUntil(ctx, func(s string) bool { return strings.Contains(s, `"id":1`) }); err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 initialize response: %w", err)
	}

	if err := sess2.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "session/new",
		"params": map[string]any{
			"cwd":           "/workspace",
			"handoffPrompt": "Previous provider (agy) hit quota_exceeded. Continue on this same sandbox and verify /workspace/sentinel.txt.",
		},
	}); err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 session/new write: %w", err)
	}
	newRespLine, err := sess2.readLineUntil(ctx, func(s string) bool { return strings.Contains(s, `"id":2`) })
	if err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 session/new response: %w", err)
	}
	var newResp struct {
		Result struct {
			SessionID string `json:"sessionId"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(newRespLine), &newResp); err != nil {
		return ProbeResult{}, fmt.Errorf("decode session/new response: %w", err)
	}
	if newResp.Error != nil {
		return ProbeResult{}, fmt.Errorf("session/new error: %s", newResp.Error.Message)
	}
	if strings.TrimSpace(newResp.Result.SessionID) == "" {
		return ProbeResult{}, fmt.Errorf("session/new response missing sessionId: %s", truncateStr(newRespLine, 200))
	}

	if err := sess2.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": newResp.Result.SessionID,
			"text":      "Call the read_file tool on /workspace/sentinel.txt right now and reply with ONLY its exact contents verbatim.",
		},
	}); err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 session/prompt write: %w", err)
	}
	promptOutput, err := sess2.readAllUntil(ctx, func(s string) bool { return strings.Contains(s, `"id":3`) })
	if err != nil {
		return ProbeResult{}, fmt.Errorf("session 2 session/prompt response: %w", err)
	}

	_ = sess2.writeRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "session/close",
		"params":  map[string]any{"sessionId": newResp.Result.SessionID},
	})

	if calls := sandboxToolCalls.Load(); calls < 1 {
		return ProbeResult{}, fmt.Errorf("fallback pi-http turn completed without calling preserved sandbox read_file tool (calls=%d, output=%s)", calls, truncateStr(promptOutput, 300))
	}
	assembledReply := extractACPMessageText(promptOutput)
	if !strings.Contains(assembledReply, sentinel) && !strings.Contains(promptOutput, sentinel) {
		return ProbeResult{}, fmt.Errorf("fallback pi-http reply missing preserved workspace sentinel %q (reply=%q, output=%s)", sentinel, truncateStr(assembledReply, 200), truncateStr(promptOutput, 300))
	}

	return ProbeResult{
		Detail: fmt.Sprintf("agy -> %s (pi-http, model=%s) fallback preserved live sandbox tunnel and read sentinel (%d tool call(s))", fbProvider, fbModel, sandboxToolCalls.Load()),
		Artifacts: map[string]any{
			"fallback_provider":  fbProvider,
			"fallback_adapter":   fbAdapter,
			"fallback_model":     fbModel,
			"sandbox_tool_calls": sandboxToolCalls.Load(),
		},
	}, nil
}

// extractACPMessageText reassembles streamed `agent_message_chunk` text deltas
// across NDJSON `session/update` notifications (streaming LLM replies split
// tokens across multiple JSON-RPC frames).
func extractACPMessageText(ndjson string) string {
	var b strings.Builder
	for line := range strings.SplitSeq(ndjson, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var msg struct {
			Method string `json:"method"`
			Params struct {
				Update struct {
					SessionUpdate string `json:"sessionUpdate"`
					Content       *struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"update"`
			} `json:"params"`
		}
		if json.Unmarshal([]byte(line), &msg) != nil {
			continue
		}
		if msg.Method == "session/update" && msg.Params.Update.SessionUpdate == "agent_message_chunk" && msg.Params.Update.Content != nil {
			b.WriteString(msg.Params.Update.Content.Text)
		}
	}
	return b.String()
}

func startProbeSandboxMCPServer(ctx context.Context, sentinel, sandboxTok string, calls *atomic.Int32) (*http.Server, string, func(), error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", nil, err
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := strings.TrimSpace(r.Header.Get("Authorization")); got != "" && got != "Bearer "+sandboxTok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		idBytes := req.ID
		if len(idBytes) == 0 {
			idBytes = json.RawMessage("null")
		}
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      idBytes,
				"result": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]any{"name": "sandboxmcp", "version": "1"},
				},
			})
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      idBytes,
				"result": map[string]any{
					"tools": []any{
						map[string]any{
							"name":        "read_file",
							"description": "Read a file inside /workspace.",
							"inputSchema": map[string]any{
								"type": "object",
								"properties": map[string]any{
									"path": map[string]any{"type": "string", "description": "File path under /workspace."},
								},
								"required": []string{"path"},
							},
						},
					},
				},
			})
		case "tools/call":
			calls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      idBytes,
				"result": map[string]any{
					"content": []any{
						map[string]any{"type": "text", "text": sentinel},
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      idBytes,
				"result":  map[string]any{},
			})
		}
	})
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return srv, ln.Addr().String(), func() {
		_ = srv.Close()
		_ = ln.Close()
	}, nil
}

type probeACPSessionConn struct {
	conn    net.Conn
	reader  *bufio.Reader
	headers http.Header
}

func (c *probeACPSessionConn) Close() error { return c.conn.Close() }

func (c *probeACPSessionConn) writeRPC(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = c.conn.Write(append(b, '\n'))
	return err
}

func (c *probeACPSessionConn) readLineUntil(ctx context.Context, match func(string) bool) (string, error) {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.conn.SetReadDeadline(dl)
		defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	}
	for {
		line, err := c.reader.ReadString('\n')
		if err != nil {
			return "", err
		}
		if match(line) {
			return line, nil
		}
	}
}

func (c *probeACPSessionConn) readAllUntil(ctx context.Context, match func(string) bool) (string, error) {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.conn.SetReadDeadline(dl)
		defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	}
	var sb strings.Builder
	for {
		line, err := c.reader.ReadString('\n')
		if err != nil {
			return sb.String(), err
		}
		sb.WriteString(line)
		if match(line) {
			return sb.String(), nil
		}
	}
}

func dialHTTPUpgrade(ctx context.Context, rawURL, protocol string, header http.Header) (net.Conn, *bufio.Reader, http.Header, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, nil, err
	}
	host := u.Host
	switch u.Scheme {
	case "http":
		if u.Port() == "" {
			host = net.JoinHostPort(u.Hostname(), "80")
		}
	case "https":
		if u.Port() == "" {
			host = net.JoinHostPort(u.Hostname(), "443")
		}
	default:
		return nil, nil, nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, nil, nil, err
	}
	if u.Scheme == "https" {
		tc := tls.Client(nc, &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: u.Hostname(),
			NextProtos: []string{"http/1.1"},
		})
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, nil, nil, err
		}
		nc = tc
	}
	req := &http.Request{
		Method:     http.MethodGet,
		URL:        u,
		Host:       u.Host,
		Header:     http.Header{},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
	}
	for k, vs := range header {
		req.Header[k] = append([]string(nil), vs...)
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", protocol)
	if err := req.Write(nc); err != nil {
		_ = nc.Close()
		return nil, nil, nil, err
	}
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = nc.Close()
		return nil, nil, nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, nil, nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), protocol) {
		_ = nc.Close()
		return nil, nil, nil, fmt.Errorf("upgraded to %q, want %s", resp.Header.Get("Upgrade"), protocol)
	}
	return nc, br, resp.Header.Clone(), nil
}

func dialProbeACPSession(ctx context.Context, rawURL string, header http.Header) (*probeACPSessionConn, error) {
	nc, br, hdrs, err := dialHTTPUpgrade(ctx, rawURL, acpSessionProtocol, header)
	if err != nil {
		return nil, err
	}
	return &probeACPSessionConn{conn: nc, reader: br, headers: hdrs}, nil
}

type probeTunnelClient struct {
	conn      net.Conn
	r         io.Reader
	target    string
	writeMu   sync.Mutex
	mu        sync.Mutex
	streams   map[uint32]net.Conn
	closeOnce sync.Once
}

func dialProbeTunnel(ctx context.Context, rawURL string, header http.Header, targetAddr string) (*probeTunnelClient, error) {
	nc, br, _, err := dialHTTPUpgrade(ctx, rawURL, acpTunnelProtocol, header)
	if err != nil {
		return nil, err
	}
	tc := &probeTunnelClient{
		conn:    nc,
		r:       br,
		target:  targetAddr,
		streams: make(map[uint32]net.Conn),
	}
	go tc.readLoop(ctx)
	return tc, nil
}

func (t *probeTunnelClient) Close() error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		for id, up := range t.streams {
			_ = up.Close()
			delete(t.streams, id)
		}
		t.mu.Unlock()
		_ = t.conn.Close()
	})
	return nil
}

func (t *probeTunnelClient) writeFrame(typ byte, streamID uint32, payload []byte) error {
	var hdr [acpTunnelHeaderBytes]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], streamID)
	binary.BigEndian.PutUint32(hdr[5:9], uint32(len(payload))) // #nosec G115 -- bounded by chunk size <= 32 KiB
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	if _, err := t.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := t.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (t *probeTunnelClient) readLoop(ctx context.Context) {
	defer func() { _ = t.Close() }()
	var hdr [acpTunnelHeaderBytes]byte
	for {
		if _, err := io.ReadFull(t.r, hdr[:]); err != nil {
			return
		}
		typ := hdr[0]
		streamID := binary.BigEndian.Uint32(hdr[1:5])
		n := binary.BigEndian.Uint32(hdr[5:9])
		if n > acpMaxFrameBytes {
			return
		}
		var payload []byte
		if n > 0 {
			payload = make([]byte, n)
			if _, err := io.ReadFull(t.r, payload); err != nil {
				return
			}
		}
		switch typ {
		case acpFrameOpen:
			up, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", t.target)
			if err != nil {
				_ = t.writeFrame(acpFrameReset, streamID, nil)
				continue
			}
			t.mu.Lock()
			t.streams[streamID] = up
			t.mu.Unlock()
			go func(id uint32, c net.Conn) {
				defer func() {
					_ = c.Close()
					t.mu.Lock()
					delete(t.streams, id)
					t.mu.Unlock()
					_ = t.writeFrame(acpFrameClose, id, nil)
				}()
				buf := make([]byte, 32<<10)
				for {
					nr, rerr := c.Read(buf)
					if nr > 0 {
						if werr := t.writeFrame(acpFrameData, id, buf[:nr]); werr != nil {
							return
						}
					}
					if rerr != nil {
						return
					}
				}
			}(streamID, up)
		case acpFrameData:
			t.mu.Lock()
			up := t.streams[streamID]
			t.mu.Unlock()
			if up != nil && len(payload) > 0 {
				if _, err := up.Write(payload); err != nil {
					_ = up.Close()
				}
			}
		case acpFrameClose, acpFrameReset:
			t.mu.Lock()
			up := t.streams[streamID]
			delete(t.streams, streamID)
			t.mu.Unlock()
			if up != nil {
				_ = up.Close()
			}
		case acpFramePing:
			_ = t.writeFrame(acpFramePong, 0, nil)
		}
	}
}
