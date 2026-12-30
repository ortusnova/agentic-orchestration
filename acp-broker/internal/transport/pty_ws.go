package transport

import (
	"bufio"
	"context"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
)

const (
	ptyWSGUID              = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11" // #nosec G101 -- RFC 6455 fixed WebSocket handshake GUID
	ptyWSOpContinuation    = 0x0
	ptyWSOpText            = 0x1
	ptyWSOpBinary          = 0x2
	ptyWSOpClose           = 0x8
	ptyWSOpPing            = 0x9
	ptyWSOpPong            = 0xA
	ptyWSCloseNormal       = 1000
	ptyWSCloseProtocolErr  = 1002
	ptyWSCloseTooBig       = 1009
	ptyWSMaxControlPayload = 125
	ptyWSReadLimit         = 1 << 20
	ptyDefaultCols         = 80
	ptyDefaultRows         = 24
	ptyMaxCols             = 500
	ptyMaxRows             = 200
	ptyWriteTimeout        = 30 * time.Second
	maxConcurrentPTYs      = 16
)

type ptyWSConn struct {
	conn      net.Conn
	br        *bufio.Reader
	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    bool
}

func upgradePTYWebSocket(w http.ResponseWriter, r *http.Request) (*ptyWSConn, error) {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") ||
		!headerContainsToken(r.Header.Get("Connection"), "upgrade") {
		writeJSON(w, http.StatusUpgradeRequired, broker.Event{Type: "error", Message: "websocket upgrade required"})
		return nil, errors.New("missing websocket upgrade headers")
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		writeJSON(w, http.StatusUpgradeRequired, broker.Event{Type: "error", Message: "unsupported websocket version"})
		return nil, errors.New("unsupported websocket version")
	}
	secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if secKey == "" {
		writeJSON(w, http.StatusBadRequest, broker.Event{Type: "error", Message: "missing Sec-WebSocket-Key"})
		return nil, errors.New("missing Sec-WebSocket-Key")
	}

	rc := http.NewResponseController(w)
	conn, rw, err := rc.Hijack()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, broker.Event{Type: "error", Message: "websocket hijack unsupported"})
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})

	h := sha1.New() // #nosec G401 -- RFC 6455 Section 4.2.2 mandates SHA-1
	_, _ = io.WriteString(h, secKey+ptyWSGUID)
	accept := base64.StdEncoding.EncodeToString(h.Sum(nil))

	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := rw.WriteString(resp); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &ptyWSConn{conn: conn, br: rw.Reader}, nil
}

func headerContainsToken(headerVal, token string) bool {
	for part := range strings.SplitSeq(headerVal, ",") {
		if strings.EqualFold(strings.TrimSpace(part), token) {
			return true
		}
	}
	return false
}

func (c *ptyWSConn) readMessage() (byte, []byte, error) {
	var msgBuf []byte
	var msgOp byte
	inFragment := false

	for {
		fin, opcode, payload, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch opcode {
		case ptyWSOpPing:
			if err := c.writeFrame(ptyWSOpPong, payload); err != nil {
				return 0, nil, err
			}
		case ptyWSOpPong:
			continue
		case ptyWSOpClose:
			c.sendClose(ptyWSCloseNormal)
			return 0, nil, io.EOF
		case ptyWSOpText, ptyWSOpBinary:
			if inFragment {
				c.sendClose(ptyWSCloseProtocolErr)
				return 0, nil, errors.New("unexpected data frame during fragmented message")
			}
			if fin {
				return opcode, payload, nil
			}
			msgOp = opcode
			msgBuf = append(msgBuf[:0], payload...)
			inFragment = true
		case ptyWSOpContinuation:
			if !inFragment {
				c.sendClose(ptyWSCloseProtocolErr)
				return 0, nil, errors.New("unexpected continuation frame")
			}
			if len(msgBuf)+len(payload) > ptyWSReadLimit {
				c.sendClose(ptyWSCloseTooBig)
				return 0, nil, errors.New("websocket message exceeds read limit")
			}
			msgBuf = append(msgBuf, payload...)
			if fin {
				out := make([]byte, len(msgBuf))
				copy(out, msgBuf)
				return msgOp, out, nil
			}
		default:
			c.sendClose(ptyWSCloseProtocolErr)
			return 0, nil, fmt.Errorf("unsupported websocket opcode 0x%x", opcode)
		}
	}
}

func (c *ptyWSConn) readFrame() (bool, byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin := (hdr[0] & 0x80) != 0
	if (hdr[0] & 0x70) != 0 {
		c.sendClose(ptyWSCloseProtocolErr)
		return false, 0, nil, errors.New("non-zero RSV bits")
	}
	opcode := hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	if !masked {
		c.sendClose(ptyWSCloseProtocolErr)
		return false, 0, nil, errors.New("client websocket frame must be masked")
	}
	isControl := opcode >= 0x8
	if isControl && !fin {
		c.sendClose(ptyWSCloseProtocolErr)
		return false, 0, nil, errors.New("fragmented control frame")
	}
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		if (ext[0] & 0x80) != 0 {
			c.sendClose(ptyWSCloseProtocolErr)
			return false, 0, nil, errors.New("invalid 64-bit frame length")
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	if isControl && length > ptyWSMaxControlPayload {
		c.sendClose(ptyWSCloseProtocolErr)
		return false, 0, nil, errors.New("control frame too large")
	}
	if length > ptyWSReadLimit {
		c.sendClose(ptyWSCloseTooBig)
		return false, 0, nil, errors.New("frame exceeds read limit")
	}
	var maskKey [4]byte
	if _, err := io.ReadFull(c.br, maskKey[:]); err != nil {
		return false, 0, nil, err
	}
	payload := make([]byte, int(length)) // #nosec G115 -- length bounded by ptyWSReadLimit (1 MiB)
	if length > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return false, 0, nil, err
		}
		for i := range payload {
			payload[i] ^= maskKey[i&3]
		}
	}
	return fin, opcode, payload, nil
}

func (c *ptyWSConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return net.ErrClosed
	}

	var header [10]byte
	header[0] = 0x80 | (opcode & 0x0F)
	n := len(payload)
	var hdrLen int
	switch {
	case n < 126:
		header[1] = byte(n)
		hdrLen = 2
	case n <= 0xFFFF:
		header[1] = 126
		binary.BigEndian.PutUint16(header[2:4], uint16(n))
		hdrLen = 4
	default:
		header[1] = 127
		binary.BigEndian.PutUint64(header[2:10], uint64(n))
		hdrLen = 10
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(ptyWriteTimeout)); err != nil {
		return err
	}
	if _, err := c.conn.Write(header[:hdrLen]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func isSameOriginWSRequest(r *http.Request, _ string) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return false
	}
	host := strings.TrimSpace(r.Host)
	if host == "" {
		return false
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	return strings.EqualFold(origin, scheme+"://"+host)
}

func (c *ptyWSConn) sendClose(code uint16) {
	var body [2]byte
	binary.BigEndian.PutUint16(body[:], code)
	_ = c.writeFrame(ptyWSOpClose, body[:])
}

func (c *ptyWSConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.writeMu.Lock()
		c.closed = true
		c.writeMu.Unlock()
		err = c.conn.Close()
	})
	return err
}

func clampPTYDim(raw string, def, maxVal uint16) uint16 {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return def
	}
	if n > int(maxVal) {
		return maxVal
	}
	return uint16(n) // #nosec G115 -- clamped to [1, maxVal]
}

// ptyChildEnv builds the environment for an interactive shell/harness spawned
// inside the sandbox PTY. It strips supervisor/control-plane callback tokens
// while pre-wiring OpenAI/Anthropic base URLs to the tenant's ao-egress proxy
// (which still enforces session-scoped auth and zero-credential secret injection).
func ptyChildEnv(forgeProxyURL string) []string {
	stripped := map[string]struct{}{
		"AO_SESSION_TOKEN":          {},
		"SESSION_TOKEN":             {},
		"AO_CONTROL_TOKEN":          {},
		"AO_OTLP_BEARER_TOKEN":      {},
		"AO_OTLP_BEARER_TOKEN_FILE": {},
		"AO_EGRESS_TOKEN":           {},
	}
	if strings.TrimSpace(forgeProxyURL) != "" {
		stripped["HTTP_PROXY"] = struct{}{}
		stripped["HTTPS_PROXY"] = struct{}{}
		stripped["http_proxy"] = struct{}{}
		stripped["https_proxy"] = struct{}{}
		stripped["GH_TOKEN"] = struct{}{}
		stripped["GITHUB_TOKEN"] = struct{}{}
	}
	env := os.Environ()
	out := make([]string, 0, len(env)+12)
	hasTerm := false
	var egressURL, egressToken, sessionToken string

	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		switch k {
		case "AO_SESSION_TOKEN", "SESSION_TOKEN":
			if sessionToken == "" {
				sessionToken = strings.TrimSpace(v)
			}
		case "AO_EGRESS_URL":
			egressURL = strings.TrimSpace(v)
		case "AO_EGRESS_TOKEN":
			egressToken = strings.TrimSpace(v)
		}
		if _, drop := stripped[k]; drop {
			continue
		}
		if k == "TERM" {
			hasTerm = strings.TrimSpace(v) != ""
		}
		out = append(out, kv)
	}
	if !hasTerm {
		out = append(out, "TERM=xterm-256color")
	}
	fp := strings.TrimSpace(forgeProxyURL)
	if fp != "" {
		// Placeholder GH_TOKEN lets `gh` CLI issue HTTPS requests without
		// complaining about missing local auth; unmodified nono replaces the
		// Authorization header with the real forge token outside the sandbox.
		// LLM calls also route through the loopback proxy so neither
		// AO_SESSION_TOKEN nor AO_EGRESS_TOKEN ever enters child environments.
		out = append(out,
			"HTTP_PROXY="+fp,
			"HTTPS_PROXY="+fp,
			"http_proxy="+fp,
			"https_proxy="+fp,
			"GH_TOKEN=ao-egress-injected",
			"GIT_TERMINAL_PROMPT=0",
		)
	}
	if fp != "" && egressURL != "" {
		llmBase := strings.TrimRight(fp, "/") + "/v1/llm"
		out = append(out,
			"OPENAI_BASE_URL="+llmBase,
			"ANTHROPIC_BASE_URL="+llmBase,
			"OPENAI_API_KEY=ao-egress-injected",
			"ANTHROPIC_API_KEY=ao-egress-injected",
		)
	} else if egressURL != "" {
		llmBase := strings.TrimRight(egressURL, "/")
		if !strings.HasSuffix(llmBase, "/v1/llm") {
			llmBase += "/v1/llm"
		}
		out = append(out,
			"OPENAI_BASE_URL="+llmBase,
			"ANTHROPIC_BASE_URL="+llmBase,
		)
		// Never copy AO_EGRESS_TOKEN into child env when it matches the
		// supervisor AO_SESSION_TOKEN (prevents supervisor callback impersonation).
		if egressToken != "" && egressToken != sessionToken {
			out = append(out,
				"OPENAI_API_KEY="+egressToken,
				"ANTHROPIC_API_KEY="+egressToken,
			)
		}
	}
	return out
}

func resolvePTYCommand(rawCmd string) string {
	cmd := strings.TrimSpace(rawCmd)
	if cmd != "" {
		return cmd
	}
	if _, err := os.Stat("/bin/bash"); err == nil {
		return "/bin/bash"
	}
	return "/bin/sh"
}

// pty serves GET /pty as an authenticated RFC 6455 WebSocket bound to a Linux
// PTY running inside the sandbox workspace.
//
// Protocol:
//   - Binary frames: raw PTY stdin (client -> server) and stdout/stderr (server -> client)
//   - Text frames: JSON control messages:
//     client -> server: {"type":"resize","cols":N,"rows":M}
//     server -> client: {"type":"exit","code":N}
func (h *HTTP) pty(w http.ResponseWriter, r *http.Request) {
	if h.ptySem != nil {
		select {
		case h.ptySem <- struct{}{}:
			defer func() { <-h.ptySem }()
		default:
			writeJSON(w, http.StatusTooManyRequests, broker.Event{Type: "error", Message: "too many concurrent PTY sessions"})
			return
		}
	}
	q := r.URL.Query()
	cmdName := resolvePTYCommand(q.Get("cmd"))
	cmdArgs := q["arg"]
	cols := clampPTYDim(q.Get("cols"), ptyDefaultCols, ptyMaxCols)
	rows := clampPTYDim(q.Get("rows"), ptyDefaultRows, ptyMaxRows)

	workdir := strings.TrimSpace(h.cfg.Workdir)
	if workdir == "" {
		if wd, err := os.Getwd(); err == nil {
			workdir = wd
		}
	}

	ws, err := upgradePTYWebSocket(w, r)
	if err != nil {
		return
	}
	defer func() { _ = ws.Close() }()

	master, slave, err := openPTY(cols, rows)
	if err != nil {
		h.log.Error("pty open failed", slog.String("error", err.Error()))
		_ = ws.writeFrame(ptyWSOpText, mustJSONBytes(map[string]any{
			"type":  "error",
			"error": "failed to allocate PTY",
		}))
		ws.sendClose(ptyWSCloseNormal)
		return
	}
	defer func() { _ = master.Close() }()

	cmdCtx, cmdCancel := context.WithCancel(r.Context())
	defer cmdCancel()
	cmd := exec.CommandContext(cmdCtx, cmdName, cmdArgs...) // #nosec G204,G702 -- authenticated sandbox operator spawning interactive shell/harness inside isolated sandbox
	cmd.Dir = workdir
	cmd.Env = ptyChildEnv(h.cfg.ForgeProxyURL)

	if err := startPTYCommand(cmd, slave); err != nil {
		_ = slave.Close()
		h.log.Error("pty spawn failed", slog.String("cmd", cmdName), slog.String("error", err.Error()))
		_ = ws.writeFrame(ptyWSOpText, mustJSONBytes(map[string]any{
			"type":  "error",
			"error": "failed to start interactive PTY command",
		}))
		ws.sendClose(ptyWSCloseNormal)
		return
	}
	// Close slave FD in the broker process so EOF reaches master when child exits.
	_ = slave.Close()

	var wg sync.WaitGroup
	waitCh := make(chan error, 1)
	wg.Go(func() {
		defer func() {
			if rec := recover(); rec != nil {
				h.log.Error("pty wait goroutine panic", slog.Any("panic", rec))
				waitCh <- errors.New("pty wait panic")
			}
		}()
		waitCh <- cmd.Wait()
	})

	// Pump PTY stdout/stderr -> WebSocket binary frames.
	ptyDone := make(chan struct{})
	wg.Go(func() {
		defer close(ptyDone)
		defer func() {
			if rec := recover(); rec != nil {
				h.log.Error("pty stdout pump panic", slog.Any("panic", rec))
			}
		}()
		buf := make([]byte, 32<<10)
		for {
			n, rerr := master.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				if werr := ws.writeFrame(ptyWSOpBinary, chunk); werr != nil {
					return
				}
			}
			if rerr != nil {
				return
			}
		}
	})

	// Pump WebSocket frames -> PTY stdin / resize ioctl.
	wsClosed := make(chan struct{})
	wg.Go(func() {
		defer close(wsClosed)
		defer func() {
			if rec := recover(); rec != nil {
				h.log.Error("pty stdin pump panic", slog.Any("panic", rec))
			}
		}()
		for {
			op, payload, rerr := ws.readMessage()
			if rerr != nil {
				return
			}
			switch op {
			case ptyWSOpBinary:
				if len(payload) > 0 {
					if _, werr := master.Write(payload); werr != nil {
						return
					}
				}
			case ptyWSOpText:
				var ctrl struct {
					Type string `json:"type"`
					Cols int    `json:"cols"`
					Rows int    `json:"rows"`
				}
				if json.Unmarshal(payload, &ctrl) == nil && ctrl.Type == "resize" && ctrl.Cols > 0 && ctrl.Rows > 0 {
					c := min(ctrl.Cols, ptyMaxCols)
					rw := min(ctrl.Rows, ptyMaxRows)
					_ = setPTYSize(master, uint16(c), uint16(rw)) // #nosec G115 -- clamped to [1, ptyMax*]
				}
			}
		}
	})

	select {
	case waitErr := <-waitCh:
		// Wait briefly for PTY stdout reader to drain any final buffered output.
		select {
		case <-ptyDone:
		case <-time.After(500 * time.Millisecond):
		}
		exitCode := 0
		if waitErr != nil {
			if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
				exitCode = exitErr.ExitCode()
			} else {
				exitCode = 1
			}
		}
		_ = ws.writeFrame(ptyWSOpText, mustJSONBytes(map[string]any{
			"type": "exit",
			"code": exitCode,
		}))
		ws.sendClose(ptyWSCloseNormal)
		_ = ws.Close()
		_ = master.Close()

	case <-wsClosed:
		cmdCancel()
		terminatePTYProcessGroup(cmd)
		_ = master.Close()
		select {
		case waitErr := <-waitCh:
			if waitErr != nil {
				h.log.Debug("pty child exited after client disconnect", slog.String("error", waitErr.Error()))
			}
		case <-time.After(2 * time.Second):
			killPTYProcessGroup(cmd)
			if waitErr := <-waitCh; waitErr != nil {
				h.log.Debug("pty child killed after client disconnect", slog.String("error", waitErr.Error()))
			}
		}
	}

	wg.Wait()
}

func mustJSONBytes(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{"type":"error","error":"marshal failed"}`)
	}
	return b
}
