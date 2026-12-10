package k8ssandbox

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- RFC 6455 section 1.3 mandates SHA-1 for Sec-WebSocket-Accept
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Kubernetes WebSocket exec subprotocols and stream channel numbers.
const (
	wsProtocolV5 = "v5.channel.k8s.io"
	wsProtocolV4 = "v4.channel.k8s.io"

	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	channelStdin  byte = 0
	channelStdout byte = 1
	channelStderr byte = 2
	channelError  byte = 3
	channelClose  byte = 255

	wsOpContinuation byte = 0x0
	wsOpText         byte = 0x1
	wsOpBinary       byte = 0x2
	wsOpClose        byte = 0x8
	wsOpPing         byte = 0x9
	wsOpPong         byte = 0xA

	// maxWSMessageSize bounds a single reassembled WebSocket message to
	// protect the daemon from unbounded memory growth.
	maxWSMessageSize = 16 << 20
)

var validEnvName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// buildExecCommand turns e into the command argv sent to the Kubernetes pod
// exec API, propagating Workdir and Env safely via POSIX sh positional
// parameters without shell interpolation.
func buildExecCommand(e machine.Exec) ([]string, error) {
	if len(e.Argv) == 0 || e.Argv[0] == "" {
		return nil, errors.New("k8s-sandbox: exec command argv must not be empty")
	}
	if strings.ContainsRune(e.Workdir, 0) {
		return nil, errors.New("k8s-sandbox: exec workdir must not contain NUL")
	}
	for _, kv := range e.Env {
		name, _, ok := strings.Cut(kv, "=")
		if !ok || !validEnvName.MatchString(name) || strings.ContainsRune(kv, 0) {
			return nil, fmt.Errorf("k8s-sandbox: invalid exec env entry %q", name)
		}
	}
	if e.Workdir == "" && len(e.Env) == 0 {
		return append([]string(nil), e.Argv...), nil
	}
	switch {
	case e.Workdir != "" && len(e.Env) == 0:
		cmd := make([]string, 0, 5+len(e.Argv))
		cmd = append(cmd, "sh", "-c", `cd -- "$1" || exit 126; shift; exec "$@"`, "sh", e.Workdir)
		return append(cmd, e.Argv...), nil
	case e.Workdir == "" && len(e.Env) > 0:
		cmd := make([]string, 0, 5+len(e.Env)+len(e.Argv))
		cmd = append(cmd, "sh", "-c", `while [ "$#" -gt 0 ]; do case "$1" in --) shift; break ;; *) export "$1" ;; esac; shift; done; exec "$@"`, "sh")
		cmd = append(cmd, e.Env...)
		cmd = append(cmd, "--")
		return append(cmd, e.Argv...), nil
	default:
		cmd := make([]string, 0, 6+len(e.Env)+len(e.Argv))
		cmd = append(cmd, "sh", "-c", `cd -- "$1" || exit 126; shift; while [ "$#" -gt 0 ]; do case "$1" in --) shift; break ;; *) export "$1" ;; esac; shift; done; exec "$@"`, "sh", e.Workdir)
		cmd = append(cmd, e.Env...)
		cmd = append(cmd, "--")
		return append(cmd, e.Argv...), nil
	}
}

// Exec runs e in namespace/pod/container via the Kubernetes pod exec WebSocket
// API (v5.channel.k8s.io / v4.channel.k8s.io), streaming stdin/stdout/stderr,
// propagating exit codes, and aborting immediately when ctx is cancelled.
func (c *Client) Exec(ctx context.Context, namespace, pod, container string, e machine.Exec) (int, error) {
	if namespace == "" || pod == "" {
		return -1, errors.New("k8s-sandbox: exec requires namespace and pod")
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	command, err := buildExecCommand(e)
	if err != nil {
		return -1, err
	}
	q := url.Values{}
	if container != "" {
		q.Set("container", container)
	}
	for _, arg := range command {
		q.Add("command", arg)
	}
	q.Set("stdin", strconv.FormatBool(e.Stdin != nil))
	q.Set("stdout", "true")
	q.Set("stderr", "true")
	q.Set("tty", "false")

	execPath := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods/" + url.PathEscape(pod) + "/exec?" + q.Encode()
	ws, err := c.dialExecWebSocket(ctx, execPath)
	if err != nil {
		return -1, err
	}
	defer func() { _ = ws.Close() }()

	stop := context.AfterFunc(ctx, func() {
		_ = ws.sendClose()
		_ = ws.Close()
	})
	defer stop()

	// Pump stdin in a background goroutine. Like machine.StartStdin, callers
	// may keep e.Stdin open until Exec returns, so Exec does not block waiting
	// for e.Stdin.Read once the remote command exits.
	if e.Stdin != nil {
		go func() {
			buf := make([]byte, 32<<10)
			for {
				n, rerr := e.Stdin.Read(buf)
				if n > 0 {
					payload := make([]byte, 1+n)
					payload[0] = channelStdin
					copy(payload[1:], buf[:n])
					if werr := ws.writeBinary(payload); werr != nil {
						return
					}
				}
				if rerr != nil {
					if errors.Is(rerr, io.EOF) && ws.protocol == wsProtocolV5 {
						_ = ws.writeBinary([]byte{channelClose, channelStdin})
					}
					return
				}
			}
		}()
	}

	var errChannelBuf bytes.Buffer
	for {
		msg, rerr := ws.readMessage()
		if rerr != nil {
			if ctx.Err() != nil {
				return -1, ctx.Err()
			}
			if errors.Is(rerr, io.EOF) {
				break
			}
			return -1, fmt.Errorf("k8s-sandbox: exec stream: %w", rerr)
		}
		if len(msg) == 0 {
			continue
		}
		ch, payload := msg[0], msg[1:]
		switch ch {
		case channelStdout:
			if e.Stdout != nil && len(payload) > 0 {
				if _, werr := e.Stdout.Write(payload); werr != nil {
					return -1, fmt.Errorf("k8s-sandbox: exec stdout write: %w", werr)
				}
			}
		case channelStderr:
			if e.Stderr != nil && len(payload) > 0 {
				if _, werr := e.Stderr.Write(payload); werr != nil {
					return -1, fmt.Errorf("k8s-sandbox: exec stderr write: %w", werr)
				}
			}
		case channelError:
			errChannelBuf.Write(payload)
		}
	}

	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	return parseExecStatus(errChannelBuf.Bytes())
}

// parseExecStatus interprets Kubernetes pod exec channel 3 metav1.Status JSON.
func parseExecStatus(raw []byte) (int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, nil
	}
	var st Status
	if err := json.Unmarshal(trimmed, &st); err != nil {
		return -1, fmt.Errorf("k8s-sandbox: exec status decode: %w", err)
	}
	if st.Status == "Success" || st.Status == "" {
		return 0, nil
	}
	if st.Reason == "NonZeroExitCode" && st.Details != nil {
		for _, cause := range st.Details.Causes {
			if cause.Type == "ExitCode" {
				code, err := strconv.Atoi(cause.Message)
				if err != nil {
					return -1, fmt.Errorf("k8s-sandbox: exec invalid exit code %q: %w", cause.Message, err)
				}
				return code, nil
			}
		}
	}
	msg := st.Message
	if msg == "" {
		msg = st.Reason
	}
	if msg == "" {
		msg = "command failed"
	}
	return -1, fmt.Errorf("k8s-sandbox: exec failed: %s", msg)
}

type wsConn struct {
	conn     net.Conn
	br       *bufio.Reader
	protocol string

	writeMu sync.Mutex
	closed  bool
}

func (c *Client) dialExecWebSocket(ctx context.Context, pathAndQuery string) (*wsConn, error) {
	host := c.baseURL.Host
	if c.baseURL.Port() == "" {
		host = net.JoinHostPort(c.baseURL.Hostname(), "443")
	}
	var d net.Dialer
	rawConn, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("k8s-sandbox: exec dial: %w", err)
	}
	tlsCfg := c.tlsConfig.Clone()
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = c.baseURL.Hostname()
	}
	// HTTP/1.1 is required for RFC 6455 Upgrade: websocket.
	tlsCfg.NextProtos = []string{"http/1.1"}
	tc := tls.Client(rawConn, tlsCfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("k8s-sandbox: exec TLS handshake: %w", err)
	}
	stop := context.AfterFunc(ctx, func() { _ = tc.Close() })
	defer stop()

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		_ = tc.Close()
		return nil, fmt.Errorf("k8s-sandbox: websocket key: %w", err)
	}
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	tok, err := c.authToken()
	if err != nil {
		_ = tc.Close()
		return nil, err
	}

	reqURL, err := url.Parse(c.baseURL.String() + pathAndQuery)
	if err != nil {
		_ = tc.Close()
		return nil, fmt.Errorf("k8s-sandbox: exec URL: %w", err)
	}
	req := &http.Request{
		Method:     http.MethodGet,
		URL:        reqURL,
		Host:       c.baseURL.Host,
		Header:     http.Header{},
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", wsKey)
	req.Header.Set("Sec-WebSocket-Protocol", wsProtocolV5+", "+wsProtocolV4)
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	if err := req.Write(tc); err != nil {
		_ = tc.Close()
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		return nil, fmt.Errorf("k8s-sandbox: exec upgrade request: %w", err)
	}
	br := bufio.NewReader(tc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = tc.Close()
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		return nil, fmt.Errorf("k8s-sandbox: exec upgrade response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		_ = tc.Close()
		var st Status
		_ = json.Unmarshal(body, &st)
		msg := st.Message
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		return nil, &APIError{
			Method:     http.MethodGet,
			Path:       reqURL.Path,
			StatusCode: resp.StatusCode,
			Reason:     st.Reason,
			Message:    msg,
		}
	}
	if !strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		_ = tc.Close()
		return nil, fmt.Errorf("k8s-sandbox: exec upgrade returned Upgrade=%q, want websocket", resp.Header.Get("Upgrade"))
	}
	wantAccept := wsAcceptKey(wsKey)
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != wantAccept {
		_ = tc.Close()
		return nil, fmt.Errorf("k8s-sandbox: exec invalid Sec-WebSocket-Accept %q", got)
	}
	proto := resp.Header.Get("Sec-WebSocket-Protocol")
	if proto != wsProtocolV5 && proto != wsProtocolV4 {
		_ = tc.Close()
		return nil, fmt.Errorf("k8s-sandbox: exec negotiated unsupported subprotocol %q", proto)
	}
	if !stop() {
		_ = tc.Close()
		return nil, cmp.Or(ctx.Err(), context.Canceled)
	}
	return &wsConn{conn: tc, br: br, protocol: proto}, nil
}

func wsAcceptKey(key string) string {
	sum := sha1.Sum([]byte(key + wsGUID)) // #nosec G401 -- RFC 6455 section 1.3 handshake accept hash
	return base64.StdEncoding.EncodeToString(sum[:])
}

func (w *wsConn) Close() error {
	w.writeMu.Lock()
	w.closed = true
	w.writeMu.Unlock()
	return w.conn.Close()
}

func (w *wsConn) sendClose() error {
	return w.writeFrame(wsOpClose, nil)
}

func (w *wsConn) writeBinary(payload []byte) error {
	return w.writeFrame(wsOpBinary, payload)
}

func (w *wsConn) writeFrame(opcode byte, payload []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.closed {
		return net.ErrClosed
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	var header [14]byte
	header[0] = 0x80 | (opcode & 0x0F)
	n := len(payload)
	hdrLen := 2
	switch {
	case n < 126:
		header[1] = 0x80 | byte(n)
	case n <= 0xFFFF:
		header[1] = 0x80 | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(n))
		hdrLen = 4
	default:
		header[1] = 0x80 | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(n))
		hdrLen = 10
	}
	copy(header[hdrLen:hdrLen+4], mask[:])
	hdrLen += 4

	frame := make([]byte, hdrLen+n)
	copy(frame, header[:hdrLen])
	for i := range n {
		frame[hdrLen+i] = payload[i] ^ mask[i%4]
	}
	_, err := w.conn.Write(frame)
	return err
}

func (w *wsConn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(w.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin = hdr[0]&0x80 != 0
	opcode = hdr[0] & 0x0F
	masked := hdr[1]&0x80 != 0
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(w.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(w.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	if length > maxWSMessageSize {
		return false, 0, nil, fmt.Errorf("websocket frame too large (%d bytes)", length)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(w.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}
	payload = make([]byte, int(length))
	if _, err := io.ReadFull(w.br, payload); err != nil {
		return false, 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return fin, opcode, payload, nil
}

func (w *wsConn) readMessage() ([]byte, error) {
	var msg bytes.Buffer
	inFragment := false
	for {
		fin, op, payload, err := w.readFrame()
		if err != nil {
			return nil, err
		}
		switch op {
		case wsOpClose:
			_ = w.sendClose()
			return nil, io.EOF
		case wsOpPing:
			_ = w.writeFrame(wsOpPong, payload)
			continue
		case wsOpPong:
			continue
		case wsOpBinary, wsOpText:
			if inFragment {
				return nil, errors.New("unexpected data frame during fragmented message")
			}
			if fin {
				return payload, nil
			}
			inFragment = true
			if msg.Len()+len(payload) > maxWSMessageSize {
				return nil, errors.New("reassembled websocket message exceeds limit")
			}
			msg.Write(payload)
		case wsOpContinuation:
			if !inFragment {
				return nil, errors.New("unexpected continuation frame")
			}
			if msg.Len()+len(payload) > maxWSMessageSize {
				return nil, errors.New("reassembled websocket message exceeds limit")
			}
			msg.Write(payload)
			if fin {
				return msg.Bytes(), nil
			}
		default:
			return nil, fmt.Errorf("unsupported websocket opcode %d", op)
		}
	}
}
