package aocli

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	wsOpContinuation byte = 0x0
	wsOpText         byte = 0x1
	wsOpBinary       byte = 0x2
	wsOpClose        byte = 0x8
	wsOpPing         byte = 0x9
	wsOpPong         byte = 0xA

	wsCloseNormalClosure uint16 = 1000
	wsMaxControlPayload  uint64 = 125

	defaultWSReadLimit  int64 = 16 << 20
	defaultWSWriteLimit int64 = 16 << 20
)

// WSStatusError is returned when the WebSocket HTTP Upgrade handshake is
// rejected with a non-101 HTTP status code.
type WSStatusError struct {
	StatusCode int
	Status     string
}

func (e *WSStatusError) Error() string {
	return fmt.Sprintf("WebSocket upgrade rejected: %s", e.Status)
}

// WSConfig configures DialWS.
type WSConfig struct {
	Headers          http.Header
	Timeout          time.Duration
	TLSConfig        *tls.Config
	ReadLimit        int64
	WriteLimit       int64
	DialContext      func(ctx context.Context, network, addr string) (net.Conn, error)
	HandshakeSecrets []string
}

// WSConn is a pure-stdlib RFC 6455 WebSocket client connection.
type WSConn struct {
	conn       net.Conn
	br         *bufio.Reader
	readLimit  int64
	writeLimit int64

	readMu    sync.Mutex
	writeMu   sync.Mutex
	closeMu   sync.Mutex
	closeSent bool
	closed    bool
}

// DeriveACPWSURL converts an HTTP(S) control-plane base URL or direct WS(S)
// URL into the /api/v1/acp WebSocket URL.
func DeriveACPWSURL(rawURL string) (string, error) {
	cleaned := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	switch {
	case strings.HasPrefix(cleaned, "http://"):
		cleaned = "ws://" + strings.TrimPrefix(cleaned, "http://")
	case strings.HasPrefix(cleaned, "https://"):
		cleaned = "wss://" + strings.TrimPrefix(cleaned, "https://")
	}
	if !strings.HasPrefix(cleaned, "ws://") && !strings.HasPrefix(cleaned, "wss://") {
		return "", fmt.Errorf("invalid ACP URL %q: expected ws://, wss://, http://, or https://", rawURL)
	}
	u, err := url.Parse(cleaned)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid ACP URL %q", rawURL)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/api/v1/acp"
		return u.String(), nil
	}
	return cleaned, nil
}

// DeriveSessionPTYWSURL builds the ws(s)://.../api/v1/sessions/{id}/pty URL.
func DeriveSessionPTYWSURL(rawBaseURL, sessionID string, q url.Values) (string, error) {
	cleaned := strings.TrimRight(strings.TrimSpace(rawBaseURL), "/")
	switch {
	case strings.HasPrefix(cleaned, "http://"):
		cleaned = "ws://" + strings.TrimPrefix(cleaned, "http://")
	case strings.HasPrefix(cleaned, "https://"):
		cleaned = "wss://" + strings.TrimPrefix(cleaned, "https://")
	}
	if !strings.HasPrefix(cleaned, "ws://") && !strings.HasPrefix(cleaned, "wss://") {
		return "", fmt.Errorf("invalid control-plane URL %q", rawBaseURL)
	}
	u, err := url.Parse(cleaned)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid control-plane URL %q", rawBaseURL)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/api/v1/sessions/" + url.PathEscape(sessionID) + "/pty"
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// DialWS opens an RFC 6455 WebSocket client connection to rawURL.
func DialWS(ctx context.Context, rawURL string, cfg WSConfig) (*WSConn, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("parse websocket URL: %w", err)
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return nil, fmt.Errorf("expected ws:// or wss:// URL, got %q", rawURL)
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("missing host in %q", rawURL)
	}
	useTLS := u.Scheme == "wss"
	port := u.Port()
	if port == "" {
		if useTLS {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr := net.JoinHostPort(host, port)

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	dialFn := cfg.DialContext
	if dialFn == nil {
		d := &net.Dialer{Timeout: timeout}
		dialFn = d.DialContext
	}
	rawConn, err := dialFn(dialCtx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial websocket %s: %s", addr, Redact(err.Error(), cfg.HandshakeSecrets...))
	}

	conn := rawConn
	if useTLS {
		tlsCfg := cfg.TLSConfig
		if tlsCfg == nil {
			tlsCfg = &tls.Config{
				MinVersion: tls.VersionTLS12,
				ServerName: host,
			}
		} else {
			tlsCfg = tlsCfg.Clone()
			if tlsCfg.ServerName == "" {
				tlsCfg.ServerName = host
			}
			if tlsCfg.MinVersion == 0 {
				tlsCfg.MinVersion = tls.VersionTLS12
			}
		}
		tlsConn := tls.Client(rawConn, tlsCfg)
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("websocket TLS handshake: %w", err)
		}
		conn = tlsConn
	}

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	keyRaw := make([]byte, 16)
	if _, err := rand.Read(keyRaw); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("generate Sec-WebSocket-Key: %w", err)
	}
	secKey := base64.StdEncoding.EncodeToString(keyRaw)
	expectedAccept := computeWSAccept(secKey)

	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}
	hostHeader := host
	if u.Port() != "" {
		hostHeader = net.JoinHostPort(host, u.Port())
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&sb, "Host: %s\r\n", hostHeader)
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&sb, "Sec-WebSocket-Key: %s\r\n", secKey)
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, vals := range cfg.Headers {
		lower := strings.ToLower(k)
		if lower == "host" || lower == "upgrade" || lower == "connection" || lower == "sec-websocket-key" || lower == "sec-websocket-version" {
			continue
		}
		for _, v := range vals {
			fmt.Fprintf(&sb, "%s: %s\r\n", k, v)
		}
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write websocket handshake: %w", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read websocket handshake response: %w", err)
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, &WSStatusError{StatusCode: resp.StatusCode, Status: resp.Status}
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), "websocket") {
		_ = conn.Close()
		return nil, errors.New("websocket handshake missing Upgrade: websocket")
	}
	if strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) != expectedAccept {
		_ = conn.Close()
		return nil, errors.New("invalid Sec-WebSocket-Accept header")
	}

	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}

	readLimit := cfg.ReadLimit
	if readLimit <= 0 {
		readLimit = defaultWSReadLimit
	}
	writeLimit := cfg.WriteLimit
	if writeLimit <= 0 {
		writeLimit = defaultWSWriteLimit
	}
	return &WSConn{
		conn:       conn,
		br:         br,
		readLimit:  readLimit,
		writeLimit: writeLimit,
	}, nil
}

func computeWSAccept(secKey string) string {
	h := sha1.New() // #nosec G401 -- RFC 6455 Section 4.2.2 mandates SHA-1
	_, _ = io.WriteString(h, secKey+wsGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// SendText writes a single masked RFC 6455 text frame.
func (c *WSConn) SendText(text string) error {
	return c.writeFrame(wsOpText, []byte(text))
}

// SendBinary writes a single masked RFC 6455 binary frame.
func (c *WSConn) SendBinary(data []byte) error {
	return c.writeFrame(wsOpBinary, data)
}

func (c *WSConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.closeMu.Lock()
	closed := c.closed
	c.closeMu.Unlock()
	if closed {
		return io.ErrClosedPipe
	}
	if int64(len(payload)) > c.writeLimit {
		return fmt.Errorf("websocket frame size %d exceeds limit %d", len(payload), c.writeLimit)
	}

	var maskKey [4]byte
	if _, err := rand.Read(maskKey[:]); err != nil {
		return fmt.Errorf("generate mask key: %w", err)
	}

	length := len(payload)
	header := make([]byte, 0, 14)
	header = append(header, 0x80|(opcode&0x0F))
	switch {
	case length < 126:
		header = append(header, 0x80|byte(length))
	case length < 65536:
		header = append(header, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(header[len(header)-2:], uint16(length))
	default:
		header = append(header, 0x80|127, 0, 0, 0, 0, 0, 0, 0, 0)
		// #nosec G115 -- length is non-negative len(payload)
		binary.BigEndian.PutUint64(header[len(header)-8:], uint64(length))
	}
	header = append(header, maskKey[:]...)

	masked := make([]byte, length)
	for i, b := range payload {
		masked[i] = b ^ maskKey[i%4]
	}

	if _, err := c.conn.Write(header); err != nil {
		return err
	}
	if length > 0 {
		if _, err := c.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

// RecvText reads the next complete text or binary WebSocket message,
// transparently answering Ping frames with Pong and returning io.EOF on Close.
func (c *WSConn) RecvText() (string, error) {
	_, data, err := c.RecvFrame()
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// RecvFrame reads the next complete text or binary WebSocket message, returning
// its opcode (wsOpText or wsOpBinary) and payload bytes.
func (c *WSConn) RecvFrame() (byte, []byte, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	var fragments []byte
	var msgOp byte
	inMessage := false

	for {
		var head [2]byte
		if _, err := io.ReadFull(c.br, head[:]); err != nil {
			return 0, nil, err
		}
		fin := (head[0] & 0x80) != 0
		opcode := head[0] & 0x0F
		masked := (head[1] & 0x80) != 0
		payloadLen := uint64(head[1] & 0x7F)

		switch payloadLen {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return 0, nil, err
			}
			payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return 0, nil, err
			}
			payloadLen = binary.BigEndian.Uint64(ext[:])
		}

		if opcode >= 0x8 && payloadLen > wsMaxControlPayload {
			return 0, nil, errors.New("websocket control frame exceeds 125 bytes")
		}
		if payloadLen > uint64(c.readLimit) || int64(len(fragments))+int64(payloadLen) > c.readLimit { // #nosec G115 -- bounded by positive c.readLimit
			return 0, nil, errors.New("websocket message exceeds read limit")
		}

		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(c.br, maskKey[:]); err != nil {
				return 0, nil, err
			}
		}

		data := make([]byte, payloadLen)
		if payloadLen > 0 {
			if _, err := io.ReadFull(c.br, data); err != nil {
				return 0, nil, err
			}
			if masked {
				for i := range data {
					data[i] ^= maskKey[i%4]
				}
			}
		}

		switch opcode {
		case wsOpClose:
			_ = c.Close()
			return 0, nil, io.EOF
		case wsOpPing:
			if err := c.writeFrame(wsOpPong, data); err != nil {
				return 0, nil, err
			}
			continue
		case wsOpPong:
			continue
		case wsOpText, wsOpBinary:
			if inMessage {
				return 0, nil, errors.New("unexpected new data frame before continuation finished")
			}
			msgOp = opcode
			fragments = append(fragments, data...)
			if fin {
				return msgOp, fragments, nil
			}
			inMessage = true
		case wsOpContinuation:
			if !inMessage {
				return 0, nil, errors.New("unexpected continuation frame")
			}
			fragments = append(fragments, data...)
			if fin {
				return msgOp, fragments, nil
			}
		default:
			return 0, nil, fmt.Errorf("unsupported websocket opcode 0x%x", opcode)
		}
	}
}

// Close sends a normal-closure frame (once) and closes the underlying socket.
func (c *WSConn) Close() error {
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return nil
	}
	sendClose := !c.closeSent
	c.closeSent = true
	c.closeMu.Unlock()

	if sendClose {
		var payload [2]byte
		binary.BigEndian.PutUint16(payload[:], wsCloseNormalClosure)
		_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_ = c.writeFrame(wsOpClose, payload[:])
	}

	c.closeMu.Lock()
	c.closed = true
	c.closeMu.Unlock()
	return c.conn.Close()
}
