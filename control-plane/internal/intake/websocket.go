package intake

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- RFC 6455 Section 4.2.2 mandates SHA-1 for Sec-WebSocket-Accept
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
	"strings"
	"sync"
	"time"
)

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	// DefaultWSReadLimit caps the maximum size of a single reassembled
	// WebSocket message (1 MiB).
	DefaultWSReadLimit int64 = 1 << 20
	// DefaultWSWriteLimit caps the maximum size of an outbound WebSocket frame (1 MiB).
	DefaultWSWriteLimit int64 = 1 << 20
	// DefaultWSDialTimeout bounds TCP + TLS dial time.
	DefaultWSDialTimeout = 15 * time.Second
	// DefaultWSHandshakeTimeout bounds the HTTP/1.1 Upgrade handshake.
	DefaultWSHandshakeTimeout = 15 * time.Second
	// DefaultWSWriteTimeout bounds outbound frame writes.
	DefaultWSWriteTimeout = 15 * time.Second

	wsMaxControlPayload = 125
)

// WSMessageType identifies a WebSocket data frame opcode.
type WSMessageType byte

const (
	wsOpContinuation WSMessageType = 0x0
	WSTextMessage    WSMessageType = 0x1
	WSBinaryMessage  WSMessageType = 0x2
	wsOpClose        WSMessageType = 0x8
	wsOpPing         WSMessageType = 0x9
	wsOpPong         WSMessageType = 0xA
)

// Standard RFC 6455 close status codes.
const (
	WSCloseNormalClosure   uint16 = 1000
	WSCloseGoingAway       uint16 = 1001
	WSCloseProtocolError   uint16 = 1002
	WSCloseMessageTooBig   uint16 = 1009
	WSCloseNoStatusRcvd    uint16 = 1005
	WSCloseAbnormalClosure uint16 = 1006
)

var (
	// ErrWSMessageTooLarge indicates an inbound frame or fragmented message
	// exceeded WSConfig.ReadLimit.
	ErrWSMessageTooLarge = errors.New("websocket message exceeds read limit")
	// ErrWSProtocol indicates an RFC 6455 framing or handshake violation.
	ErrWSProtocol = errors.New("websocket protocol error")
	// ErrWSClosed indicates the connection has already been closed.
	ErrWSClosed = errors.New("websocket connection closed")
)

// WSCloseError reports a peer-initiated RFC 6455 Close frame.
type WSCloseError struct {
	Code   uint16
	Reason string
}

// Error implements error.
func (e *WSCloseError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("websocket closed (%d): %s", e.Code, e.Reason)
	}
	return fmt.Sprintf("websocket closed (%d)", e.Code)
}

// WSConfig configures the bounded stdlib RFC 6455 WebSocket client.
type WSConfig struct {
	DialTimeout      time.Duration
	HandshakeTimeout time.Duration
	WriteTimeout     time.Duration
	ReadLimit        int64
	WriteLimit       int64
	TLSConfig        *tls.Config
	Headers          http.Header
	DialContext      func(ctx context.Context, network, addr string) (net.Conn, error)
}

// WSConn is a bounded, Go-stdlib-only RFC 6455 WebSocket client connection.
type WSConn struct {
	conn         net.Conn
	br           *bufio.Reader
	readLimit    int64
	writeLimit   int64
	writeTimeout time.Duration

	readMu  sync.Mutex
	writeMu sync.Mutex

	closeMu   sync.Mutex
	closeSent bool
	closed    bool
}

// DialWS establishes an outbound RFC 6455 WebSocket client connection to
// rawURL (ws:// or wss://).
func DialWS(ctx context.Context, rawURL string, cfg WSConfig) (*WSConn, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("websocket url: %w", err)
	}
	var useTLS bool
	var defaultPort string
	switch strings.ToLower(u.Scheme) {
	case "ws":
		useTLS = false
		defaultPort = "80"
	case "wss":
		useTLS = true
		defaultPort = "443"
	default:
		return nil, fmt.Errorf("websocket url scheme %q must be ws or wss", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("websocket url host is required")
	}

	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = defaultPort
	}
	dialAddr := net.JoinHostPort(host, port)

	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = DefaultWSDialTimeout
	}
	handshakeTimeout := cfg.HandshakeTimeout
	if handshakeTimeout <= 0 {
		handshakeTimeout = DefaultWSHandshakeTimeout
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = DefaultWSWriteTimeout
	}
	readLimit := cfg.ReadLimit
	if readLimit <= 0 {
		readLimit = DefaultWSReadLimit
	}
	writeLimit := cfg.WriteLimit
	if writeLimit <= 0 {
		writeLimit = DefaultWSWriteLimit
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, dialTimeout)
	defer dialCancel()

	dialFn := cfg.DialContext
	if dialFn == nil {
		d := &net.Dialer{Timeout: dialTimeout}
		dialFn = d.DialContext
	}
	rawConn, err := dialFn(dialCtx, "tcp", dialAddr)
	if err != nil {
		return nil, fmt.Errorf("websocket dial %s: %w", dialAddr, err)
	}

	conn := rawConn
	if useTLS {
		var tlsCfg *tls.Config
		if cfg.TLSConfig != nil {
			tlsCfg = cfg.TLSConfig.Clone()
		} else {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if tlsCfg.MinVersion == 0 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = host
		}
		// Force HTTP/1.1 so servers do not ALPN-negotiate h2 on a raw Upgrade socket.
		if len(tlsCfg.NextProtos) == 0 {
			tlsCfg.NextProtos = []string{"http/1.1"}
		}
		tlsConn := tls.Client(rawConn, tlsCfg)
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("websocket tls handshake %s: %w", dialAddr, err)
		}
		conn = tlsConn
	}

	hsCtx, hsCancel := context.WithTimeout(ctx, handshakeTimeout)
	defer hsCancel()

	br := bufio.NewReaderSize(conn, 16<<10)
	if err := performWSHandshake(hsCtx, conn, br, u, cfg.Headers); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &WSConn{
		conn:         conn,
		br:           br,
		readLimit:    readLimit,
		writeLimit:   writeLimit,
		writeTimeout: writeTimeout,
	}, nil
}

func performWSHandshake(ctx context.Context, conn net.Conn, br *bufio.Reader, u *url.URL, extraHeaders http.Header) error {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return fmt.Errorf("websocket key generation: %w", err)
	}
	secKey := base64.StdEncoding.EncodeToString(nonce[:])

	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(DefaultWSHandshakeTimeout)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("websocket handshake deadline: %w", err)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer func() {
		if stop() {
			_ = conn.SetDeadline(time.Time{})
		}
	}()

	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&sb, "Host: %s\r\n", u.Host)
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&sb, "Sec-WebSocket-Key: %s\r\n", secKey)
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, vals := range extraHeaders {
		lk := strings.ToLower(k)
		if lk == "host" || lk == "upgrade" || lk == "connection" || lk == "sec-websocket-key" || lk == "sec-websocket-version" {
			continue
		}
		for _, v := range vals {
			if strings.ContainsAny(k+v, "\r\n") {
				return fmt.Errorf("%w: invalid handshake header %q", ErrWSProtocol, k)
			}
			fmt.Fprintf(&sb, "%s: %s\r\n", k, v)
		}
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		return fmt.Errorf("websocket handshake write: %w", err)
	}

	dummyReq, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+u.Host+reqURI, nil)
	if err != nil {
		return fmt.Errorf("websocket handshake request: %w", err)
	}
	resp, err := http.ReadResponse(br, dummyReq)
	if err != nil {
		return fmt.Errorf("websocket handshake read: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fmt.Errorf("%w: handshake HTTP status %d (want 101)", ErrWSProtocol, resp.StatusCode)
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), "websocket") {
		return fmt.Errorf("%w: invalid Upgrade header %q", ErrWSProtocol, resp.Header.Get("Upgrade"))
	}
	if !headerContainsToken(resp.Header.Values("Connection"), "upgrade") {
		return fmt.Errorf("%w: Connection header missing upgrade token", ErrWSProtocol)
	}
	wantAccept := computeWebSocketAccept(secKey)
	gotAccept := strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept"))
	if gotAccept != wantAccept {
		return fmt.Errorf("%w: Sec-WebSocket-Accept mismatch", ErrWSProtocol)
	}
	return nil
}

// computeWebSocketAccept computes RFC 6455 Section 4.2.2 Sec-WebSocket-Accept.
func computeWebSocketAccept(secKey string) string {
	sum := sha1.Sum([]byte(secKey + wsGUID)) // #nosec G401 -- RFC 6455 Section 4.2.2 mandates SHA-1
	return base64.StdEncoding.EncodeToString(sum[:])
}

func headerContainsToken(vals []string, token string) bool {
	for _, v := range vals {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// ReadMessage reads the next complete data message (text or binary),
// automatically handling interleaved RFC 6455 Ping/Pong/Close control frames
// and enforcing WSConfig.ReadLimit across fragmented frames.
func (c *WSConn) ReadMessage(ctx context.Context) (WSMessageType, []byte, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if c.isClosed() {
		return 0, nil, ErrWSClosed
	}

	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetReadDeadline(deadline); err != nil {
			return 0, nil, err
		}
	}
	stop := context.AfterFunc(ctx, func() {
		_ = c.conn.SetReadDeadline(time.Now())
	})
	defer func() {
		if stop() {
			_ = c.conn.SetReadDeadline(time.Time{})
		}
	}()

	var (
		fragType  WSMessageType
		assembled []byte
		inFrag    bool
	)

	for {
		fin, opcode, payload, err := c.readFrameLocked(int64(len(assembled)))
		if err != nil {
			if ctx.Err() != nil {
				return 0, nil, ctx.Err()
			}
			return 0, nil, err
		}

		// Control frames may be interleaved between fragmented data frames.
		if opcode >= 0x8 {
			switch opcode {
			case wsOpPing:
				if err := c.writeFrame(ctx, wsOpPong, payload); err != nil {
					return 0, nil, err
				}
			case wsOpPong:
				// No-op; keep reading.
			case wsOpClose:
				closeErr := parseClosePayload(payload)
				_ = c.sendCloseOnce(closeErr.Code, "")
				return 0, nil, closeErr
			default:
				_ = c.Close(WSCloseProtocolError, "unknown control opcode")
				return 0, nil, fmt.Errorf("%w: unknown control opcode 0x%x", ErrWSProtocol, opcode)
			}
			continue
		}

		switch opcode {
		case WSTextMessage, WSBinaryMessage:
			if inFrag {
				_ = c.Close(WSCloseProtocolError, "unexpected data opcode during fragmentation")
				return 0, nil, fmt.Errorf("%w: unexpected data opcode during fragmented message", ErrWSProtocol)
			}
			if fin {
				return opcode, payload, nil
			}
			inFrag = true
			fragType = opcode
			assembled = append(assembled, payload...)
		case wsOpContinuation:
			if !inFrag {
				_ = c.Close(WSCloseProtocolError, "unexpected continuation frame")
				return 0, nil, fmt.Errorf("%w: unexpected continuation frame", ErrWSProtocol)
			}
			assembled = append(assembled, payload...)
			if fin {
				return fragType, assembled, nil
			}
		default:
			_ = c.Close(WSCloseProtocolError, "unknown data opcode")
			return 0, nil, fmt.Errorf("%w: unknown data opcode 0x%x", ErrWSProtocol, opcode)
		}
	}
}

func (c *WSConn) readFrameLocked(accumulated int64) (fin bool, opcode WSMessageType, payload []byte, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}

	fin = (hdr[0] & 0x80) != 0
	if (hdr[0] & 0x70) != 0 {
		_ = c.Close(WSCloseProtocolError, "non-zero RSV bits")
		return false, 0, nil, fmt.Errorf("%w: non-zero RSV bits", ErrWSProtocol)
	}
	opcode = WSMessageType(hdr[0] & 0x0f)

	// Per RFC 6455 Section 5.1, server-to-client frames MUST NOT be masked.
	if (hdr[1] & 0x80) != 0 {
		_ = c.Close(WSCloseProtocolError, "masked server frame")
		return false, 0, nil, fmt.Errorf("%w: received masked frame from server", ErrWSProtocol)
	}

	var payloadLen uint64
	lenByte := hdr[1] & 0x7f
	switch lenByte {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		payloadLen = binary.BigEndian.Uint64(ext[:])
		if payloadLen&(1<<63) != 0 {
			_ = c.Close(WSCloseProtocolError, "invalid 64-bit length")
			return false, 0, nil, fmt.Errorf("%w: 64-bit payload length MSB set", ErrWSProtocol)
		}
	default:
		payloadLen = uint64(lenByte)
	}

	// Control frames must not be fragmented and have payload <= 125 bytes.
	if opcode >= 0x8 {
		if !fin || payloadLen > wsMaxControlPayload {
			_ = c.Close(WSCloseProtocolError, "invalid control frame")
			return false, 0, nil, fmt.Errorf("%w: invalid control frame (fin=%v, len=%d)", ErrWSProtocol, fin, payloadLen)
		}
	} else {
		remaining := c.readLimit - accumulated
		if remaining < 0 || payloadLen > uint64(remaining) {
			_ = c.Close(WSCloseMessageTooBig, "message exceeds read limit")
			return false, 0, nil, ErrWSMessageTooLarge
		}
	}

	if payloadLen == 0 {
		return fin, opcode, nil, nil
	}
	payload = make([]byte, int(payloadLen))
	if _, err := io.ReadFull(c.br, payload); err != nil {
		return false, 0, nil, err
	}
	return fin, opcode, payload, nil
}

func parseClosePayload(payload []byte) *WSCloseError {
	if len(payload) < 2 {
		return &WSCloseError{Code: WSCloseNoStatusRcvd}
	}
	code := binary.BigEndian.Uint16(payload[:2])
	reason := ""
	if len(payload) > 2 {
		reason = string(payload[2:])
	}
	return &WSCloseError{Code: code, Reason: reason}
}

// WriteMessage writes a single client-masked data frame.
func (c *WSConn) WriteMessage(ctx context.Context, msgType WSMessageType, payload []byte) error {
	if msgType != WSTextMessage && msgType != WSBinaryMessage {
		return fmt.Errorf("%w: invalid message type 0x%x", ErrWSProtocol, msgType)
	}
	if int64(len(payload)) > c.writeLimit {
		return fmt.Errorf("%w: outbound payload %d exceeds write limit %d", ErrWSMessageTooLarge, len(payload), c.writeLimit)
	}
	return c.writeFrame(ctx, msgType, payload)
}

// WriteJSON marshals v as JSON and sends it in a masked text frame.
func (c *WSConn) WriteJSON(ctx context.Context, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("websocket marshal json: %w", err)
	}
	return c.WriteMessage(ctx, WSTextMessage, raw)
}

// WritePing sends a masked RFC 6455 Ping control frame.
func (c *WSConn) WritePing(ctx context.Context, payload []byte) error {
	if len(payload) > wsMaxControlPayload {
		return fmt.Errorf("%w: ping payload exceeds 125 bytes", ErrWSProtocol)
	}
	return c.writeFrame(ctx, wsOpPing, payload)
}

func (c *WSConn) writeFrame(ctx context.Context, opcode WSMessageType, payload []byte) error {
	if c.isClosed() {
		return ErrWSClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var maskKey [4]byte
	if _, err := rand.Read(maskKey[:]); err != nil {
		return fmt.Errorf("websocket mask key: %w", err)
	}

	n := len(payload)
	var header [14]byte
	header[0] = 0x80 | byte(opcode) // FIN=1
	hdrLen := 2
	switch {
	case n <= 125:
		header[1] = 0x80 | byte(n) // MASK=1
	case n <= 65535:
		header[1] = 0x80 | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(n))
		hdrLen = 4
	default:
		header[1] = 0x80 | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(n))
		hdrLen = 10
	}
	copy(header[hdrLen:hdrLen+4], maskKey[:])
	hdrLen += 4

	frame := make([]byte, hdrLen+n)
	copy(frame[:hdrLen], header[:hdrLen])
	for i := range n {
		frame[hdrLen+i] = payload[i] ^ maskKey[i%4]
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.isClosed() {
		return ErrWSClosed
	}

	deadline := time.Now().Add(c.writeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() {
		_ = c.conn.SetWriteDeadline(time.Now())
	})
	_, err := c.conn.Write(frame)
	if stop() {
		_ = c.conn.SetWriteDeadline(time.Time{})
	}
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (c *WSConn) sendCloseOnce(code uint16, reason string) error {
	c.closeMu.Lock()
	if c.closeSent || c.closed {
		c.closeMu.Unlock()
		return nil
	}
	c.closeSent = true
	c.closeMu.Unlock()

	var payload []byte
	if code != 0 && code != WSCloseNoStatusRcvd {
		if len(reason) > wsMaxControlPayload-2 {
			reason = reason[:wsMaxControlPayload-2]
		}
		payload = make([]byte, 2+len(reason))
		binary.BigEndian.PutUint16(payload[:2], code)
		copy(payload[2:], reason)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.writeFrame(ctx, wsOpClose, payload)
}

// Close sends a masked RFC 6455 Close frame (once) and closes the underlying socket.
func (c *WSConn) Close(code uint16, reason string) error {
	if c == nil {
		return nil
	}
	_ = c.sendCloseOnce(code, reason)
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return nil
	}
	c.closed = true
	c.closeMu.Unlock()
	return c.conn.Close()
}

func (c *WSConn) isClosed() bool {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	return c.closed
}
