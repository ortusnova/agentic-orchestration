package e2e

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
	"time"
)

const wsAcceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type wsStatusError struct {
	StatusCode int
	Status     string
}

func (e *wsStatusError) Error() string {
	return fmt.Sprintf("WebSocket handshake rejected: %s", e.Status)
}

type wsClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func deriveACPWSURL(controlURL string) (string, error) {
	cleaned := strings.TrimRight(strings.TrimSpace(controlURL), "/")
	switch {
	case strings.HasPrefix(cleaned, "http://"):
		cleaned = "ws://" + strings.TrimPrefix(cleaned, "http://")
	case strings.HasPrefix(cleaned, "https://"):
		cleaned = "wss://" + strings.TrimPrefix(cleaned, "https://")
	}
	u, err := url.Parse(cleaned)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
		return "", fmt.Errorf("invalid WebSocket URL derived from %q", controlURL)
	}
	u.Path = "/api/v1/acp"
	return u.String(), nil
}

func dialWS(ctx context.Context, rawURL string, headers http.Header, timeout time.Duration) (*wsClient, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	host := u.Hostname()
	port := u.Port()
	useTLS := u.Scheme == "wss"
	if port == "" {
		if useTLS {
			port = "443"
		} else {
			port = "80"
		}
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	d := &net.Dialer{Timeout: timeout}
	rawConn, err := d.DialContext(dialCtx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, err
	}
	conn := rawConn
	if useTLS {
		tlsConn := tls.Client(rawConn, &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
		})
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		conn = tlsConn
	}
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	secKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	hostHeader := host
	if u.Port() != "" {
		hostHeader = net.JoinHostPort(host, u.Port())
	}
	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&sb, "Host: %s\r\n", hostHeader)
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&sb, "Sec-WebSocket-Key: %s\r\n", secKey)
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	for k, vals := range headers {
		for _, v := range vals {
			fmt.Fprintf(&sb, "%s: %s\r\n", k, v)
		}
	}
	sb.WriteString("\r\n")

	if _, err := io.WriteString(conn, sb.String()); err != nil {
		_ = conn.Close()
		return nil, err
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, &wsStatusError{StatusCode: resp.StatusCode, Status: resp.Status}
	}
	h := sha1.New() // #nosec G401 -- RFC 6455 Sec-WebSocket-Accept
	_, _ = io.WriteString(h, secKey+wsAcceptGUID)
	expectedAccept := base64.StdEncoding.EncodeToString(h.Sum(nil))
	if strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) != expectedAccept {
		_ = conn.Close()
		return nil, errors.New("invalid Sec-WebSocket-Accept")
	}
	_ = conn.SetDeadline(time.Time{})
	return &wsClient{conn: conn, br: br}, nil
}

func (w *wsClient) SendText(msg string) error {
	payload := []byte(msg)
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	hdr := make([]byte, 0, 14)
	hdr = append(hdr, 0x81) // FIN + text opcode
	n := len(payload)
	switch {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n < 65536:
		hdr = append(hdr, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(hdr[len(hdr)-2:], uint16(n))
	default:
		hdr = append(hdr, 0x80|127, 0, 0, 0, 0, 0, 0, 0, 0)
		binary.BigEndian.PutUint64(hdr[len(hdr)-8:], uint64(n)) // #nosec G115 -- non-negative len
	}
	hdr = append(hdr, mask[:]...)
	masked := make([]byte, n)
	for i, b := range payload {
		masked[i] = b ^ mask[i%4]
	}
	if _, err := w.conn.Write(hdr); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

func (w *wsClient) RecvText(deadline time.Time) (string, error) {
	if !deadline.IsZero() {
		_ = w.conn.SetReadDeadline(deadline)
		defer func() { _ = w.conn.SetReadDeadline(time.Time{}) }()
	}
	var out []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(w.br, hdr[:]); err != nil {
			return "", err
		}
		fin := (hdr[0] & 0x80) != 0
		opcode := hdr[0] & 0x0F
		masked := (hdr[1] & 0x80) != 0
		length := uint64(hdr[1] & 0x7F)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return "", err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(w.br, ext[:]); err != nil {
				return "", err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if length > 8<<20 {
			return "", fmt.Errorf("websocket frame too large: %d", length)
		}
		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(w.br, maskKey[:]); err != nil {
				return "", err
			}
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(w.br, payload); err != nil {
			return "", err
		}
		if masked {
			for i := range payload {
				payload[i] ^= maskKey[i%4]
			}
		}
		switch opcode {
		case 0x8: // close
			return "", io.EOF
		case 0x9: // ping -> pong
			continue
		case 0xA: // pong
			continue
		default:
			out = append(out, payload...)
			if fin {
				return string(out), nil
			}
		}
	}
}

func (w *wsClient) Close() error {
	if w == nil || w.conn == nil {
		return nil
	}
	return w.conn.Close()
}

type sseEvent struct {
	ID    string
	Event string
	Data  string
}

func readSSEEvents(r io.Reader, maxEvents int) ([]sseEvent, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var (
		events   []sseEvent
		cur      sseEvent
		dataPart []string
	)
	flush := func() {
		if len(dataPart) == 0 && cur.Event == "" && cur.ID == "" {
			return
		}
		cur.Data = strings.Join(dataPart, "\n")
		if cur.Event == "" {
			cur.Event = "message"
		}
		events = append(events, cur)
		cur = sseEvent{}
		dataPart = nil
	}
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			flush()
			if maxEvents > 0 && len(events) >= maxEvents {
				return events, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, val, _ := strings.Cut(line, ":")
		val = strings.TrimPrefix(val, " ")
		switch field {
		case "id":
			cur.ID = val
		case "event":
			cur.Event = val
		case "data":
			dataPart = append(dataPart, val)
		}
	}
	flush()
	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return events, err
	}
	return events, nil
}
