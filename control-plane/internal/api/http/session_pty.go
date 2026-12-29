package apihttp

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/pkg/httpx"
)

const (
	ptyBrokerWaitTimeout   = 45 * time.Second
	ptyBrokerPollInterval  = 250 * time.Millisecond
	ptyProxyMaxFrameBytes  = 1 << 20
	ptyUpstreamDialTimout  = 10 * time.Second
	ptyActivityTouchMinGap = 60 * time.Second
)

// handleSessionPTY upgrades GET /api/v1/sessions/{id}/pty to an RFC 6455
// WebSocket and bidirectionally proxies binary PTY I/O and JSON resize/exit
// control frames to the session's live acp-broker GET /pty endpoint.
func (rt *InteractiveSessionRouter) handleSessionPTY(w http.ResponseWriter, r *http.Request) {
	if !rt.ensureManager(w) {
		return
	}
	p, tenantID, ok := requirePrincipalTenant(w, r)
	if !ok {
		return
	}
	sid, ok := extractPathSessionID(w, r)
	if !ok {
		return
	}

	sess, err := rt.waitForSessionPTYBroker(r.Context(), p, sid)
	if err != nil {
		writeSessionErr(w, err)
		return
	}

	upstreamURL, err := buildBrokerPTYWSURL(sess.BrokerURL, r.URL.Query())
	if err != nil {
		writeSessionErr(w, newSessionError(http.StatusBadGateway, "invalid_broker_url", "session broker URL is invalid"))
		return
	}

	brokerTok := rt.manager.getBrokerToken(tenantID, sess.ID.String())
	upstream, err := dialUpstreamPTYWSWithDialer(r.Context(), upstreamURL, brokerTok.Expose(), rt.manager.brokerDialFn)
	if err != nil {
		rt.log.Error("session PTY upstream dial failed",
			slog.String("session_id", sess.ID.String()),
			slog.String("error", defaultErrorRedactor.Scrub(err.Error())),
		)
		writeSessionErr(w, newSessionError(http.StatusBadGateway, "broker_pty_unreachable", "failed to connect to sandbox PTY"))
		return
	}
	defer func() { _ = upstream.Close() }()

	clientWS, err := upgradeACPWebSocket(w, r, ptyProxyMaxFrameBytes, ptyProxyMaxFrameBytes)
	if err != nil {
		return
	}
	defer func() { _ = clientWS.Close() }()

	_, _ = rt.manager.svc.TouchActivity(r.Context(), tenantID, sess.ID.String())
	lastTouch := time.Now()

	proxyCtx, cancelProxy := context.WithCancel(r.Context())
	defer cancelProxy()
	stopCancel := context.AfterFunc(proxyCtx, func() {
		_ = clientWS.Close()
		_ = upstream.Close()
	})
	defer stopCancel()

	var wg sync.WaitGroup

	// Client -> Upstream acp-broker PTY.
	wg.Go(func() {
		defer cancelProxy()
		defer func() {
			if rec := recover(); rec != nil {
				rt.log.Error("session PTY client->upstream panic", slog.Any("panic", rec))
			}
		}()
		for {
			op, payload, rerr := clientWS.readMessageWithOpcode()
			if rerr != nil {
				upstream.sendClose(wsCloseNormal)
				return
			}
			if werr := upstream.writeMaskedFrame(op, payload); werr != nil {
				return
			}
			if time.Since(lastTouch) >= ptyActivityTouchMinGap {
				lastTouch = time.Now()
				_, _ = rt.manager.svc.TouchActivity(proxyCtx, tenantID, sess.ID.String())
			}
		}
	})

	// Upstream acp-broker PTY -> Client.
	wg.Go(func() {
		defer cancelProxy()
		defer func() {
			if rec := recover(); rec != nil {
				rt.log.Error("session PTY upstream->client panic", slog.Any("panic", rec))
			}
		}()
		for {
			op, payload, rerr := upstream.readMessageWithOpcode()
			if rerr != nil {
				clientWS.sendClose(wsCloseNormal)
				return
			}
			if werr := clientWS.writeFrame(op, payload); werr != nil {
				return
			}
		}
	})

	wg.Wait()
}

func (rt *InteractiveSessionRouter) waitForSessionPTYBroker(ctx context.Context, p domain.Principal, sid string) (domain.Session, error) {
	sess, err := rt.manager.GetDomainSession(ctx, p, sid)
	if err != nil {
		return domain.Session{}, err
	}
	if sess.Status == domain.SessionStatusHibernated {
		resumed, _, rerr := rt.manager.Resume(ctx, p, sid)
		if rerr != nil {
			return domain.Session{}, rerr
		}
		sess = resumed
	}

	deadline := time.Now().Add(ptyBrokerWaitTimeout)
	for {
		if sess.Status == domain.SessionStatusStopped || sess.Status == domain.SessionStatusFailed {
			return domain.Session{}, newSessionError(
				http.StatusConflict,
				"session_not_running",
				fmt.Sprintf("session %s is %s and cannot attach a PTY", sess.ID.String(), sess.Status),
			)
		}
		if strings.TrimSpace(sess.BrokerURL) != "" {
			return sess, nil
		}
		if time.Now().After(deadline) {
			return domain.Session{}, newSessionError(
				http.StatusServiceUnavailable,
				"sandbox_broker_timeout",
				"sandbox broker did not become ready in time for PTY attach",
			)
		}
		timer := time.NewTimer(ptyBrokerPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return domain.Session{}, newSessionError(http.StatusRequestTimeout, "cancelled", "request cancelled while waiting for sandbox")
		case <-timer.C:
		}
		next, gerr := rt.manager.GetDomainSession(ctx, p, sid)
		if gerr != nil {
			return domain.Session{}, gerr
		}
		sess = next
	}
}

func buildBrokerPTYWSURL(brokerURL string, srcQuery url.Values) (string, error) {
	u, err := parseStrictHTTPURL(brokerURL)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return "", fmt.Errorf("unsupported broker scheme %q", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/pty"
	outQ := url.Values{}
	if cmd := strings.TrimSpace(srcQuery.Get("cmd")); cmd != "" {
		outQ.Set("cmd", cmd)
	}
	for _, a := range srcQuery["arg"] {
		outQ.Add("arg", a)
	}
	if cols := strings.TrimSpace(srcQuery.Get("cols")); cols != "" {
		outQ.Set("cols", cols)
	}
	if rows := strings.TrimSpace(srcQuery.Get("rows")); rows != "" {
		outQ.Set("rows", rows)
	}
	u.RawQuery = outQ.Encode()
	return u.String(), nil
}

// readMessageWithOpcode extends acpWSConn to preserve whether a message was
// transmitted as a text or binary WebSocket frame (needed for PTY proxy).
func (w *acpWSConn) readMessageWithOpcode() (byte, []byte, error) {
	var msgBuf []byte
	var msgOp byte
	inFragment := false

	for {
		fin, opcode, payload, err := w.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch opcode {
		case wsOpcodePing:
			if err := w.writeFrame(wsOpcodePong, payload); err != nil {
				return 0, nil, err
			}
		case wsOpcodePong:
			continue
		case wsOpcodeClose:
			w.sendClose(wsCloseNormal)
			return 0, nil, io.EOF
		case wsOpcodeText, wsOpcodeBinary:
			if inFragment {
				w.sendClose(wsCloseProtocolError)
				return 0, nil, errors.New("unexpected data frame during fragmented message")
			}
			if fin {
				return opcode, payload, nil
			}
			msgOp = opcode
			msgBuf = append(msgBuf[:0], payload...)
			inFragment = true
		case wsOpcodeContinuation:
			if !inFragment {
				w.sendClose(wsCloseProtocolError)
				return 0, nil, errors.New("unexpected continuation frame")
			}
			if int64(len(msgBuf))+int64(len(payload)) > w.readLimit {
				w.sendClose(wsCloseTooBig)
				return 0, nil, errors.New("websocket message exceeds read limit")
			}
			msgBuf = append(msgBuf, payload...)
			if fin {
				out := make([]byte, len(msgBuf))
				copy(out, msgBuf)
				return msgOp, out, nil
			}
		default:
			w.sendClose(wsCloseProtocolError)
			return 0, nil, fmt.Errorf("unsupported websocket opcode 0x%x", opcode)
		}
	}
}

// upstreamPTYWSConn is a minimal pure-stdlib RFC 6455 WebSocket client for
// dialing the session's internal acp-broker GET /pty endpoint.
type upstreamPTYWSConn struct {
	conn      net.Conn
	br        *bufio.Reader
	writeMu   sync.Mutex
	closeOnce sync.Once
	closed    bool
}

func dialUpstreamPTYWS(ctx context.Context, rawURL, bearerToken string) (*upstreamPTYWSConn, error) {
	return dialUpstreamPTYWSWithDialer(ctx, rawURL, bearerToken, nil)
}

func dialUpstreamPTYWSWithDialer(
	ctx context.Context,
	rawURL, bearerToken string,
	dialFn func(ctx context.Context, network, addr string) (net.Conn, error),
) (*upstreamPTYWSConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" || u.User != nil {
		return nil, errors.New("invalid upstream PTY WebSocket URL")
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return nil, fmt.Errorf("unsupported PTY WebSocket scheme %q", u.Scheme)
	}
	cleanToken := strings.TrimSpace(bearerToken)
	if cleanToken != "" && !isSafeHeaderToken(cleanToken) {
		return nil, errors.New("upstream PTY bearer token contains invalid control characters")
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
	dialCtx, cancel := context.WithTimeout(ctx, ptyUpstreamDialTimout)
	defer cancel()

	if dialFn == nil {
		dialFn = httpx.SafeDialContext(httpx.OutboundPolicy{
			Timeout:              ptyUpstreamDialTimout,
			AllowPrivateNetworks: true,
			AllowLoopback:        false,
			RedirectMode:         httpx.RedirectReject,
		})
	}
	rawConn, err := dialFn(dialCtx, "tcp", net.JoinHostPort(host, port))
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
	if err := conn.SetDeadline(time.Now().Add(ptyUpstreamDialTimout)); err != nil {
		_ = conn.Close()
		return nil, err
	}

	var keyRaw [16]byte
	if _, err := rand.Read(keyRaw[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	secKey := base64.StdEncoding.EncodeToString(keyRaw[:])
	expectedAccept := computeACPWSAccept(secKey)

	hostHeader := host
	if u.Port() != "" {
		hostHeader = net.JoinHostPort(host, u.Port())
	}
	reqURI := u.RequestURI()
	if strings.ContainsAny(reqURI, "\r\n") || strings.ContainsAny(hostHeader, "\r\n") {
		_ = conn.Close()
		return nil, errors.New("invalid characters in upstream PTY request target")
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&sb, "Host: %s\r\n", hostHeader)
	sb.WriteString("Upgrade: websocket\r\n")
	sb.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&sb, "Sec-WebSocket-Key: %s\r\n", secKey)
	sb.WriteString("Sec-WebSocket-Version: 13\r\n")
	if cleanToken != "" {
		fmt.Fprintf(&sb, "Authorization: Bearer %s\r\n", cleanToken)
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
		return nil, fmt.Errorf("upstream PTY WS rejected with HTTP %d", resp.StatusCode)
	}
	if strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) != expectedAccept {
		_ = conn.Close()
		return nil, errors.New("invalid upstream Sec-WebSocket-Accept")
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &upstreamPTYWSConn{conn: conn, br: br}, nil
}

func (u *upstreamPTYWSConn) readMessageWithOpcode() (byte, []byte, error) {
	var msgBuf []byte
	var msgOp byte
	inFragment := false

	for {
		var hdr [2]byte
		if _, err := io.ReadFull(u.br, hdr[:]); err != nil {
			return 0, nil, err
		}
		fin := (hdr[0] & 0x80) != 0
		opcode := hdr[0] & 0x0F
		masked := (hdr[1] & 0x80) != 0
		length := uint64(hdr[1] & 0x7F)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(u.br, ext[:]); err != nil {
				return 0, nil, err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(u.br, ext[:]); err != nil {
				return 0, nil, err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if opcode >= 0x8 && length > wsMaxControlPayload {
			return 0, nil, errors.New("upstream control frame too large")
		}
		if length > ptyProxyMaxFrameBytes || int64(len(msgBuf))+int64(length) > ptyProxyMaxFrameBytes { // #nosec G115 -- bounded by ptyProxyMaxFrameBytes
			return 0, nil, errors.New("upstream frame exceeds limit")
		}
		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(u.br, maskKey[:]); err != nil {
				return 0, nil, err
			}
		}
		payload := make([]byte, int(length)) // #nosec G115 -- bounded by ptyProxyMaxFrameBytes
		if length > 0 {
			if _, err := io.ReadFull(u.br, payload); err != nil {
				return 0, nil, err
			}
			if masked {
				for i := range payload {
					payload[i] ^= maskKey[i&3]
				}
			}
		}
		switch opcode {
		case wsOpcodeClose:
			u.sendClose(wsCloseNormal)
			return 0, nil, io.EOF
		case wsOpcodePing:
			if err := u.writeMaskedFrame(wsOpcodePong, payload); err != nil {
				return 0, nil, err
			}
		case wsOpcodePong:
			continue
		case wsOpcodeText, wsOpcodeBinary:
			if inFragment {
				return 0, nil, errors.New("unexpected data frame during fragment")
			}
			if fin {
				return opcode, payload, nil
			}
			msgOp = opcode
			msgBuf = append(msgBuf[:0], payload...)
			inFragment = true
		case wsOpcodeContinuation:
			if !inFragment {
				return 0, nil, errors.New("unexpected continuation frame")
			}
			msgBuf = append(msgBuf, payload...)
			if fin {
				out := make([]byte, len(msgBuf))
				copy(out, msgBuf)
				return msgOp, out, nil
			}
		default:
			return 0, nil, fmt.Errorf("unsupported upstream opcode 0x%x", opcode)
		}
	}
}

func (u *upstreamPTYWSConn) writeMaskedFrame(opcode byte, payload []byte) error {
	u.writeMu.Lock()
	defer u.writeMu.Unlock()
	if u.closed {
		return net.ErrClosed
	}

	var maskKey [4]byte
	if _, err := rand.Read(maskKey[:]); err != nil {
		return err
	}
	n := len(payload)
	header := make([]byte, 0, 14)
	header = append(header, 0x80|(opcode&0x0F))
	switch {
	case n < 126:
		header = append(header, 0x80|byte(n))
	case n <= 0xFFFF:
		header = append(header, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(header[len(header)-2:], uint16(n))
	default:
		header = append(header, 0x80|127, 0, 0, 0, 0, 0, 0, 0, 0)
		binary.BigEndian.PutUint64(header[len(header)-8:], uint64(n))
	}
	header = append(header, maskKey[:]...)
	masked := make([]byte, n)
	for i, b := range payload {
		masked[i] = b ^ maskKey[i&3]
	}
	if _, err := u.conn.Write(header); err != nil {
		return err
	}
	if n > 0 {
		if _, err := u.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

func (u *upstreamPTYWSConn) sendClose(code uint16) {
	var body [2]byte
	binary.BigEndian.PutUint16(body[:], code)
	_ = u.writeMaskedFrame(wsOpcodeClose, body[:])
}

func (u *upstreamPTYWSConn) Close() error {
	var err error
	u.closeOnce.Do(func() {
		u.writeMu.Lock()
		u.closed = true
		u.writeMu.Unlock()
		err = u.conn.Close()
	})
	return err
}
