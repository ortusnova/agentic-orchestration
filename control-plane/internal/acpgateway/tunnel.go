package acpgateway

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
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
	// TunnelProtocol is the HTTP/1.1 Upgrade token for outbound worker
	// sandboxmcp reverse tunnels.
	TunnelProtocol = "ortus-sandbox-tunnel/1"

	// MaxTunnelFrameBytes bounds a single multiplexed tunnel frame payload.
	MaxTunnelFrameBytes = 1 << 20

	// maxStreamBufferBytes caps unread bytes buffered per virtual stream so a
	// misbehaving peer cannot exhaust gateway memory.
	maxStreamBufferBytes = 16 << 20

	tunnelHeaderBytes = 9
)

// Multiplexed tunnel frame types.
const (
	frameOpen  byte = 1
	frameData  byte = 2
	frameClose byte = 3
	frameReset byte = 4
	framePing  byte = 5
	framePong  byte = 6
)

var (
	// ErrTunnelClosed is returned when operating on a closed reverse tunnel.
	ErrTunnelClosed = errors.New("acp-gateway tunnel: closed")
	// ErrTunnelBufferExceeded is returned when a virtual stream's unread buffer
	// exceeds maxStreamBufferBytes.
	ErrTunnelBufferExceeded = errors.New("acp-gateway tunnel: stream receive buffer exceeded")
)

// TunnelMux multiplexes independent bidirectional virtual net.Conn streams
// over a single upgraded HTTP/1.1 connection using Go-stdlib binary framing.
type TunnelMux struct {
	conn    net.Conn
	r       io.Reader
	onClose func()

	nextID    atomic.Uint32
	writeMu   sync.Mutex
	startOnce sync.Once

	mu       sync.Mutex
	streams  map[uint32]*tunnelStream
	acceptCh chan *tunnelStream
	closed   bool
	closeErr error

	closeOnce sync.Once
	done      chan struct{}
}

// NewTunnelMux starts multiplexing over conn/r. isClient selects odd stream IDs
// (worker side) vs even stream IDs (gateway side) so IDs never collide.
func NewTunnelMux(conn net.Conn, r io.Reader, isClient bool, onClose func()) *TunnelMux {
	m := newTunnelMux(conn, r, isClient, onClose)
	m.start()
	return m
}

func newTunnelMux(conn net.Conn, r io.Reader, isClient bool, onClose func()) *TunnelMux {
	if r == nil {
		r = conn
	}
	m := &TunnelMux{
		conn:     conn,
		r:        r,
		onClose:  onClose,
		streams:  make(map[uint32]*tunnelStream),
		acceptCh: make(chan *tunnelStream, 64),
		done:     make(chan struct{}),
	}
	if isClient {
		m.nextID.Store(1)
	} else {
		m.nextID.Store(2)
	}
	return m
}

func (m *TunnelMux) start() {
	m.startOnce.Do(func() {
		go m.readLoop()
	})
}

// Done returns a channel closed once the tunnel connection has terminated.
func (m *TunnelMux) Done() <-chan struct{} { return m.done }

// OpenStream opens a new multiplexed virtual stream to the peer.
func (m *TunnelMux) OpenStream(ctx context.Context) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id := m.nextID.Add(2) - 2
	st := newTunnelStream(m, id)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrTunnelClosed
	}
	m.streams[id] = st
	m.mu.Unlock()

	if err := m.writeFrame(frameOpen, id, nil); err != nil {
		m.removeStream(id)
		return nil, err
	}
	return st, nil
}

// AcceptStream waits for the next stream opened by the peer.
func (m *TunnelMux) AcceptStream(ctx context.Context) (net.Conn, error) {
	select {
	case st, ok := <-m.acceptCh:
		if !ok {
			return nil, ErrTunnelClosed
		}
		return st, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.done:
		return nil, ErrTunnelClosed
	}
}

// Ping sends a keepalive ping frame over the tunnel.
func (m *TunnelMux) Ping() error {
	return m.writeFrame(framePing, 0, nil)
}

// Close closes the underlying connection and tears down all open streams.
func (m *TunnelMux) Close() error {
	m.shutdown(ErrTunnelClosed)
	return nil
}

func (m *TunnelMux) shutdown(err error) {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.closeErr = err
		streams := make([]*tunnelStream, 0, len(m.streams))
		for id, st := range m.streams {
			streams = append(streams, st)
			delete(m.streams, id)
		}
		close(m.acceptCh)
		m.mu.Unlock()

		for _, st := range streams {
			st.remoteAbort(err)
		}
		_ = m.conn.Close()
		close(m.done)
		if m.onClose != nil {
			m.onClose()
		}
	})
}

func (m *TunnelMux) removeStream(id uint32) {
	m.mu.Lock()
	delete(m.streams, id)
	m.mu.Unlock()
}

func (m *TunnelMux) writeFrame(typ byte, streamID uint32, payload []byte) error {
	if len(payload) > MaxTunnelFrameBytes {
		return fmt.Errorf("acp-gateway tunnel: frame payload %d exceeds %d", len(payload), MaxTunnelFrameBytes)
	}
	var hdr [tunnelHeaderBytes]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], streamID)
	binary.BigEndian.PutUint32(hdr[5:9], uint32(len(payload))) // #nosec G115 -- bounded by MaxTunnelFrameBytes

	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	if _, err := m.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := m.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (m *TunnelMux) readLoop() {
	var hdr [tunnelHeaderBytes]byte
	for {
		if _, err := io.ReadFull(m.r, hdr[:]); err != nil {
			m.shutdown(err)
			return
		}
		typ := hdr[0]
		streamID := binary.BigEndian.Uint32(hdr[1:5])
		n := binary.BigEndian.Uint32(hdr[5:9])
		if n > MaxTunnelFrameBytes {
			m.shutdown(errors.New("acp-gateway tunnel: frame exceeds limit"))
			return
		}
		var payload []byte
		if n > 0 {
			payload = make([]byte, n)
			if _, err := io.ReadFull(m.r, payload); err != nil {
				m.shutdown(err)
				return
			}
		}

		switch typ {
		case frameOpen:
			st := newTunnelStream(m, streamID)
			m.mu.Lock()
			if m.closed {
				m.mu.Unlock()
				return
			}
			if _, exists := m.streams[streamID]; exists {
				m.mu.Unlock()
				_ = m.writeFrame(frameReset, streamID, nil)
				continue
			}
			m.streams[streamID] = st
			select {
			case m.acceptCh <- st:
				m.mu.Unlock()
			default:
				delete(m.streams, streamID)
				m.mu.Unlock()
				_ = m.writeFrame(frameReset, streamID, nil)
			}

		case frameData:
			m.mu.Lock()
			st := m.streams[streamID]
			m.mu.Unlock()
			if st != nil {
				if !st.pushData(payload) {
					m.removeStream(streamID)
					_ = m.writeFrame(frameReset, streamID, nil)
				}
			} else {
				_ = m.writeFrame(frameReset, streamID, nil)
			}

		case frameClose:
			m.mu.Lock()
			st := m.streams[streamID]
			m.mu.Unlock()
			if st != nil {
				st.remoteEOF()
			}

		case frameReset:
			m.mu.Lock()
			st := m.streams[streamID]
			delete(m.streams, streamID)
			m.mu.Unlock()
			if st != nil {
				st.remoteAbort(io.ErrClosedPipe)
			}

		case framePing:
			_ = m.writeFrame(framePong, 0, payload)

		case framePong:
			// Keepalive acknowledged.

		default:
			m.shutdown(fmt.Errorf("acp-gateway tunnel: unknown frame type %d", typ))
			return
		}
	}
}

type tunnelAddr string

func (a tunnelAddr) Network() string { return "ortus-sandbox-tunnel" }
func (a tunnelAddr) String() string  { return string(a) }

type tunnelStream struct {
	mux *TunnelMux
	id  uint32

	mu           sync.Mutex
	cond         *sync.Cond
	buf          []byte
	eof          bool
	localClosed  bool
	abortErr     error
	readDeadline time.Time
	readTimer    *time.Timer
}

func newTunnelStream(mux *TunnelMux, id uint32) *tunnelStream {
	st := &tunnelStream{mux: mux, id: id}
	st.cond = sync.NewCond(&st.mu)
	return st
}

func (s *tunnelStream) pushData(p []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.localClosed || s.abortErr != nil || s.eof {
		return true
	}
	if len(s.buf)+len(p) > maxStreamBufferBytes {
		s.abortErr = ErrTunnelBufferExceeded
		s.eof = true
		s.buf = nil
		s.cond.Broadcast()
		return false
	}
	s.buf = append(s.buf, p...)
	s.cond.Broadcast()
	return true
}

func (s *tunnelStream) remoteEOF() {
	s.mu.Lock()
	s.eof = true
	s.cond.Broadcast()
	bothClosed := s.localClosed
	s.mu.Unlock()
	if bothClosed {
		s.mux.removeStream(s.id)
	}
}

func (s *tunnelStream) remoteAbort(err error) {
	s.mu.Lock()
	if s.abortErr == nil {
		s.abortErr = err
	}
	s.eof = true
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *tunnelStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.buf) == 0 {
		if s.abortErr != nil {
			return 0, s.abortErr
		}
		if s.eof {
			return 0, io.EOF
		}
		if s.localClosed {
			return 0, net.ErrClosed
		}
		if !s.readDeadline.IsZero() && !time.Now().Before(s.readDeadline) {
			return 0, osTimeoutError{}
		}
		s.cond.Wait()
	}
	n := copy(p, s.buf)
	if n == len(s.buf) {
		s.buf = s.buf[:0]
	} else {
		s.buf = append(s.buf[:0], s.buf[n:]...)
	}
	return n, nil
}

func (s *tunnelStream) Write(p []byte) (int, error) {
	s.mu.Lock()
	if s.localClosed {
		s.mu.Unlock()
		return 0, net.ErrClosed
	}
	if s.abortErr != nil {
		err := s.abortErr
		s.mu.Unlock()
		return 0, err
	}
	s.mu.Unlock()

	written := 0
	for len(p) > 0 {
		chunk := min(len(p), MaxTunnelFrameBytes)
		if err := s.mux.writeFrame(frameData, s.id, p[:chunk]); err != nil {
			return written, err
		}
		written += chunk
		p = p[chunk:]
	}
	return written, nil
}

func (s *tunnelStream) Close() error {
	s.mu.Lock()
	if s.localClosed {
		s.mu.Unlock()
		return nil
	}
	s.localClosed = true
	if s.readTimer != nil {
		s.readTimer.Stop()
		s.readTimer = nil
	}
	s.cond.Broadcast()
	s.mu.Unlock()

	s.mux.removeStream(s.id)
	_ = s.mux.writeFrame(frameClose, s.id, nil)
	return nil
}

func (s *tunnelStream) LocalAddr() net.Addr  { return tunnelAddr("local") }
func (s *tunnelStream) RemoteAddr() net.Addr { return tunnelAddr("remote") }

func (s *tunnelStream) SetDeadline(t time.Time) error {
	return s.SetReadDeadline(t)
}

func (s *tunnelStream) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readTimer != nil {
		s.readTimer.Stop()
		s.readTimer = nil
	}
	s.readDeadline = t
	if !t.IsZero() {
		if d := time.Until(t); d <= 0 {
			s.cond.Broadcast()
		} else {
			s.readTimer = time.AfterFunc(d, func() {
				s.mu.Lock()
				s.cond.Broadcast()
				s.mu.Unlock()
			})
		}
	}
	return nil
}

func (s *tunnelStream) SetWriteDeadline(time.Time) error { return nil }

type osTimeoutError struct{}

func (osTimeoutError) Error() string   { return "i/o timeout" }
func (osTimeoutError) Timeout() bool   { return true }
func (osTimeoutError) Temporary() bool { return true }

const tunnelUpgradeWriteTimeout = 10 * time.Second

func writeTunnelSwitchingProtocols(conn net.Conn, rw *bufio.ReadWriter) error {
	_ = conn.SetWriteDeadline(time.Now().Add(tunnelUpgradeWriteTimeout))
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + TunnelProtocol + "\r\n\r\n"); err != nil {
		return err
	}
	return rw.Flush()
}

// AcceptTunnel validates the Upgrade: ortus-sandbox-tunnel/1 header, hijacks
// the HTTP/1.1 connection, replies 101 Switching Protocols, and returns a
// server-side [TunnelMux].
func AcceptTunnel(w http.ResponseWriter, r *http.Request, onClose func()) (*TunnelMux, error) {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), TunnelProtocol) {
		w.Header().Set("Upgrade", TunnelProtocol)
		http.Error(w, "sandbox tunnel requires Upgrade: "+TunnelProtocol, http.StatusUpgradeRequired)
		return nil, errors.New("acp-gateway tunnel: missing Upgrade header")
	}
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	if err := writeTunnelSwitchingProtocols(conn, rw); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return NewTunnelMux(conn, rw.Reader, false, onClose), nil
}

// TunnelRefusedError reports a non-101 HTTP response when dialing a reverse tunnel.
type TunnelRefusedError struct {
	Status int
	Body   string
}

func (e *TunnelRefusedError) Error() string {
	return fmt.Sprintf("acp-gateway tunnel: server answered HTTP %d: %s", e.Status, e.Body)
}

// DialTunnel opens an outbound reverse tunnel to rawURL with
// Upgrade: ortus-sandbox-tunnel/1 and returns a client-side [TunnelMux].
func DialTunnel(ctx context.Context, rawURL string, header http.Header, tlsConfig *tls.Config) (*TunnelMux, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway tunnel: %w", err)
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
		return nil, fmt.Errorf("acp-gateway tunnel: scheme must be http or https")
	}

	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("acp-gateway tunnel: dial: %w", err)
	}
	if u.Scheme == "https" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsConfig != nil {
			cfg = tlsConfig.Clone()
		}
		if cfg.ServerName == "" {
			cfg.ServerName = u.Hostname()
		}
		cfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("acp-gateway tunnel: tls: %w", err)
		}
		nc = tc
	}
	stop := context.AfterFunc(ctx, func() { _ = nc.Close() })
	defer stop()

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
	req.Header.Set("Upgrade", TunnelProtocol)
	if err := req.Write(nc); err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway tunnel: write request: %w", err)
	}
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway tunnel: read response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, &TunnelRefusedError{Status: resp.StatusCode, Body: strings.TrimSpace(string(body))}
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), TunnelProtocol) {
		_ = nc.Close()
		return nil, fmt.Errorf("acp-gateway tunnel: unexpected upgrade %q", resp.Header.Get("Upgrade"))
	}
	if ctx.Err() != nil {
		_ = nc.Close()
		return nil, ctx.Err()
	}
	return NewTunnelMux(nc, br, true, nil), nil
}
