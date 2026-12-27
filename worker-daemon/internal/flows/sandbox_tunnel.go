package flows

import (
	"bufio"
	"bytes"
	"cmp"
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

const (
	// TunnelProtocol is the HTTP/1.1 Upgrade token for outbound worker
	// sandboxmcp reverse tunnels through Pomerium mTLS.
	TunnelProtocol = protocol.SandboxTunnelProtocol

	// MaxTunnelFrameBytes bounds a single multiplexed tunnel frame payload.
	MaxTunnelFrameBytes = 1 << 20

	// maxStreamBufferBytes caps unread bytes buffered per virtual stream so a
	// misbehaving peer cannot exhaust worker memory.
	maxStreamBufferBytes = 16 << 20

	tunnelHeaderBytes = 9
)

// Multiplexed tunnel frame types matching control-plane acp-gateway.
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
	ErrTunnelClosed = errors.New("flows: sandbox tunnel closed")
	// ErrTunnelBufferExceeded is returned when a virtual stream's unread buffer
	// exceeds maxStreamBufferBytes.
	ErrTunnelBufferExceeded = errors.New("flows: sandbox tunnel stream buffer exceeded")
)

// TunnelRefusedError reports a non-101 HTTP response when dialing an outbound
// sandbox reverse tunnel.
type TunnelRefusedError struct {
	Status int
	Body   string
}

func (e *TunnelRefusedError) Error() string {
	return fmt.Sprintf("flows: sandbox tunnel: HTTP %d: %s", e.Status, e.Body)
}

type ctrlFrame struct {
	typ      byte
	streamID uint32
	payload  []byte
}

// TunnelMux multiplexes independent bidirectional virtual net.Conn streams
// over a single upgraded HTTP/1.1 connection using binary framing wire-compatible
// with control-plane acp-gateway.
type TunnelMux struct {
	conn    net.Conn
	r       io.Reader
	onClose func()

	nextID  atomic.Uint32
	writeMu sync.Mutex

	mu       sync.Mutex
	streams  map[uint32]*tunnelStream
	acceptCh chan *tunnelStream
	ctrlCh   chan ctrlFrame
	closed   bool
	closeErr error

	closeOnce sync.Once
	done      chan struct{}
}

// NewTunnelMux starts multiplexing over conn/r. isClient selects odd stream IDs
// (worker side) vs even stream IDs (gateway side) so IDs never collide.
func NewTunnelMux(conn net.Conn, r io.Reader, isClient bool, onClose func()) *TunnelMux {
	if r == nil {
		r = conn
	}
	m := &TunnelMux{
		conn:     conn,
		r:        r,
		onClose:  onClose,
		streams:  make(map[uint32]*tunnelStream),
		acceptCh: make(chan *tunnelStream, 64),
		ctrlCh:   make(chan ctrlFrame, 64),
		done:     make(chan struct{}),
	}
	if isClient {
		m.nextID.Store(1)
	} else {
		m.nextID.Store(2)
	}
	go m.ctrlLoop()
	go m.readLoop()
	return m
}

func (m *TunnelMux) ctrlLoop() {
	for {
		select {
		case f := <-m.ctrlCh:
			_ = m.writeFrame(f.typ, f.streamID, f.payload)
		case <-m.done:
			return
		}
	}
}

func (m *TunnelMux) enqueueCtrl(typ byte, streamID uint32, payload []byte) {
	select {
	case m.ctrlCh <- ctrlFrame{typ: typ, streamID: streamID, payload: payload}:
	case <-m.done:
	default:
	}
}

// Done returns a channel closed once the tunnel connection has terminated.
func (m *TunnelMux) Done() <-chan struct{} { return m.done }

// Listener adapts the reverse tunnel's peer-opened virtual streams into a
// net.Listener so http.Server can serve sandboxmcp directly over the outbound
// mTLS connection without binding any inbound host port.
func (m *TunnelMux) Listener() net.Listener {
	return &muxListener{mux: m}
}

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
		return fmt.Errorf("flows: sandbox tunnel frame payload %d exceeds %d", len(payload), MaxTunnelFrameBytes)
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
			m.shutdown(errors.New("flows: sandbox tunnel frame exceeds limit"))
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
				m.enqueueCtrl(frameReset, streamID, nil)
				continue
			}
			m.streams[streamID] = st
			select {
			case m.acceptCh <- st:
				m.mu.Unlock()
			default:
				delete(m.streams, streamID)
				m.mu.Unlock()
				m.enqueueCtrl(frameReset, streamID, nil)
			}

		case frameData:
			m.mu.Lock()
			st := m.streams[streamID]
			m.mu.Unlock()
			if st != nil {
				if !st.pushData(payload) {
					m.removeStream(streamID)
					m.enqueueCtrl(frameReset, streamID, nil)
				}
			} else {
				m.enqueueCtrl(frameReset, streamID, nil)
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
			m.enqueueCtrl(framePong, 0, payload)

		case framePong:
			// Keepalive acknowledged.

		default:
			m.shutdown(fmt.Errorf("flows: sandbox tunnel unknown frame type %d", typ))
			return
		}
	}
}

type muxListener struct {
	mux *TunnelMux
}

func (l *muxListener) Accept() (net.Conn, error) {
	st, err := l.mux.AcceptStream(context.Background())
	if err != nil {
		return nil, net.ErrClosed
	}
	return st, nil
}

func (l *muxListener) Close() error {
	return l.mux.Close()
}

func (l *muxListener) Addr() net.Addr {
	return tunnelAddr(TunnelProtocol)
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
	if s.readTimer != nil {
		s.readTimer.Stop()
		s.readTimer = nil
	}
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
			return 0, tunnelTimeoutError{}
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
	select {
	case <-s.mux.done:
	default:
		_ = s.mux.writeFrame(frameClose, s.id, nil)
	}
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

type tunnelTimeoutError struct{}

func (tunnelTimeoutError) Error() string   { return "i/o timeout" }
func (tunnelTimeoutError) Timeout() bool   { return true }
func (tunnelTimeoutError) Temporary() bool { return true }

// AcceptSandboxTunnel validates Upgrade: ortus-sandbox-tunnel/1, hijacks the
// HTTP/1.1 connection, replies 101 Switching Protocols, and returns a
// server-side [TunnelMux].
func AcceptSandboxTunnel(w http.ResponseWriter, r *http.Request, onClose func()) (*TunnelMux, error) {
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), TunnelProtocol) {
		w.Header().Set("Upgrade", TunnelProtocol)
		http.Error(w, "sandbox tunnel requires Upgrade: "+TunnelProtocol, http.StatusUpgradeRequired)
		return nil, errors.New("flows: sandbox tunnel: missing Upgrade header")
	}
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + TunnelProtocol + "\r\n\r\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return NewTunnelMux(conn, rw.Reader, false, onClose), nil
}

// DialSandboxTunnel opens an outbound reverse tunnel to rawURL with
// Upgrade: ortus-sandbox-tunnel/1 (forcing HTTP/1.1 ALPN over TLS/mTLS) and
// returns a client-side [TunnelMux].
func DialSandboxTunnel(ctx context.Context, rawURL string, header http.Header, tlsConfig *tls.Config) (*TunnelMux, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("flows: sandbox tunnel: %w", err)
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
		return nil, fmt.Errorf("flows: sandbox tunnel: scheme %q must be http or https", u.Scheme)
	}

	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("flows: sandbox tunnel: dial: %w", err)
	}
	if u.Scheme == "https" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsConfig != nil {
			cfg = tlsConfig.Clone()
		}
		if cfg.ServerName == "" {
			cfg.ServerName = u.Hostname()
		}
		// HTTP/1.1 Upgrade cannot negotiate h2 through Pomerium/Envoy.
		cfg.NextProtos = []string{"http/1.1"}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, fmt.Errorf("flows: sandbox tunnel: tls: %w", err)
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
		return nil, fmt.Errorf("flows: sandbox tunnel: write request: %w", err)
	}
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("flows: sandbox tunnel: read response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, &TunnelRefusedError{Status: resp.StatusCode, Body: strings.TrimSpace(string(body))}
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), TunnelProtocol) {
		_ = resp.Body.Close()
		_ = nc.Close()
		return nil, fmt.Errorf("flows: sandbox tunnel: server switched to %q, want %s", resp.Header.Get("Upgrade"), TunnelProtocol)
	}
	if !stop() {
		_ = nc.Close()
		return nil, cmp.Or(ctx.Err(), context.Canceled)
	}
	return NewTunnelMux(nc, br, true, nil), nil
}

// SandboxTunnelDialOptions configures [Job.DialSandboxTunnel].
type SandboxTunnelDialOptions struct {
	// Flow optionally selects which offer flow carries the tunnel URL and
	// bearer token; empty selects sandbox, sandbox-tunnel, or acp.
	Flow string
	// TunnelURL optionally overrides the gateway base or tunnel URL (used
	// when --acp-gateway-url is passed by a workflow).
	TunnelURL string
	// AllowEgressFallback admits the job's egress flow token (and derived
	// /acp-tunnel URL on Pomerium when TunnelURL and SandboxFlow are empty)
	// when a workflow omits an explicit sandbox flow.
	AllowEgressFallback bool
	// DispatchID binds the reverse tunnel to one control-plane dispatch.
	DispatchID string
	// SandboxToken is the freshly generated 256-bit single-use bearer token
	// sent strictly via header (never in the URL query string).
	SandboxToken secret.Secret
	// IdentityHeader and WorkerID optionally set the worker identity header
	// (Pomerium overwrites this header from the mTLS client certificate in prod).
	IdentityHeader string
	WorkerID       string
}

// DialSandboxTunnel opens the job's outbound Pomerium mTLS reverse tunnel
// (Upgrade: ortus-sandbox-tunnel/1) authenticated with the job's flow token,
// X-AO-Dispatch-ID, X-Ortus-Dispatch-ID, and X-Ortus-Sandbox-Token.
func (j *Job) DialSandboxTunnel(ctx context.Context, opts SandboxTunnelDialOptions) (*TunnelMux, error) {
	if strings.TrimSpace(opts.DispatchID) == "" {
		return nil, errors.New("flows: sandbox tunnel: dispatch_id is required")
	}
	if strings.TrimSpace(opts.SandboxToken.Expose()) == "" {
		return nil, errors.New("flows: sandbox tunnel: sandbox_token is required")
	}
	baseURL, token, err := j.resolveTunnelTarget(opts.Flow, opts.TunnelURL, opts.AllowEgressFallback)
	if err != nil {
		return nil, err
	}
	target := SandboxTunnelURL(baseURL, opts.DispatchID, j.ID, j.Attempt)
	h := http.Header{}
	if token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	h.Set(protocol.ProtocolHeader, strconv.Itoa(protocol.Version))
	h.Set(protocol.DispatchIDHeader, opts.DispatchID)
	h.Set(protocol.OrtusDispatchIDHeader, opts.DispatchID)
	h.Set(protocol.OrtusJobIDHeader, j.ID)
	h.Set(protocol.OrtusAttemptHeader, strconv.Itoa(j.Attempt))
	h.Set(protocol.OrtusSandboxTokenHeader, opts.SandboxToken.Expose())
	if opts.WorkerID != "" {
		idHdr := cmp.Or(strings.TrimSpace(opts.IdentityHeader), protocol.DefaultIdentityHeader)
		h.Set(idHdr, opts.WorkerID)
	}
	return DialSandboxTunnel(ctx, target, h, j.TLS)
}

// SandboxHTTPRegisterOptions configures [Job.RegisterSandboxHTTP] for
// cluster-internal Talos gVisor sandboxmcp registration.
type SandboxHTTPRegisterOptions struct {
	Flow                string
	RegisterURL         string
	AllowEgressFallback bool
	DispatchID          string
	EndpointURL         string
	SandboxToken        secret.Secret
	TTLSeconds          int64
	IdentityHeader      string
	WorkerID            string
}

// SandboxHTTPDeregisterOptions configures [Job.DeregisterSandboxHTTP].
type SandboxHTTPDeregisterOptions struct {
	Flow                string
	RegisterURL         string
	AllowEgressFallback bool
	DispatchID          string
	IdentityHeader      string
	WorkerID            string
}

type sandboxRegisterPayload struct {
	DispatchID   string `json:"dispatch_id"`
	JobID        string `json:"job_id"`
	Attempt      uint64 `json:"attempt"`
	EndpointURL  string `json:"endpoint_url"`
	SandboxToken string `json:"sandbox_token"`
	TTLSeconds   int64  `json:"ttl_seconds,omitempty"`
}

// RegisterSandboxHTTP registers a cluster-internal gVisor sandboxmcp HTTP
// endpoint with acp-gateway via POST /v1/sandbox/register.
func (j *Job) RegisterSandboxHTTP(ctx context.Context, opts SandboxHTTPRegisterOptions) error {
	if strings.TrimSpace(opts.DispatchID) == "" {
		return errors.New("flows: sandbox register: dispatch_id is required")
	}
	if strings.TrimSpace(opts.EndpointURL) == "" {
		return errors.New("flows: sandbox register: endpoint_url is required")
	}
	if strings.TrimSpace(opts.SandboxToken.Expose()) == "" {
		return errors.New("flows: sandbox register: sandbox_token is required")
	}
	if j.Attempt <= 0 {
		return fmt.Errorf("flows: sandbox register: invalid attempt %d", j.Attempt)
	}
	flowName, targetURL, token, err := j.resolveRegisterTarget(opts.Flow, opts.RegisterURL, opts.AllowEgressFallback)
	if err != nil {
		return err
	}
	body, err := json.Marshal(sandboxRegisterPayload{
		DispatchID:   opts.DispatchID,
		JobID:        j.ID,
		Attempt:      uint64(j.Attempt), // #nosec G115 -- validated positive above
		EndpointURL:  opts.EndpointURL,
		SandboxToken: opts.SandboxToken.Expose(),
		TTLSeconds:   opts.TTLSeconds,
	})
	if err != nil {
		return err
	}
	defer clear(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.ProtocolHeader, strconv.Itoa(protocol.Version))
	req.Header.Set(protocol.DispatchIDHeader, opts.DispatchID)
	req.Header.Set(protocol.OrtusDispatchIDHeader, opts.DispatchID)
	req.Header.Set(protocol.OrtusJobIDHeader, j.ID)
	req.Header.Set(protocol.OrtusAttemptHeader, strconv.Itoa(j.Attempt))
	if opts.WorkerID != "" {
		idHdr := cmp.Or(strings.TrimSpace(opts.IdentityHeader), protocol.DefaultIdentityHeader)
		req.Header.Set(idHdr, opts.WorkerID)
	}

	resp, err := j.httpClient().Do(req) // #nosec G704 -- validated cluster-internal or offer flow URL
	if err != nil {
		return fmt.Errorf("flows: %s %s: %w", flowName, protocol.SandboxRegisterPath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		return statusError(flowName, protocol.SandboxRegisterPath, resp)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	return nil
}

// DeregisterSandboxHTTP removes a cluster-internal gVisor sandboxmcp
// registration via DELETE /v1/sandbox/register. Both 2xx and 404 Not Found are
// treated as clean teardown.
func (j *Job) DeregisterSandboxHTTP(ctx context.Context, opts SandboxHTTPDeregisterOptions) error {
	if strings.TrimSpace(opts.DispatchID) == "" {
		return errors.New("flows: sandbox deregister: dispatch_id is required")
	}
	flowName, baseURL, token, err := j.resolveRegisterTarget(opts.Flow, opts.RegisterURL, opts.AllowEgressFallback)
	if err != nil {
		return err
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("dispatch_id", opts.DispatchID)
	q.Set("job_id", j.ID)
	q.Set("attempt", strconv.Itoa(j.Attempt))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u.String(), nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set(protocol.ProtocolHeader, strconv.Itoa(protocol.Version))
	req.Header.Set(protocol.DispatchIDHeader, opts.DispatchID)
	req.Header.Set(protocol.OrtusDispatchIDHeader, opts.DispatchID)
	req.Header.Set(protocol.OrtusJobIDHeader, j.ID)
	req.Header.Set(protocol.OrtusAttemptHeader, strconv.Itoa(j.Attempt))
	if opts.WorkerID != "" {
		idHdr := cmp.Or(strings.TrimSpace(opts.IdentityHeader), protocol.DefaultIdentityHeader)
		req.Header.Set(idHdr, opts.WorkerID)
	}

	resp, err := j.httpClient().Do(req) // #nosec G704 -- validated cluster-internal or offer flow URL
	if err != nil {
		return fmt.Errorf("flows: %s %s: %w", flowName, protocol.SandboxRegisterPath, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 == 2 || resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil
	}
	return statusError(flowName, protocol.SandboxRegisterPath, resp)
}

func (j *Job) httpClient() *http.Client {
	if j.HTTP != nil {
		return j.HTTP
	}
	return defaultFlowsHTTPClient
}

var (
	defaultFlowsTransport = &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	defaultFlowsHTTPClient = &http.Client{Transport: defaultFlowsTransport}
)

func (j *Job) resolveTunnelTarget(preferredFlow, explicitURL string, allowEgressFallback bool) (*url.URL, string, error) {
	_, access, hasFlow := j.SandboxFlow(preferredFlow)
	token := ""
	if hasFlow && !access.Token.IsEmpty() {
		token = access.Token.Expose()
	}
	if !hasFlow && preferredFlow == "" && allowEgressFallback {
		if egress, ok := j.Flows[protocol.FlowEgress]; ok {
			if !egress.Token.IsEmpty() {
				token = egress.Token.Expose()
			}
			if strings.TrimSpace(explicitURL) == "" && egress.URL != nil {
				return deriveTunnelURLFromEgress(egress.URL), token, nil
			}
		}
	}
	if raw := strings.TrimSpace(explicitURL); raw != "" {
		u, err := parseFlowURL("sandbox_tunnel", raw)
		if err != nil {
			return nil, "", err
		}
		return u, token, nil
	}
	if !hasFlow || access.URL == nil {
		return nil, "", errors.New("flows: sandbox tunnel: offer has no sandbox tunnel flow")
	}
	return access.URL, token, nil
}

func deriveTunnelURLFromEgress(egressURL *url.URL) *url.URL {
	u := *httpScheme(egressURL)
	p := strings.TrimRight(u.Path, "/")
	switch {
	case p == "" || p == "/egress":
		p = "/acp-tunnel"
	case strings.HasSuffix(p, "/acp-tunnel") || strings.HasSuffix(p, protocol.SandboxTunnelPath):
	default:
		p += "/acp-tunnel"
	}
	u.Path = p
	u.RawPath = ""
	u.RawQuery = ""
	return &u
}

func (j *Job) resolveRegisterTarget(preferredFlow, registerURL string, allowEgressFallback bool) (string, string, string, error) {
	flowName, access, hasFlow := j.SandboxFlow(preferredFlow)
	token := ""
	if hasFlow && !access.Token.IsEmpty() {
		token = access.Token.Expose()
	} else if !hasFlow && preferredFlow == "" && allowEgressFallback {
		if egress, ok := j.Flows[protocol.FlowEgress]; ok && !egress.Token.IsEmpty() {
			token = egress.Token.Expose()
			flowName = protocol.FlowEgress
		}
	}
	if raw := strings.TrimSpace(registerURL); raw != "" {
		u, err := parseFlowURL("sandbox_register", raw)
		if err != nil {
			return "", "", "", err
		}
		return cmp.Or(flowName, protocol.FlowSandbox), SandboxRegisterURL(u), token, nil
	}
	if !hasFlow || access.URL == nil {
		return "", "", "", errors.New("flows: sandbox register: offer has no sandbox flow or register_url")
	}
	return flowName, SandboxRegisterURL(access.URL), token, nil
}

// SandboxTunnelURL builds the outbound /v1/sandbox/tunnel URL with dispatch,
// job, and attempt query parameters and never includes sandbox_token.
func SandboxTunnelURL(base *url.URL, dispatchID, jobID string, attempt int) string {
	u := *httpScheme(base)
	p := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(p, protocol.SandboxTunnelPath) {
		p += protocol.SandboxTunnelPath
	}
	u.Path = p
	u.RawPath = ""
	q := u.Query()
	q.Set("dispatch_id", dispatchID)
	q.Set("job_id", jobID)
	q.Set("attempt", strconv.Itoa(attempt))
	q.Del("sandbox_token")
	u.RawQuery = q.Encode()
	return u.String()
}

// SandboxRegisterURL builds the cluster-internal /v1/sandbox/register URL from
// a gateway base or tunnel URL.
func SandboxRegisterURL(base *url.URL) string {
	u := *httpScheme(base)
	p := strings.TrimRight(u.Path, "/")
	p = strings.TrimSuffix(p, protocol.SandboxTunnelPath)
	if !strings.HasSuffix(p, protocol.SandboxRegisterPath) {
		p += protocol.SandboxRegisterPath
	}
	u.Path = p
	u.RawPath = ""
	u.RawQuery = ""
	return u.String()
}
