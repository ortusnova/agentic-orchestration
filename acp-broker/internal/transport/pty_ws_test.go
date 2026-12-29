//go:build linux

package transport_test

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transport"
)

type testPTYWSClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialTestPTYWS(t *testing.T, rawURL, bearerToken string) *testPTYWSClient {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	var keyRaw [16]byte
	if _, err := rand.Read(keyRaw[:]); err != nil {
		t.Fatal(err)
	}
	secKey := base64.StdEncoding.EncodeToString(keyRaw[:])

	var req strings.Builder
	fmt.Fprintf(&req, "GET %s HTTP/1.1\r\n", u.RequestURI())
	fmt.Fprintf(&req, "Host: %s\r\n", u.Host)
	req.WriteString("Upgrade: websocket\r\n")
	req.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&req, "Sec-WebSocket-Key: %s\r\n", secKey)
	req.WriteString("Sec-WebSocket-Version: 13\r\n")
	if bearerToken != "" {
		fmt.Fprintf(&req, "Authorization: Bearer %s\r\n", bearerToken)
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		t.Fatal(err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("PTY WS handshake status = %d, want 101", resp.StatusCode)
	}
	return &testPTYWSClient{conn: conn, br: br}
}

func (c *testPTYWSClient) writeMasked(t *testing.T, opcode byte, payload []byte) {
	t.Helper()
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		t.Fatal(err)
	}
	hdr := []byte{0x80 | opcode}
	switch {
	case len(payload) < 126:
		hdr = append(hdr, 0x80|byte(len(payload)))
	default:
		hdr = append(hdr, 0x80|126, 0, 0)
		binary.BigEndian.PutUint16(hdr[len(hdr)-2:], uint16(len(payload)))
	}
	hdr = append(hdr, mask[:]...)
	masked := make([]byte, len(payload))
	for i, b := range payload {
		masked[i] = b ^ mask[i&3]
	}
	if _, err := c.conn.Write(hdr); err != nil {
		t.Fatal(err)
	}
	if len(masked) > 0 {
		if _, err := c.conn.Write(masked); err != nil {
			t.Fatal(err)
		}
	}
}

func (c *testPTYWSClient) readFrame() (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return 0, nil, err
	}
	op := hdr[0] & 0x0F
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return 0, nil, err
		}
	}
	return op, payload, nil
}

func TestHTTP_PTYRequiresAuth(t *testing.T) {
	t.Parallel()

	s := runSession(t, broker.Config{}, true)
	ts := httpServer(t, s.b, transport.HTTPConfig{Workdir: t.TempDir()})
	resp := request(t, http.MethodGet, ts.URL+"/pty", nil, "")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /pty without auth status = %d, want 401", resp.StatusCode)
	}
}

func TestHTTP_PTYRunsCommandResizeEnvAndExitCode(t *testing.T) {
	t.Setenv("AO_SESSION_TOKEN", "supervisor-secret-should-strip")
	t.Setenv("AO_CONTROL_TOKEN", "control-secret-should-strip")
	t.Setenv("AO_EGRESS_URL", "http://ao-egress.local:8443")
	t.Setenv("AO_EGRESS_TOKEN", "scoped-egress-tok")

	workdir := t.TempDir()
	s := runSession(t, broker.Config{}, true)
	ts := httpServer(t, s.b, transport.HTTPConfig{Workdir: workdir})

	q := url.Values{}
	q.Set("cmd", "/bin/sh")
	q.Add("arg", "-c")
	q.Add("arg", `read line; echo "GOT:$line"; echo "WD:$(pwd)"; echo "ENV:$AO_SESSION_TOKEN|$AO_CONTROL_TOKEN|$OPENAI_BASE_URL|$OPENAI_API_KEY"; exit 4`)
	q.Set("cols", "100")
	q.Set("rows", "30")

	ws := dialTestPTYWS(t, ts.URL+"/pty?"+q.Encode(), viewerToken)

	// Send resize control frame, then binary stdin line.
	ws.writeMasked(t, 0x1, []byte(`{"type":"resize","cols":111,"rows":37}`))
	ws.writeMasked(t, 0x2, []byte("hello-pty\n"))

	_ = ws.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var out strings.Builder
	exitCode := -1
	for {
		op, payload, err := ws.readFrame()
		if err != nil {
			break
		}
		if op == 0x2 {
			out.Write(payload)
		}
		if op == 0x1 {
			var ctrl map[string]any
			if json.Unmarshal(payload, &ctrl) == nil && ctrl["type"] == "exit" {
				if code, ok := ctrl["code"].(float64); ok {
					exitCode = int(code)
				}
			}
		}
		if op == 0x8 {
			break
		}
	}

	got := out.String()
	if !strings.Contains(got, "GOT:hello-pty") {
		t.Fatalf("PTY output missing stdin echo: %q", got)
	}
	if !strings.Contains(got, "WD:"+workdir) {
		t.Fatalf("PTY output missing workdir %q: %q", workdir, got)
	}
	if !strings.Contains(got, "ENV:||http://ao-egress.local:8443/v1/llm|scoped-egress-tok") {
		t.Fatalf("PTY env did not strip supervisor tokens or wire egress: %q", got)
	}
	if strings.Contains(got, "supervisor-secret") || strings.Contains(got, "control-secret") {
		t.Fatalf("PTY leaked stripped supervisor token: %q", got)
	}
	if exitCode != 4 {
		t.Fatalf("PTY exit code = %d, want 4 (output=%q)", exitCode, got)
	}
}
