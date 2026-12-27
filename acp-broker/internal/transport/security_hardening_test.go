package transport

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/broker"
	"github.com/ortusnova/agentic-orchestration/pkg/secret"
)

func newMinimalBroker(t *testing.T) *broker.Broker {
	t.Helper()
	drvR, drvW := io.Pipe()
	agentR, agentW := io.Pipe()
	t.Cleanup(func() {
		_ = drvR.Close()
		_ = drvW.Close()
		_ = agentR.Close()
		_ = agentW.Close()
	})
	b := broker.New(broker.Config{
		DriverIn:  drvR,
		DriverOut: io.Discard,
		AgentIn:   agentW,
		AgentOut:  agentR,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = b.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return b
}

func TestReadBoundedLine_RejectsOversizedNewlineFreeStream(t *testing.T) {
	t.Parallel()

	// Normal line within limit succeeds.
	okData := strings.Repeat("x", 100) + "\n"
	line, err := readBoundedLine(bufio.NewReaderSize(strings.NewReader(okData), 32), 256)
	if err != nil {
		t.Fatalf("readBoundedLine(valid) err = %v", err)
	}
	if string(line) != okData {
		t.Fatalf("readBoundedLine(valid) got %d bytes, want %d", len(line), len(okData))
	}

	// Newline-free stream exceeding maxBytes fails closed without unbounded buffering.
	oversized := bytes.Repeat([]byte("a"), 1024)
	if _, err := readBoundedLine(bufio.NewReaderSize(bytes.NewReader(oversized), 32), 256); !errors.Is(err, errUnixLineTooLong) {
		t.Fatalf("readBoundedLine(oversized) err = %v, want errUnixLineTooLong", err)
	}
}

func TestServeUnix_DisconnectsOversizedLine(t *testing.T) {
	t.Parallel()

	b := newMinimalBroker(t)
	clientConn, serverConn := net.Pipe()
	defer func() { _ = clientConn.Close() }()

	done := make(chan struct{})
	go func() {
		serveConn(serverConn, b)
		close(done)
	}()

	// Write > maxUnixCommandBytes without any newline; server must reject and close.
	chunk := bytes.Repeat([]byte("z"), 64<<10)
	writeDone := make(chan error, 1)
	go func() {
		for range (maxUnixCommandBytes / len(chunk)) + 4 {
			if _, err := clientConn.Write(chunk); err != nil {
				writeDone <- err
				return
			}
		}
		writeDone <- nil
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("serveConn did not disconnect client sending oversized newline-free stream")
	}
}

func TestHTTP_TokenMatchesSHA256AndCommandPayload413(t *testing.T) {
	t.Parallel()

	b := newMinimalBroker(t)
	h, err := NewHTTP(b, HTTPConfig{
		Token:  secret.New("super-secret-viewer-token"),
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}

	if !h.tokenMatches("super-secret-viewer-token") {
		t.Fatal("tokenMatches rejected exact token")
	}
	for _, bad := range []string{"", "super", "super-secret-viewer-token-extra", "wrong-length-token"} {
		if h.tokenMatches(bad) {
			t.Fatalf("tokenMatches admitted invalid token %q", bad)
		}
	}

	ts := httptest.NewServer(h.Handler())
	t.Cleanup(ts.Close)

	// Oversized POST /commands payload MUST return HTTP 413 Request Entity Too Large.
	bigBody := `{"op":"prompt","text":"` + strings.Repeat("a", maxCommandBytes+1024) + `"}`
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/commands", strings.NewReader(bigBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer super-secret-viewer-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("POST /commands oversized body status = %d, want 413", resp.StatusCode)
	}
}
