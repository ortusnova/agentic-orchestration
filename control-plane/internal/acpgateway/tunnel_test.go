package acpgateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTunnelMuxConcurrentStreams(t *testing.T) {
	c1, c2 := net.Pipe()
	clientMux := NewTunnelMux(c1, c1, true, nil)
	serverMux := NewTunnelMux(c2, c2, false, nil)
	defer func() {
		_ = clientMux.Close()
		_ = serverMux.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Echo server on the worker (clientMux) side accepting virtual streams.
	go func() {
		for {
			st, err := clientMux.AcceptStream(ctx)
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}(st)
		}
	}()

	if err := serverMux.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			st, err := serverMux.OpenStream(ctx)
			if err != nil {
				errs <- err
				return
			}
			payload := bytes.Repeat([]byte{byte('a' + idx)}, 32*1024)
			if _, err := st.Write(payload); err != nil {
				_ = st.Close()
				errs <- err
				return
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(st, got); err != nil {
				_ = st.Close()
				errs <- err
				return
			}
			_ = st.Close()
			if !bytes.Equal(got, payload) {
				errs <- errors.New("echo mismatch")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestValidateClusterInternalHTTPURL(t *testing.T) {
	valid := []string{
		"http://10.244.1.12:47890/mcp",
		"http://172.16.4.9:47890/mcp",
		"http://192.168.10.20:47890/mcp",
		"http://100.64.2.3:47890/mcp",
		"http://[fd00::12]:47890/mcp",
		"http://job-123.ortus-jobs.svc.cluster.local:47890/mcp",
		"http://sandboxmcp.ortus.svc:47890/mcp",
	}
	for _, u := range valid {
		if _, err := ValidateClusterInternalHTTPURL(u, DefaultClusterInternalSuffixes, false); err != nil {
			t.Errorf("ValidateClusterInternalHTTPURL(%q) failed: %v", u, err)
		}
	}

	invalid := []string{
		"https://10.244.1.12:47890/mcp",
		"http://127.0.0.1:47890/mcp",
		"http://169.254.169.254:80/latest/meta-data",
		"http://8.8.8.8:47890/mcp",
		"http://evil.example.com:47890/mcp",
		"http://user:pass@10.244.1.12:47890/mcp",
		"http://10.244.1.12/mcp",
		"http://10.244.1.12:47890/mcp?token=leak",
		"http://..svc.cluster.local:47890/mcp",
		"http://.svc.cluster.local:47890/mcp",
	}
	for _, u := range invalid {
		if _, err := ValidateClusterInternalHTTPURL(u, DefaultClusterInternalSuffixes, false); err == nil {
			t.Errorf("ValidateClusterInternalHTTPURL(%q) unexpectedly succeeded", u)
		}
	}
}

func TestSandboxRegistrySingleUseAndSweep(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	reg := NewSandboxRegistry(SandboxRegistryConfig{
		Now: func() time.Time { return now },
	})
	key := SandboxKey{DispatchID: "disp-1", JobID: "ONS-9", Attempt: 1}
	if err := reg.RegisterHTTP(key, "http://10.244.0.5:47890/mcp", "single-use-secret-token", time.Minute); err != nil {
		t.Fatalf("RegisterHTTP: %v", err)
	}
	if err := reg.RegisterHTTP(key, "http://10.244.0.5:47890/mcp", "dup", time.Minute); !errors.Is(err, ErrSandboxConflict) {
		t.Fatalf("duplicate register err = %v, want ErrSandboxConflict", err)
	}

	lease, err := reg.Claim(key)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := reg.Claim(key); !errors.Is(err, ErrSandboxAlreadyClaimed) {
		t.Fatalf("second claim err = %v, want ErrSandboxAlreadyClaimed", err)
	}
	hdr, ok := lease.bearerHeader()
	if !ok || hdr != "Bearer single-use-secret-token" {
		t.Fatalf("bearerHeader = %q, %v", hdr, ok)
	}

	lease.Release()
	if _, ok := lease.bearerHeader(); ok {
		t.Fatal("expected bearerHeader to be purged immediately after Release")
	}
	if _, err := reg.Claim(key); !errors.Is(err, ErrSandboxNotFound) {
		t.Fatalf("claim after release err = %v, want ErrSandboxNotFound", err)
	}

	// Verify TTL sweep purges expired registrations.
	key2 := SandboxKey{DispatchID: "disp-2", JobID: "ONS-10", Attempt: 1}
	if err := reg.RegisterHTTP(key2, "http://10.244.0.6:47890/mcp", "expiring-token", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	reg.Sweep(now)
	if reg.Stats().Registered != 0 {
		t.Fatalf("expected sweep to purge expired entry, stats = %+v", reg.Stats())
	}

	// Verify releasing an old lease never deletes a newer re-registered entry for the same key.
	key3 := SandboxKey{DispatchID: "disp-3", JobID: "ONS-11", Attempt: 1}
	if err := reg.RegisterHTTP(key3, "http://10.244.0.7:47890/mcp", "tok-old", time.Minute); err != nil {
		t.Fatal(err)
	}
	oldLease, err := reg.Claim(key3)
	if err != nil {
		t.Fatal(err)
	}
	if !reg.Delete(key3) {
		t.Fatal("Delete(key3) returned false")
	}
	if err := reg.RegisterHTTP(key3, "http://10.244.0.8:47890/mcp", "tok-new", time.Minute); err != nil {
		t.Fatal(err)
	}
	oldLease.Release()
	if !reg.HasActive(key3) {
		t.Fatal("oldLease.Release() clobbered newly registered entry for key3")
	}
	newLease, err := reg.Claim(key3)
	if err != nil {
		t.Fatalf("Claim(key3) after oldLease.Release(): %v", err)
	}
	if hdr, ok := newLease.bearerHeader(); !ok || hdr != "Bearer tok-new" {
		t.Fatalf("newLease.bearerHeader() = %q, %v", hdr, ok)
	}
	newLease.Release()
}

func TestSandboxRelayRefusesHTTPRedirects(t *testing.T) {
	redirected := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	evilMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/secret", http.StatusFound)
	}))
	defer evilMCP.Close()

	reg := NewSandboxRegistry(SandboxRegistryConfig{AllowLoopbackURL: true})
	key := SandboxKey{DispatchID: "disp-redir", JobID: "ONS-12", Attempt: 1}
	if err := reg.RegisterHTTP(key, evilMCP.URL+"/mcp", "redir-tok", time.Minute); err != nil {
		t.Fatal(err)
	}
	lease, err := reg.Claim(key)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	relay, err := startSandboxRelay(context.Background(), lease, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()

	client := &http.Client{CheckRedirect: refuseRedirect}
	resp, err := client.Post(relay.URL(), "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("relay status = %d, want 302 (unfollowed)", resp.StatusCode)
	}
	if redirected {
		t.Fatal("sandboxRelay followed HTTP redirect to another endpoint")
	}
}
