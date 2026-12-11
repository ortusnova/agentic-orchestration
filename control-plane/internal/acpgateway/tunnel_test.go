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

func TestSandboxRegistryReserveActivateClaimAndAbort(t *testing.T) {
	reg := NewSandboxRegistry(SandboxRegistryConfig{})
	key := SandboxKey{DispatchID: "disp-pend", JobID: "ONS-13", Attempt: 1}

	pending, err := reg.ReserveTunnel(key, "worker-1", "tok-pend-1", time.Minute)
	if err != nil {
		t.Fatalf("ReserveTunnel: %v", err)
	}
	if !reg.HasActive(key) {
		t.Fatal("expected reserved tunnel key to report HasActive=true")
	}
	// Concurrent conflicting reserve or HTTP register must fail with ErrSandboxConflict.
	if _, err := reg.ReserveTunnel(key, "worker-2", "tok-dup", time.Minute); !errors.Is(err, ErrSandboxConflict) {
		t.Fatalf("duplicate ReserveTunnel err = %v, want ErrSandboxConflict", err)
	}
	if err := reg.RegisterHTTP(key, "http://10.244.0.9:47890/mcp", "tok-dup", time.Minute); !errors.Is(err, ErrSandboxConflict) {
		t.Fatalf("conflicting RegisterHTTP err = %v, want ErrSandboxConflict", err)
	}
	// DeleteIfMux(key, nil) must never purge a pending entry.
	reg.DeleteIfMux(key, nil)
	if !reg.HasActive(key) {
		t.Fatal("DeleteIfMux(key, nil) removed pending reservation")
	}

	// ClaimContext while pending must wait until Activate (not return ErrSandboxNotFound),
	// and respect ctx cancellation if not yet activated.
	timeoutCtx, cancelTimeout := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelTimeout()
	if _, err := reg.ClaimContext(timeoutCtx, key); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ClaimContext timeout err = %v, want DeadlineExceeded", err)
	}

	type claimRes struct {
		lease *SandboxLease
		err   error
	}
	claimCh := make(chan claimRes, 1)
	go func() {
		l, cerr := reg.ClaimContext(context.Background(), key)
		claimCh <- claimRes{lease: l, err: cerr}
	}()

	// Give the goroutine a moment to enter wait on ready, then activate with a mux.
	c1, c2 := net.Pipe()
	defer func() {
		_ = c1.Close()
		_ = c2.Close()
	}()
	mux := newTunnelMux(c1, c1, false, func() { reg.DeleteIfMux(key, nil) })
	if err := pending.Activate(mux); err != nil {
		t.Fatalf("Activate: %v", err)
	}
	res := <-claimCh
	if res.err != nil {
		t.Fatalf("ClaimContext after Activate: %v", res.err)
	}
	if res.lease.entry.mux != mux {
		t.Fatalf("lease mux = %p, want %p", res.lease.entry.mux, mux)
	}
	if _, err := reg.ClaimContext(context.Background(), key); !errors.Is(err, ErrSandboxAlreadyClaimed) {
		t.Fatalf("second ClaimContext err = %v, want ErrSandboxAlreadyClaimed", err)
	}
	res.lease.Release()

	// Abort wakes any waiting ClaimContext with ErrSandboxNotFound.
	keyAbort := SandboxKey{DispatchID: "disp-abort", JobID: "ONS-14", Attempt: 1}
	pAbort, err := reg.ReserveTunnel(keyAbort, "worker-1", "tok-abort", time.Minute)
	if err != nil {
		t.Fatalf("ReserveTunnel(abort): %v", err)
	}
	abortCh := make(chan error, 1)
	go func() {
		_, cerr := reg.ClaimContext(context.Background(), keyAbort)
		abortCh <- cerr
	}()
	pAbort.Abort()
	if err := <-abortCh; !errors.Is(err, ErrSandboxNotFound) {
		t.Fatalf("ClaimContext after Abort err = %v, want ErrSandboxNotFound", err)
	}
	if reg.HasActive(keyAbort) {
		t.Fatal("aborted tunnel still active")
	}

	// Activate after Delete returns ErrTunnelClosed without starting mux.
	keyDel := SandboxKey{DispatchID: "disp-del", JobID: "ONS-15", Attempt: 1}
	pDel, err := reg.ReserveTunnel(keyDel, "worker-1", "tok-del", time.Minute)
	if err != nil {
		t.Fatalf("ReserveTunnel(del): %v", err)
	}
	if !reg.Delete(keyDel) {
		t.Fatal("Delete(keyDel) returned false")
	}
	d1, d2 := net.Pipe()
	defer func() {
		_ = d1.Close()
		_ = d2.Close()
	}()
	unstartedMux := newTunnelMux(d1, d1, false, nil)
	if err := pDel.Activate(unstartedMux); !errors.Is(err, ErrTunnelClosed) {
		t.Fatalf("Activate after Delete err = %v, want ErrTunnelClosed", err)
	}
}
