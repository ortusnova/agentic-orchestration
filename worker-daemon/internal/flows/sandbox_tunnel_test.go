package flows_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

func newTestMTLSPKI(t *testing.T, workerDNS string) (serverTLS, clientTLS *tls.Config) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(serial int64, tmpl *x509.Certificate) tls.Certificate {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl.SerialNumber = big.NewInt(serial)
		tmpl.NotBefore = time.Now().Add(-time.Hour)
		tmpl.NotAfter = time.Now().Add(time.Hour)
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
	}
	srvCert := issue(2, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	cliCert := issue(3, &x509.Certificate{
		Subject:     pkix.Name{CommonName: workerDNS},
		DNSNames:    []string{workerDNS},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	serverTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	}
	clientTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cliCert},
		RootCAs:      pool,
	}
	return serverTLS, clientTLS
}

func TestSandboxTunnelMuxConcurrentStreamsAndLargePayload(t *testing.T) {
	c1, c2 := net.Pipe()
	clientMux := flows.NewTunnelMux(c1, c1, true, nil)
	serverMux := flows.NewTunnelMux(c2, c2, false, nil)
	defer func() {
		_ = clientMux.Close()
		_ = serverMux.Close()
	}()

	// Serve HTTP over clientMux.Listener() (zero TCP ports) while serverMux
	// opens multiple concurrent streams, mimicking acp-gateway -> worker.
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("X-Echo-Path", r.URL.Path)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		_ = srv.Serve(clientMux.Listener())
	}()
	defer func() {
		_ = srv.Close()
		<-srvDone
	}()

	if err := clientMux.Ping(); err != nil {
		t.Fatalf("client Ping: %v", err)
	}
	if err := serverMux.Ping(); err != nil {
		t.Fatalf("server Ping: %v", err)
	}

	cli := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return serverMux.OpenStream(ctx)
			},
		},
	}

	// Send concurrent streams including a payload > MaxTunnelFrameBytes (1.5 MiB).
	large := bytes.Repeat([]byte("A"), flows.MaxTunnelFrameBytes+512*1024)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Go(func() {
			payload := fmt.Appendf(nil, "stream-%d-body", i)
			if i == 0 {
				payload = large
			}
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, fmt.Sprintf("http://sandboxmcp.tunnel/mcp/%d", i), bytes.NewReader(payload))
			if err != nil {
				errs <- err
				return
			}
			resp, err := cli.Do(req)
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			got, err := io.ReadAll(resp.Body)
			if err != nil {
				errs <- err
				return
			}
			if resp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
				errs <- fmt.Errorf("stream %d: status=%d len=%d want=%d", i, resp.StatusCode, len(got), len(payload))
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestDialSandboxTunnelMTLSAndHeaders(t *testing.T) {
	srvTLS, cliTLS := newTestMTLSPKI(t, "worker-p1")

	var mu sync.Mutex
	var gotCertDNS, gotAuth, gotSortieDisp, gotOrtusDisp, gotJob, gotAttempt, gotSandboxTok, gotQuery string
	var gotQueryHasToken bool
	serverMuxCh := make(chan *flows.TunnelMux, 1)

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.SandboxTunnelPath {
			http.NotFound(w, r)
			return
		}
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("X-Force-Status") == "410" {
			http.Error(w, "job gone", http.StatusGone)
			return
		}
		mu.Lock()
		gotCertDNS = r.TLS.PeerCertificates[0].DNSNames[0]
		gotAuth = r.Header.Get("Authorization")
		gotSortieDisp = r.Header.Get(protocol.DispatchIDHeader)
		gotOrtusDisp = r.Header.Get(protocol.OrtusDispatchIDHeader)
		gotJob = r.Header.Get(protocol.OrtusJobIDHeader)
		gotAttempt = r.Header.Get(protocol.OrtusAttemptHeader)
		gotSandboxTok = r.Header.Get(protocol.OrtusSandboxTokenHeader)
		gotQuery = r.URL.RawQuery
		gotQueryHasToken = r.URL.Query().Has("sandbox_token")
		mu.Unlock()

		mux, err := flows.AcceptSandboxTunnel(w, r, nil)
		if err != nil {
			return
		}
		serverMuxCh <- mux
		<-mux.Done()
	}))
	srv.TLS = srvTLS
	srv.StartTLS()
	defer srv.Close()

	offer := &protocol.Offer{
		Job: protocol.Job{ID: "ONS-99", Attempt: 2},
		Flows: map[string]protocol.FlowAccess{
			protocol.FlowStdio:   {URL: srv.URL + "/stdio", Token: secret.New("t-stdio")},
			protocol.FlowEgress:  {URL: srv.URL, Token: secret.New("t-egress")},
			protocol.FlowMCP:     {URL: srv.URL + "/mcp", Token: secret.New("t-mcp")},
			protocol.FlowBundles: {URL: srv.URL + "/bundles", Token: secret.New("t-bundles")},
			protocol.FlowUsage:   {URL: srv.URL + "/usage", Token: secret.New("t-usage")},
			protocol.FlowSandbox: {URL: srv.URL, Token: secret.New("job-sandbox-flow-token")},
		},
	}
	fj, err := flows.New(offer, &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS.Clone()}}, cliTLS)
	if err != nil {
		t.Fatalf("flows.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const sandboxTok = "deadbeef0123456789abcdef0123456789abcdef0123456789abcdef01234567"
	clientMux, err := fj.DialSandboxTunnel(ctx, flows.SandboxTunnelDialOptions{
		DispatchID:   "disp-mtls-42",
		SandboxToken: secret.New(sandboxTok),
		WorkerID:     "worker-p1",
	})
	if err != nil {
		t.Fatalf("DialSandboxTunnel: %v", err)
	}
	defer func() { _ = clientMux.Close() }()

	serverMux := <-serverMuxCh
	defer func() { _ = serverMux.Close() }()

	mu.Lock()
	if gotCertDNS != "worker-p1" {
		t.Errorf("mTLS client cert DNS = %q, want worker-p1", gotCertDNS)
	}
	if gotAuth != "Bearer job-sandbox-flow-token" {
		t.Errorf("Authorization = %q, want Bearer job-sandbox-flow-token", gotAuth)
	}
	if gotSortieDisp != "disp-mtls-42" || gotOrtusDisp != "disp-mtls-42" {
		t.Errorf("dispatch headers = (%q, %q), want disp-mtls-42", gotSortieDisp, gotOrtusDisp)
	}
	if gotJob != "ONS-99" || gotAttempt != "2" {
		t.Errorf("job/attempt headers = (%q, %q), want (ONS-99, 2)", gotJob, gotAttempt)
	}
	if gotSandboxTok != sandboxTok {
		t.Errorf("sandbox token header = %q, want %q", gotSandboxTok, sandboxTok)
	}
	if gotQueryHasToken || strings.Contains(gotQuery, sandboxTok) {
		t.Errorf("sandbox_token leaked into query string: %q", gotQuery)
	}
	mu.Unlock()

	// Verify TunnelRefusedError propagates non-101 statuses cleanly.
	_, err = flows.DialSandboxTunnel(ctx, srv.URL+protocol.SandboxTunnelPath, http.Header{"X-Force-Status": {"410"}}, cliTLS)
	if ref, ok := errors.AsType[*flows.TunnelRefusedError](err); !ok || ref.Status != http.StatusGone {
		t.Fatalf("refused err = %v, want TunnelRefusedError 410", err)
	}
}

func TestRegisterAndDeregisterSandboxHTTP(t *testing.T) {
	var mu sync.Mutex
	registered := map[string]string{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.SandboxRegisterPath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer reg-flow-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.Method {
		case http.MethodPost:
			var body struct {
				DispatchID   string `json:"dispatch_id"`
				JobID        string `json:"job_id"`
				Attempt      uint64 `json:"attempt"`
				EndpointURL  string `json:"endpoint_url"`
				SandboxToken string `json:"sandbox_token"`
				TTLSeconds   int64  `json:"ttl_seconds"`
			}
			dec := json.NewDecoder(r.Body)
			dec.DisallowUnknownFields()
			if err := dec.Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			k := fmt.Sprintf("%s:%s:%d", body.DispatchID, body.JobID, body.Attempt)
			mu.Lock()
			if _, dup := registered[k]; dup {
				mu.Unlock()
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			registered[k] = body.EndpointURL + "|" + body.SandboxToken
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodDelete:
			q := r.URL.Query()
			k := fmt.Sprintf("%s:%s:%s", q.Get("dispatch_id"), q.Get("job_id"), q.Get("attempt"))
			mu.Lock()
			_, existed := registered[k]
			delete(registered, k)
			mu.Unlock()
			if !existed {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	offer := &protocol.Offer{
		Job: protocol.Job{ID: "ONS-50", Attempt: 1},
		Flows: map[string]protocol.FlowAccess{
			protocol.FlowStdio:   {URL: srv.URL + "/stdio", Token: secret.New("s")},
			protocol.FlowEgress:  {URL: srv.URL, Token: secret.New("e")},
			protocol.FlowMCP:     {URL: srv.URL + "/mcp", Token: secret.New("m")},
			protocol.FlowBundles: {URL: srv.URL + "/bundles", Token: secret.New("b")},
			protocol.FlowUsage:   {URL: srv.URL + "/usage", Token: secret.New("u")},
			protocol.FlowSandbox: {URL: srv.URL + "/v1/sandbox/tunnel", Token: secret.New("reg-flow-token")},
		},
	}
	fj, err := flows.New(offer, srv.Client(), nil)
	if err != nil {
		t.Fatalf("flows.New: %v", err)
	}

	ctx := context.Background()
	if err := fj.RegisterSandboxHTTP(ctx, flows.SandboxHTTPRegisterOptions{
		DispatchID:   "gdisp-1",
		EndpointURL:  "http://10.244.0.9:43210/mcp",
		SandboxToken: secret.New("gvisor-tok-1"),
		TTLSeconds:   1800,
	}); err != nil {
		t.Fatalf("RegisterSandboxHTTP: %v", err)
	}
	// Duplicate returns 409 StatusError.
	if err := fj.RegisterSandboxHTTP(ctx, flows.SandboxHTTPRegisterOptions{
		DispatchID:   "gdisp-1",
		EndpointURL:  "http://10.244.0.9:43210/mcp",
		SandboxToken: secret.New("gvisor-tok-1"),
	}); err == nil {
		t.Fatal("expected 409 on duplicate registration")
	} else if se, ok := errors.AsType[*flows.StatusError](err); !ok || se.Status != http.StatusConflict {
		t.Fatalf("duplicate err = %v, want 409 StatusError", err)
	}

	if err := fj.DeregisterSandboxHTTP(ctx, flows.SandboxHTTPDeregisterOptions{DispatchID: "gdisp-1"}); err != nil {
		t.Fatalf("DeregisterSandboxHTTP: %v", err)
	}
	// Second DELETE gets 404 from server and is treated as idempotent success.
	if err := fj.DeregisterSandboxHTTP(ctx, flows.SandboxHTTPDeregisterOptions{DispatchID: "gdisp-1"}); err != nil {
		t.Fatalf("second DeregisterSandboxHTTP: %v", err)
	}
}

func TestSandboxFlowURLHelpers(t *testing.T) {
	u1, _ := url.Parse("wss://gateway.example.com/prefix?sandbox_token=leak")
	gotTunnel := flows.SandboxTunnelURL(u1, "d-1", "ONS-7", 3)
	if !strings.HasPrefix(gotTunnel, "https://gateway.example.com/prefix/v1/sandbox/tunnel?") {
		t.Fatalf("SandboxTunnelURL = %q", gotTunnel)
	}
	if strings.Contains(gotTunnel, "sandbox_token") || !strings.Contains(gotTunnel, "dispatch_id=d-1") || !strings.Contains(gotTunnel, "job_id=ONS-7") || !strings.Contains(gotTunnel, "attempt=3") {
		t.Fatalf("SandboxTunnelURL query unexpected: %q", gotTunnel)
	}

	u2, _ := url.Parse("http://acp-gateway.ortus-nova.svc.cluster.local:8080/v1/sandbox/tunnel")
	if got := flows.SandboxRegisterURL(u2); got != "http://acp-gateway.ortus-nova.svc.cluster.local:8080/v1/sandbox/register" {
		t.Fatalf("SandboxRegisterURL = %q", got)
	}
}

func TestSandboxEgressFallbackTunnelAndRegister(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		mux, err := flows.AcceptSandboxTunnel(w, r, nil)
		if err != nil {
			return
		}
		<-mux.Done()
	}))
	defer srv.Close()

	offer := &protocol.Offer{
		Job: protocol.Job{ID: "ONS-11", Attempt: 1},
		Flows: map[string]protocol.FlowAccess{
			protocol.FlowStdio:   {URL: srv.URL + "/stdio", Token: secret.New("s")},
			protocol.FlowEgress:  {URL: srv.URL, Token: secret.New("egress-job-token")},
			protocol.FlowMCP:     {URL: srv.URL + "/mcp", Token: secret.New("m")},
			protocol.FlowBundles: {URL: srv.URL + "/bundles", Token: secret.New("b")},
			protocol.FlowUsage:   {URL: srv.URL + "/usage", Token: secret.New("u")},
		},
	}
	fj, err := flows.New(offer, srv.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mux, err := fj.DialSandboxTunnel(ctx, flows.SandboxTunnelDialOptions{
		AllowEgressFallback: true,
		DispatchID:          "disp-egr-1",
		SandboxToken:        secret.New("sb-tok-1"),
	})
	if err != nil {
		t.Fatalf("DialSandboxTunnel egress fallback: %v", err)
	}
	_ = mux.Close()

	mu.Lock()
	if gotPath != "/acp-tunnel/v1/sandbox/tunnel" {
		t.Errorf("derived tunnel path = %q, want /acp-tunnel/v1/sandbox/tunnel", gotPath)
	}
	if gotAuth != "Bearer egress-job-token" {
		t.Errorf("tunnel auth = %q, want Bearer egress-job-token", gotAuth)
	}
	mu.Unlock()
}
