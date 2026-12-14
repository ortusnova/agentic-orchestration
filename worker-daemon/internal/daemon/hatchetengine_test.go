package daemon

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

// hatchetEngine is an in-process Hatchet behind a Pomerium-like mTLS
// listener that requires the worker's client certificate and its bearer
// token, and counts the registrations and heartbeats.
type hatchetEngine struct {
	dispatcher.UnimplementedDispatcherServer
	v1.UnimplementedAdminServiceServer

	addr  string
	token string
	caPEM []byte
	ca    *x509.Certificate
	caKey *ecdsa.PrivateKey
	srv   *grpc.Server
	tls   *tls.Config
	// The worker's own files: its Pomerium certificate and the token it
	// reads, never embedded in its configuration.
	certFile, keyFile, caFile, tokenFile string

	mu          sync.Mutex
	registers   int
	beats       int
	sans        []string
	putWorkflow []*v1.CreateWorkflowVersionRequest
}

func newHatchetEngine(t *testing.T) *hatchetEngine {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "pomerium-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	issue := func(cn string, server bool) tls.Certificate {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		usage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		names := []string{cn}
		if server {
			usage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			names = []string{"localhost", "pomerium.test"}
		}
		c := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
			DNSNames: names, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage,
		}
		der, _ := x509.CreateCertificate(rand.Reader, c, ca, &k.PublicKey, key)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
	}
	srvCert := issue("pomerium.test", true)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{srvCert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &hatchetEngine{addr: lis.Addr().String(), token: "hatchet-prod-token", caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), ca: ca, caKey: key, tls: tlsCfg}
	e.srv = grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsCfg)))
	dispatcher.RegisterDispatcherServer(e.srv, e)
	v1.RegisterAdminServiceServer(e.srv, e)
	go func() { _ = e.srv.Serve(lis) }()
	t.Cleanup(e.srv.Stop)
	// The engine's directory holds the client certificate and the token the
	// daemon reads, beside its state directory.
	dir := t.TempDir()
	client := issue("worker-gpu-1", false)
	keyDER, _ := x509.MarshalPKCS8PrivateKey(client.PrivateKey)
	writeFile(t, filepath.Join(dir, "worker.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: client.Certificate[0]}))
	writeFile(t, filepath.Join(dir, "worker.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	writeFile(t, filepath.Join(dir, "ca.crt"), e.caPEM)
	writeFile(t, filepath.Join(dir, "hatchet-token"), []byte(e.token+"\n"))
	e.certFile, e.keyFile, e.caFile, e.tokenFile = filepath.Join(dir, "worker.crt"), filepath.Join(dir, "worker.key"), filepath.Join(dir, "ca.crt"), filepath.Join(dir, "hatchet-token")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return e
}

var hatchetNamePattern = regexp.MustCompile(`^[a-zA-Z0-9\.\-_]+$`)

func (e *hatchetEngine) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	if md, ok := metadata.FromIncomingContext(ctx); !ok || len(md.Get("authorization")) == 0 || md.Get("authorization")[0] != "Bearer "+e.token {
		return nil, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	if !hatchetNamePattern.MatchString(req.GetName()) {
		return nil, status.Errorf(codes.InvalidArgument, "validation failed on field 'CreateWorkflowVersionOpts.Name': Hatchet names must match the regex ^[a-zA-Z0-9\\.\\-_]+$ (got %q)", req.GetName())
	}
	for _, task := range req.GetTasks() {
		if !hatchetNamePattern.MatchString(task.GetReadableId()) {
			return nil, status.Errorf(codes.InvalidArgument, "validation failed on field 'CreateTaskOpts.ReadableId': Hatchet names must match the regex ^[a-zA-Z0-9\\.\\-_]+$ (got %q)", task.GetReadableId())
		}
	}
	e.mu.Lock()
	e.putWorkflow = append(e.putWorkflow, req)
	e.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{Id: "wf-" + req.GetName()}, nil
}

func (e *hatchetEngine) registeredWorkflowNames() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, 0, len(e.putWorkflow))
	for _, wf := range e.putWorkflow {
		out = append(out, wf.GetName())
	}
	return out
}

func writeFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

var (
	_ = errors.New
	_ = io.Discard
	_ = context.Background
	_ = atomic.Int64{}
	_ = cp.TLSConfig
	_ = status.Error
	_ = codes.OK
	_ = metadata.MD{}
	_ = peer.Peer{}
	_ = slog.Default
	_ = config.Config{}
)
