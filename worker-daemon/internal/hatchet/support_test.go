package hatchet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

const (
	EngKind                  = "engineering"
	testStepPrepareWorkspace = "prepare_workspace"
)

var StepActions = []string{
	"prepare_workspace",
	"execute_session",
	"verify_gate",
	"ship_deliverable",
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func envelopeF(t testing.TB, input string) string {
	t.Helper()
	s, err := EncodeEnvelope(StepEnvelope{
		WorkstreamID: "ws-eng-99",
		DeployEnv:    "prod",
		Input:        json.RawMessage(input),
	})
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}
	return s
}

func snapOn(cpus int, memGiB float64) hostinfo.Snapshot {
	return hostinfo.Snapshot{OS: "linux", Arch: "amd64", CPUs: float64(cpus), MemTotalGiB: memGiB, MemAvailableGiB: memGiB / 2, DiskAvailableGiB: 100}
}

func mustRegistry(t *testing.T, steps ...Step) *Registry {
	t.Helper()
	r := NewRegistry()
	if err := r.Register(steps...); err != nil {
		t.Fatal(err)
	}
	return r
}

func readFileRaw(path string) []byte {
	b, _ := os.ReadFile(path) // #nosec G304 -- a fixture's own file
	return b
}

func x509Pool(caFile string) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(readFileRaw(caFile))
	return pool
}

// newClient dials the engine with the fixtures' certificate; bearer says
// whether the dial carries the tenant token.
func newClient(f workerFixtures, e *engine, bearer bool) (*grpc.ClientConn, error) {
	cert, err := tls.LoadX509KeyPair(f.certFile, f.keyFile)
	if err != nil {
		return nil, err
	}
	tc := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509Pool(f.caFile), ServerName: "pomerium.test", Certificates: []tls.Certificate{cert}})
	opts := []grpc.DialOption{grpc.WithTransportCredentials(tc)}
	if bearer {
		opts = append(opts, grpc.WithPerRPCCredentials(BearerCredentials{TokenFile: f.tokenFile}))
	}
	return grpc.NewClient(target("https://"+e.addr), opts...)
}

func errorf(format string, args ...any) error { return fmt.Errorf(format, args...) }

func jsonUnmarshal(s string, v any) error { return json.Unmarshal([]byte(s), v) }

var (
	_ = context.Background
	_ = time.Second
)
