package daemon

import (
	"testing"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet/hatchettest"
)

// hatchetEngine wraps hatchettest.Server behind the fields used by daemon tests.
type hatchetEngine struct {
	srv                                  *hatchettest.Server
	addr                                 string
	token                                string
	certFile, keyFile, caFile, tokenFile string
}

func newHatchetEngine(t *testing.T) *hatchetEngine {
	t.Helper()
	srv := hatchettest.NewServer(t, hatchettest.Options{
		RequireMTLS:           true,
		Token:                 "hatchet-prod-token",
		TenantID:              "tenant-prod",
		ValidateWorkflowNames: true,
		ServerCN:              "pomerium.test",
		ClientCN:              "worker-gpu-1",
	})
	return &hatchetEngine{
		srv:       srv,
		addr:      srv.Addr(),
		token:     srv.Token(),
		certFile:  srv.CertFile(),
		keyFile:   srv.KeyFile(),
		caFile:    srv.CAFile(),
		tokenFile: srv.TokenFile(),
	}
}

func (e *hatchetEngine) counts() (int, int) {
	return e.srv.Counts()
}

func (e *hatchetEngine) peerCommonNames() []string {
	return e.srv.PeerCommonNames()
}

func (e *hatchetEngine) registeredWorkflowNames() []string {
	return e.srv.RegisteredWorkflowNames()
}
