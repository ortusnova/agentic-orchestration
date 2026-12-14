package hatchet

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
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	workflows "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/workflows/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

// engine is an in-process Hatchet engine behind a Pomerium downstream_mtls
// listener: it requires a client certificate the Pomerium CA signed and a
// bearer token per RPC, serves the v1 services a worker uses, and hands a
// worker the steps a test queued.
type engine struct {
	dispatcher.UnimplementedDispatcherServer
	t        *testing.T
	addr     string
	caPool   *x509.CertPool
	caFile   string
	caCert   *x509.Certificate
	caKey    *ecdsa.PrivateKey
	srvCert  tls.Certificate
	server   *grpc.Server
	token    string
	tenant   string
	deployEn string

	mu         sync.Mutex
	registered []*dispatcher.WorkerRegisterRequest
	upserted   []*dispatcher.UpsertWorkerLabelsRequest
	clientSANs []string
	tokens     []string
	workerIDs  []string
	deployEnvs []string
	heartbeats int
	events     []*dispatcher.StepActionEvent
	unscribed  []string
	published  []*events.Event
	workflows  []*v1.CreateWorkflowVersionRequest
	listenDone chan struct{}
	queue      chan *dispatcher.AssignedAction
	// listenCalls counts the action listener dials.
	listenCalls int
	// noListenV2 makes ListenV2 unimplemented, so the worker falls back.
	noListenV2 bool
	// noUpsertLabels makes UpsertWorkerLabels return Unimplemented.
	noUpsertLabels bool
	// rejectNextBeat makes the next Heartbeat return FailedPrecondition once.
	rejectNextBeat bool
	listenOnceSync sync.Once
	lastWorkerID   string
}

func (e *engine) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	if len(req.GetSlotConfig()) > 0 && req.Slots != nil {
		return nil, status.Error(codes.InvalidArgument, "either slot_config or slots must be provided, not both")
	}
	e.mu.Lock()
	e.registered = append(e.registered, req)
	e.mu.Unlock()
	// The engine applies the step's deploy_env labels: production accepts
	// only prod workers.
	if e.deployEn != "" {
		if l, ok := req.GetLabels()["deploy_env"]; !ok || l.GetStrValue() != e.deployEn {
			return nil, status.Errorf(codes.PermissionDenied, "worker deploy_env %q is not the tenant's %q", l.GetStrValue(), e.deployEn)
		}
	}
	return &dispatcher.WorkerRegisterResponse{
		TenantId:   e.tenant,
		WorkerId:   "w-" + sanitizeName(req.GetWorkerName()),
		WorkerName: req.GetWorkerName(),
	}, nil
}

func sanitizeName(s string) string { return strings.ReplaceAll(s, " ", "-") }

func (e *engine) ListenV2(req *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	if e.noListenV2 {
		return status.Error(codes.Unimplemented, "ListenV2 is not served")
	}
	return e.listen(req, stream)
}

func (e *engine) Listen(req *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenServer) error {
	return e.listen(req, stream)
}

type actionStream interface {
	Context() context.Context
	Send(*dispatcher.AssignedAction) error
}

func (e *engine) listen(req *dispatcher.WorkerListenRequest, stream actionStream) error {
	if err := e.authenticate(stream.Context()); err != nil {
		return err
	}
	if req.GetWorkerId() == "" {
		return status.Error(codes.InvalidArgument, "invalid worker ID format: empty")
	}
	e.mu.Lock()
	e.listenCalls++
	e.lastWorkerID = req.GetWorkerId()
	q := e.queue
	e.mu.Unlock()
	defer e.listenOnceSync.Do(func() { close(e.listenDone) })
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case a := <-q:
			if err := stream.Send(a); err != nil {
				return err
			}
		}
	}
}

func (e *engine) Heartbeat(ctx context.Context, req *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	if req.GetWorkerId() == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid worker ID format: empty")
	}
	e.mu.Lock()
	reject := e.rejectNextBeat
	if reject {
		e.rejectNextBeat = false
	} else {
		e.heartbeats++
	}
	e.mu.Unlock()
	if reject {
		return nil, status.Error(codes.FailedPrecondition, "Heartbeat rejected: worker stream is not active")
	}
	return &dispatcher.HeartbeatResponse{}, nil
}

func (e *engine) Unsubscribe(ctx context.Context, req *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.unscribed = append(e.unscribed, req.GetWorkerId())
	e.mu.Unlock()
	return &dispatcher.WorkerUnsubscribeResponse{TenantId: e.tenant, WorkerId: req.GetWorkerId()}, nil
}

func (e *engine) SendStepActionEvent(ctx context.Context, ev *dispatcher.StepActionEvent) (*dispatcher.ActionEventResponse, error) {
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.events = append(e.events, ev)
	e.mu.Unlock()
	return &dispatcher.ActionEventResponse{TenantId: e.tenant, WorkerId: ev.GetWorkerId()}, nil
}

func (e *engine) SendBatchActionEvent(context.Context, *dispatcher.BatchActionEvent) (*dispatcher.ActionEventResponse, error) {
	return nil, status.Error(codes.Unimplemented, "SendBatchActionEvent is not served")
}

func (e *engine) SendGroupKeyActionEvent(context.Context, *dispatcher.GroupKeyActionEvent) (*dispatcher.ActionEventResponse, error) {
	return nil, status.Error(codes.Unimplemented, "SendGroupKeyActionEvent is not served")
}

func (e *engine) PutOverridesData(context.Context, *dispatcher.OverridesData) (*dispatcher.OverridesDataResponse, error) {
	return nil, status.Error(codes.Unimplemented, "PutOverridesData is not served")
}

func (e *engine) SubscribeToWorkflowEvents(*dispatcher.SubscribeToWorkflowEventsRequest, dispatcher.Dispatcher_SubscribeToWorkflowEventsServer) error {
	return status.Error(codes.Unimplemented, "SubscribeToWorkflowEvents is not served")
}

func (e *engine) SubscribeToWorkflowRuns(dispatcher.Dispatcher_SubscribeToWorkflowRunsServer) error {
	return status.Error(codes.Unimplemented, "SubscribeToWorkflowRuns is not served")
}

func (e *engine) RefreshTimeout(context.Context, *dispatcher.RefreshTimeoutRequest) (*dispatcher.RefreshTimeoutResponse, error) {
	return nil, status.Error(codes.Unimplemented, "RefreshTimeout is not served")
}

func (e *engine) ReleaseSlot(context.Context, *dispatcher.ReleaseSlotRequest) (*dispatcher.ReleaseSlotResponse, error) {
	return nil, status.Error(codes.Unimplemented, "ReleaseSlot is not served")
}

func (e *engine) RestoreEvictedTask(context.Context, *dispatcher.RestoreEvictedTaskRequest) (*dispatcher.RestoreEvictedTaskResponse, error) {
	return nil, status.Error(codes.Unimplemented, "RestoreEvictedTask is not served")
}

func (e *engine) UpsertWorkerLabels(ctx context.Context, req *dispatcher.UpsertWorkerLabelsRequest) (*dispatcher.UpsertWorkerLabelsResponse, error) {
	if e.noUpsertLabels {
		return nil, status.Error(codes.Unimplemented, "UpsertWorkerLabels is not served")
	}
	if err := e.authenticate(ctx); err != nil {
		return nil, err
	}
	e.mu.Lock()
	e.upserted = append(e.upserted, req)
	e.mu.Unlock()
	return &dispatcher.UpsertWorkerLabelsResponse{
		TenantId: e.tenant,
		WorkerId: req.GetWorkerId(),
	}, nil
}

func (e *engine) latestUpsert() *dispatcher.UpsertWorkerLabelsRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.upserted) == 0 {
		return nil
	}
	return e.upserted[len(e.upserted)-1]
}

func (e *engine) GetVersion(context.Context, *dispatcher.GetVersionRequest) (*dispatcher.GetVersionResponse, error) {
	return &dispatcher.GetVersionResponse{Version: "v0.123.4"}, nil
}

// authenticate requires the Pomerium client certificate and the tenant's
// bearer token on every RPC.
func (e *engine) authenticate(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "no peer")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 || len(tlsInfo.State.VerifiedChains) == 0 {
		return status.Error(codes.Unauthenticated, "a Pomerium client certificate is required")
	}
	san := tlsInfo.State.PeerCertificates[0].Subject.CommonName
	md, _ := metadata.FromIncomingContext(ctx)
	auth := md.Get("authorization")
	if len(auth) != 1 || auth[0] != "Bearer "+e.token {
		return status.Error(codes.Unauthenticated, "the Hatchet tenant token is required")
	}
	env := md.Get(DeployEnvHeaderKey)
	wid := md.Get(IdentityHeaderKey)
	e.mu.Lock()
	e.clientSANs = append(e.clientSANs, san)
	e.tokens = append(e.tokens, strings.TrimPrefix(auth[0], "Bearer "))
	if len(env) > 0 {
		e.deployEnvs = append(e.deployEnvs, env[0])
	}
	if len(wid) > 0 {
		e.workerIDs = append(e.workerIDs, wid[0])
	}
	e.mu.Unlock()
	return nil
}

// ---- the other v1 services -----------------------------------------------

type fakeEvents struct {
	events.UnimplementedEventsServiceServer
	e *engine
}

func (f fakeEvents) Push(ctx context.Context, req *events.PushEventRequest) (*events.Event, error) {
	if err := f.e.authenticate(ctx); err != nil {
		return nil, err
	}
	ev := &events.Event{TenantId: f.e.tenant, EventId: "evt-1", Key: req.GetKey(), Payload: req.GetPayload(), EventTimestamp: timestamppb.Now()}
	f.e.mu.Lock()
	f.e.published = append(f.e.published, ev)
	f.e.mu.Unlock()
	return ev, nil
}

type fakeWorkflows struct {
	workflows.UnimplementedWorkflowServiceServer
	e *engine
}

func (f fakeWorkflows) TriggerWorkflow(ctx context.Context, req *v1.TriggerWorkflowRequest) (*workflows.TriggerWorkflowResponse, error) {
	if err := f.e.authenticate(ctx); err != nil {
		return nil, err
	}
	return &workflows.TriggerWorkflowResponse{WorkflowRunId: "run-" + req.GetName()}, nil
}

type fakeAdmin struct {
	v1.UnimplementedAdminServiceServer
	e *engine
}

func (f fakeAdmin) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	if err := f.e.authenticate(ctx); err != nil {
		return nil, err
	}
	f.e.mu.Lock()
	f.e.workflows = append(f.e.workflows, req)
	f.e.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{Id: "wfv-1", WorkflowId: "wf-1"}, nil
}

func (f fakeAdmin) GetRunDetails(ctx context.Context, req *v1.GetRunDetailsRequest) (*v1.GetRunDetailsResponse, error) {
	if err := f.e.authenticate(ctx); err != nil {
		return nil, err
	}
	return &v1.GetRunDetailsResponse{Status: v1.RunStatus_COMPLETED, Done: true}, nil
}

type fakeV1 struct {
	v1.UnimplementedV1DispatcherServer
	e *engine
}

func (f fakeV1) RegisterDurableEvent(ctx context.Context, req *v1.RegisterDurableEventRequest) (*v1.RegisterDurableEventResponse, error) {
	if err := f.e.authenticate(ctx); err != nil {
		return nil, err
	}
	return &v1.RegisterDurableEventResponse{}, nil
}

// ---- PKI and server -------------------------------------------------------

func newPKI(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pomerium-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key, der
}

func issueCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, server bool) (tls.Certificate, string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	usage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		DNSNames:     []string{cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usage,
	}
	if server {
		tmpl.DNSNames = []string{"localhost", "pomerium.test", cn}
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	write(t, certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	write(t, keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	cert, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	return cert, certFile, keyFile
}

func write(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// workerFixtures are a worker's client certificate, its trust anchor and
// its Hatchet token file.
type workerFixtures struct {
	certFile, keyFile, caFile, tokenFile string
}

func newFixtures(t *testing.T, cn string) (workerFixtures, *engine) {
	const token = "hatchet-prod-token"
	t.Helper()
	caCert, caKey, caDER := newPKI(t)
	_, certFile, keyFile := issueCert(t, caCert, caKey, cn, false)
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	write(t, caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	tokenFile := filepath.Join(dir, "hatchet-token")
	write(t, tokenFile, []byte(token+"\n"))
	srvCert, _, _ := issueCert(t, caCert, caKey, "pomerium.test", true)
	e := &engine{t: t, caPool: pool, caFile: caFile, caCert: caCert, caKey: caKey, srvCert: srvCert, token: token, tenant: "tenant-prod", queue: make(chan *dispatcher.AssignedAction, 8), listenDone: make(chan struct{})}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e.addr = lis.Addr().String()
	e.server = grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})))
	dispatcher.RegisterDispatcherServer(e.server, e)
	events.RegisterEventsServiceServer(e.server, fakeEvents{e: e})
	workflows.RegisterWorkflowServiceServer(e.server, fakeWorkflows{e: e})
	v1.RegisterAdminServiceServer(e.server, fakeAdmin{e: e})
	v1.RegisterV1DispatcherServer(e.server, fakeV1{e: e})
	go func() { _ = e.server.Serve(lis) }()
	t.Cleanup(e.server.Stop)
	return workerFixtures{certFile: certFile, keyFile: keyFile, caFile: caFile, tokenFile: tokenFile}, e
}

// config is a prod worker's configuration reaching this engine through
// Pomerium downstream_mtls.
func (f workerFixtures) config(e *engine) config.Config {
	mem, disk := 16.0, 50.0
	return config.Config{
		WorkerID:  "worker-gpu-1-prod",
		DeployEnv: "prod",
		StateDir:  f.dir(),
		ControlPlane: config.ControlPlane{
			URL: "https://" + e.addr,
			TLS: config.TLS{CertFile: f.certFile, KeyFile: f.keyFile, CAFile: f.caFile, ServerName: "pomerium.test"},
		},
		Reserve: &config.Reserve{MemGiB: &mem, CPU: 2},
		Floor:   &config.Floor{DiskGiB: &disk},
		Smolvm:  config.Smolvm{Packs: map[string]string{"pack": "/pack"}},
		Hatchet: &config.Hatchet{
			URL:       "https://" + e.addr,
			TokenFile: f.tokenFile,
			TenantID:  e.tenant,
			Sticky:    true,
			GPU:       "none",
		},
	}
}

func (f workerFixtures) dir() string { return filepath.Dir(f.tokenFile) }

// tlsConfig is the Pomerium client TLS the worker dials with.
func (f workerFixtures) tlsConfig(t *testing.T) *tls.Config {
	t.Helper()
	pool := x509.NewCertPool()
	_ = pool.AppendCertsFromPEM(readFile(t, f.caFile))
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: "pomerium.test"}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var snap = hostinfo.Snapshot{OS: "linux", Arch: "amd64", KVM: true, Nested: true, CPUs: 16, MemTotalGiB: 64, MemAvailableGiB: 48, DiskAvailableGiB: 400}

// testWorker builds and connects a worker for cfg, with the fast timings.
func testWorker(t *testing.T, cfg config.Config, f workerFixtures, steps ...Step) *Worker {
	t.Helper()
	old := []any{HeartbeatInterval, ListenReconnectMin, ListenReconnectMax}
	HeartbeatInterval, ListenReconnectMin, ListenReconnectMax = 20*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() {
		HeartbeatInterval, ListenReconnectMin, ListenReconnectMax = old[0].(time.Duration), old[1].(time.Duration), old[2].(time.Duration)
	})
	reg := NewRegistry()
	if err := reg.Register(steps...); err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(Options{
		Config:      cfg,
		Registry:    reg,
		Probe:       staticProbe{snap},
		Log:         slog.New(slog.DiscardHandler),
		TLS:         f.tlsConfig(t),
		DialOptions: dialFor(t, f),
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func dialFor(t *testing.T, f workerFixtures) []grpc.DialOption {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(readFile(t, f.caFile))
	cert, err := tls.LoadX509KeyPair(f.certFile, f.keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: "pomerium.test", Certificates: []tls.Certificate{cert}})),
		grpc.WithPerRPCCredentials(BearerCredentials{TokenFile: f.tokenFile}),
	}
}

// staticProbe is a fixed host.
type staticProbe struct{ s hostinfo.Snapshot }

func (p staticProbe) Snapshot(string) (hostinfo.Snapshot, error) { return p.s, nil }

// runWorker runs w until stop is called, and waits for it to deregister.
// It also registers t.Cleanup so early test failures never leak goroutines
// into subsequent tests.
func runWorker(t *testing.T, w *Worker) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var once sync.Once
	var stopErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(10 * time.Second):
				stopErr = errors.New("the worker did not stop")
				t.Error(stopErr)
			}
		})
		return stopErr
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// step queues a step for the listening worker.
func (e *engine) eventsOf(typ dispatcher.StepActionEventType) []*dispatcher.StepActionEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []*dispatcher.StepActionEvent
	for _, ev := range e.events {
		if ev.GetEventType() == typ {
			out = append(out, ev)
		}
	}
	return out
}

var _ = errors.Is

// step hands the listening worker one assigned action.
func (e *engine) step(a *dispatcher.AssignedAction) { e.queue <- a }
