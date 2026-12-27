// Package hatchettest provides protobuf- and gRPC-free test doubles for
// Hatchet so tests outside worker-daemon/internal/hatchet never import
// hatchetprotocol or google.golang.org/grpc.
package hatchettest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	events "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/events/contracts"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
	workflows "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/workflows/contracts"
)

// StepEventKind identifies the type of step action event reported by a worker.
type StepEventKind string

const (
	StepEventStarted   StepEventKind = "started"
	StepEventCompleted StepEventKind = "completed"
	StepEventFailed    StepEventKind = "failed"
)

// AssignedStep describes a workflow step dispatched to a listening worker.
type AssignedStep struct {
	ActionID           string
	TaskRunExternalID  string
	WorkflowRunID      string
	TaskName           string
	Payload            string
	AdditionalMetadata string
	RetryCount         int32
}

// StepEvent is a recorded step lifecycle event reported by a worker.
type StepEvent struct {
	Kind              StepEventKind
	WorkerID          string
	TaskRunExternalID string
	WorkflowRunID     string
	Payload           string
	ShouldNotRetry    bool
}

// TriggeredWorkflow records one WorkflowService.TriggerWorkflow call.
type TriggeredWorkflow struct {
	Name  string
	Input string
}

// PushedEvent records one EventsService.Push call.
type PushedEvent struct {
	Key     string
	Payload string
}

// WorkflowCallMeta records incoming RPC metadata observed on PutWorkflow.
type WorkflowCallMeta struct {
	WorkflowName  string
	Authorization string
	WorkerID      string
	DeployEnv     string
}

// Options configures a fake in-process Hatchet gRPC server.
type Options struct {
	RequireMTLS           bool
	Token                 string
	TenantID              string
	WorkerID              string
	ValidateWorkflowNames bool
	ServerCN              string
	ClientCN              string
	OnRegister            func()
}

// Server is an in-process fake Hatchet gRPC engine implementing Dispatcher,
// v1.AdminService, WorkflowService, and EventsService behind a clean
// protobuf-free test API.
type Server struct {
	dispatcher.UnimplementedDispatcherServer
	events.UnimplementedEventsServiceServer

	opts      Options
	addr      string
	srv       *grpc.Server
	clientTLS *tls.Config
	certFile  string
	keyFile   string
	caFile    string
	tokenFile string

	queue chan *dispatcher.AssignedAction

	mu           sync.Mutex
	registers    int
	beats        int
	actions      []string
	sans         []string
	stepEvents   []StepEvent
	workflows    []hatchet.WorkflowSpec
	workflowMeta []WorkflowCallMeta
	triggered    []TriggeredWorkflow
	pushed       []PushedEvent
	triggerSeq   int
}

type workflowServiceAdapter struct {
	workflows.UnimplementedWorkflowServiceServer
	s *Server
}

func (a workflowServiceAdapter) TriggerWorkflow(ctx context.Context, req *v1.TriggerWorkflowRequest) (*workflows.TriggerWorkflowResponse, error) {
	if err := a.s.auth(ctx); err != nil {
		return nil, err
	}
	a.s.mu.Lock()
	a.s.triggerSeq++
	runID := fmt.Sprintf("run-%d", a.s.triggerSeq)
	a.s.triggered = append(a.s.triggered, TriggeredWorkflow{
		Name:  req.GetName(),
		Input: req.GetInput(),
	})
	a.s.mu.Unlock()
	return &workflows.TriggerWorkflowResponse{WorkflowRunId: runID}, nil
}

type adminServiceAdapter struct {
	v1.UnimplementedAdminServiceServer
	s *Server
}

var hatchetNamePattern = regexp.MustCompile(`^[a-zA-Z0-9\.\-_]+$`)

func (a adminServiceAdapter) PutWorkflow(ctx context.Context, req *v1.CreateWorkflowVersionRequest) (*v1.CreateWorkflowVersionResponse, error) {
	if err := a.s.auth(ctx); err != nil {
		return nil, err
	}
	if a.s.opts.ValidateWorkflowNames {
		if !hatchetNamePattern.MatchString(req.GetName()) {
			return nil, status.Errorf(codes.InvalidArgument, "validation failed on field 'CreateWorkflowVersionOpts.Name': Hatchet names must match ^[a-zA-Z0-9\\.\\-_]+$ (got %q)", req.GetName())
		}
		for _, task := range req.GetTasks() {
			if !hatchetNamePattern.MatchString(task.GetReadableId()) {
				return nil, status.Errorf(codes.InvalidArgument, "validation failed on field 'CreateTaskOpts.ReadableId': Hatchet names must match ^[a-zA-Z0-9\\.\\-_]+$ (got %q)", task.GetReadableId())
			}
		}
	}
	spec := hatchet.FromProtoWorkflow(req)
	md, _ := metadata.FromIncomingContext(ctx)
	meta := WorkflowCallMeta{WorkflowName: req.GetName()}
	if vals := md.Get("authorization"); len(vals) > 0 {
		meta.Authorization = vals[0]
	}
	if vals := md.Get(hatchet.IdentityHeaderKey); len(vals) > 0 {
		meta.WorkerID = vals[0]
	}
	if vals := md.Get(hatchet.DeployEnvHeaderKey); len(vals) > 0 {
		meta.DeployEnv = vals[0]
	}
	a.s.mu.Lock()
	a.s.workflows = append(a.s.workflows, spec)
	a.s.workflowMeta = append(a.s.workflowMeta, meta)
	a.s.mu.Unlock()
	return &v1.CreateWorkflowVersionResponse{
		Id:         "wf-" + req.GetName(),
		WorkflowId: "wf-" + req.GetName(),
	}, nil
}

// NewServer starts an in-process fake Hatchet gRPC server registered for cleanup
// on t.Cleanup.
func NewServer(t *testing.T, opts Options) *Server {
	t.Helper()
	if opts.TenantID == "" {
		opts.TenantID = "tenant-prod"
	}
	if opts.ServerCN == "" {
		opts.ServerCN = "pomerium.test"
	}
	if opts.ClientCN == "" {
		opts.ClientCN = "worker-gpu-1"
	}

	s := &Server{
		opts:  opts,
		queue: make(chan *dispatcher.AssignedAction, 64),
	}

	var srvOpts []grpc.ServerOption
	dir := t.TempDir()
	if opts.RequireMTLS {
		srvTLS, cliTLS, certFile, keyFile, caFile := issueMTLS(t, dir, opts.ServerCN, opts.ClientCN)
		s.clientTLS = cliTLS
		s.certFile = certFile
		s.keyFile = keyFile
		s.caFile = caFile
		srvOpts = append(srvOpts, grpc.Creds(credentials.NewTLS(srvTLS)))
	}
	if opts.Token != "" {
		s.tokenFile = filepath.Join(dir, "hatchet-token")
		if err := os.WriteFile(s.tokenFile, []byte(opts.Token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.addr = lis.Addr().String()
	s.srv = grpc.NewServer(srvOpts...)
	dispatcher.RegisterDispatcherServer(s.srv, s)
	events.RegisterEventsServiceServer(s.srv, s)
	workflows.RegisterWorkflowServiceServer(s.srv, workflowServiceAdapter{s: s})
	v1.RegisterAdminServiceServer(s.srv, adminServiceAdapter{s: s})

	go func() { _ = s.srv.Serve(lis) }()
	t.Cleanup(func() {
		s.srv.Stop()
		_ = lis.Close()
	})
	return s
}

func issueMTLS(t *testing.T, dir, serverCN, clientCN string) (srvTLS, cliTLS *tls.Config, certFile, keyFile, caFile string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pomerium-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(cn string, server bool) (tls.Certificate, []byte, []byte) {
		k, kerr := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if kerr != nil {
			t.Fatal(kerr)
		}
		usage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		names := []string{cn}
		if server {
			usage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			names = []string{"localhost", serverCN}
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: cn},
			DNSNames:     names,
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  usage,
		}
		der, cerr := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if cerr != nil {
			t.Fatal(cerr)
		}
		keyDER, merr := x509.MarshalPKCS8PrivateKey(k)
		if merr != nil {
			t.Fatal(merr)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}, certPEM, keyPEM
	}

	srvCert, _, _ := issue(serverCN, true)
	cliCert, cliCertPEM, cliKeyPEM := issue(clientCN, false)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	pool := x509.NewCertPool()
	pool.AddCert(caCert)

	srvTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{srvCert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	cliTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cliCert},
		RootCAs:      pool,
		ServerName:   serverCN,
	}

	certFile = filepath.Join(dir, "worker.crt")
	keyFile = filepath.Join(dir, "worker.key")
	caFile = filepath.Join(dir, "ca.crt")
	for p, b := range map[string][]byte{certFile: cliCertPEM, keyFile: cliKeyPEM, caFile: caPEM} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return srvTLS, cliTLS, certFile, keyFile, caFile
}

// Addr returns the listening host:port address.
func (s *Server) Addr() string { return s.addr }

// URL returns the scheme-prefixed URL matching RequireMTLS.
func (s *Server) URL() string {
	if s.opts.RequireMTLS {
		return "https://" + s.addr
	}
	return "http://" + s.addr
}

// Token returns the configured expected bearer token.
func (s *Server) Token() string { return s.opts.Token }

// TokenFile returns the temp token file path written when Token is set.
func (s *Server) TokenFile() string { return s.tokenFile }

// CertFile returns the mTLS client certificate file path.
func (s *Server) CertFile() string { return s.certFile }

// KeyFile returns the mTLS client private key file path.
func (s *Server) KeyFile() string { return s.keyFile }

// CAFile returns the mTLS CA certificate file path.
func (s *Server) CAFile() string { return s.caFile }

// ClientTLS returns the client mTLS config (nil when RequireMTLS is false).
func (s *Server) ClientTLS() *tls.Config { return s.clientTLS }

// Transport returns an opaque hatchet.DialConfig that dials this server.
func (s *Server) Transport() *hatchet.DialConfig {
	if s.opts.RequireMTLS && s.clientTLS != nil {
		return hatchet.NewDialConfig(
			grpc.WithTransportCredentials(credentials.NewTLS(s.clientTLS)),
			grpc.WithPerRPCCredentials(hatchet.BearerCredentials{
				TokenFile: s.tokenFile,
			}),
		)
	}
	return hatchet.NewDialConfig(grpc.WithTransportCredentials(insecure.NewCredentials()))
}

// DispatchStep enqueues an assigned step onto the active ListenV2 stream.
func (s *Server) DispatchStep(step AssignedStep) {
	act := &dispatcher.AssignedAction{
		ActionType:        dispatcher.ActionType_START_STEP_RUN,
		ActionId:          step.ActionID,
		TaskRunExternalId: step.TaskRunExternalID,
		WorkflowRunId:     step.WorkflowRunID,
		TaskName:          step.TaskName,
		ActionPayload:     step.Payload,
		RetryCount:        step.RetryCount,
	}
	if step.AdditionalMetadata != "" {
		meta := step.AdditionalMetadata
		act.AdditionalMetadata = &meta
	}
	s.queue <- act
}

// StepEvents returns all recorded step events matching kind (or all events if kind == "").
func (s *Server) StepEvents(kind StepEventKind) []StepEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []StepEvent
	for _, ev := range s.stepEvents {
		if kind == "" || ev.Kind == kind {
			out = append(out, ev)
		}
	}
	return out
}

// Services dials this server and returns a *hatchet.Services handle closed on t.Cleanup.
func (s *Server) Services(t *testing.T) *hatchet.Services {
	t.Helper()
	var dialOpts []grpc.DialOption
	if s.opts.RequireMTLS && s.clientTLS != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(s.clientTLS)))
		if s.tokenFile != "" {
			dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(hatchet.BearerCredentials{TokenFile: s.tokenFile}))
		}
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	conn, err := grpc.NewClient(s.addr, dialOpts...)
	if err != nil {
		t.Fatalf("hatchettest: dial %s: %v", s.addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return hatchet.FromConn(conn)
}

// WaitStepEvent polls until a step event matching taskRunID and kind is observed.
func (s *Server) WaitStepEvent(t *testing.T, taskRunID string, kind StepEventKind) StepEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, ev := range s.StepEvents(kind) {
			if ev.TaskRunExternalID == taskRunID {
				return ev
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for step event %s on task_run %s", kind, taskRunID)
	return StepEvent{}
}

// WorkflowCallMetadata returns incoming metadata recorded on PutWorkflow calls.
func (s *Server) WorkflowCallMetadata() []WorkflowCallMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.workflowMeta)
}

// RegisteredWorkflows returns a snapshot of workflows registered via PutWorkflow.
func (s *Server) RegisteredWorkflows() []hatchet.WorkflowSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.workflows)
}

// RegisteredWorkflowNames returns the names of workflows registered via PutWorkflow.
func (s *Server) RegisteredWorkflowNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.workflows))
	for _, wf := range s.workflows {
		out = append(out, wf.Name)
	}
	return out
}

// TriggeredWorkflows returns a snapshot of TriggerWorkflow calls.
func (s *Server) TriggeredWorkflows() []TriggeredWorkflow {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.triggered)
}

// PushedEvents returns a snapshot of EventsService.Push calls.
func (s *Server) PushedEvents() []PushedEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.pushed)
}

// Counts returns (registerCount, heartbeatCount).
func (s *Server) Counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.registers, s.beats
}

// PeerCommonNames returns client certificate CNs observed on authenticated RPCs.
func (s *Server) PeerCommonNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sans)
}

// RegisteredActions returns the most recently registered worker actions.
func (s *Server) RegisteredActions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.actions)
}

func (s *Server) auth(ctx context.Context) error {
	if s.opts.RequireMTLS {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return status.Error(codes.Unauthenticated, "no peer")
		}
		info, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(info.State.VerifiedChains) == 0 {
			return status.Error(codes.Unauthenticated, "a client certificate is required")
		}
		s.mu.Lock()
		s.sans = append(s.sans, info.State.PeerCertificates[0].Subject.CommonName)
		s.mu.Unlock()
	}
	if s.opts.Token != "" {
		md, _ := metadata.FromIncomingContext(ctx)
		if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer "+s.opts.Token {
			return status.Error(codes.Unauthenticated, "missing or invalid bearer token")
		}
	}
	return nil
}

// Register implements dispatcher.DispatcherServer.
func (s *Server) Register(ctx context.Context, req *dispatcher.WorkerRegisterRequest) (*dispatcher.WorkerRegisterResponse, error) {
	if err := s.auth(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.registers++
	s.actions = slices.Clone(req.GetActions())
	s.mu.Unlock()
	if s.opts.OnRegister != nil {
		s.opts.OnRegister()
	}
	wid := s.opts.WorkerID
	if wid == "" {
		wid = "w-" + req.GetWorkerName()
	}
	return &dispatcher.WorkerRegisterResponse{
		TenantId: s.opts.TenantID,
		WorkerId: wid,
	}, nil
}

// ListenV2 implements dispatcher.DispatcherServer.
func (s *Server) ListenV2(req *dispatcher.WorkerListenRequest, stream dispatcher.Dispatcher_ListenV2Server) error {
	if err := s.auth(stream.Context()); err != nil {
		return err
	}
	if req.GetWorkerId() == "" {
		return status.Error(codes.InvalidArgument, "invalid worker ID format: empty")
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case act := <-s.queue:
			if err := stream.Send(act); err != nil {
				return err
			}
		}
	}
}

// Heartbeat implements dispatcher.DispatcherServer.
func (s *Server) Heartbeat(ctx context.Context, _ *dispatcher.HeartbeatRequest) (*dispatcher.HeartbeatResponse, error) {
	if err := s.auth(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.beats++
	s.mu.Unlock()
	return &dispatcher.HeartbeatResponse{}, nil
}

// SendStepActionEvent implements dispatcher.DispatcherServer.
func (s *Server) SendStepActionEvent(ctx context.Context, ev *dispatcher.StepActionEvent) (*dispatcher.ActionEventResponse, error) {
	if err := s.auth(ctx); err != nil {
		return nil, err
	}
	var kind StepEventKind
	switch ev.GetEventType() {
	case dispatcher.StepActionEventType_STEP_EVENT_TYPE_STARTED:
		kind = StepEventStarted
	case dispatcher.StepActionEventType_STEP_EVENT_TYPE_COMPLETED:
		kind = StepEventCompleted
	case dispatcher.StepActionEventType_STEP_EVENT_TYPE_FAILED:
		kind = StepEventFailed
	default:
		kind = ""
	}
	s.mu.Lock()
	s.stepEvents = append(s.stepEvents, StepEvent{
		Kind:              kind,
		WorkerID:          ev.GetWorkerId(),
		TaskRunExternalID: ev.GetTaskRunExternalId(),
		Payload:           ev.GetEventPayload(),
		ShouldNotRetry:    ev.GetShouldNotRetry(),
	})
	s.mu.Unlock()
	return &dispatcher.ActionEventResponse{
		TenantId: s.opts.TenantID,
		WorkerId: ev.GetWorkerId(),
	}, nil
}

// Unsubscribe implements dispatcher.DispatcherServer.
func (s *Server) Unsubscribe(ctx context.Context, _ *dispatcher.WorkerUnsubscribeRequest) (*dispatcher.WorkerUnsubscribeResponse, error) {
	if err := s.auth(ctx); err != nil {
		return nil, err
	}
	wid := s.opts.WorkerID
	if wid == "" {
		wid = "w-test"
	}
	return &dispatcher.WorkerUnsubscribeResponse{
		TenantId: s.opts.TenantID,
		WorkerId: wid,
	}, nil
}

// Push implements events.EventsServiceServer.
func (s *Server) Push(ctx context.Context, req *events.PushEventRequest) (*events.Event, error) {
	if err := s.auth(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.pushed = append(s.pushed, PushedEvent{
		Key:     req.GetKey(),
		Payload: req.GetPayload(),
	})
	s.mu.Unlock()
	return &events.Event{
		TenantId: s.opts.TenantID,
		EventId:  "ev-1",
		Key:      req.GetKey(),
		Payload:  req.GetPayload(),
	}, nil
}

// FakeRegistrar is an in-memory hatchet.WorkflowRegistrar for unit tests.
type FakeRegistrar struct {
	mu        sync.Mutex
	Workflows []hatchet.WorkflowSpec
	Err       error
}

// PutWorkflow records spec and returns a synthetic WorkflowVersion.
func (f *FakeRegistrar) PutWorkflow(_ context.Context, spec hatchet.WorkflowSpec) (hatchet.WorkflowVersion, error) {
	if f.Err != nil {
		return hatchet.WorkflowVersion{}, f.Err
	}
	f.mu.Lock()
	f.Workflows = append(f.Workflows, spec)
	f.mu.Unlock()
	return hatchet.WorkflowVersion{
		ID:         "wf-" + spec.Name,
		WorkflowID: "wf-" + spec.Name,
		Version:    spec.Version,
	}, nil
}

// Snapshot returns a copy of recorded workflow specs.
func (f *FakeRegistrar) Snapshot() []hatchet.WorkflowSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.Workflows)
}
