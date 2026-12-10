package hatchet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	dispatcher "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/dispatcher/contracts"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
)

// Timings of a worker's lifecycle, variables so a test runs them fast.
var (
	// HeartbeatInterval is how often a registered worker renews its
	// presence.
	HeartbeatInterval = 4 * time.Second
	// HeartbeatTimeout bounds one registration, heartbeat or event RPC.
	HeartbeatTimeout = 10 * time.Second
	// ListenReconnectMin is how long a broken action listener first waits
	// before dialing again; it doubles up to ListenReconnectMax.
	ListenReconnectMin = 250 * time.Millisecond
	ListenReconnectMax = 30 * time.Second
	// RegisterBackoffMax bounds how long registration retries wait.
	RegisterBackoffMax = 30 * time.Second
	// DeregisterTimeout bounds the deregistration RPC on shutdown.
	DeregisterTimeout = 15 * time.Second
)

// StepInput is what one assigned step carries.
type StepInput struct {
	// WorkerID is the engine's name for this worker.
	WorkerID string
	// TaskRunExternalID is the step run's id.
	TaskRunExternalID string
	// WorkflowRunID is the run's id.
	WorkflowRunID string
	// RetryCount counts the attempts before this one.
	RetryCount int32
	// Requirements are the scheduling requirements the step declares.
	Requirements StepRequirements
	// Payload is the step's action payload, decoded loosely.
	Payload map[string]any
}

// Options configure a Worker.
type Options struct {
	// Config is the daemon's configuration, whose Hatchet block enables
	// the worker.
	Config config.Config
	// Registry maps action names to the steps this worker runs.
	Registry *Registry
	// Deliverables holds the adapter registry the steps run against.
	Deliverables *deliverable.Registry
	// Probe reads the host, for the labels a registration advertises.
	Probe hostinfo.Probe
	// Log receives the worker's diagnostics.
	Log *slog.Logger
	// TLS is the Pomerium client certificate and trust store; nil builds it
	// from the configuration's control plane TLS.
	TLS *tls.Config
	// DialOptions replace the defaults, for an in-process test.
	DialOptions []grpc.DialOption
	// Dial opens a connection; nil is grpc.NewClient.
	Dial func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error)
}

// Worker is one Hatchet worker: it registers over Pomerium downstream_mtls,
// listens for its steps, heartbeats, reports each step's start and outcome,
// and deregisters on shutdown.
type Worker struct {
	opts   Options
	log    *slog.Logger
	labels WorkerLabels
	slots  int

	conn *grpc.ClientConn

	mu       sync.Mutex
	workerID string
	tenantID string
	running  sync.WaitGroup

	listenStarted atomic.Int64
	heartbeats    atomic.Int64
	steps         atomic.Int64
}

// NewWorker builds the worker for opt.Config. It reads the host for the
// labels it advertises and refuses a configuration without Hatchet, without
// deploy_env, and without steps.
func NewWorker(opt Options) (*Worker, error) {
	cfg := opt.Config
	if cfg.Hatchet == nil {
		return nil, errors.New("hatchet: worker needs config.hatchet")
	}
	if cfg.DeployEnv == "" {
		return nil, errors.New("hatchet: worker needs deploy_env to isolate dev and prod steps")
	}
	if opt.Registry == nil || len(opt.Registry.Names()) == 0 {
		return nil, errors.New("hatchet: worker needs at least one step")
	}
	if opt.Probe == nil {
		opt.Probe = hostinfo.Host{}
	}
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	snap, err := opt.Probe.Snapshot(cfg.DiskPath)
	if err != nil {
		return nil, fmt.Errorf("hatchet: read the host: %w", err)
	}
	if err := missingToken(cfg.Hatchet.TokenFile); err != nil {
		return nil, err
	}
	return &Worker{
		opts:   opt,
		log:    opt.Log.With(slog.String("component", "hatchet-worker"), slog.String("deploy_env", cfg.DeployEnv)),
		labels: BuildLabels(cfg, snap),
		slots:  max(1, cfg.Slots(snap.CPUs, snap.MemTotalGiB)),
	}, nil
}

// Labels is what this worker advertises.
func (w *Worker) Labels() WorkerLabels { return w.labels }

// Slots is how many steps it runs at once.
func (w *Worker) Slots() int { return w.slots }

// WorkerID is the engine's name for this worker, once registered.
func (w *Worker) WorkerID() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.workerID
}

// TenantID is the tenant registration named, once registered.
func (w *Worker) TenantID() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.tenantID
}

// ListenStarted counts how many times the action listener dialed the engine.
func (w *Worker) ListenStarted() int64 { return w.listenStarted.Load() }

// Heartbeats counts the heartbeats the engine accepted.
func (w *Worker) Heartbeats() int64 { return w.heartbeats.Load() }

// Steps counts the step runs received.
func (w *Worker) Steps() int64 { return w.steps.Load() }

// Conn returns the gRPC connection, for the services this worker does not
// itself call: WorkflowService, EventsService, and v1.V1Dispatcher.
func (w *Worker) Conn() *grpc.ClientConn { return w.conn }

// Actions are the step actions this worker registered.
func (w *Worker) Actions() []string { return w.opts.Registry.Names() }

// Connect dials Hatchet through Pomerium downstream_mtls.
func (w *Worker) Connect(context.Context) error {
	if err := missingToken(w.opts.Config.Hatchet.TokenFile); err != nil {
		return err
	}
	dial := w.opts.Dial
	if dial == nil {
		dial = func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
			return grpc.NewClient(target, opts...)
		}
	}
	opts := w.opts.DialOptions
	if opts == nil {
		var err error
		if opts, err = dialOptions(w.opts.Config, w.opts.TLS); err != nil {
			return err
		}
	}
	conn, err := dial(target(w.opts.Config.Hatchet.URL), opts...)
	if err != nil {
		return fmt.Errorf("hatchet: dial %s: %w", w.opts.Config.Hatchet.URL, err)
	}
	w.conn = conn
	return nil
}

// target is the gRPC target for a Hatchet or Pomerium URL: its host, so the
// URL's scheme and port do not confuse the resolver.
func target(raw string) string {
	s := strings.TrimPrefix(strings.TrimPrefix(raw, "https://"), "http://")
	if i := strings.IndexByte(s, '/'); i >= 0 {
		s = s[:i]
	}
	return s
}

// Run registers, listens, heartbeats and deregisters until ctx ends. It
// returns nil on a clean shutdown.
func (w *Worker) Run(ctx context.Context) error {
	if w.conn == nil {
		if err := w.Connect(ctx); err != nil {
			return err
		}
	}
	defer func() {
		if w.conn != nil {
			_ = w.conn.Close()
		}
	}()
	client := dispatcher.NewDispatcherClient(w.conn)

	listenCtx, stopListen := context.WithCancel(ctx)
	defer stopListen()
	listenDone := make(chan struct{})
	go func() {
		defer close(listenDone)
		w.listenLoop(listenCtx, client)
	}()

	if err := w.registerUntilReady(ctx, client); err != nil {
		stopListen()
		<-listenDone
		return err
	}
	w.log.Info("registered with hatchet",
		slog.String("worker_id", w.WorkerID()),
		slog.String("tenant_id", w.TenantID()),
		slog.Any("labels", w.labels.Map()),
		slog.Any("actions", w.Actions()),
		slog.Int("slots", w.slots))

	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeatLoop(ctx, client)
	}()

	<-ctx.Done()
	stopListen()
	w.running.Wait()
	w.deregister(client)
	<-heartbeatDone
	<-listenDone
	w.log.Info("deregistered from hatchet")
	return nil
}

// registerUntilReady registers with backoff until the engine accepts, ctx
// ends, or a refusal says another attempt cannot succeed.
func (w *Worker) registerUntilReady(ctx context.Context, client dispatcher.DispatcherClient) error {
	backoff := time.Second
	for {
		err := w.register(ctx, client)
		if err == nil {
			return nil
		}
		if !retryable(status.Code(err)) || ctx.Err() != nil {
			return err
		}
		w.log.Warn("hatchet registration failed; retrying",
			slog.String("error", Redact(err.Error())), slog.Duration("in", backoff))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, RegisterBackoffMax)
	}
}

// retryable reports whether a failed call may succeed once the engine or
// Pomerium in front of it is reachable again.
func retryable(code codes.Code) bool {
	switch code {
	case codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted,
		codes.Aborted, codes.Internal, codes.Unknown:
		return true
	}
	return false
}

// register one time: advertises actions, slots, capability and sticky
// labels, and verifies the engine registered this worker for this worker's
// deploy_env and, when configured, its tenant.
func (w *Worker) register(ctx context.Context, client dispatcher.DispatcherClient) error {
	cfg := w.opts.Config
	if w.labels.DeployEnv != cfg.DeployEnv {
		return fmt.Errorf("hatchet: worker deploy_env mismatch (%q vs %q)", w.labels.DeployEnv, cfg.DeployEnv)
	}
	req := &dispatcher.WorkerRegisterRequest{
		WorkerName: cfg.WorkerID,
		Actions:    w.Actions(),
		Slots:      new(int32(w.slots)), // #nosec G115 -- a host's run slots fit an int32
		Labels:     w.protoLabels(),
	}
	cctx, cancel := callContext(ctx, HeartbeatTimeout)
	defer cancel()
	resp, err := client.Register(cctx, req)
	if err != nil {
		return fmt.Errorf("hatchet: register: %w", err)
	}
	if resp.GetWorkerId() == "" {
		return errors.New("hatchet: register: the engine named no worker")
	}
	if cfg.Hatchet.TenantID != "" && resp.GetTenantId() != "" && resp.GetTenantId() != cfg.Hatchet.TenantID {
		return fmt.Errorf("hatchet: registered to tenant %q, not the configured %q", resp.GetTenantId(), cfg.Hatchet.TenantID)
	}
	w.mu.Lock()
	w.workerID, w.tenantID = resp.GetWorkerId(), resp.GetTenantId()
	w.mu.Unlock()
	return nil
}

// protoLabels renders the capability and sticky labels for the engine.
func (w *Worker) protoLabels() map[string]*dispatcher.WorkerLabels {
	flat := w.labels.Map()
	out := make(map[string]*dispatcher.WorkerLabels, len(flat))
	for k, v := range flat {
		s := fmt.Sprint(v)
		label := &dispatcher.WorkerLabels{StrValue: &s}
		out[k] = label
	}
	return out
}

// heartbeatLoop renews the worker's presence until ctx ends.
func (w *Worker) heartbeatLoop(ctx context.Context, client dispatcher.DispatcherClient) {
	t := time.NewTicker(HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cctx, cancel := callContext(ctx, HeartbeatTimeout)
		_, err := client.Heartbeat(cctx, &dispatcher.HeartbeatRequest{
			WorkerId:    w.WorkerID(),
			HeartbeatAt: timestamppb.Now(),
		})
		cancel()
		if err != nil {
			if status.Code(err) == codes.Unimplemented {
				return
			}
			if ctx.Err() == nil {
				w.log.Warn("hatchet heartbeat failed", slog.String("error", Redact(err.Error())))
			}
			continue
		}
		w.heartbeats.Add(1)
	}
}
