package hatchet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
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
	// Parents holds upstream parent task outputs keyed by parent readable_id
	// when delivered in Hatchet v1 V1StepRunData.
	Parents map[string]any
}

// Options configure a Worker.
type Options struct {
	// Config is the daemon's configuration, whose Hatchet block enables
	// the worker.
	Config config.Config
	// Registry maps action names to the steps this worker runs.
	Registry *Registry
	// Probe reads the host, for the labels a registration advertises.
	Probe hostinfo.Probe
	// Log receives the worker's diagnostics.
	Log *slog.Logger
	// TLS is the Pomerium client certificate and trust store; nil builds it
	// from the configuration's control plane TLS.
	TLS *tls.Config
	// Transport replaces the default gRPC dial options with an opaque
	// DialConfig (for in-process tests outside package hatchet).
	Transport *DialConfig
	// DialOptions replace the defaults, for an in-process test inside package hatchet.
	DialOptions []grpc.DialOption
	// Dial opens a connection; nil is grpc.NewClient.
	Dial func(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error)
	// RunningJobs optionally returns live per-job resource accounting sampled
	// from running sandboxes (via machine.ResourceMeter) so advertised Hatchet
	// headroom deducts real active consumption instead of passing nil.
	RunningJobs func(ctx context.Context) []hostinfo.Job
	// PressureGate optionally supplies a shared stateful PSI + swap-in
	// hysteresis gate. When nil, NewWorker builds one from cfg.PressureSettings().
	PressureGate *hostinfo.PressureGate
	// OnPressureYield optionally checkpoints the active step before cancelling
	// it with YieldFor under sustained host pressure, returning a resume snapshot ref.
	OnPressureYield func(ctx context.Context, taskRunID, reason string) string
	// Now optionally supplies the clock for pressure hysteresis evaluation.
	Now func() time.Time
	// Telemetry optionally records correlated OTLP spans forwarded via Control Plane.
	Telemetry cp.SpanRecorder
}

// Worker is one Hatchet worker: it registers over Pomerium downstream_mtls,
// listens for its steps, heartbeats, reports each step's start and outcome,
// and deregisters on shutdown.
type Worker struct {
	opts  Options
	log   *slog.Logger
	slots int

	mu       sync.Mutex
	conn     *grpc.ClientConn
	workerID string
	tenantID string
	// labels are the labels a heartbeat advertises now; capability are
	// the labels that never change; advertisedDynamic tracks pack_* and
	// baseline_* keys currently advertised to Hatchet so removed entries
	// are cleared on the next heartbeat; lastPublishedWorkerID and
	// lastPublishedLabels cache the last successfully upserted label
	// snapshot so unchanged heartbeats skip UpsertWorkerLabels. All are
	// guarded by mu.
	labels                 WorkerLabels
	capability             WorkerLabels
	baselineStateOverrides map[string]string
	advertisedDynamic      map[string]struct{}
	lastPublishedWorkerID  string
	lastPublishedLabels    map[string]*dispatcher.WorkerLabels
	pressureGate           *hostinfo.PressureGate
	cancels                map[string]context.CancelCauseFunc
	stepOrder              []string
	running                sync.WaitGroup

	listenReset     chan struct{}
	useLegacyListen atomic.Bool
	listenStarted   atomic.Int64
	heartbeats      atomic.Int64
	steps           atomic.Int64
}

// NewWorker builds the worker for opt.Config. It reads the host for the
// labels it advertises and refuses a configuration without Hatchet, without
// deploy_env, and without steps.
func NewWorker(opt Options) (*Worker, error) {
	return NewWorkerWithContext(context.Background(), opt)
}

// NewWorkerWithContext builds the worker for opt.Config, propagating ctx to
// any initial host/running-job probes.
func NewWorkerWithContext(ctx context.Context, opt Options) (*Worker, error) {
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
		opt.Probe = &hostinfo.Sampler{
			Slice:            cfg.CgroupSettings().Slice,
			PackDir:          cfg.Smolvm.PackDir,
			ConfiguredPacks:  cfg.Smolvm.Packs,
			DisableBaselines: cfg.Backend == config.BackendK8sSandbox,
		}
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
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	pg := opt.PressureGate
	if pg == nil {
		pcfg := cfg.PressureSettings()
		pg = hostinfo.NewPressureGate(hostinfo.PressureConfig{
			HighPct:           pcfg.HighPct,
			RecoveryPct:       pcfg.RecoveryPct,
			SwapInPagesPerSec: pcfg.SwapInPagesPerSec,
			YieldAfter:        time.Duration(pcfg.YieldAfter.Nanoseconds()),
		}, nowFn)
	}
	capLabels := BuildCapabilityLabels(cfg, snap)
	var running []hostinfo.Job
	if opt.RunningJobs != nil {
		running = opt.RunningJobs(ctx)
	}
	initLabels, _ := ApplyHeadroomWithRunning(cloneLabels(capLabels), cfg, snap, running, pg, nowFn())
	return &Worker{
		opts:                   opt,
		log:                    opt.Log.With(slog.String("component", "hatchet-worker"), slog.String("deploy_env", cfg.DeployEnv)),
		labels:                 initLabels,
		capability:             capLabels,
		baselineStateOverrides: map[string]string{},
		advertisedDynamic:      map[string]struct{}{},
		pressureGate:           pg,
		slots:                  max(1, cfg.Slots(snap.CPUs, snap.MemTotalGiB)),
		cancels:                map[string]context.CancelCauseFunc{},
		listenReset:            make(chan struct{}, 1),
	}, nil
}

func cloneLabels(l WorkerLabels) WorkerLabels {
	if len(l.Packs) > 0 {
		l.Packs = slices.Clone(l.Packs)
	}
	if len(l.Baselines) > 0 {
		l.Baselines = maps.Clone(l.Baselines)
	}
	if len(l.BaselineOSHashes) > 0 {
		l.BaselineOSHashes = maps.Clone(l.BaselineOSHashes)
	}
	if len(l.BaselineStates) > 0 {
		l.BaselineStates = maps.Clone(l.BaselineStates)
	}
	if len(l.Extra) > 0 {
		l.Extra = maps.Clone(l.Extra)
	}
	return l
}

// Labels is what this worker advertises now: its capabilities, and the
// headroom and pressure its newest heartbeat carried.
func (w *Worker) Labels() WorkerLabels {
	w.mu.Lock()
	defer w.mu.Unlock()
	return cloneLabels(w.labels)
}

// CapabilityLabels is what this worker is, apart from how full it is: the
// labels a step's capability predicates are matched against.
func (w *Worker) CapabilityLabels() WorkerLabels {
	w.mu.Lock()
	defer w.mu.Unlock()
	return cloneLabels(w.capability)
}

// Slots is how many steps it runs at once.
func (w *Worker) Slots() int { return w.slots }

// RefreshLabels reads the host and re-advertises what changes as it fills
// up: the free CPU, memory and disk, and the live PSI pressure and gate.
// A host that cannot be read keeps the labels it had, and returns why. It
// is what each periodic heartbeat calls, so a worker that filled up since
// it registered no longer claims headroom, and a worker whose gate closed
// no longer claims to take work.
func (w *Worker) RefreshLabels() (WorkerLabels, error) {
	snap, err := w.opts.Probe.Snapshot(w.opts.Config.DiskPath)
	if err != nil {
		return w.Labels(), fmt.Errorf("hatchet: refresh the host's labels: %w", err)
	}
	return w.RefreshLabelsFrom(snap), nil
}

// RefreshLabelsFrom re-advertises the host as the caller already read it,
// deducting live running-sandbox consumption and evaluating PSI hysteresis.
func (w *Worker) RefreshLabelsFrom(snap hostinfo.Snapshot) WorkerLabels {
	labels, _ := w.RefreshLabelsFromWithPressure(context.Background(), snap)
	return labels
}

// RefreshLabelsFromWithPressure refreshes live headroom and PSI hysteresis
// state from snap and returns both updated WorkerLabels and PressureState.
func (w *Worker) RefreshLabelsFromWithPressure(ctx context.Context, snap hostinfo.Snapshot) (WorkerLabels, hostinfo.PressureState) {
	var running []hostinfo.Job
	if w.opts.RunningJobs != nil {
		running = w.opts.RunningJobs(ctx)
	}
	nowFn := w.opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	w.mu.Lock()
	fresh, pstate := ApplyHeadroomWithRunning(cloneLabels(w.capability), w.opts.Config, snap, running, w.pressureGate, nowFn())
	w.applyBaselineOverridesLocked(&fresh)
	w.labels = fresh
	out := cloneLabels(fresh)
	w.mu.Unlock()
	return out, pstate
}

// RefreshLabelsWithPressure snapshots the host, refreshes headroom/PSI
// hysteresis, and returns both updated WorkerLabels and PressureState.
func (w *Worker) RefreshLabelsWithPressure(ctx context.Context) (WorkerLabels, hostinfo.PressureState, error) {
	snap, err := w.opts.Probe.Snapshot(w.opts.Config.DiskPath)
	if err != nil {
		return w.Labels(), hostinfo.PressureState{}, fmt.Errorf("hatchet: refresh the host's labels: %w", err)
	}
	labels, pstate := w.RefreshLabelsFromWithPressure(ctx, snap)
	return labels, pstate, nil
}

func (w *Worker) applyBaselineOverridesLocked(l *WorkerLabels) {
	if len(w.baselineStateOverrides) == 0 {
		return
	}
	if l.BaselineStates == nil {
		l.BaselineStates = make(map[string]string, len(w.baselineStateOverrides))
	}
	for name, state := range w.baselineStateOverrides {
		if strings.TrimSpace(state) != "" {
			l.BaselineStates[name] = state
		}
	}
}

// SetBaselineState sets (or clears when state == "") a dynamic runtime
// lifecycle state override (such as BaselineStateWarming) for baseline name
// and immediately publishes the updated labels via UpsertWorkerLabels when
// connected to Hatchet.
func (w *Worker) SetBaselineState(ctx context.Context, name, state string) error {
	n := strings.TrimSpace(name)
	if n == "" {
		n = w.opts.Config.Hatchet.EffectiveBaselineName()
	}
	s := strings.TrimSpace(state)
	w.mu.Lock()
	if w.baselineStateOverrides == nil {
		w.baselineStateOverrides = map[string]string{}
	}
	if s == "" {
		delete(w.baselineStateOverrides, n)
	} else {
		w.baselineStateOverrides[n] = s
	}
	if s != "" {
		if w.labels.BaselineStates == nil {
			w.labels.BaselineStates = map[string]string{}
		}
		w.labels.BaselineStates[n] = s
	} else if w.labels.BaselineStates != nil {
		if strings.TrimSpace(w.labels.Baselines[n]) != "" {
			w.labels.BaselineStates[n] = BaselineStateFresh
		} else {
			w.labels.BaselineStates[n] = BaselineStateMissing
		}
	}
	labels := cloneLabels(w.labels)
	conn := w.conn
	w.mu.Unlock()

	if conn == nil {
		return nil
	}
	return w.upsertLabels(ctx, dispatcher.NewDispatcherClient(conn), labels)
}

// RefreshAndUpsertLabels re-reads hostinfo (including disk baseline.json files),
// applies active runtime baseline state overrides, and immediately pushes the
// updated labels via UpsertWorkerLabels when connected to Hatchet.
func (w *Worker) RefreshAndUpsertLabels(ctx context.Context) (WorkerLabels, error) {
	labels, _, err := w.RefreshLabelsWithPressure(ctx)
	if err != nil {
		return labels, err
	}
	conn := w.Conn()
	if conn == nil {
		return labels, nil
	}
	if uerr := w.upsertLabels(ctx, dispatcher.NewDispatcherClient(conn), labels); uerr != nil {
		return labels, uerr
	}
	return labels, nil
}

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

// Connected reports whether the worker currently holds an active transport
// connection to Hatchet.
func (w *Worker) Connected() bool { return w.Conn() != nil }

// Conn returns the gRPC connection, for the services this worker does not
// itself call: WorkflowService, EventsService, and v1.V1Dispatcher.
func (w *Worker) Conn() *grpc.ClientConn {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn
}

func (w *Worker) setConn(c *grpc.ClientConn) {
	w.mu.Lock()
	w.conn = c
	w.mu.Unlock()
}

// CloseConn clears and closes any active gRPC connection so subsequent Connect
// calls establish a fresh transport instead of reusing a closing client.
func (w *Worker) CloseConn() error {
	w.mu.Lock()
	c := w.conn
	w.conn = nil
	w.mu.Unlock()
	if c != nil {
		return c.Close()
	}
	return nil
}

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
	if w.opts.Transport != nil && len(w.opts.Transport.opts) > 0 {
		opts = w.opts.Transport.opts
	}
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
	w.setConn(conn)
	return nil
}

// target is the gRPC target for a Hatchet or Pomerium URL: host:port, adding
// standard HTTP/HTTPS default ports when the URL omits one.
func target(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		if u.Port() == "" {
			switch u.Scheme {
			case "https":
				return net.JoinHostPort(u.Hostname(), "443")
			case "http":
				return net.JoinHostPort(u.Hostname(), "80")
			}
		}
		return u.Host
	}
	s := strings.TrimPrefix(strings.TrimPrefix(raw, "https://"), "http://")
	if i := strings.IndexByte(s, '/'); i >= 0 {
		s = s[:i]
	}
	return s
}

// Run registers, listens, heartbeats and deregisters until ctx ends. It
// returns nil on a clean shutdown.
func (w *Worker) Run(ctx context.Context) error {
	if w.Conn() == nil {
		if err := w.Connect(ctx); err != nil {
			return err
		}
	}
	defer func() {
		_ = w.CloseConn()
	}()
	client := dispatcher.NewDispatcherClient(w.Conn())

	if err := w.registerUntilReady(ctx, client); err != nil {
		return err
	}
	w.log.Info("registered with hatchet",
		slog.String("worker_id", w.WorkerID()),
		slog.String("tenant_id", w.TenantID()),
		slog.Any("labels", w.Labels().Map()),
		slog.Any("actions", w.Actions()),
		slog.Int("slots", w.slots))

	listenCtx, stopListen := context.WithCancel(ctx)
	defer stopListen()
	listenDone := make(chan struct{})
	go func() {
		defer close(listenDone)
		w.listenLoop(ctx, listenCtx, client)
	}()

	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeatLoop(ctx, client)
	}()

	<-ctx.Done()
	stopListen()
	<-listenDone
	w.running.Wait()
	w.deregister(ctx, client)
	<-heartbeatDone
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
	default:
		return false
	}
}

// register one time: advertises actions, slots, capability and sticky
// labels, and verifies the engine registered this worker for this worker's
// deploy_env and, when configured, its tenant.
func (w *Worker) register(ctx context.Context, client dispatcher.DispatcherClient) error {
	cfg := w.opts.Config
	labels := w.Labels()
	if labels.DeployEnv != cfg.DeployEnv {
		return fmt.Errorf("hatchet: worker deploy_env mismatch (%q vs %q)", labels.DeployEnv, cfg.DeployEnv)
	}
	protoLabels := protoLabelsOf(labels)
	durableSlots := max(w.slots*4, 16)
	req := &dispatcher.WorkerRegisterRequest{
		WorkerName: cfg.WorkerID,
		Actions:    w.Actions(),
		SlotConfig: map[string]int32{
			"default": int32(w.slots),      // #nosec G115 -- a host's run slots fit an int32
			"durable": int32(durableSlots), // #nosec G115 -- Hatchet v1 durable tasks (verify_gate, HITL waits) require explicit durable slots
		},
		Labels: protoLabels,
		RuntimeInfo: &dispatcher.RuntimeInfo{
			Language: dispatcher.SDKS_GO.Enum(),
			Os:       &labels.OS,
		},
	}
	cctx, cancel := callContext(ctx, HeartbeatTimeout)
	resp, err := client.Register(cctx, req)
	cancel()
	if status.Code(err) == codes.InvalidArgument {
		// Older engines before v0.78.23 reject slot_config and accept deprecated slots.
		req.SlotConfig = nil
		req.Slots = new(int32(w.slots)) // #nosec G115 -- a host's run slots fit an int32
		cctx, cancel = callContext(ctx, HeartbeatTimeout)
		resp, err = client.Register(cctx, req)
		cancel()
	}
	if err != nil {
		return fmt.Errorf("hatchet: register: %w", err)
	}
	if resp.GetWorkerId() == "" {
		return errors.New("hatchet: register: the engine named no worker")
	}
	if cfg.Hatchet.TenantID != "" && resp.GetTenantId() != cfg.Hatchet.TenantID {
		return fmt.Errorf("hatchet: registered to tenant %q, not the configured %q", resp.GetTenantId(), cfg.Hatchet.TenantID)
	}
	w.mu.Lock()
	w.workerID, w.tenantID = resp.GetWorkerId(), resp.GetTenantId()
	w.advertisedDynamic = dynamicCapabilityKeys(protoLabels)
	w.lastPublishedWorkerID = ""
	w.lastPublishedLabels = nil
	w.mu.Unlock()
	return nil
}

func isDynamicCapabilityKey(k string) bool {
	return strings.HasPrefix(k, "pack_") || strings.HasPrefix(k, "baseline_")
}

func dynamicCapabilityKeys(m map[string]*dispatcher.WorkerLabels) map[string]struct{} {
	out := make(map[string]struct{})
	for k := range m {
		if isDynamicCapabilityKey(k) {
			out[k] = struct{}{}
		}
	}
	return out
}

// protoLabelsOf renders labels for the engine, preserving numeric types as
// IntValue so Hatchet's >=/<= comparators evaluate numerically. Fractional
// labels (gpu_vram_gib and psi_*_avg10) are encoded as fixed-point IntValue
// scaled by [NumericLabelScale] (100, i.e., hundredths); pack_<slug> and
// baseline_<slug> labels are encoded as scalar StrValue.
func protoLabelsOf(labels WorkerLabels) map[string]*dispatcher.WorkerLabels {
	flat := labels.Map()
	out := make(map[string]*dispatcher.WorkerLabels, len(flat))
	for k, v := range flat {
		switch k {
		case "gpu_vram_gib":
			vram := labels.GPUVRAMGiB
			if !labels.hasGPU() {
				vram = 0
			}
			iv := ScaleNumericLabel(vram)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
			continue
		case "psi_cpu_avg10":
			iv := scalePSILabel(labels.PSICPUAvg10, labels.PressureKnown, labels.Pressure)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
			continue
		case "psi_mem_avg10":
			iv := scalePSILabel(labels.PSIMemAvg10, labels.PressureKnown, labels.Pressure)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
			continue
		case "psi_io_avg10":
			iv := scalePSILabel(labels.PSIIOAvg10, labels.PressureKnown, labels.Pressure)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
			continue
		}
		switch n := v.(type) {
		case int:
			iv := clampInt32(int64(n))
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
		case int32:
			iv := n
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
		case int64:
			iv := clampInt32(n)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
		case float64:
			iv := ScaleNumericLabel(n)
			out[k] = &dispatcher.WorkerLabels{IntValue: &iv}
		default:
			s := fmt.Sprint(v)
			out[k] = &dispatcher.WorkerLabels{StrValue: &s}
		}
	}
	return out
}

func clampInt32(n int64) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < math.MinInt32 {
		return math.MinInt32
	}
	return int32(n)
}

func (w *Worker) triggerListenReset() {
	if w.listenReset == nil {
		return
	}
	select {
	case w.listenReset <- struct{}{}:
	default:
	}
}

// heartbeatLoop renews the worker's presence until ctx ends, advertising
// the host's live headroom and PSI pressure on every beat rather than only
// the labels it registered with (adaptive-resource-allocation).
func (w *Worker) heartbeatLoop(ctx context.Context, client dispatcher.DispatcherClient) {
	t := time.NewTicker(HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		labels, pstate, rerr := w.RefreshLabelsWithPressure(ctx)
		if rerr != nil && ctx.Err() == nil {
			w.log.Warn("heartbeat keeps the labels it had", slog.String("error", Redact(rerr.Error())))
		} else if pstate.ShouldYield {
			if yieldedID := w.yieldNewestStep(ctx, pstate.DeferralReason); yieldedID != "" {
				w.log.Warn("yielded active hatchet step under sustained host pressure",
					slog.String("task_run", yieldedID),
					slog.String("reason", pstate.DeferralReason),
					slog.Duration("sustained_for", pstate.SustainedFor),
				)
				if w.pressureGate != nil {
					w.pressureGate.MarkYielded()
				}
			}
		}
		// The engine's HeartbeatRequest carries no labels: the live
		// headroom and pressure go to an engine that serves label
		// upserts, and are logged for every beat regardless.
		w.log.Debug("heartbeat", slog.Any("labels", labels.Map()))
		if err := w.upsertLabels(ctx, client, labels); err != nil && ctx.Err() == nil {
			w.log.Warn("hatchet did not take the live labels", slog.String("error", Redact(err.Error())))
		}
		cctx, cancel := callContext(ctx, HeartbeatTimeout)
		_, err := client.Heartbeat(cctx, &dispatcher.HeartbeatRequest{
			WorkerId:    w.WorkerID(),
			HeartbeatAt: timestamppb.Now(),
		})
		cancel()
		if err != nil {
			code := status.Code(err)
			if code == codes.Unimplemented {
				return
			}
			if code == codes.FailedPrecondition || code == codes.NotFound {
				if ctx.Err() == nil {
					w.log.Warn("hatchet heartbeat rejected; restarting action listener",
						slog.String("code", code.String()), slog.String("error", Redact(err.Error())))
					w.triggerListenReset()
				}
				continue
			}
			if ctx.Err() == nil {
				w.log.Warn("hatchet heartbeat failed", slog.String("error", Redact(err.Error())))
			}
			continue
		}
		w.heartbeats.Add(1)
	}
}

// upsertLabels publishes the worker's live labels to the engine when they
// differ from the last successfully published snapshot for the current
// workerID; an engine that does not serve label upserts is not an error. Any
// previously advertised pack_* or baseline_* key that is no longer present is
// cleared with an empty StrValue so the engine stops matching stale entries.
func (w *Worker) upsertLabels(ctx context.Context, client dispatcher.DispatcherClient, labels WorkerLabels) error {
	baseLabels := protoLabelsOf(labels)
	currentDynamic := dynamicCapabilityKeys(baseLabels)
	protoLabels := cloneProtoLabels(baseLabels)

	w.mu.Lock()
	wid := w.workerID
	if wid == "" {
		w.mu.Unlock()
		return nil
	}
	for prevKey := range w.advertisedDynamic {
		if _, stillPresent := currentDynamic[prevKey]; !stillPresent {
			empty := ""
			protoLabels[prevKey] = &dispatcher.WorkerLabels{StrValue: &empty}
		}
	}
	if w.lastPublishedWorkerID == wid && w.lastPublishedLabels != nil && protoLabelsEqual(protoLabels, w.lastPublishedLabels) {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	cctx, cancel := callContext(ctx, HeartbeatTimeout)
	defer cancel()
	_, err := client.UpsertWorkerLabels(cctx, &dispatcher.UpsertWorkerLabelsRequest{
		WorkerId: wid,
		Labels:   protoLabels,
	})
	if err != nil {
		w.mu.Lock()
		if w.workerID == wid {
			w.lastPublishedWorkerID = ""
			w.lastPublishedLabels = nil
		}
		w.mu.Unlock()
		if status.Code(err) == codes.Unimplemented || status.Code(err) == codes.NotFound {
			return nil
		}
		return err
	}
	w.mu.Lock()
	if w.workerID == wid {
		w.advertisedDynamic = currentDynamic
		w.lastPublishedWorkerID = wid
		// Store baseLabels (without one-shot empty-string clear keys) because
		// w.advertisedDynamic no longer tracks removed keys; subsequent
		// unchanged heartbeats compute baseLabels and match immediately.
		w.lastPublishedLabels = baseLabels
	}
	w.mu.Unlock()
	return nil
}

func protoLabelEqual(a, b *dispatcher.WorkerLabels) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if (a.StrValue == nil) != (b.StrValue == nil) {
		return false
	}
	if a.StrValue != nil && *a.StrValue != *b.StrValue {
		return false
	}
	if (a.IntValue == nil) != (b.IntValue == nil) {
		return false
	}
	if a.IntValue != nil && *a.IntValue != *b.IntValue {
		return false
	}
	return true
}

func protoLabelsEqual(a, b map[string]*dispatcher.WorkerLabels) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !protoLabelEqual(av, bv) {
			return false
		}
	}
	return true
}

func cloneProtoLabels(src map[string]*dispatcher.WorkerLabels) map[string]*dispatcher.WorkerLabels {
	if src == nil {
		return nil
	}
	out := make(map[string]*dispatcher.WorkerLabels, len(src))
	for k, v := range src {
		if v == nil {
			out[k] = nil
			continue
		}
		cp := &dispatcher.WorkerLabels{}
		if v.StrValue != nil {
			s := *v.StrValue
			cp.StrValue = &s
		}
		if v.IntValue != nil {
			n := *v.IntValue
			cp.IntValue = &n
		}
		out[k] = cp
	}
	return out
}
