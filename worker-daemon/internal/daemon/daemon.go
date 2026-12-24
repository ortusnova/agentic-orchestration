// Package daemon is the worker daemon: it checks in with the control
// plane, polls for jobs while it has a free run slot and room above its
// reserve and floor, runs each job in a machine, renews each job's
// lease, and reports each outcome once.
package daemon

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/egress"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// Options configures a daemon.
type Options struct {
	Config  config.Config
	Probe   hostinfo.Probe
	Backend machine.Backend
	Log     *slog.Logger
	// TLS is the client TLS of the control plane and the flows; nil
	// builds it from the configuration.
	TLS *tls.Config
	// HatchetRuntimeFactory builds the Hatchet worker when the
	// configuration enables it; nil builds NewDefaultHatchetRuntime.
	HatchetRuntimeFactory HatchetRuntimeFactory
	// YieldHook gracefully checkpoints a running sandbox before stopping and
	// deleting it under sustained host PSI pressure (Phase 3B acp-broker
	// snapshot/resume handoff). Nil proceeds with stop/delete directly.
	YieldHook YieldHook
	// Now overrides time.Now for deterministic pressure hysteresis and
	// sustained-pressure yield tests. Nil uses time.Now.
	Now func() time.Time
}

// Daemon is one worker.
type Daemon struct {
	cfg       config.Config
	probe     hostinfo.Probe
	backend   machine.Backend
	log       *slog.Logger
	tls       *tls.Config
	http      *http.Client
	cp        *cp.Client
	now       func() time.Time
	pressure  *PressureGate
	yieldHook YieldHook

	heartbeat atomic.Int64
	lease     atomic.Int64
	backendOK atomic.Bool
	wake      chan struct{}

	mu   sync.Mutex
	jobs map[string]*job
	// adopted starts each job adopted from the last start, once the
	// first check-in is done.
	adopted []func()
	wg      sync.WaitGroup

	// Unmanaged machines (started outside this daemon), as last listed, and
	// when each was first seen.
	umu       sync.Mutex
	unmanaged []protocol.Unmanaged
	firstSeen map[string]time.Time
	listedAt  time.Time

	// hatchet is the Hatchet worker runtime, nil when the
	// configuration leaves Hatchet unset.
	hatchetMu sync.Mutex
	hatchet   *HatchetRuntime

	// HatchetRuntimeFactory builds the Hatchet worker when the
	// configuration enables it; nil builds NewDefaultHatchetRuntime.
	HatchetRuntimeFactory HatchetRuntimeFactory
}

// DefaultHeartbeat is used until the first check-in answers.
const DefaultHeartbeat = 5 * time.Second

// New returns a daemon.
func New(opt Options) (*Daemon, error) {
	if opt.Probe == nil {
		opt.Probe = &hostinfo.Sampler{
			Slice:            opt.Config.CgroupSettings().Slice,
			PackDir:          opt.Config.Smolvm.PackDir,
			ConfiguredPacks:  opt.Config.Smolvm.Packs,
			DisableBaselines: opt.Config.Backend == config.BackendK8sSandbox,
		}
	}
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.Backend == nil {
		return nil, errors.New("daemon: no machine backend")
	}
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	tlsConfig := opt.TLS
	if tlsConfig == nil {
		var err error
		if tlsConfig, err = cp.TLSConfig(opt.Config.ControlPlane.TLS); err != nil {
			return nil, err
		}
	}
	client := cp.HTTPClient(tlsConfig)
	d := &Daemon{
		cfg: opt.Config, probe: opt.Probe, backend: opt.Backend, log: opt.Log, tls: tlsConfig, http: client,
		cp: &cp.Client{BaseURL: opt.Config.ControlPlane.URL, WorkerID: opt.Config.WorkerID,
			IdentityHeader: opt.Config.ControlPlane.IdentityHeader, HTTP: client},
		now:       nowFn,
		pressure:  NewPressureGate(opt.Config.PressureSettings(), nowFn),
		yieldHook: opt.YieldHook,
		wake:      make(chan struct{}, 1),
		jobs:      map[string]*job{},
	}
	d.HatchetRuntimeFactory = opt.HatchetRuntimeFactory
	d.heartbeat.Store(int64(DefaultHeartbeat))
	d.lease.Store(int64(3 * DefaultHeartbeat))
	return d, nil
}

func (d *Daemon) heartbeatInterval() time.Duration { return time.Duration(d.heartbeat.Load()) }

func (d *Daemon) leaseDuration() time.Duration { return time.Duration(d.lease.Load()) }

func (d *Daemon) jobsDir() string { return filepath.Join(d.cfg.StateDir, "jobs") }

// Run adopts the jobs the last start left, works until ctx ends, then
// leaves every running job, its machine and its state to the next start,
// reporting nothing, and returns.
func (d *Daemon) Run(ctx context.Context) error {
	if err := os.MkdirAll(d.jobsDir(), 0o700); err != nil {
		return fmt.Errorf("daemon: state_dir: %w", err)
	}
	if err := d.backend.Available(ctx); err != nil {
		d.log.Warn("machine backend unavailable; declaring no backend", slog.String("backend", d.backend.Name()), slog.String("error", err.Error()))
	} else {
		d.backendOK.Store(true)
	}
	d.log.Info("worker daemon starting",
		slog.String("worker", d.cfg.WorkerID),
		slog.String("control_plane", d.cfg.ControlPlane.URL),
		slog.Bool("hatchet_enabled", d.cfg.Hatchet != nil),
		slog.Bool("legacy_sortie_polling", d.cfg.EnableSortiePolling),
	)
	if d.cfg.Hatchet != nil {
		if err := d.startHatchet(ctx); err != nil {
			return err
		}
	}
	if !d.cfg.EnableSortiePolling {
		if d.cfg.Hatchet == nil {
			d.log.Warn("neither hatchet nor legacy enable_sortie_polling is configured; idling until shutdown")
		} else {
			d.log.Info("legacy sortie polling disabled; running Hatchet as single orchestrator")
		}
		<-ctx.Done()
		d.shutdown()
		return nil
	}
	d.adopt(ctx)
	backoff := time.Second
	for {
		err := d.checkIn(ctx)
		if err == nil {
			break
		}
		d.log.Warn("check-in failed; retrying", slog.String("error", err.Error()), slog.Duration("in", backoff))
		select {
		case <-ctx.Done():
			d.shutdown()
			return nil
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 30*time.Second)
	}
	for _, start := range d.adopted {
		start()
	}
	d.adopted = nil
	d.pollWhileFree(ctx)
	t := time.NewTimer(d.heartbeatInterval())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			d.shutdown()
			return nil
		case <-t.C:
		case <-d.wake:
			if !t.Stop() {
				select {
				case <-t.C:
				default:
				}
			}
		}
		if err := d.checkIn(ctx); err != nil && ctx.Err() == nil {
			d.log.Warn("check-in failed", slog.String("error", err.Error()))
		}
		d.pollWhileFree(ctx)
		t.Reset(d.heartbeatInterval())
	}
}

func (d *Daemon) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// reserveFor computes the proportional+floor reserve for snapshot s.
func (d *Daemon) reserveFor(s hostinfo.Snapshot) hostinfo.Reserve {
	return hostinfo.Reserve{
		CPU:     d.cfg.ReserveCPU(s.CPUs),
		MemGiB:  d.cfg.ReserveMemFor(s.MemTotalGiB),
		DiskGiB: d.cfg.FloorDiskFor(s.DiskTotalGiB),
	}
}

// runningJobsHostinfo collects live ResourceMeter stats for each running job
// without holding d.mu across I/O, returning the running job count, per-job
// hostinfo entries for non-double-counted headroom, and total allocated terms.
func (d *Daemon) runningJobsHostinfo(ctx context.Context) (int, []hostinfo.Job, protocol.Term) {
	d.mu.Lock()
	jobs := make([]*job, 0, len(d.jobs))
	for _, j := range d.jobs {
		jobs = append(jobs, j)
	}
	d.mu.Unlock()

	hostJobs := make([]hostinfo.Job, 0, len(jobs))
	var used protocol.Term
	for _, j := range jobs {
		alloc := j.getAllocated()
		used.CPU += alloc.CPU
		used.MemGiB += alloc.MemGiB
		used.DiskGiB += alloc.DiskGiB

		var actualRSSGiB, actualDiskGiB float64
		if m := j.machine(); m != nil {
			if meter, ok := m.(machine.ResourceMeter); ok {
				mctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				stats, err := meter.ResourceStats(mctx)
				cancel()
				if err == nil {
					actualRSSGiB = float64(stats.RSSBytes) / hostinfo.GiB
					actualDiskGiB = float64(stats.DiskBytes) / hostinfo.GiB
					j.observeStats(stats)
				}
			}
		}
		req := j.offer.Job.Requires
		hostJobs = append(hostJobs, hostinfo.Job{
			AllocatedCPU:  alloc.CPU,
			MinMemGiB:     req.MemGiB.Min,
			ActualRSSGiB:  actualRSSGiB,
			MinDiskGiB:    req.DiskGiB.Min,
			ActualDiskGiB: actualDiskGiB,
		})
	}
	return len(jobs), hostJobs, used
}

// headroom computes non-double-counted 3-axis live headroom from s using live
// per-job ResourceMeter readings and proportional+floor host reserves.
func (d *Daemon) headroom(ctx context.Context, s hostinfo.Snapshot) (hostinfo.Headroom, int, protocol.Term) {
	res := d.reserveFor(s)
	n, jobs, used := d.runningJobsHostinfo(ctx)
	return s.Headroom(res, jobs), n, used
}

// floor2 rounds down to hundredths, never below zero, so the daemon
// never declares more than it has.
func floor2(x float64) float64 {
	if x <= 0 {
		return 0
	}
	return math.Floor(x*100+1e-9) / 100
}

// Free is what the daemon declares free using non-double-counted 3-axis live
// hostinfo headroom (incorporating live per-job ResourceMeter RSS/disk usage
// and non-sandbox CPU load).
func (d *Daemon) Free(s hostinfo.Snapshot) protocol.Free {
	h, _, _ := d.headroom(context.Background(), s)
	return protocol.Free{
		CPU:     floor2(h.CPU),
		MemGiB:  floor2(h.MemGiB),
		DiskGiB: floor2(h.DiskGiB),
	}
}

// runSlots is how many jobs run at once on the host of snapshot s.
func (d *Daemon) runSlots(s hostinfo.Snapshot) int { return d.cfg.Slots(s.CPUs, s.MemTotalGiB) }

// isK8sSandbox reports whether this daemon runs the Kubernetes agent-sandbox
// (gVisor) backend rather than local smolvm.
func (d *Daemon) isK8sSandbox() bool {
	return d.cfg.Backend == config.BackendK8sSandbox || d.backend.Name() == config.BackendK8sSandbox
}

// offerRequiresNested reports whether r asks for nested virtualization via
// either legacy capabilities or structured predicates.
func offerRequiresNested(r protocol.Requires) bool {
	return slices.Contains(r.Capabilities, CapabilityNested) ||
		(r.Predicates != nil && r.Predicates.Nested != nil && *r.Predicates.Nested)
}

// Declaration is the check-in body for snapshot s, including non-double-counted
// live headroom and the stateful PSI + swap-in hysteresis gate status.
func (d *Daemon) Declaration(s hostinfo.Snapshot) protocol.Declaration {
	ps := d.pressure.Evaluate(s)
	return d.declarationFor(context.Background(), s, ps)
}

func (d *Daemon) declarationFor(ctx context.Context, s hostinfo.Snapshot, ps PressureState) protocol.Declaration {
	h, running, used := d.headroom(ctx, s)
	backends := []string{}
	if d.backendOK.Load() {
		backends = append(backends, d.backend.Name())
	}
	kvm := s.KVM
	nested := s.Nested && (d.cfg.Smolvm.Nested == nil || *d.cfg.Smolvm.Nested)
	if d.isK8sSandbox() {
		kvm = false
		nested = false
	}
	decl := protocol.Declaration{
		OS:        s.OS,
		Arch:      s.Arch,
		KVM:       kvm,
		Nested:    nested,
		Backends:  backends,
		RunSlots:  d.runSlots(s),
		Running:   running,
		Free:      protocol.Free{CPU: floor2(h.CPU), MemGiB: floor2(h.MemGiB), DiskGiB: floor2(h.DiskGiB)},
		Used:      protocol.Free(used),
		Unmanaged: d.unmanagedSeen(),
		DeployEnv: d.cfg.DeployEnv,
	}
	if ps.Available {
		open := ps.Open
		decl.Pressure = ps.Level
		decl.PressureGateOpen = &open
		decl.DeferralReason = ps.DeferralReason
	}
	return decl
}

func (d *Daemon) observePressureTransition(ps PressureState) {
	if !ps.Available || !ps.Transitioned {
		return
	}
	if !ps.Open {
		d.log.Warn("pressure admission gate paused",
			slog.String("resource_event", "admission_deferred"),
			slog.String("worker_id", d.cfg.WorkerID),
			slog.String("deploy_env", d.cfg.DeployEnv),
			slog.String("pressure", ps.Level),
			slog.Bool("pressure_gate_open", false),
			slog.String("deferral_reason", ps.DeferralReason))
	} else {
		d.log.Info("pressure admission gate recovered",
			slog.String("worker_id", d.cfg.WorkerID),
			slog.String("deploy_env", d.cfg.DeployEnv),
			slog.String("pressure", ps.Level),
			slog.Bool("pressure_gate_open", true))
	}
}

func (d *Daemon) logAdmissionDeferral(jobID string, attempt int, reason, axis string, need, have float64) {
	attrs := []slog.Attr{
		slog.String("resource_event", "admission_deferred"),
		slog.String("worker_id", d.cfg.WorkerID),
		slog.String("deploy_env", d.cfg.DeployEnv),
		slog.String("deferral_reason", reason),
	}
	if jobID != "" {
		attrs = append(attrs, slog.String("job_id", jobID), slog.Int("attempt", attempt))
	}
	if axis != "" {
		attrs = append(attrs, slog.String("axis", axis))
	}
	if need > 0 || have > 0 {
		attrs = append(attrs, slog.Float64("need", need), slog.Float64("have", have))
	}
	d.log.LogAttrs(context.Background(), slog.LevelInfo, "admission deferred", attrs...)
}

// CheckPressure samples the host, updates the stateful PSI hysteresis gate,
// and triggers sustained-pressure lowest-priority yield when due.
func (d *Daemon) CheckPressure(ctx context.Context) (PressureState, error) {
	s, err := d.probe.Snapshot(d.cfg.DiskPath)
	if err != nil {
		return PressureState{}, err
	}
	ps := d.pressure.Evaluate(s)
	d.observePressureTransition(ps)
	if ps.ShouldYield {
		d.yieldLowestPriority(ctx, ps.DeferralReason)
	}
	return ps, nil
}

func (d *Daemon) checkIn(ctx context.Context) error {
	s, err := d.probe.Snapshot(d.cfg.DiskPath)
	if err != nil {
		return err
	}
	ps := d.pressure.Evaluate(s)
	d.observePressureTransition(ps)
	if ps.ShouldYield {
		d.yieldLowestPriority(ctx, ps.DeferralReason)
	}
	d.listUnmanaged(ctx)
	t, err := d.cp.CheckIn(ctx, d.declarationFor(ctx, s, ps))
	if err != nil {
		return err
	}
	d.heartbeat.Store(int64(time.Duration(t.HeartbeatMS) * time.Millisecond))
	if t.LeaseMS > 0 {
		d.lease.Store(int64(time.Duration(t.LeaseMS) * time.Millisecond))
	}
	return nil
}

func fits(f protocol.Free, cpu, mem, disk float64) bool {
	return f.CPU >= cpu && f.MemGiB >= mem && f.DiskGiB >= disk
}

func (d *Daemon) solveFor(req protocol.Requires, h hostinfo.Headroom) protocol.Allocation {
	cpuBeforeNonSandbox := max(0, h.TotalCPU-h.Reserve.CPU-h.AllocatedCPU)
	policy := protocol.Policy{NonSandboxCPU: h.NonSandboxCPU}
	if h.NonSandboxCPU > 0 && cpuBeforeNonSandbox < req.CPU.Min {
		policy.NonSandboxCPU = 0
	}
	return protocol.SolveAllocation(protocol.AllocationInput{
		Requires: req,
		Headroom: protocol.Term{
			CPU:     cpuBeforeNonSandbox,
			MemGiB:  h.MemGiB,
			DiskGiB: h.DiskGiB,
		},
		Policy: policy,
	})
}

// pollWhileFree polls while the pressure gate is open, a run slot is free,
// and the free resources it would declare hold the smallest configured job.
func (d *Daemon) pollWhileFree(ctx context.Context) {
	for ctx.Err() == nil {
		if !d.backendOK.Load() {
			return
		}
		s, err := d.probe.Snapshot(d.cfg.DiskPath)
		if err != nil {
			d.log.Warn("cannot read the host", slog.String("error", err.Error()))
			return
		}
		ps := d.pressure.Evaluate(s)
		d.observePressureTransition(ps)
		if ps.ShouldYield {
			d.yieldLowestPriority(ctx, ps.DeferralReason)
		}
		if !ps.Open {
			d.logAdmissionDeferral("", 0, ps.DeferralReason, "pressure", 0, 0)
			return
		}
		h, n, _ := d.headroom(ctx, s)
		if n >= d.runSlots(s) {
			return
		}
		free := protocol.Free{CPU: floor2(h.CPU), MemGiB: floor2(h.MemGiB), DiskGiB: floor2(h.DiskGiB)}
		sj := d.cfg.SmallestJob
		if !fits(free, sj.CPU, sj.MemGiB, sj.DiskGiB) {
			switch {
			case free.MemGiB < sj.MemGiB:
				d.logAdmissionDeferral("", 0, protocol.ReasonReserveMem, protocol.AxisMem, sj.MemGiB, free.MemGiB)
			case free.DiskGiB < sj.DiskGiB:
				d.logAdmissionDeferral("", 0, protocol.ReasonReserveDisk, protocol.AxisDisk, sj.DiskGiB, free.DiskGiB)
			case free.CPU < sj.CPU:
				reason := protocol.ReasonReserveCPU
				if h.NonSandboxCPU > 0 && max(0, h.TotalCPU-h.Reserve.CPU-h.AllocatedCPU) >= sj.CPU {
					reason = protocol.ReasonNonSandboxCPU
				}
				d.logAdmissionDeferral("", 0, reason, protocol.AxisCPU, sj.CPU, free.CPU)
			}
			d.log.Debug("not polling: less free than the smallest job needs",
				slog.Float64("free_cpu", free.CPU), slog.Float64("free_mem_gib", free.MemGiB), slog.Float64("free_disk_gib", free.DiskGiB))
			return
		}
		offer, err := d.cp.Poll(ctx)
		switch {
		case errors.Is(err, cp.ErrNotCheckedIn):
			if err := d.checkIn(ctx); err != nil {
				d.log.Warn("check-in failed", slog.String("error", err.Error()))
			}
			return
		case err != nil:
			if ctx.Err() == nil {
				d.log.Warn("poll failed", slog.String("error", err.Error()))
			}
			return
		case offer == nil:
			return
		}
		d.accept(offer)
	}
}

func jobKey(id string, attempt int) string { return fmt.Sprintf("%s#%d", id, attempt) }

// refusal says why the daemon will not start an offered job (or ""), and when
// admitted returns the dynamic 3-axis allocation solved between {min, max}.
func (d *Daemon) refusal(o *protocol.Offer) (protocol.Allocation, string) {
	// A policy that does not parse never runs, so it never widens egress.
	if _, err := egress.Parse(o.Run.Egress); err != nil {
		return protocol.Allocation{}, err.Error()
	}
	if o.Run.Backend != d.backend.Name() {
		return protocol.Allocation{}, fmt.Sprintf("run.backend %q is not served by this worker (it runs %s)", o.Run.Backend, d.backend.Name())
	}
	if d.isK8sSandbox() {
		if offerRequiresNested(o.Job.Requires) {
			return protocol.Allocation{}, "k8s-sandbox backend does not support nested virtualization"
		}
	} else {
		if _, err := d.cfg.Smolvm.Pack(o.Run.Image); err != nil {
			return protocol.Allocation{}, err.Error()
		}
	}
	if o.Run.Harness == protocol.HarnessAgyACP {
		return protocol.Allocation{}, "run.harness \"agy-acp\" was removed in control-plane-acp-gateway; route ACP sessions through acp-gateway"
	}
	if err := d.validateSandboxTunnelOffer(o); err != nil {
		return protocol.Allocation{}, err.Error()
	}
	s, err := d.probe.Snapshot(d.cfg.DiskPath)
	if err != nil {
		return protocol.Allocation{}, "cannot read the host: " + err.Error()
	}
	ps := d.pressure.Evaluate(s)
	d.observePressureTransition(ps)
	if !ps.Open {
		d.logAdmissionDeferral(o.Job.ID, o.Job.Attempt, ps.DeferralReason, "pressure", 0, 0)
		return protocol.Allocation{}, fmt.Sprintf("%s: host pressure gate closed", ps.DeferralReason)
	}
	h, n, _ := d.headroom(context.Background(), s)
	if n >= d.runSlots(s) {
		return protocol.Allocation{}, fmt.Sprintf("all %d run slots are in use", d.runSlots(s))
	}
	if reason := protocol.RequireRefusal(o.Job.Requires); reason != "" {
		d.logAdmissionDeferral(o.Job.ID, o.Job.Attempt, protocol.ReasonInvalidRequires, "", 0, 0)
		return protocol.Allocation{}, reason
	}
	if o.Job.Requires.Predicates != nil && !o.Job.Requires.Predicates.Matches(d.declarationFor(context.Background(), s, ps)) {
		return protocol.Allocation{}, "the job's capability predicates do not match this worker"
	}
	alloc := d.solveFor(o.Job.Requires, h)
	if !alloc.Admitted() {
		for _, sf := range alloc.Deferred {
			d.logAdmissionDeferral(o.Job.ID, o.Job.Attempt, sf.Reason, sf.Axis, sf.Need, sf.Have)
		}
		sf := alloc.Deferred[0]
		switch sf.Axis {
		case protocol.AxisMem:
			return protocol.Allocation{}, fmt.Sprintf("%s: the job needs %g GiB memory; %g GiB is free above the %g GiB reserve",
				sf.Reason, sf.Need, floor2(sf.Have), h.Reserve.MemGiB)
		case protocol.AxisDisk:
			return protocol.Allocation{}, fmt.Sprintf("%s: the job needs %g GiB disk; %g GiB is free above the %g GiB floor",
				sf.Reason, sf.Need, floor2(sf.Have), h.Reserve.DiskGiB)
		case protocol.AxisCPU:
			return protocol.Allocation{}, fmt.Sprintf("%s: the job needs %g CPUs; %g are free",
				sf.Reason, sf.Need, floor2(sf.Have))
		default:
			return protocol.Allocation{}, sf.String()
		}
	}
	return alloc, ""
}

func (d *Daemon) accept(o *protocol.Offer) {
	key := jobKey(o.Job.ID, o.Job.Attempt)
	log := d.log.With(slog.String("job", o.Job.ID), slog.Int("attempt", o.Job.Attempt))
	d.mu.Lock()
	_, dup := d.jobs[key]
	d.mu.Unlock()
	if dup {
		log.Warn("offered a job attempt this worker already runs; ignoring")
		return
	}
	fj, err := flows.New(o, d.http, d.tls)
	var alloc protocol.Allocation
	reason := ""
	if err != nil {
		reason = err.Error()
	} else {
		alloc, reason = d.refusal(o)
	}
	if reason != "" {
		log.Warn("not starting the job", slog.String("reason", reason))
		d.wg.Go(func() {
			d.report(log, o.Job.ID, o.Job.Attempt, protocol.Report{Outcome: protocol.OutcomeFailed, Reason: "not started: " + reason, Machine: protocol.MachineDeleted})
		})
		return
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	j := &job{
		d: d, offer: *o, key: key, flows: fj, log: log,
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
		startedAt: d.now(),
	}
	j.setAllocated(alloc.Grant())
	d.mu.Lock()
	d.jobs[key] = j
	d.mu.Unlock()
	log.Info("job taken", slog.String("image", o.Run.Image))
	d.wg.Go(j.heartbeats)
	d.wg.Go(j.run)
}

// yieldLowestPriority selects the lowest-priority running job, invokes the
// graceful checkpoint/yield hook, and stops/cancels the sandbox to relieve
// sustained host PSI pressure.
func (d *Daemon) yieldLowestPriority(_ context.Context, reason string) {
	d.mu.Lock()
	var victim *job
	for _, j := range d.jobs {
		if j.isYielding() {
			continue
		}
		if victim == nil || lowerPriorityCandidate(j, victim) {
			victim = j
		}
	}
	if victim == nil {
		d.mu.Unlock()
		return
	}
	yieldDone := victim.markYielding(reason)
	d.mu.Unlock()

	d.pressure.MarkYielded()
	d.log.Warn("yielding lowest-priority job under sustained host pressure",
		slog.String("job_id", victim.id()),
		slog.Int("attempt", victim.attempt()),
		slog.String("yield_reason", reason),
		slog.String("worker_id", d.cfg.WorkerID),
		slog.String("deploy_env", d.cfg.DeployEnv))

	d.wg.Go(func() {
		d.executeYield(victim, reason, yieldDone)
	})
}

func (d *Daemon) executeYield(victim *job, reason string, yieldDone chan struct{}) {
	func() {
		defer close(yieldDone)
		if d.yieldHook != nil {
			m := victim.machine()
			machineName := d.MachineName(victim.id(), victim.attempt())
			if m != nil {
				machineName = m.Name()
			}
			hctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			res, err := d.yieldHook(hctx, YieldRequest{
				JobID:       victim.id(),
				Attempt:     victim.attempt(),
				WorkerID:    d.cfg.WorkerID,
				MachineName: machineName,
				Reason:      reason,
				Machine:     m,
				JobDir:      d.JobDir(victim.id(), victim.attempt()),
			})
			cancel()
			if err != nil {
				victim.log.Warn("graceful yield checkpoint failed; stopping sandbox to relieve pressure",
					slog.String("yield_reason", reason),
					slog.String("error", err.Error()))
			} else {
				victim.setYieldResult(reason, res.ResumeSnapshotRef)
			}
		}
		victim.cancel(errYield)
	}()
	victim.stopMachine()
}

func (d *Daemon) finished(j *job) {
	d.mu.Lock()
	delete(d.jobs, j.key)
	d.mu.Unlock()
	d.signal()
}

// report sends one report, retrying a failed connection until the
// lease would have run out.
func (d *Daemon) report(log *slog.Logger, id string, attempt int, r protocol.Report) {
	deadline := time.Now().Add(d.leaseDuration())
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := d.cp.Report(ctx, id, attempt, r)
		cancel()
		var se *cp.StatusError
		switch {
		case err == nil:
			log.Info("reported", slog.String("outcome", r.Outcome), slog.String("machine", r.Machine), slog.String("reason", r.Reason))
			return
		case errors.Is(err, cp.ErrLeaseLost):
			log.Warn("report refused: the lease is gone", slog.String("outcome", r.Outcome))
			return
		case errors.Is(err, cp.ErrJobGone):
			log.Warn("report refused: the control plane no longer wants the job", slog.String("outcome", r.Outcome), slog.String("error", err.Error()))
			return
		case errors.As(err, &se) && se.Status < 500:
			log.Error("report refused", slog.String("error", err.Error()))
			return
		}
		if time.Now().After(deadline) {
			log.Error("report not delivered before the lease ran out", slog.String("error", err.Error()))
			return
		}
		log.Warn("report failed; retrying", slog.String("error", err.Error()))
		time.Sleep(time.Second)
	}
}

var (
	errLeaseLost      = errors.New("the control plane ended the attempt: lease lost")
	errJobGone        = errors.New("the control plane no longer wants the job")
	errSilent         = errors.New("no heartbeat accepted for longer than the lease")
	errJobTimeout     = errors.New("job timed out")
	errDaemonShutdown = errors.New("worker daemon shutting down")
)

func (d *Daemon) shutdown() {
	d.mu.Lock()
	jobs := make([]*job, 0, len(d.jobs))
	for _, j := range d.jobs {
		jobs = append(jobs, j)
	}
	d.mu.Unlock()
	for _, j := range jobs {
		if d.isK8sSandbox() {
			j.cancel(errDaemonShutdown)
		} else {
			j.cancel(errLeave)
		}
	}
	done := make(chan struct{})
	go func() { d.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		d.log.Error("jobs did not end within two minutes of shutdown")
	}
}

// Listeners returns the address of every socket the daemon listens on
// now: the forwarders of its running jobs.
func (d *Daemon) Listeners() []net.Addr {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []net.Addr
	for _, j := range d.jobs {
		out = append(out, j.listeners()...)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].String() < out[b].String() })
	return out
}

// maxSocketPath is the longest path a unix socket can bind: sun_path
// holds 108 bytes with its terminating NUL on Linux, 104 on macOS.
var maxSocketPath = map[bool]int{false: 107, true: 103}[runtime.GOOS == "darwin"]

// longestSocket is the longest name of a socket in a job's directory.
const longestSocket = "egress.sock"

// JobDir is the state directory of a job's attempt: the job's name and
// the attempt, or, when the forwarder sockets in it would not fit a unix
// socket path, a prefix of the name and a hash of the job's ID, so a long
// identifier such as <change>--<story> still runs. The same ID and
// attempt always give the same directory.
func (d *Daemon) JobDir(id string, attempt int) string {
	base := d.jobsDir()
	suffix := "-" + fmt.Sprint(attempt)
	name := safeName(id)
	room := maxSocketPath - len(base) - len("/") - len(suffix) - len("/") - len(longestSocket)
	if len(name) > room {
		sum := sha256.Sum256([]byte(id))
		hash := hex.EncodeToString(sum[:])[:12]
		keep := max(room-len(hash)-1, 0)
		name = strings.TrimRight(name[:min(keep, len(name))], "-_.")
		if name == "" {
			name = hash
		} else {
			name += "-" + hash
		}
	}
	return filepath.Join(base, name+suffix)
}

func safeName(s string) string {
	b := []byte(s)
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '.', c == '_':
		default:
			b[i] = '_'
		}
	}
	return string(b)
}

// maxMachineName bounds a machine's name, as a DNS label is bounded.
const maxMachineName = 63

// MachineName is the name of a job attempt's machine: the configured
// machine prefix, the job and the attempt. smolvm refuses a name with
// consecutive hyphens, which a plan story's <change>--<story> has, so
// such a name, or one longer than a DNS label, has its hyphens collapsed
// and a hash of the job's ID appended, which keeps two jobs apart. The
// same ID and attempt always give the same name.
func (d *Daemon) MachineName(id string, attempt int) string {
	suffix := "-" + fmt.Sprint(attempt)
	name := safeName(id)
	if !strings.Contains(name, "--") && len(d.cfg.MachinePrefix)+len(name)+len(suffix) <= maxMachineName {
		return d.cfg.MachinePrefix + name + suffix
	}
	for strings.Contains(name, "--") {
		name = strings.ReplaceAll(name, "--", "-")
	}
	sum := sha256.Sum256([]byte(id))
	hash := hex.EncodeToString(sum[:])[:12]
	keep := max(maxMachineName-len(d.cfg.MachinePrefix)-len(suffix)-len(hash)-1, 0)
	name = strings.Trim(name[:min(keep, len(name))], "-")
	if name == "" {
		return d.cfg.MachinePrefix + hash + suffix
	}
	return d.cfg.MachinePrefix + name + "-" + hash + suffix
}
