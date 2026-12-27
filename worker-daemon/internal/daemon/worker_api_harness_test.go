package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sort"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/egress"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// errYield is the context cancellation cause when a running job is gracefully
// yielded under sustained host PSI pressure.
var errYield = errors.New("yielded under sustained host pressure")

var (
	errLeaseLost      = errors.New("the control plane ended the attempt: lease lost")
	errJobGone        = errors.New("the control plane no longer wants the job")
	errSilent         = errors.New("no heartbeat accepted for longer than the lease")
	errJobTimeout     = errors.New("job timed out")
	errDaemonShutdown = errors.New("worker daemon shutting down")
)

func (d *Daemon) heartbeatInterval() time.Duration { return time.Duration(d.heartbeat.Load()) }

func (d *Daemon) leaseDuration() time.Duration { return time.Duration(d.lease.Load()) }

func (d *Daemon) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// RunWorkerAPIForTest runs the HTTP worker-API check-in/poll/adopt harness
// loop used exclusively by daemon integration tests (PSI hysteresis gate,
// egress proxy, k8s-sandbox, sandbox tunnel, workspace probe, multi-repo).
// Production Daemon.Run never calls this loop and runs Hatchet exclusively.
func (d *Daemon) RunWorkerAPIForTest(ctx context.Context) error {
	if err := os.MkdirAll(d.jobsDir(), 0o700); err != nil {
		return fmt.Errorf("daemon: state_dir: %w", err)
	}
	if err := d.backend.Available(ctx); err != nil {
		d.log.Warn("machine backend unavailable; declaring no backend", slog.String("backend", d.backend.Name()), slog.String("error", err.Error()))
	} else {
		d.backendOK.Store(true)
	}
	d.mu.Lock()
	d.onYield = d.yieldLowestPriority
	d.mu.Unlock()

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

func offerRequiresNested(r protocol.Requires) bool {
	return slices.Contains(r.Capabilities, CapabilityNested) ||
		(r.Predicates != nil && r.Predicates.Nested != nil && *r.Predicates.Nested)
}

func (d *Daemon) validateSandboxTunnelOffer(o *protocol.Offer) error {
	var k8sRegisterURL string
	if d.isK8sSandbox() {
		k8sRegisterURL = d.cfg.K8sSandboxSettings().SandboxRegisterURL
	}
	return validateSandboxTunnelOfferWith(o, k8sRegisterURL)
}

func (d *Daemon) logAdmissionDeferral(ctx context.Context, jobID string, attempt int, reason, axis string, need, have float64) {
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
	d.log.LogAttrs(ctx, slog.LevelInfo, "admission deferred", attrs...)
}

func (d *Daemon) listUnmanaged(ctx context.Context) {
	lister, ok := d.backend.(machine.Lister)
	if !ok {
		return
	}
	d.umu.Lock()
	due := time.Since(d.listedAt) >= ListEvery
	d.umu.Unlock()
	if !due {
		return
	}
	lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	listed, err := lister.List(lctx)
	if err != nil {
		d.log.Warn("listing the host's machines failed", slog.String("error", err.Error()))
		return
	}
	now := time.Now().UTC()
	d.umu.Lock()
	defer d.umu.Unlock()
	if d.firstSeen == nil {
		d.firstSeen = map[string]time.Time{}
	}
	seen := map[string]time.Time{}
	var out []protocol.Unmanaged
	for _, l := range listed {
		if !l.Unmanaged() {
			continue
		}
		first, ok := d.firstSeen[l.Name]
		if !ok {
			first = now
			d.log.Info("an unmanaged machine runs on this host", slog.String("machine", l.Name))
		}
		seen[l.Name] = first
		since := first
		if !l.Created.IsZero() {
			since = l.Created.UTC()
		}
		out = append(out, protocol.Unmanaged{Name: l.Name, Since: since, State: l.State})
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
	d.firstSeen, d.unmanaged, d.listedAt = seen, out, now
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
			d.logAdmissionDeferral(ctx, "", 0, ps.DeferralReason, "pressure", 0, 0)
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
				d.logAdmissionDeferral(ctx, "", 0, protocol.ReasonReserveMem, protocol.AxisMem, sj.MemGiB, free.MemGiB)
			case free.DiskGiB < sj.DiskGiB:
				d.logAdmissionDeferral(ctx, "", 0, protocol.ReasonReserveDisk, protocol.AxisDisk, sj.DiskGiB, free.DiskGiB)
			case free.CPU < sj.CPU:
				reason := protocol.ReasonReserveCPU
				if h.NonSandboxCPU > 0 && max(0, h.TotalCPU-h.Reserve.CPU-h.AllocatedCPU) >= sj.CPU {
					reason = protocol.ReasonNonSandboxCPU
				}
				d.logAdmissionDeferral(ctx, "", 0, reason, protocol.AxisCPU, sj.CPU, free.CPU)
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
		d.accept(ctx, offer)
	}
}

func jobKey(id string, attempt int) string { return fmt.Sprintf("%s#%d", id, attempt) }

func (d *Daemon) refusal(ctx context.Context, o *protocol.Offer) (protocol.Allocation, string) {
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
		d.logAdmissionDeferral(ctx, o.Job.ID, o.Job.Attempt, ps.DeferralReason, "pressure", 0, 0)
		return protocol.Allocation{}, fmt.Sprintf("%s: host pressure gate closed", ps.DeferralReason)
	}
	h, n, _ := d.headroom(ctx, s)
	if n >= d.runSlots(s) {
		return protocol.Allocation{}, fmt.Sprintf("all %d run slots are in use", d.runSlots(s))
	}
	if reason := protocol.RequireRefusal(o.Job.Requires); reason != "" {
		d.logAdmissionDeferral(ctx, o.Job.ID, o.Job.Attempt, protocol.ReasonInvalidRequires, "", 0, 0)
		return protocol.Allocation{}, reason
	}
	if o.Job.Requires.Predicates != nil && !o.Job.Requires.Predicates.Matches(d.declarationFor(ctx, s, ps)) {
		return protocol.Allocation{}, "the job's capability predicates do not match this worker"
	}
	alloc := d.solveFor(o.Job.Requires, h)
	if !alloc.Admitted() {
		for _, sf := range alloc.Deferred {
			d.logAdmissionDeferral(ctx, o.Job.ID, o.Job.Attempt, sf.Reason, sf.Axis, sf.Need, sf.Have)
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

func (d *Daemon) accept(ctx context.Context, o *protocol.Offer) {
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
		alloc, reason = d.refusal(ctx, o)
	}
	if reason != "" {
		log.Warn("not starting the job", slog.String("reason", reason))
		d.wg.Go(func() {
			d.report(ctx, log, o.Job.ID, o.Job.Attempt, protocol.Report{Outcome: protocol.OutcomeFailed, Reason: "not started: " + reason, Machine: protocol.MachineDeleted})
		})
		return
	}
	jctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	j := &job{
		d: d, offer: *o, key: key, flows: fj, log: log,
		ctx: jctx, cancel: cancel, done: make(chan struct{}),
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

func lowerPriorityCandidate(a, b *job) bool {
	pa, pb := a.offer.Job.Priority, b.offer.Job.Priority
	switch {
	case pa == nil && pb != nil:
		return true
	case pa != nil && pb == nil:
		return false
	case pa != nil && pb != nil && *pa != *pb:
		return *pa > *pb
	}
	if !a.startedAt.Equal(b.startedAt) {
		return a.startedAt.After(b.startedAt)
	}
	return a.key > b.key
}

func (d *Daemon) yieldLowestPriority(ctx context.Context, reason string) {
	d.mu.Lock()
	var victim *job
	for _, tj := range d.jobs {
		j, ok := tj.(*job)
		if !ok || j.isYielding() {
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
		d.executeYield(ctx, victim, reason, yieldDone)
	})
}

func (d *Daemon) executeYield(ctx context.Context, victim *job, reason string, yieldDone chan struct{}) {
	func() {
		defer close(yieldDone)
		if d.yieldHook != nil {
			m := victim.machine()
			machineName := d.MachineName(victim.id(), victim.attempt())
			if m != nil {
				machineName = m.Name()
			}
			hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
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
	victim.stopMachine(ctx)
}

func (d *Daemon) finished(j *job) {
	d.mu.Lock()
	delete(d.jobs, j.key)
	d.mu.Unlock()
	d.signal()
}

func (d *Daemon) report(ctx context.Context, log *slog.Logger, id string, attempt int, r protocol.Report) {
	deadline := time.Now().Add(d.leaseDuration())
	for {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		err := d.cp.Report(rctx, id, attempt, r)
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
