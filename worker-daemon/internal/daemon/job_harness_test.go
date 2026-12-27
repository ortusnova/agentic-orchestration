package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/flows"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/stdio"
)

// Guest loopback ports of the forwarders.
const (
	EgressGuestPort = 47801
	MCPGuestPort    = 47802
	LLMGuestPort    = 47803
)

// Guest environment variables naming the local forwarders.
const (
	MCPURLEnv = "WORKER_MCP_URL"
	LLMURLEnv = "WORKER_LLM_URL"
)

type job struct {
	d     *Daemon
	offer protocol.Offer
	key   string
	flows *flows.Job
	log   *slog.Logger
	// inputEnv holds the image's environment values (config
	// smolvm.images env_files), KEY=VALUE, set before the machine starts.
	inputEnv []string
	// noProxy holds the hosts the machine reaches directly, as NO_PROXY
	// writes them; empty for a machine with no network.
	noProxy []string
	// networked says the machine has a network, whose refusals are
	// kept before it is deleted.
	networked bool

	ctx       context.Context
	cancel    context.CancelCauseFunc
	done      chan struct{}
	startedAt time.Time

	mu      sync.Mutex
	m       machine.Machine
	state   string
	servers []*flows.Server
	egress  *flows.Egress
	llm     *flows.LLM
	// stopCause and fallbackHarness are set when an opt-in harness stopped
	// short and the job went on with the gateway-backed harness (or could
	// not fall back); they go in the report.
	stopCause       string
	fallbackHarness string

	// Adaptive resource allocation, live peak tracking, and pressure yield state.
	allocated         protocol.Term
	hasAllocated      bool
	peak              protocol.Peak
	peakMeasured      bool
	yielding          bool
	yieldReason       string
	resumeSnapshotRef string
	yieldDone         chan struct{}

	// Pre-teardown workspace probe and WIP preservation summary, attached to
	// protocol.Report when populated.
	finalWorkspace *protocol.WorkspaceState
	finalWIP       *protocol.WIPSummary
}

func (j *job) id() string   { return j.offer.Job.ID }
func (j *job) attempt() int { return j.offer.Job.Attempt }

func (j *job) requires() protocol.Requires { return j.offer.Job.Requires }

func (j *job) cancelForShutdown(isK8s bool) {
	if isK8s {
		j.cancel(errDaemonShutdown)
	} else {
		j.cancel(errLeave)
	}
}

func (j *job) machine() machine.Machine {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.m
}

func (j *job) getAllocated() protocol.Term {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.hasAllocated {
		return j.allocated
	}
	return j.offer.Job.Requires.Grants()
}

func (j *job) setAllocated(t protocol.Term) {
	j.mu.Lock()
	j.allocated = t
	j.hasAllocated = true
	j.mu.Unlock()
}

func (j *job) observeStats(st machine.ResourceStats) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.peakMeasured = true
	cpu := max(nonNegFinite(st.CPUPeak), nonNegFinite(st.CPUUsage))
	if cpu > j.peak.CPUPeak {
		j.peak.CPUPeak = cpu
	}
	memGiB := float64(max(st.PeakMemBytes, st.RSSBytes)) / hostinfo.GiB
	if memGiB > j.peak.MemPeakGiB {
		j.peak.MemPeakGiB = memGiB
	}
	diskGiB := float64(max(st.PeakDiskBytes, st.DiskBytes)) / hostinfo.GiB
	if diskGiB > j.peak.DiskPeakGiB {
		j.peak.DiskPeakGiB = diskGiB
	}
}

func (j *job) captureFinalPeak(ctx context.Context) {
	m := j.machine()
	if m == nil {
		return
	}
	meter, ok := m.(machine.ResourceMeter)
	if !ok {
		return
	}
	mctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if st, err := meter.ResourceStats(mctx); err == nil {
		j.observeStats(st)
	}
}

func (j *job) getPeak() (protocol.Peak, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.peak, j.peakMeasured
}

func (j *job) isYielding() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.yielding
}

func (j *job) markYielding(reason string) chan struct{} {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.yielding = true
	if j.yieldReason == "" {
		j.yieldReason = reason
	}
	if j.yieldDone == nil {
		j.yieldDone = make(chan struct{})
	}
	return j.yieldDone
}

func (j *job) waitYieldDone() {
	j.mu.Lock()
	ch := j.yieldDone
	j.mu.Unlock()
	if ch != nil {
		<-ch
	}
}

func (j *job) setYieldResult(reason, resumeRef string) {
	j.mu.Lock()
	j.yielding = true
	if reason != "" {
		j.yieldReason = reason
	}
	j.resumeSnapshotRef = resumeRef
	j.mu.Unlock()
}

func (j *job) yieldState() (bool, string, string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.yielding, j.yieldReason, j.resumeSnapshotRef
}

func (j *job) setFinalWorkspaceAndWIP(ws *protocol.WorkspaceState, wip *protocol.WIPSummary) {
	j.mu.Lock()
	j.finalWorkspace = ws
	j.finalWIP = wip
	j.mu.Unlock()
}

func (j *job) getFinalWorkspaceAndWIP() (*protocol.WorkspaceState, *protocol.WIPSummary) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.finalWorkspace, j.finalWIP
}

func nonNegFinite(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	return v
}

func (j *job) listeners() []net.Addr {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []net.Addr
	for _, s := range j.servers {
		out = append(out, s.Addr())
	}
	return out
}

// lost reports that the attempt is no longer the daemon's to report:
// the control plane ended it or no longer wants it.
func (j *job) lost() bool {
	cause := context.Cause(j.ctx)
	return errors.Is(cause, errLeaseLost) || errors.Is(cause, errJobGone)
}

// release ends a job the control plane no longer wants: the agent stops
// with the job's context, run deletes the machine, which frees what the
// job reserved, and nothing more is reported.
func (j *job) release(why error) {
	if j.ctx.Err() != nil {
		return
	}
	j.log.Warn("the control plane no longer wants the job: stopping the agent and deleting the machine", slog.String("why", why.Error()))
	j.cancel(errJobGone)
}

// gone reports whether err is the control plane's answer that it no
// longer wants the job: 410 on the worker API or a flow.
func gone(err error) bool {
	if errors.Is(err, cp.ErrJobGone) {
		return true
	}
	if se, ok := errors.AsType[*flows.StatusError](err); ok && se.Status == http.StatusGone {
		return true
	}
	if re, ok := errors.AsType[*stdio.RefusedError](err); ok && re.Status == http.StatusGone {
		return true
	}
	if te, ok := errors.AsType[*flows.TunnelRefusedError](err); ok && te.Status == http.StatusGone {
		return true
	}
	return false
}

// releaseIfGone releases the job when err says the control plane no
// longer wants it, and returns err.
func (j *job) releaseIfGone(err error) error {
	if gone(err) {
		j.release(err)
	}
	return err
}

// heartbeats renews the lease every heartbeat_ms until the run ends. A
// 409 ends the attempt and a 410 releases the job: the machine stops at
// once and nothing is reported. Any other failure is retried at the
// next beat, until no heartbeat was accepted for longer than the lease:
// the control plane can then no longer hold the job, which ends as for
// a 409.
func (j *job) heartbeats() {
	accepted := time.Now()
	for {
		interval := j.d.heartbeatInterval()
		select {
		case <-j.done:
			return
		case <-time.After(interval):
		}
		ctx, cancel := context.WithTimeout(j.ctx, interval)
		_, err := j.d.cp.Heartbeat(ctx, j.id(), j.attempt(), j.beat())
		cancel()
		select {
		case <-j.done:
			return
		default:
		}
		switch {
		case err == nil:
			accepted = time.Now()
		case errors.Is(err, cp.ErrLeaseLost):
			j.log.Warn("heartbeat answered 409: stopping the machine, sending no report")
			j.cancel(errLeaseLost)
			j.stopMachine(j.ctx)
			return
		case gone(err):
			j.release(err)
			j.stopMachine(j.ctx)
			return
		case time.Since(accepted) > j.d.leaseDuration():
			j.log.Warn("no heartbeat accepted for longer than the lease: stopping the machine and reporting the attempt failed",
				slog.Duration("lease", j.d.leaseDuration()), slog.String("error", err.Error()))
			j.cancel(errSilent)
			j.stopMachine(j.ctx)
			return
		default:
			j.log.Warn("heartbeat failed", slog.String("error", err.Error()))
		}
	}
}

// stopMachine stops the machine, if there is one, now.
func (j *job) stopMachine(ctx context.Context) {
	j.mu.Lock()
	m := j.m
	j.mu.Unlock()
	if m == nil {
		return
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), j.d.heartbeatInterval())
	defer cancel()
	if err := m.Stop(sctx); err != nil {
		j.log.Error("stopping the machine failed", slog.String("error", err.Error()))
		return
	}
	j.mu.Lock()
	j.state = protocol.MachineStopped
	j.mu.Unlock()
}

// left reports that the daemon is stopping and leaves the job, its
// machine and its state to its next start.
func (j *job) left() bool { return errors.Is(context.Cause(j.ctx), errLeave) }

func (j *job) run() {
	j.finish(j.ctx, j.execute)
}

// finish runs the job with work, then ends it: it deletes the machine
// and reports the outcome, unless the control plane ended the job, or
// the daemon is stopping, which leaves the job as it is for its next
// start.
func (j *job) finish(ctx context.Context, work func(dir string) (string, string)) {
	defer j.d.finished(j)
	defer close(j.done)
	dir := j.d.JobDir(j.id(), j.attempt())
	defer func() {
		if !j.left() {
			_ = os.RemoveAll(dir)
		}
	}()
	defer j.closeServers()

	outcome, reason := work(dir)
	if j.left() {
		j.mu.Lock()
		m := j.m
		j.mu.Unlock()
		name := ""
		if m != nil {
			name = m.Name()
		}
		j.log.Info("job left running for the daemon's next start", slog.String("machine", name))
		return
	}
	// If a sustained-pressure yield checkpoint is in progress, let it finish
	// before reading final peak metrics and deleting the sandbox.
	j.waitYieldDone()
	j.captureFinalPeak(context.WithoutCancel(ctx))

	if errors.Is(context.Cause(ctx), errDaemonShutdown) {
		j.stopMachine(ctx)
	}

	machineState := j.dispose(ctx)
	alloc := j.getAllocated()
	peak, peakMeasured := j.getPeak()
	yielded, yieldReason, resumeRef := j.yieldState()
	if errors.Is(context.Cause(ctx), errYield) {
		yielded = true
	}

	if errors.Is(context.Cause(ctx), errDaemonShutdown) {
		j.emitExitTelemetry(ctx, protocol.OutcomeFailed, yielded, yieldReason, resumeRef, alloc, peak)
		j.log.Info("job stopped on daemon shutdown; machine disposed", slog.String("machine", machineState))
		return
	}

	if errors.Is(context.Cause(ctx), errJobGone) {
		j.emitExitTelemetry(ctx, protocol.OutcomeFailed, yielded, yieldReason, resumeRef, alloc, peak)
		j.log.Info("job released: the control plane no longer wants the job; not reporting", slog.String("machine", machineState))
		return
	}
	if j.lost() {
		j.emitExitTelemetry(ctx, protocol.OutcomeFailed, yielded, yieldReason, resumeRef, alloc, peak)
		j.log.Info("attempt ended by the control plane; not reporting", slog.String("machine", machineState))
		return
	}
	if errors.Is(context.Cause(ctx), errSilent) {
		outcome, reason = protocol.OutcomeFailed, errSilent.Error()
	}
	if yielded {
		outcome = protocol.OutcomeFailed
		if yieldReason != "" {
			reason = fmt.Sprintf("yielded under sustained host pressure (%s)", yieldReason)
		} else {
			reason = "yielded under sustained host pressure"
		}
	}

	j.emitExitTelemetry(ctx, outcome, yielded, yieldReason, resumeRef, alloc, peak)

	rep := protocol.Report{
		Outcome:   outcome,
		Reason:    reason,
		Machine:   machineState,
		Allocated: &alloc,
	}
	if peakMeasured {
		p := peak
		rep.Peak = &p
	}
	if yielded {
		rep.Yielded = true
		rep.YieldReason = yieldReason
		rep.ResumeSnapshotRef = resumeRef
	}
	if j.stopCause != "" || j.fallbackHarness != "" {
		rep.StopCause = j.stopCause
		rep.FallbackHarness = j.fallbackHarness
	}
	if ws, wip := j.getFinalWorkspaceAndWIP(); ws != nil || wip != nil {
		rep.Workspace = ws
		rep.WIP = wip
	}
	j.d.report(ctx, j.log, j.id(), j.attempt(), rep)
}

func (j *job) emitExitTelemetry(ctx context.Context, outcome string, yielded bool, yieldReason, resumeRef string, alloc protocol.Term, peak protocol.Peak) {
	req := j.offer.Job.Requires
	telemetryOutcome := outcome
	if yielded {
		telemetryOutcome = "yielded"
	}
	attrs := []slog.Attr{
		slog.String("resource_event", "attempt_resources"),
		slog.String("job_id", j.id()),
		slog.Int("attempt", j.attempt()),
		slog.String("worker_id", j.d.cfg.WorkerID),
		slog.String("deploy_env", j.d.cfg.DeployEnv),
		slog.String("outcome", telemetryOutcome),
		slog.Group("requested",
			slog.Float64("cpu", nonNegFinite(req.CPU.Min)),
			slog.Float64("mem_gib", nonNegFinite(req.MemGiB.Min)),
			slog.Float64("disk_gib", nonNegFinite(req.DiskGiB.Min)),
		),
		slog.Group("max",
			slog.Float64("cpu", nonNegFinite(req.CPU.Max)),
			slog.Float64("mem_gib", nonNegFinite(req.MemGiB.Max)),
			slog.Float64("disk_gib", nonNegFinite(req.DiskGiB.Max)),
		),
		slog.Group("allocated",
			slog.Float64("cpu", nonNegFinite(alloc.CPU)),
			slog.Float64("mem_gib", nonNegFinite(alloc.MemGiB)),
			slog.Float64("disk_gib", nonNegFinite(alloc.DiskGiB)),
		),
		slog.Float64("cpu_peak", nonNegFinite(peak.CPUPeak)),
		slog.Float64("mem_peak_gib", nonNegFinite(peak.MemPeakGiB)),
		slog.Float64("disk_peak_gib", nonNegFinite(peak.DiskPeakGiB)),
	}
	if yielded {
		attrs = append(attrs,
			slog.Bool("yielded", true),
			slog.String("yield_reason", yieldReason),
			slog.String("resume_snapshot_ref", resumeRef),
		)
	}
	j.d.log.LogAttrs(context.WithoutCancel(ctx), slog.LevelInfo, "job exit resource telemetry", attrs...)
}

// dispose deletes the machine and returns the state it is left in.
func (j *job) dispose(ctx context.Context) string {
	j.mu.Lock()
	m, state := j.m, j.state
	j.mu.Unlock()
	if m == nil {
		return protocol.MachineDeleted
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if j.networked {
		j.d.keepRefusals(dctx, j.log, j.id(), j.attempt(), m)
	}
	if err := m.Delete(dctx); err != nil {
		j.log.Error("deleting the machine failed", slog.String("machine", m.Name()), slog.String("error", err.Error()))
		if state == protocol.MachineStopped {
			return state
		}
		if err := m.Stop(dctx); err == nil {
			return protocol.MachineStopped
		}
		return protocol.MachineRunning
	}
	return protocol.MachineDeleted
}

func (j *job) closeServers() {
	j.mu.Lock()
	servers := j.servers
	j.servers = nil
	j.mu.Unlock()
	for _, s := range servers {
		_ = s.Close()
	}
}

func failed(format string, args ...any) (string, string) {
	return protocol.OutcomeFailed, fmt.Sprintf(format, args...)
}

func (j *job) hasLLM() bool {
	_, ok := j.offer.Flows[protocol.FlowLLM]
	return ok
}

func (j *job) modelRequests() int64 {
	return j.egress.Requests() + j.llm.Requests()
}

// forwards are the job's forwarders, each a host socket in dir.
func (j *job) forwards(dir string) []machine.Forward {
	out := []machine.Forward{
		{Name: protocol.FlowEgress, HostSocket: filepath.Join(dir, "egress.sock"), GuestPort: EgressGuestPort},
		{Name: protocol.FlowMCP, HostSocket: filepath.Join(dir, "mcp.sock"), GuestPort: MCPGuestPort},
	}
	if j.hasLLM() {
		out = append(out, machine.Forward{Name: protocol.FlowLLM, HostSocket: filepath.Join(dir, "llm.sock"), GuestPort: LLMGuestPort})
	}
	return out
}

// serveForwarders serves the job's egress, mcp, and optional llm forwarders on
// their host sockets in dir.
func (j *job) serveForwarders(ctx context.Context, dir string) error {
	eg := j.flows.Flows[protocol.FlowEgress]
	j.egress = &flows.Egress{Upstream: eg.URL, Token: eg.Token, TLS: j.d.tls, Job: j.id()}
	mcp := &flows.MCP{Job: j.flows}
	handlers := map[string]http.Handler{protocol.FlowEgress: j.egress, protocol.FlowMCP: mcp}
	if j.hasLLM() {
		j.llm = &flows.LLM{
			Job:            j.flows,
			IdentityHeader: j.d.cfg.ControlPlane.IdentityHeader,
			WorkerID:       j.d.cfg.WorkerID,
		}
		handlers[protocol.FlowLLM] = j.llm
	}
	for _, f := range j.forwards(dir) {
		s, err := flows.ServeContext(ctx, f.HostSocket, handlers[f.Name])
		if err != nil {
			return err
		}
		j.mu.Lock()
		j.servers = append(j.servers, s)
		j.mu.Unlock()
	}
	return nil
}

// shareFromGuestSyncer is implemented by remote machine backends (such as
// k8s-sandbox) whose /run/worker directory is not a host bind mount and must
// be copied back into the job's host share directory before result upload.
type shareFromGuestSyncer interface {
	SyncShareFromGuest(ctx context.Context, name string) error
}

func sizedAxisInt(granted, minVal, maxVal float64) int {
	if granted <= 0 && minVal <= 0 {
		return 0
	}
	minInt := int(math.Ceil(minVal))
	if minVal > 0 && minInt < 1 {
		minInt = 1
	}
	v := max(int(math.Floor(granted+1e-9)), minInt)
	if maxInt := int(math.Ceil(maxVal)); maxInt > 0 && v > maxInt {
		v = maxInt
	}
	return v
}

func sizedAxisMiB(grantedGiB, minGiB, maxGiB float64) int {
	if grantedGiB <= 0 && minGiB <= 0 {
		return 0
	}
	minMiB := int(math.Ceil(minGiB * 1024))
	v := max(int(math.Floor(grantedGiB*1024+1e-9)), minMiB)
	if maxMiB := int(math.Ceil(maxGiB * 1024)); maxMiB > 0 && v > maxMiB {
		v = maxMiB
	}
	return v
}

// spec is the spec of the job's machine, its state in dir. It dynamically sizes
// CPUs, MemMiB, and DiskGiB between {min, max} using protocol.SolveAllocation
// and populates the configured Linux cgroup v2 back-seat settings.
func (j *job) spec(ctx context.Context, dir string) (machine.Spec, config.Image, error) {
	r := j.offer.Job.Requires
	if reason := protocol.RequireRefusal(r); reason != "" {
		return machine.Spec{}, config.Image{}, errors.New(reason)
	}
	resolvedRepos, err := protocol.ResolveRepositories(j.offer.Run.Repositories)
	if err != nil {
		return machine.Spec{}, config.Image{}, fmt.Errorf("repositories: %w", err)
	}
	var repoMounts []machine.RepoMount
	for _, repo := range resolvedRepos {
		if repo.IsPrimary {
			continue
		}
		repoMounts = append(repoMounts, machine.RepoMount{
			Name:      repo.Name,
			Repo:      repo.Repo,
			RelPath:   repo.RelMount,
			GuestPath: repo.GuestPath,
			ReadOnly:  repo.Access == protocol.RepoAccessRead,
		})
	}
	nested := offerRequiresNested(r)
	var (
		pack   string
		img    config.Image
		user   string
		mounts []machine.Mount
	)
	if j.d.isK8sSandbox() {
		if nested {
			return machine.Spec{}, config.Image{}, errors.New("k8s-sandbox backend does not support nested virtualization")
		}
		// Waive local smolvm pack lookup and smolvm host mounts/env_files for
		// k8s-sandbox jobs; pass run.image straight through as the image ref.
		pack = j.offer.Run.Image
	} else {
		pack, err = j.d.cfg.Smolvm.Pack(j.offer.Run.Image)
		if err != nil {
			return machine.Spec{}, config.Image{}, err
		}
		img = j.d.cfg.Smolvm.Images[j.offer.Run.Image]
		user = j.d.cfg.Smolvm.User
		if img.User != "" {
			user = img.User
		}
		mounts, err = j.mounts(img)
		if err != nil {
			return machine.Spec{}, config.Image{}, fmt.Errorf("host folders: %w", err)
		}
	}

	snap, snapErr := j.d.probe.Snapshot(j.d.cfg.DiskPath)
	j.mu.Lock()
	hasAlloc := j.hasAllocated
	j.mu.Unlock()
	if !hasAlloc {
		if snapErr == nil {
			h, _, _ := j.d.headroom(ctx, snap)
			if alloc := j.d.solveFor(r, h); alloc.Admitted() {
				j.setAllocated(alloc.Grant())
			} else {
				j.setAllocated(r.Grants())
			}
		} else {
			j.setAllocated(r.Grants())
		}
	}
	grant := j.getAllocated()

	cgCfg := j.d.cfg.CgroupSettings()
	var memTotalBytes uint64
	if snapErr == nil && snap.MemTotalGiB > 0 {
		memTotalBytes = uint64(snap.MemTotalGiB * hostinfo.GiB)
	}

	labelKey, labelValue := j.d.cfg.Label()
	spec := machine.Spec{
		Name:    j.d.MachineName(j.id(), j.attempt()),
		Pack:    pack,
		User:    user,
		CPUs:    sizedAxisInt(grant.CPU, r.CPU.Min, r.CPU.Max),
		MemMiB:  sizedAxisMiB(grant.MemGiB, r.MemGiB.Min, r.MemGiB.Max),
		DiskGiB: sizedAxisInt(grant.DiskGiB, r.DiskGiB.Min, r.DiskGiB.Max),
		Labels: map[string]string{machine.LabelJob: j.id(), "worker-daemon.attempt": strconv.Itoa(j.attempt()),
			labelKey: labelValue},
		Share:      filepath.Join(dir, "share"),
		Forwards:   j.forwards(dir),
		Nested:     nested,
		Mounts:     mounts,
		RepoMounts: repoMounts,
		Cgroup: &machine.Cgroup{
			Slice:          cgCfg.Slice,
			CPUWeight:      cgCfg.CPUWeight,
			IOWeight:       cgCfg.IOWeight,
			Nice:           cgCfg.Nice,
			OOMScoreAdjust: cgCfg.OOMScoreAdjust,
			MemoryHighPct:  cgCfg.MemoryHighPct,
			MemTotalBytes:  memTotalBytes,
		},
	}
	if !j.d.isK8sSandbox() && img.LibDir != "" {
		spec.HostEnv = []string{"SMOLVM_LIB_DIR=" + img.LibDir}
	}
	network, plan, err := offerNetwork(j.offer)
	if err != nil {
		return machine.Spec{}, config.Image{}, err
	}
	spec.Network = network
	j.networked = network != nil
	j.noProxy = nil
	if network != nil {
		j.noProxy = plan.NoProxy()
	}
	logNetwork(j.log, network, plan)
	logForge(j.log, j.offer.Run.Forge)
	return spec, img, nil
}

// execute runs the job and returns its outcome and reason.
func (j *job) execute(dir string) (string, string) {
	ctx := j.ctx
	share := filepath.Join(dir, "share")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return failed("job directory: %v", err)
	}
	if err := os.MkdirAll(share, 0o700); err != nil {
		return failed("job directory: %v", err)
	}
	// The guest user writes the result bundle here; the job directory
	// around it is this user's alone.
	if err := os.Chmod(share, 0o777); err != nil { // #nosec G302 -- holds no secret; its parent is 0700
		return failed("job directory: %v", err)
	}
	if err := j.save(dir, nil); err != nil {
		return failed("job state: %v", err)
	}
	if err := j.serveForwarders(ctx, dir); err != nil {
		return failed("forwarder: %v", err)
	}

	resolvedRepos, err := protocol.ResolveRepositories(j.offer.Run.Repositories)
	if err != nil {
		return failed("repositories: %v", err)
	}

	seedFile := filepath.Join(share, "seed.bundle")
	if err := j.releaseIfGone(j.fetchSeed(ctx, seedFile, resolvedRepos)); err != nil {
		return failed("workspace seed: %v", err)
	}
	siblingBundles, err := j.fetchSiblingSeeds(ctx, share, resolvedRepos)
	if err != nil {
		return failed("sibling workspace seed: %v", err)
	}

	spec, img, err := j.spec(ctx, dir)
	if err != nil {
		return failed("%v", err)
	}
	if j.inputEnv, err = imageEnv(img, !j.d.isK8sSandbox() && j.d.cfg.Smolvm.AllowUnsafeEnvFiles); err != nil {
		return failed("%v", err)
	}
	m, err := j.d.backend.Create(ctx, spec)
	if err != nil {
		return failed("machine: %v", err)
	}
	j.mu.Lock()
	j.m, j.state = m, protocol.MachineRunning
	j.mu.Unlock()
	if ctx.Err() != nil {
		if !j.left() {
			j.stopMachine(ctx)
		}
		return failed("%v", context.Cause(ctx))
	}
	j.log.Info("machine running", slog.String("machine", m.Name()))

	seed, err := j.seedWorkspace(ctx, m, resolvedRepos, siblingBundles)
	if err != nil {
		return failed("workspace seed: %v", err)
	}
	_ = os.Remove(seedFile)
	for _, sb := range siblingBundles {
		_ = os.Remove(filepath.Join(share, sb.bundleFile))
	}

	for i, script := range img.Setup {
		if err := j.setup(ctx, m, script); err != nil {
			if ctx.Err() != nil {
				return failed("%v", context.Cause(ctx))
			}
			return failed("setup %d: %v", i+1, err)
		}
	}
	// From here on the job is the agent's: a daemon that restarts
	// adopts it and starts the agent again.
	if err := j.save(dir, &seed); err != nil {
		return failed("job state: %v", err)
	}
	return j.agentAndResult(m, share, seed, false)
}

// agentAndResult runs the agent, then reports usage and returns the
// result. An adopted job dials the stream again before its agent
// starts, as after a break.
func (j *job) agentAndResult(m machine.Machine, share string, seed seed, adopted bool) (string, string) {
	ctx := j.ctx
	code, runErr := j.runAgent(ctx, m, seed, adopted)
	if ctx.Err() != nil {
		return failed("%v", context.Cause(ctx))
	}
	if errors.Is(runErr, errJobTimeout) {
		// On stall/turn timeout, j.ctx and lease heartbeats stay alive while
		// the machine is still running so we can probe /workspace and preserve
		// uncommitted WIP edits before stopping and tearing down the machine.
		j.preserveWIPOnTimeout(ctx, m, share, seed)
		j.cancel(runErr)
		j.stopMachine(ctx)
		return failed("%v", runErr)
	}
	if errors.Is(runErr, errStdioNotServed) {
		// The attempt is not open on the control plane: it would take
		// neither usage nor a result.
		return failed("agent: %v", runErr)
	}
	// Usage goes before the result: once the control plane has the
	// result it finishes the attempt, and a later report could find the
	// attempt's flows closed. The result goes before the report.
	j.reportUsage(ctx, m)
	exportNote, exportErr := j.returnResult(ctx, m, share, seed, code, runErr)
	switch {
	case runErr != nil:
		return failed("agent: %v", runErr)
	case exportErr != nil:
		return failed("export: %v", exportErr)
	case code != 0:
		return failed("agent exited with status %d; %s", code, exportNote)
	}
	return protocol.OutcomeSucceeded, "agent exited with status 0; " + exportNote
}

type siblingBundle struct {
	repo       protocol.ResolvedRepository
	bundleFile string
}

func (j *job) fetchSeed(ctx context.Context, path string, repos []protocol.ResolvedRepository) error {
	seedPath := j.offer.Run.SeedPath
	if seedPath == "" {
		for _, r := range repos {
			if r.IsPrimary && r.SeedPath != "" {
				seedPath = r.SeedPath
				break
			}
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644) // #nosec G302 G304 -- the guest reads it; it holds no secret
	if err != nil {
		return err
	}
	err = j.flows.FetchSeed(ctx, seedPath, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func (j *job) fetchSiblingSeeds(ctx context.Context, share string, repos []protocol.ResolvedRepository) ([]siblingBundle, error) {
	var out []siblingBundle
	idx := 0
	for _, r := range repos {
		if r.IsPrimary {
			continue
		}
		name := fmt.Sprintf("repo-%d.bundle", idx)
		idx++
		hostPath := filepath.Join(share, name)
		f, err := os.OpenFile(hostPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644) // #nosec G302 G304 -- the guest reads it; it holds no secret
		if err != nil {
			return nil, fmt.Errorf("%s: %w", r.Repo, err)
		}
		err = j.flows.FetchRepoSeed(ctx, r.Repo, r.SeedPath, f)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			_ = os.Remove(hostPath)
			return nil, j.releaseIfGone(fmt.Errorf("%s: %w", r.Repo, err))
		}
		out = append(out, siblingBundle{repo: r, bundleFile: name})
	}
	return out, nil
}

// guest runs argv in the machine and returns its standard output, or an
// error with its exit status and standard error.
func (j *job) guest(ctx context.Context, m machine.Machine, argv ...string) (string, error) {
	var out, errOut bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{Argv: argv, Stdout: &out, Stderr: &limited{w: &errOut, n: 4096}})
	if err != nil {
		return "", fmt.Errorf("%s: %w", argv[0], err)
	}
	if code != 0 {
		return "", fmt.Errorf("%s exited with status %d: %s", strings.Join(argv[:min(3, len(argv))], " "), code, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// seed is what the workspace was seeded with.
type seed struct {
	Branch string
	// Tips holds the commit of each ref of the seed bundle.
	Tips []string
	Tip  string
}

// parseHeads reads `git bundle list-heads`. The checked-out branch is
// the branch at HEAD's commit; when several are there, as when the
// issue branch has not left its base yet, it is the one named after
// the job, the issue identifier (ao/ONS-7 for ONS-7). A bundle
// without HEAD must hold one branch.
func parseHeads(out, jobID string) (seed, error) {
	var s seed
	var head string
	branches := map[string]string{}
	var names []string
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		sha, ref, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok {
			continue
		}
		if !slices.Contains(s.Tips, sha) {
			s.Tips = append(s.Tips, sha)
		}
		switch {
		case ref == "HEAD":
			head = sha
		case strings.HasPrefix(ref, "refs/heads/"):
			branches[ref] = sha
			names = append(names, ref)
		}
	}
	slices.Sort(names)
	var at []string
	for _, ref := range names {
		if head == "" || branches[ref] == head {
			at = append(at, ref)
		}
	}
	if len(at) > 1 {
		var named []string
		for _, ref := range at {
			if b := strings.TrimPrefix(ref, "refs/heads/"); b == jobID || strings.HasSuffix(b, "/"+jobID) {
				named = append(named, ref)
			}
		}
		at = named
	}
	if len(at) == 1 {
		s.Branch, s.Tip = strings.TrimPrefix(at[0], "refs/heads/"), branches[at[0]]
		return s, nil
	}
	return seed{}, fmt.Errorf("the seed bundle names no one checked-out branch for %s: %q", jobID, out)
}

func (j *job) seedWorkspace(ctx context.Context, m machine.Machine, repos []protocol.ResolvedRepository, siblings []siblingBundle) (seed, error) {
	bundle := machine.GuestShare + "/seed.bundle"
	out, err := j.guest(ctx, m, "git", "bundle", "list-heads", bundle)
	if err != nil {
		return seed{}, err
	}
	s, err := parseHeads(out, j.id())
	if err != nil {
		return seed{}, err
	}
	ws := machine.GuestWorkspace
	for _, argv := range [][]string{
		{"git", "init", "-q", ws},
		{"git", "-C", ws, "-c", "maintenance.auto=0", "-c", "gc.auto=0", "fetch", "-q", "--update-head-ok", bundle, "+refs/*:refs/*"},
		{"git", "-C", ws, "symbolic-ref", "HEAD", "refs/heads/" + s.Branch},
		{"git", "-C", ws, "reset", "-q", "--hard"},
		// The agent's control directory, with .ao/pr.json, is
		// returned beside the bundle, never committed by git add -A.
		{"sh", "-c", `mkdir -p "$1/.git/info" && echo /.ao >> "$1/.git/info/exclude"`, "sh", ws},
	} {
		if _, err := j.guest(ctx, m, argv...); err != nil {
			return seed{}, err
		}
	}
	for _, sb := range siblings {
		if err := j.seedSiblingRepo(ctx, m, ws, sb); err != nil {
			return seed{}, err
		}
	}
	// Clean up consumed seed bundles inside /run/worker so ephemeral storage stays tidy.
	cleanupArgv := []string{"rm", "-f", bundle}
	for _, sb := range siblings {
		cleanupArgv = append(cleanupArgv, machine.GuestShare+"/"+sb.bundleFile)
	}
	_, _ = j.guest(ctx, m, cleanupArgv...)

	j.log.Info("workspace seeded", slog.String("branch", s.Branch), slog.Int("sibling_repos", len(siblings)))
	_ = repos
	return s, nil
}

func resolveSiblingHead(out, wantedRef string) (branch, sha string, err error) {
	refs := map[string]string{}
	var branchNames []string
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		commit, ref, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || commit == "" || ref == "" {
			continue
		}
		refs[ref] = commit
		if b, isBranch := strings.CutPrefix(ref, "refs/heads/"); isBranch {
			branchNames = append(branchNames, b)
		}
	}
	slices.Sort(branchNames)
	if wantedRef != "" {
		switch {
		case refs["refs/heads/"+wantedRef] != "":
			return wantedRef, refs["refs/heads/"+wantedRef], nil
		case refs["refs/tags/"+wantedRef] != "":
			return "", refs["refs/tags/"+wantedRef], nil
		case refs[wantedRef] != "":
			if b, ok := strings.CutPrefix(wantedRef, "refs/heads/"); ok {
				return b, refs[wantedRef], nil
			}
			return "", refs[wantedRef], nil
		default:
			for _, commit := range refs {
				if commit == wantedRef || (len(wantedRef) >= 7 && strings.HasPrefix(commit, wantedRef)) {
					return "", commit, nil
				}
			}
		}
		return "", "", fmt.Errorf("sibling seed bundle does not contain ref %q", wantedRef)
	}
	if head := refs["HEAD"]; head != "" {
		for _, b := range branchNames {
			if refs["refs/heads/"+b] == head {
				return b, head, nil
			}
		}
		return "", head, nil
	}
	if len(branchNames) == 1 {
		b := branchNames[0]
		return b, refs["refs/heads/"+b], nil
	}
	return "", "", fmt.Errorf("sibling seed bundle names no HEAD or single branch: %q", out)
}

func (j *job) seedSiblingRepo(ctx context.Context, m machine.Machine, ws string, sb siblingBundle) error {
	bundle := machine.GuestShare + "/" + sb.bundleFile
	out, err := j.guest(ctx, m, "git", "bundle", "list-heads", bundle)
	if err != nil {
		return fmt.Errorf("sibling %s: %w", sb.repo.Repo, err)
	}
	branch, sha, err := resolveSiblingHead(out, sb.repo.Ref)
	if err != nil {
		return fmt.Errorf("sibling %s: %w", sb.repo.Repo, err)
	}
	target := sb.repo.GuestPath
	steps := [][]string{
		{"mkdir", "-p", target},
		{"git", "init", "-q", target},
		{"git", "-C", target, "-c", "maintenance.auto=0", "-c", "gc.auto=0", "fetch", "-q", "--update-head-ok", bundle, "+refs/*:refs/*"},
	}
	if branch != "" {
		steps = append(steps,
			[]string{"git", "-C", target, "symbolic-ref", "HEAD", "refs/heads/" + branch},
			[]string{"git", "-C", target, "reset", "-q", "--hard"},
		)
	} else {
		steps = append(steps,
			[]string{"git", "-C", target, "checkout", "-q", "--force", "--detach", sha},
		)
	}
	// Exclude every sibling mount from the primary repo's git status, git add -A,
	// exported bundles, and WIP patches.
	steps = append(steps, []string{
		"sh", "-c", `mkdir -p "$1/.git/info" && printf '/%s\n' "$2" >> "$1/.git/info/exclude"`, "sh", ws, sb.repo.RelMount,
	})
	if sb.repo.Access == protocol.RepoAccessRead {
		// Enforce read-only guest permissions on read-only sibling checkouts.
		steps = append(steps, []string{"chmod", "-R", "a-w", target})
	}
	for _, argv := range steps {
		if _, err := j.guest(ctx, m, argv...); err != nil {
			return fmt.Errorf("sibling %s: %w", sb.repo.Repo, err)
		}
	}
	j.log.Info("sibling repository seeded",
		slog.String("repo", sb.repo.Repo),
		slog.String("mount", target),
		slog.String("access", sb.repo.Access),
		slog.String("ref", sb.repo.Ref))
	return nil
}

// agentEnv is the agent's environment: the run's variables (plus any
// declarative repository env bindings such as HOMELAB_DIR), sorted, then the
// forwarders' addresses. It holds no job token or raw forge credential.
func (j *job) agentEnv(m machine.Machine) []string {
	run := j.offer.Run
	merged := make(map[string]string, len(run.Env))
	maps.Copy(merged, run.Env)
	if resolved, err := protocol.ResolveRepositories(run.Repositories); err == nil {
		for _, r := range resolved {
			maps.Copy(merged, r.ResolvedEnv)
		}
	}
	var env []string
	for _, k := range slices.Sorted(maps.Keys(merged)) {
		env = append(env, k+"="+merged[k])
	}
	proxy := "http://" + m.GuestAddr(protocol.FlowEgress)
	for _, k := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
		env = append(env, k+"="+proxy)
	}
	// What the machine reaches directly bypasses the proxy; a credential
	// host and every undeclared host go to the egress forward.
	noProxyList := append([]string{"127.0.0.1", "localhost"}, j.noProxy...)
	for _, flowName := range []string{protocol.FlowMCP, protocol.FlowLLM} {
		if addr := m.GuestAddr(flowName); addr != "" {
			if host, _, err := net.SplitHostPort(addr); err == nil && host != "" && !slices.Contains(noProxyList, host) {
				noProxyList = append(noProxyList, host)
			}
		}
	}
	noProxy := strings.Join(noProxyList, ",")
	env = append(env, "NO_PROXY="+noProxy, "no_proxy="+noProxy,
		MCPURLEnv+"=http://"+m.GuestAddr(protocol.FlowMCP)+"/",
		StepFileEnv+"="+machine.GuestShare+"/"+StepFile)
	if j.hasLLM() {
		env = append(env, LLMURLEnv+"=http://"+m.GuestAddr(protocol.FlowLLM)+"/v1")
	}
	return append(env, j.inputEnv...)
}

// CapabilityNested is the capability a job requires to get nested
// virtualization in its machine.
const CapabilityNested = "nested"

// mounts are the image's host folders for this job. A per-job folder is
// Host/<job>, created now and kept after the job, so what the job left
// there outlives its machine.
func (j *job) mounts(img config.Image) ([]machine.Mount, error) {
	var out []machine.Mount
	for _, mt := range img.Mounts {
		host := mt.Host
		if mt.PerJob {
			id := j.id()
			if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\:`) {
				return nil, fmt.Errorf("job %q cannot name a folder", id)
			}
			host = filepath.Join(mt.Host, id)
			if err := os.MkdirAll(host, 0o755); err != nil { // #nosec G301 -- the guest user writes it as this user; it holds no secret
				return nil, err
			}
		}
		if _, err := os.Stat(host); err != nil {
			return nil, err
		}
		out = append(out, machine.Mount{Host: host, Guest: mt.Guest, ReadOnly: mt.ReadOnly})
	}
	return out, nil
}

// imageEnv returns the image's plain values and, only when allowUnsafeEnvFiles
// is explicitly enabled for local development, reads the values of its files,
// each sorted by name. Raw host secret injection via env_files fails closed by
// default across both k8s-sandbox and smolvm.
func imageEnv(img config.Image, allowUnsafeEnvFiles bool) ([]string, error) {
	var env []string
	for _, name := range slices.Sorted(maps.Keys(img.Env)) {
		env = append(env, name+"="+img.Env[name])
	}
	if len(img.EnvFiles) > 0 && !allowUnsafeEnvFiles {
		return nil, errors.New("env_files: raw host secret injection via env_files is forbidden (use Control Plane Egress + Credential Proxy, or set smolvm.allow_unsafe_env_files=true for unsafe local dev only)")
	}
	for _, name := range slices.Sorted(maps.Keys(img.EnvFiles)) {
		b, err := os.ReadFile(img.EnvFiles[name]) // #nosec G304 -- explicit unsafe local dev opt-in
		if err != nil {
			return nil, fmt.Errorf("%s: cannot read %s", name, img.EnvFiles[name])
		}
		env = append(env, name+"="+strings.TrimSuffix(string(b), "\n"))
	}
	return env, nil
}

// setup runs one of the image's setup scripts in the machine, in the
// workspace, with the agent's environment.
func (j *job) setup(ctx context.Context, m machine.Machine, script string) error {
	var errOut bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{Argv: []string{"sh", "-c", script}, Env: j.agentEnv(m), Workdir: machine.GuestWorkspace,
		Stdout: io.Discard, Stderr: &limited{w: &errOut, n: 64 << 10}})
	switch {
	case err != nil:
		return err
	case code != 0:
		return fmt.Errorf("exited with status %d: %s", code, tailString(strings.TrimSpace(errOut.String()), 2048))
	}
	j.log.Info("setup ran")
	return nil
}

// runAgent runs the agent with its standard streams on the stdio flow
// until it exits, and then sends its exit status, the stream's last
// frame. A stream that breaks before the control plane closed the
// agent's input, as when the control plane restarts, does not end the job: the
// daemon stops the agent, keeps the machine, dials the stream again
// until the control plane serves it, for at most a lease, and starts the
// agent again in the same workspace, where the restarted control plane
// resumes the agent's session.
func (j *job) runAgent(ctx context.Context, m machine.Machine, s seed, adopted bool) (int, error) {
	if j.offer.Run.Command == "" && !j.wantsSandboxTunnel() {
		return -1, errors.New("the run names no command")
	}
	var conn *stdio.Conn
	var err error
	if adopted {
		conn, err = j.redialStdio(ctx)
	} else {
		conn, err = j.flows.DialStdio(ctx)
	}
	if err != nil {
		return -1, j.releaseIfGone(err)
	}
	reconnecting := adopted
	for {
		code, broken, err := j.runAgentOnce(ctx, m, s, conn, reconnecting)
		if !broken || ctx.Err() != nil {
			return code, err
		}
		j.log.Warn("stdio stream broke before the agent's input closed: keeping the machine and dialing the stream again")
		if conn, err = j.redialStdio(ctx); err != nil {
			return -1, err
		}
		reconnecting = true
		j.log.Info("stdio stream open again; starting the agent again")
	}
}

// errStdioNotServed is a stdio stream the control plane did not serve
// again after it broke.
var errStdioNotServed = errors.New("the stdio stream was not served again")

// redialStdio dials the stdio stream until the control plane serves it,
// for as long as the job's heartbeats renew its lease: the lease says
// the control plane still wants the job, however long it takes to serve
// the stream again, as a control plane that adopts the run again may. It gives
// up when the job ends, as when the lease is lost or can no longer be
// renewed, when the control plane answers that it no longer wants the
// job (410), or when it refuses the job's token.
func (j *job) redialStdio(ctx context.Context) (*stdio.Conn, error) {
	var conn *stdio.Conn
	err := j.retryWhileLeased(ctx, "stdio stream", func() (bool, error) {
		c, err := j.flows.DialStdio(ctx)
		if err != nil {
			refused, ok := errors.AsType[*stdio.RefusedError](err)
			return !ok || retryable(refused.Status), err
		}
		conn = c
		return false, nil
	})
	if err != nil && ctx.Err() == nil {
		err = fmt.Errorf("%w: %w", errStdioNotServed, err)
	}
	return conn, err
}

// retryable reports whether a control plane's answer may change once a
// restarting control plane is back: an attempt it has not opened yet, a stream
// it still holds, or a proxy in front of it.
func retryable(status int) bool {
	switch status {
	case http.StatusNotFound, http.StatusConflict, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// retryableFlow reports whether a flow request may succeed once a
// restarting control plane is back: it never reached it, or it was
// answered as [retryable] says.
func retryableFlow(err error) bool {
	if se, ok := errors.AsType[*flows.StatusError](err); ok {
		return retryable(se.Status) && se.Status != http.StatusConflict
	}
	return err != nil
}

// retry calls try until it succeeds, reports its failure final, the
// job ends, or a lease has passed since the first try, waiting longer
// between tries up to a heartbeat interval. A failure that says the
// control plane no longer wants the job releases it.
func (j *job) retry(ctx context.Context, what string, try func() (again bool, err error)) error {
	return j.tries(ctx, what, true, try)
}

// retryWhileLeased calls try as retry does, with no bound of its own:
// the job's heartbeats end the job, and so the tries, when its lease is
// lost or can no longer be renewed.
func (j *job) retryWhileLeased(ctx context.Context, what string, try func() (again bool, err error)) error {
	return j.tries(ctx, what, false, try)
}

func (j *job) tries(ctx context.Context, what string, bounded bool, try func() (again bool, err error)) error {
	wait := 100 * time.Millisecond
	start := time.Now()
	for {
		again, err := try()
		if err == nil {
			return nil
		}
		if gone(err) {
			j.release(err)
			return fmt.Errorf("%s: %w", what, err)
		}
		if !again {
			return err
		}
		if bounded && time.Since(start) > j.d.leaseDuration() {
			return fmt.Errorf("%s: not served within a lease (%s): %w", what, j.d.leaseDuration(), err)
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%s: %w (%w)", what, context.Cause(ctx), err)
		}
		j.log.Debug("retrying", slog.String("what", what), slog.String("error", err.Error()), slog.Duration("in", wait))
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w (%w)", what, context.Cause(ctx), err)
		case <-time.After(wait):
		}
		wait = min(2*wait, j.d.heartbeatInterval())
	}
}

// runAgentOnce runs the agent over conn, and reports whether the stream
// broke before the control plane closed the agent's input.
func (j *job) runAgentOnce(ctx context.Context, m machine.Machine, s seed, conn *stdio.Conn, reconnecting bool) (int, bool, error) {
	run := j.offer.Run
	if j.wantsSandboxTunnel() {
		return j.runSandboxTunnelAgent(ctx, m, s, conn, reconnecting)
	}
	stdin, stdinW := io.Pipe()
	agentCtx, stopAgent := context.WithCancelCause(ctx)
	var probeWG sync.WaitGroup
	stdinDone := make(chan struct{})
	defer func() {
		stopAgent(nil)
		_ = stdin.Close()
		_ = conn.Close()
		<-stdinDone
		probeWG.Wait()
	}()
	var markActivity func()
	if run.StallTimeoutMS > 0 {
		stallTimeout := time.Duration(run.StallTimeoutMS) * time.Millisecond
		touch := make(chan struct{}, 1)
		markActivity = func() {
			select {
			case touch <- struct{}{}:
			default:
			}
		}
		watchdogDone := make(chan struct{})
		defer func() {
			stopAgent(nil)
			<-watchdogDone
		}()
		go func() {
			defer close(watchdogDone)
			timer := time.NewTimer(stallTimeout)
			defer timer.Stop()
			for {
				select {
				case <-agentCtx.Done():
					return
				case <-touch:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					timer.Reset(stallTimeout)
				case <-timer.C:
					j.log.Warn("agent stalled past stall_timeout_ms: stopping agent before pre-teardown capture",
						slog.Int("stall_timeout_ms", run.StallTimeoutMS))
					stopAgent(fmt.Errorf("%w: no agent output for %s", errJobTimeout, stallTimeout))
					return
				}
			}
		}()
	}
	var broken atomic.Bool
	go func() {
		defer close(stdinDone)
		closed, err := pumpStdin(
			conn,
			stdinW,
			&probeWG,
			func() []byte { return j.controlFiles(agentCtx, m) },
			func() []byte { return j.workspaceProbeJSON(agentCtx, m, s) },
		)
		if !closed {
			broken.Store(true)
			stopAgent(nil)
		}
		if err != nil {
			stdinW.CloseWithError(err)
			if ctx.Err() == nil {
				j.log.Warn("stdio input ended", slog.String("error", err.Error()))
			}
			return
		}
		_ = stdinW.Close()
	}()
	var stderr bytes.Buffer
	var execStdin io.Reader = stdin
	var execStdout io.Writer = stdio.Writer{C: conn, Type: stdio.Stdout}
	execStderr := io.MultiWriter(&limited{w: &stderr, n: 64 << 10}, lenient{stdio.Writer{C: conn, Type: stdio.Stderr}})
	if markActivity != nil {
		execStdin = activityReader{r: execStdin, onRead: markActivity}
		execStdout = activityWriter{w: execStdout, onWrite: markActivity}
		execStderr = activityWriter{w: execStderr, onWrite: markActivity}
	}
	j.log.Info("agent starting", slog.String("command", run.Command))
	code, err := m.Exec(agentCtx, machine.Exec{
		Argv: append([]string{run.Command}, run.Args...), Env: j.agentEnv(m), Workdir: machine.GuestWorkspace,
		Stdin:  execStdin,
		Stdout: execStdout,
		Stderr: execStderr,
	})
	_ = stdin.Close()
	if errors.Is(context.Cause(agentCtx), errJobTimeout) {
		return -1, false, context.Cause(agentCtx)
	}
	if broken.Load() {
		return -1, true, nil
	}
	if err == nil {
		j.log.Info("agent exited", slog.Int("status", code), slog.Int64("egress_requests", j.egress.Requests()), slog.Int64("llm_requests", j.llm.Requests()))
	}
	if code != 0 && stderr.Len() > 0 {
		j.log.Info("agent standard error", slog.String("tail", tailString(stderr.String(), 2048)))
	}
	if ctx.Err() == nil {
		if xerr := conn.WriteFrame(stdio.Exit, stdio.ExitPayload(code)); xerr != nil {
			j.log.Warn("the agent's exit did not reach the stdio flow", slog.String("error", xerr.Error()))
		}
	}
	return code, false, err
}

type activityWriter struct {
	w       io.Writer
	onWrite func()
}

func (a activityWriter) Write(p []byte) (int, error) {
	if len(p) > 0 {
		a.onWrite()
	}
	return a.w.Write(p)
}

type activityReader struct {
	r      io.Reader
	onRead func()
}

func (a activityReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if n > 0 {
		a.onRead()
	}
	return n, err
}

// pumpStdin feeds the agent's standard input from the stream's I frames
// until C, the stream's end, or a frame the control plane does not send,
// and reports whether the input closed: C, or an agent that stopped
// reading. A stream that ends without C is broken; the caller closes w.
// On ao-stdio/2+ it answers each S frame with files, as an F frame,
// without holding up the input. On ao-stdio/3 it answers each W
// frame with workspace state, as a P frame, without holding up the input.
func pumpStdin(c *stdio.Conn, w *io.PipeWriter, wg *sync.WaitGroup, files, workspace func() []byte) (bool, error) {
	launch := func(fn func()) {
		if wg != nil {
			wg.Go(fn)
			return
		}
		go fn()
	}
	for pipeOpen := true; pipeOpen; {
		typ, payload, err := c.ReadFrame()
		switch {
		case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed):
			return false, nil
		case err != nil:
			return false, err
		case typ == stdio.StdinClosed:
			return true, nil
		case typ == stdio.ControlFilesRequest && c.Files():
			if files != nil {
				launch(func() { _ = c.WriteFrame(stdio.ControlFiles, files()) })
			}
			continue
		case typ == stdio.WorkspaceProbeRequest && c.WorkspaceProbe():
			if workspace != nil {
				launch(func() { _ = c.WriteFrame(stdio.WorkspaceProbe, workspace()) })
			}
			continue
		case typ != stdio.Stdin:
			return true, fmt.Errorf("unexpected stdio frame type %q from the control plane", typ)
		}
		if _, writeErr := w.Write(payload); writeErr != nil {
			// The agent closed its stdin pipe; stop pumping cleanly.
			pipeOpen = false
		}
	}
	return true, nil
}

// lenient drops what its writer refuses, so that the loss of standard
// error on the stream does not stop the agent's diagnostics in the log.
type lenient struct{ w io.Writer }

func (l lenient) Write(p []byte) (int, error) {
	_, _ = l.w.Write(p)
	return len(p), nil
}

// guestControlDir is the agent's control directory, whose pull request
// suggestion, status and criteria verdict are returned beside the bundle.
const guestControlDir = machine.GuestWorkspace + "/.ao/"

// exportBundleAndControlFiles exports the issue branch bundle (if present) and
// reads .ao/{pr.json,status,criteria.json} from the running machine.
func (j *job) exportBundleAndControlFiles(ctx context.Context, m machine.Machine, share string, s seed) (res flows.Result, bundlePath, note string, hasNewCommits bool, err error) {
	ws := machine.GuestWorkspace
	var out bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{Argv: []string{"git", "-C", ws, "rev-parse", "-q", "--verify", "refs/heads/" + s.Branch + "^{commit}"},
		Stdout: &out, Stderr: io.Discard})
	if err != nil {
		return flows.Result{}, "", "", false, fmt.Errorf("git: %w", err)
	}
	tip := strings.TrimSpace(out.String())
	switch {
	case code != 0 || tip == "":
		j.log.Info("the machine has no issue branch; returning no bundle", slog.String("branch", s.Branch))
		note = "no issue branch " + s.Branch + " in the machine"
	default:
		exclude := s.Tips
		note = "returned the new commits of " + s.Branch
		hasNewCommits = tip != s.Tip
		if tip == s.Tip {
			parents, err := j.guest(ctx, m, "git", "-C", ws, "rev-parse", tip+"^@")
			if err != nil {
				return flows.Result{}, "", "", false, err
			}
			exclude = strings.Fields(parents)
			note = "no new commits on " + s.Branch + "; returned its tip"
		}
		argv := []string{"git", "-C", ws, "bundle", "create", "-q", machine.GuestShare + "/result.bundle", "refs/heads/" + s.Branch}
		if len(exclude) > 0 {
			argv = append(append(argv, "--not"), exclude...)
		}
		if _, err := j.guest(ctx, m, argv...); err != nil {
			return flows.Result{}, "", "", false, err
		}
		if syncer, ok := m.(shareFromGuestSyncer); ok {
			if err := syncer.SyncShareFromGuest(ctx, "result.bundle"); err != nil {
				return flows.Result{}, "", "", false, err
			}
		}
		bundlePath = filepath.Join(share, "result.bundle")
	}
	pr, err := j.readControlFile(ctx, m, "pr.json", protocol.MaxPRFile)
	if err != nil {
		return flows.Result{}, "", "", false, err
	}
	res.PR = pr
	if res.Status, err = j.readControlFile(ctx, m, "status", protocol.MaxStatusFile); err != nil {
		return flows.Result{}, "", "", false, err
	}
	if res.Criteria, err = j.readControlFile(ctx, m, "criteria.json", protocol.MaxCriteriaFile); err != nil {
		return flows.Result{}, "", "", false, err
	}
	return res, bundlePath, note, hasNewCommits, nil
}

// returnResult returns the issue branch on the bundles flow: a bundle of
// refs/heads/<branch> that leaves out the seed's commits (a branch with
// nothing new is bundled as its tip alone), and the agent's
// .ao/pr.json, .ao/status and .ao/criteria.json beside it
// when there are. When the job exited without a clean normal completion
// (new commits + .ao/pr.json + status 0), it probes /workspace and
// preserves any uncommitted modified/untracked files as a bounded WIP patch
// part (wip_patch) before teardown.
func (j *job) returnResult(ctx context.Context, m machine.Machine, share string, s seed, exitCode int, runErr error) (string, error) {
	res, bundle, note, hasNewCommits, err := j.exportBundleAndControlFiles(ctx, m, share, s)
	if err != nil {
		return "", err
	}
	pr := res.PR

	var wsSnap *protocol.WorkspaceState
	var wipSnap *protocol.WIPSummary
	cleanNormalSuccess := exitCode == 0 && runErr == nil && hasNewCommits && pr != nil
	if !cleanNormalSuccess {
		wsState, candidates := probeWorkspaceDetail(ctx, m, s)
		wsCopy := wsState
		wsSnap = &wsCopy
		switch {
		case wsState.ProbeError != "":
			j.log.Warn("pre-teardown workspace probe failed", slog.String("error", wsState.ProbeError))
		case wsState.HasUncommittedWork():
			patch, wipSum, wipErr := captureWIPPatch(ctx, m, candidates, protocol.MaxWIPPatchFile, configuredWIPExcludes(j.offer.Run))
			if wipErr != nil {
				j.log.Warn("pre-teardown wip patch capture failed", slog.String("error", wipErr.Error()))
				wipSum.Error = wipErr.Error()
			}
			if len(patch) > 0 {
				res.WIPPatch = patch
			}
			wipCopy := wipSum
			wipSnap = &wipCopy
		}
	}

	var uploadOutcome flows.UploadOutcome
	// A control plane that restarts takes the result once it is back.
	if err := j.retry(ctx, "result", func() (bool, error) {
		res.Bundle = nil
		if bundle != "" {
			f, err := os.Open(bundle) // #nosec G304 -- the job's own directory
			if err != nil {
				return false, err
			}
			defer func() { _ = f.Close() }()
			res.Bundle = f
		}
		var uerr error
		uploadOutcome, uerr = j.flows.UploadResultWithOutcome(ctx, res)
		return retryableFlow(uerr), uerr
	}); err != nil {
		if wsSnap != nil || wipSnap != nil {
			j.setFinalWorkspaceAndWIP(wsSnap, wipSnap)
		}
		return "", err
	}
	if wipSnap != nil {
		wipSnap.Uploaded = uploadOutcome.WIPPatchUploaded
		if uploadOutcome.WIPPatchFallback {
			wipSnap.FallbackReason = "control_plane_rejected_wip_patch"
			j.log.Warn("control plane rejected wip_patch with HTTP 400; uploaded result without wip_patch")
		}
	}
	if wsSnap != nil || wipSnap != nil {
		j.setFinalWorkspaceAndWIP(wsSnap, wipSnap)
	}
	j.log.Info("result returned", slog.String("branch", s.Branch), slog.Bool("bundle", bundle != ""), slog.Bool("pr", pr != nil),
		slog.Bool("status", res.Status != nil), slog.Bool("criteria", res.Criteria != nil), slog.Bool("wip_patch", uploadOutcome.WIPPatchUploaded))
	for name, data := range map[string][]byte{"pr.json": pr, "status": res.Status, "criteria.json": res.Criteria} {
		if data != nil {
			note += ", with .ao/" + name
		}
	}
	if uploadOutcome.WIPPatchUploaded {
		note += ", with wip_patch"
	}
	return note, nil
}

// preserveWIPOnTimeout runs a bounded pre-teardown /workspace probe and
// captures/uploads a WIP patch before stopping and tearing down the machine
// when a job timed out (errJobTimeout). Failures are logged and never block
// machine teardown.
func (j *job) preserveWIPOnTimeout(ctx context.Context, m machine.Machine, share string, s seed) {
	pctx, cancel := context.WithTimeout(ctx, wipCaptureTimeout)
	defer cancel()

	wsState, candidates := probeWorkspaceDetail(pctx, m, s)
	wsCopy := wsState
	if wsState.ProbeError != "" {
		j.log.Warn("pre-teardown workspace probe on timeout failed", slog.String("error", wsState.ProbeError))
		j.setFinalWorkspaceAndWIP(&wsCopy, nil)
		return
	}
	if !wsState.HasUncommittedWork() {
		j.setFinalWorkspaceAndWIP(&wsCopy, nil)
		return
	}

	patch, wipSum, wipErr := captureWIPPatch(pctx, m, candidates, protocol.MaxWIPPatchFile, configuredWIPExcludes(j.offer.Run))
	if wipErr != nil {
		j.log.Warn("pre-teardown wip patch capture on timeout failed", slog.String("error", wipErr.Error()))
		wipSum.Error = wipErr.Error()
	}
	if len(patch) == 0 {
		wipCopy := wipSum
		j.setFinalWorkspaceAndWIP(&wsCopy, &wipCopy)
		return
	}

	res, bundle, _, _, exportErr := j.exportBundleAndControlFiles(pctx, m, share, s)
	if exportErr != nil {
		j.log.Warn("pre-teardown bundle export on timeout failed; uploading wip_patch alone", slog.String("error", exportErr.Error()))
		res = flows.Result{}
		bundle = ""
	}
	res.WIPPatch = patch
	if bundle != "" {
		f, err := os.Open(bundle) // #nosec G304 -- the job's own directory
		if err == nil {
			defer func() { _ = f.Close() }()
			res.Bundle = f
		}
	}
	outcome, uerr := j.flows.UploadResultWithOutcome(pctx, res)
	if uerr != nil {
		j.log.Warn("pre-teardown wip result upload on timeout failed", slog.String("error", uerr.Error()))
		if wipSum.Error == "" {
			wipSum.Error = uerr.Error()
		}
	} else {
		wipSum.Uploaded = outcome.WIPPatchUploaded
		if outcome.WIPPatchFallback {
			wipSum.FallbackReason = "control_plane_rejected_wip_patch"
			j.log.Warn("control plane rejected wip_patch with HTTP 400 on timeout; uploaded result without wip_patch")
		} else {
			j.log.Info("preserved uncommitted wip patch before timeout teardown",
				slog.Int("wip_bytes", wipSum.Bytes), slog.Int("files_included", wipSum.FilesIncluded),
				slog.Bool("truncated", wipSum.Truncated))
		}
	}
	wipCopy := wipSum
	j.setFinalWorkspaceAndWIP(&wsCopy, &wipCopy)
}

// controlFiles is the answer to ao-stdio/2's S frame: the agent's
// .ao files the result returns, as they are now, by file name. A
// file that cannot be read is left out, as one the agent has not written;
// the result reads it again.
func (j *job) controlFiles(ctx context.Context, m machine.Machine) []byte {
	files := map[string][]byte{}
	for name, limit := range map[string]int{"pr.json": protocol.MaxPRFile, "status": protocol.MaxStatusFile, "criteria.json": protocol.MaxCriteriaFile} {
		data, err := j.readControlFile(ctx, m, name, limit)
		if err != nil {
			j.log.Warn("an .ao file asked for between turns is left out", slog.String("file", name), slog.String("error", err.Error()))
			continue
		}
		if data != nil {
			files[name] = data
		}
	}
	b, _ := json.Marshal(files)
	return b
}

// readControlFile returns the agent's .ao/<name>, or nil when it
// wrote none. One over limit fails the return, as the control plane
// would refuse it.
func (j *job) readControlFile(ctx context.Context, m machine.Machine, name string, limit int) ([]byte, error) {
	var out bytes.Buffer
	script := `test -f "$1" || exit 3; exec cat "$1"`
	code, err := m.Exec(ctx, machine.Exec{Argv: []string{"sh", "-c", script, "sh", guestControlDir + name},
		Stdout: &limited{w: &out, n: limit + 1}, Stderr: io.Discard})
	switch {
	case err != nil:
		return nil, fmt.Errorf("reading .ao/%s: %w", name, err)
	case code == 3:
		return nil, nil
	case code != 0:
		return nil, fmt.Errorf("reading .ao/%s: exit status %d", name, code)
	case out.Len() > limit:
		return nil, fmt.Errorf(".ao/%s exceeds %d bytes", name, limit)
	}
	return out.Bytes(), nil
}

// usageAnswer is what a usage command prints.
type usageAnswer struct {
	InputTokens      *int64 `json:"input_tokens"`
	OutputTokens     *int64 `json:"output_tokens"`
	CacheReadTokens  *int64 `json:"cache_read_tokens"`
	CacheWriteTokens *int64 `json:"cache_write_tokens"`
	Model            string `json:"model"`
}

// readUsage runs the agent kind's usage command and returns the usage
// the daemon reports and why it is what it is. A run that made model
// requests and whose amount cannot be read reports "measured": false:
// spend occurred, amount unknown, never zero. A run that made no model
// request and whose amount cannot be read spent nothing: zero, measured.
func (j *job) readUsage(ctx context.Context, m machine.Machine) (protocol.Usage, string) {
	requests := j.modelRequests()
	unknown := func(why string) (protocol.Usage, string) {
		if requests == 0 {
			return protocol.Usage{Measured: true}, "no model requests; " + why
		}
		return protocol.Usage{Measured: false}, why
	}
	argv := j.d.cfg.UsageCommand(j.offer.Run.Command)
	if len(argv) == 0 {
		return unknown(fmt.Sprintf("no usage command is configured for %q", filepath.Base(j.offer.Run.Command)))
	}
	var out, errOut bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{Argv: argv, Env: j.agentEnv(m), Workdir: machine.GuestWorkspace,
		Stdout: &limited{w: &out, n: 1 << 20}, Stderr: &limited{w: &errOut, n: 4096}})
	switch {
	case err != nil:
		return unknown("usage command: " + err.Error())
	case code != 0:
		return unknown(fmt.Sprintf("usage command exited with status %d: %s", code, tailString(strings.TrimSpace(errOut.String()), 512)))
	}
	var a usageAnswer
	if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &a); err != nil || a.InputTokens == nil || a.OutputTokens == nil {
		return unknown("usage command printed no input_tokens and output_tokens")
	}
	u := protocol.Usage{InputTokens: *a.InputTokens, OutputTokens: *a.OutputTokens, Model: a.Model, Measured: true}
	if a.CacheReadTokens != nil {
		u.CacheReadTokens = *a.CacheReadTokens
	}
	if a.CacheWriteTokens != nil {
		u.CacheWriteTokens = *a.CacheWriteTokens
	}
	for _, n := range []int64{u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens} {
		if n < 0 {
			return unknown("usage command printed a negative count")
		}
	}
	return u, "read by the usage command"
}

func (j *job) reportUsage(ctx context.Context, m machine.Machine) {
	u, why := j.readUsage(ctx, m)
	if err := j.retry(ctx, "usage", func() (bool, error) {
		err := j.flows.PostUsage(ctx, u)
		return retryableFlow(err), err
	}); err != nil {
		j.log.Error("usage not delivered", slog.String("error", err.Error()))
		return
	}
	j.log.Info("usage reported", slog.Bool("measured", u.Measured), slog.Int64("input_tokens", u.InputTokens),
		slog.Int64("output_tokens", u.OutputTokens), slog.Int64("model_requests", j.modelRequests()), slog.String("why", why))
}

// limited keeps the first n bytes written and drops the rest.
type limited struct {
	w io.Writer
	n int
}

func (l *limited) Write(p []byte) (int, error) {
	if l.n > 0 {
		k := min(len(p), l.n)
		_, _ = l.w.Write(p[:k])
		l.n -= k
	}
	return len(p), nil
}

func tailString(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
