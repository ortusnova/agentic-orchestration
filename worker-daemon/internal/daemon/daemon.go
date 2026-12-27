// Package daemon is the worker daemon: it runs durable Hatchet workflows
// against configured sandbox backends (smolvm or k8s-sandbox), tracks live
// host capacity and PSI pressure headroom, and manages clean shutdown.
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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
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

type trackedJob interface {
	getAllocated() protocol.Term
	machine() machine.Machine
	observeStats(machine.ResourceStats)
	requires() protocol.Requires
	listeners() []net.Addr
	cancelForShutdown(isK8s bool)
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
	jobs map[string]trackedJob
	// adopted starts each job adopted from a previous run (used by test harness).
	adopted []func()
	// onYield is invoked when CheckPressure triggers sustained-pressure yield.
	onYield func(ctx context.Context, reason string)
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
		jobs:      map[string]trackedJob{},
	}
	d.HatchetRuntimeFactory = opt.HatchetRuntimeFactory
	d.heartbeat.Store(int64(DefaultHeartbeat))
	d.lease.Store(int64(3 * DefaultHeartbeat))
	return d, nil
}

func (d *Daemon) jobsDir() string { return filepath.Join(d.cfg.StateDir, "jobs") }

// Run starts the Hatchet worker runtime (when configured) and blocks until ctx
// is canceled, then drains gracefully and returns.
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
	)
	if d.cfg.Hatchet != nil {
		if err := d.startHatchet(ctx); err != nil {
			return err
		}
		d.log.Info("running Hatchet as single orchestrator")
	} else {
		d.log.Warn("hatchet is not configured; idling until shutdown")
	}
	<-ctx.Done()
	d.shutdown()
	return nil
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
	jobs := make([]trackedJob, 0, len(d.jobs))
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
		req := j.requires()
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
		d.mu.Lock()
		fn := d.onYield
		d.mu.Unlock()
		if fn != nil {
			fn(ctx, ps.DeferralReason)
		}
	}
	return ps, nil
}

func (d *Daemon) shutdown() {
	d.mu.Lock()
	jobs := make([]trackedJob, 0, len(d.jobs))
	for _, j := range d.jobs {
		jobs = append(jobs, j)
	}
	d.mu.Unlock()
	isK8s := d.isK8sSandbox()
	for _, j := range jobs {
		j.cancelForShutdown(isK8s)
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
