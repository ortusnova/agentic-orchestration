package daemon

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/steward"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

// HatchetRuntime binds the Deliverable Adapter registry, the concrete
// engineering runtime, interactive sandbox lease manager, shared checkpoint
// storage, and optional steward workflows to the Hatchet worker. A daemon whose
// configuration names no Hatchet leaves it nil.
type HatchetRuntime struct {
	// Deliverables holds every adapter a step may run.
	Deliverables *deliverable.Registry
	// Engineering is the concrete engineering adapter.
	Engineering *engineering.Adapter
	// Interactive manages interactive:sandbox-lease Hatchet workflow runs.
	Interactive *interactive.LeaseManager
	// Checkpoints is the interactive workspace CheckpointStore (shared
	// HTTPCheckpointStore targeting ao-control in production, or local
	// DirCheckpointStore fallback when unconfigured in standalone tests).
	Checkpoints workspace.CheckpointStore
	// MachineFactory provisions per-session sandboxes on the daemon's
	// configured smolvm or k8s-sandbox backend.
	MachineFactory func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error)
	// Steward holds the optional capability/role-driven steward workflows
	// (ops-triage, ops-repair, release-steward, spec-steward, planner-steward)
	// registered on this worker when configured.
	Steward *steward.Runner
	// CIRehearsal holds the optional warm-vm PR CI rehearsal runner
	// (ci-rehearsal:run_rehearsal) registered on smolvm-capable workers.
	CIRehearsal *cirehearsal.Runner
	// BaselineRefresh holds the optional slot-bounded warm-baseline-refresh
	// runner registered when hatchet.baseline_refresh_command is configured.
	BaselineRefresh *cirehearsal.RefreshRunner
	// OrphanGC holds the optional in-process 5-minute orphan sandbox GC loop
	// started alongside Worker.Run when hatchet.orphan_gc_command is configured.
	OrphanGC *OrphanGCLoop
	// Worker is the Hatchet worker.
	Worker *hatchet.Worker
	// Steps are the actions the worker registers.
	Steps []hatchet.Step

	deployEnv    string
	backend      string
	baselineName string
	log          *slog.Logger
}

// EngineeringOptions are the runtime's services; the caller sets what its
// deployment has.
type EngineeringOptions struct {
	// WorkspaceRoot holds one working tree per workstream.
	WorkspaceRoot string
	// Bundles fetch a workstream's seed and snapshots.
	Bundles engineering.BundleFetcher
	// Sessions overrides the session executor when non-nil. When nil and
	// cfg.Hatchet.ACPGateway is configured, an [engineering.ACPGatewayExecutor]
	// is constructed automatically; otherwise [engineering.SandboxExecutor].
	Sessions engineering.SessionExecutor
	// MachineFactory optionally provisions a per-session sandbox machine for
	// Hatchet ACP gateway execution.
	MachineFactory func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error)
	// Gates read CI and review evidence.
	Gates engineering.GateEvaluator
	// SCM delivers branches and pull requests.
	SCM engineering.SCMClient
	// WorkClasses resolves WorkClass policies by ID from pkg/workclass.
	WorkClasses engineering.WorkClassResolver
	// Reviewer executes cross-model adversarial PR reviews.
	Reviewer engineering.AdversarialReviewer
	// Diffs inspects PR diffs for protected_paths enforcement.
	Diffs engineering.PRDiffInspector
}

// HatchetWorkerOptions wire the Hatchet worker.
type HatchetWorkerOptions struct {
	// Probe reads the host; nil reads the real one.
	Probe hostinfo.Probe
	// DialOptions replace the worker's dial options, for an in-process test.
	DialOptions []grpc.DialOption
	// TLS is the Pomerium client TLS; nil builds it from the configuration.
	TLS *tls.Config
	// Log receives the runtime's diagnostics.
	Log *slog.Logger
	// Backend optionally supplies the daemon's configured smolvm or k8s-sandbox
	// machine backend for interactive leases and MachineFactory.
	Backend machine.Backend
	// Checkpoints optionally overrides the interactive workspace CheckpointStore.
	Checkpoints workspace.CheckpointStore
	// Steward optionally registers enabled steward workflows on this Hatchet
	// worker alongside the engineering and interactive steps.
	Steward *steward.Runner
	// Interactive optionally overrides the default interactive:sandbox-lease
	// LeaseManager registered on this Hatchet worker.
	Interactive *interactive.LeaseManager
	// CIRehearsal optionally overrides the ci-rehearsal:run_rehearsal Runner
	// registered on this Hatchet worker.
	CIRehearsal *cirehearsal.Runner
	// BaselineRefresh optionally overrides the warm-baseline-refresh Runner
	// registered on this Hatchet worker.
	BaselineRefresh *cirehearsal.RefreshRunner
	// OrphanGC optionally overrides the in-process orphan GC loop.
	OrphanGC *OrphanGCLoop
}

// HatchetRuntimeFactory builds a daemon's Hatchet runtime from its
// configuration. A test supplies one that dials an in-process engine; the
// daemon's own builds NewDefaultHatchetRuntimeWithBackend.
type HatchetRuntimeFactory func(cfg config.Config) (*HatchetRuntime, error)

// NewHatchetRuntime wires the Deliverable Adapter registry and the
// engineering adapter for cfg, and builds the Hatchet worker when cfg
// enables it. It returns nil, nil when cfg names no Hatchet.
func NewHatchetRuntime(cfg config.Config, opt EngineeringOptions, tlsConfig *tls.Config, log *slog.Logger) (*HatchetRuntime, error) {
	return NewHatchetRuntimeWith(cfg, opt, HatchetWorkerOptions{TLS: tlsConfig, Log: log})
}

// NewHatchetRuntimeWith wires the runtime, giving the Hatchet worker opt's
// probe, dial options and TLS. It returns nil, nil when cfg names no
// Hatchet.
func NewHatchetRuntimeWith(cfg config.Config, opt EngineeringOptions, wopt HatchetWorkerOptions) (*HatchetRuntime, error) {
	if cfg.Hatchet == nil {
		return nil, nil
	}
	log := wopt.Log
	if log == nil {
		log = slog.Default()
	}
	if opt.WorkspaceRoot == "" {
		opt.WorkspaceRoot = filepath.Join(cfg.StateDir, "workspaces")
	}
	var err error
	tlsConfig := wopt.TLS
	if tlsConfig == nil {
		if tlsConfig, err = cp.TLSConfig(cfg.ControlPlane.TLS); err != nil {
			return nil, err
		}
	}
	cpHTTP := cp.HTTPClient(tlsConfig)

	sessions := opt.Sessions
	if sessions == nil {
		sessions = defaultHatchetSessions(cfg, tlsConfig, opt.MachineFactory, opt.Bundles)
	}
	adapter := &engineering.Adapter{
		Workspaces:  &engineering.GitWorkspaces{Root: opt.WorkspaceRoot, Bundles: opt.Bundles},
		Sessions:    sessions,
		Gates:       opt.Gates,
		SCM:         opt.SCM,
		WorkClasses: opt.WorkClasses,
		Reviewer:    opt.Reviewer,
		Diffs:       opt.Diffs,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		return nil, err
	}
	steps, err := hatchet.EngineerSteps(deliverables)
	if err != nil {
		return nil, err
	}

	ckptStore := wopt.Checkpoints
	if ckptStore == nil {
		ckptStore, err = defaultCheckpointStore(cfg, cpHTTP, log)
		if err != nil {
			return nil, err
		}
	}
	intMgr := wopt.Interactive
	if intMgr == nil {
		intMgr, err = defaultInteractiveLeaseManager(cfg, wopt.Backend, ckptStore, cpHTTP, log)
		if err != nil {
			return nil, err
		}
	}
	intStep, err := interactive.Step(intMgr)
	if err != nil {
		return nil, err
	}
	steps = append(steps, intStep)
	var worker *hatchet.Worker
	ciRunner := wopt.CIRehearsal
	if ciRunner == nil && wopt.Backend != nil && (cfg.Backend == "" || cfg.Backend == config.BackendSmolvm) && strings.TrimSpace(cfg.WorkerID) != "" && strings.TrimSpace(cfg.DeployEnv) != "" {
		ciRunner, err = cirehearsal.NewRunner(cirehearsal.RunnerConfig{
			WorkerID:  cfg.WorkerID,
			DeployEnv: cfg.DeployEnv,
			Labels: func() hatchet.WorkerLabels {
				if worker != nil {
					if fresh, rerr := worker.RefreshLabels(); rerr == nil {
						return fresh
					}
					return worker.Labels()
				}
				return hatchet.WorkerLabels{}
			},
			Backend:     wopt.Backend,
			HostCommand: slices.Clone(cfg.Hatchet.CIRehearsalCommand),
			PackPaths:   cfg.Smolvm.Packs,
			Cgroup:      defaultCgroupForConfig(cfg),
			GuestUser:   cfg.Smolvm.User,
			MinCPU:      int(cfg.SmallestJob.CPU),
			MinMemGiB:   int(cfg.SmallestJob.MemGiB),
			MinDiskGiB:  int(cfg.SmallestJob.DiskGiB),
			LogSink: func(ctx context.Context, taskRunExternalID, message string) {
				if worker == nil {
					return
				}
				if perr := worker.Services().PutLog(ctx, taskRunExternalID, message); perr != nil {
					log.Debug("ci-rehearsal live PutLog skipped", slog.String("error", perr.Error()))
				}
			},
			OnRefreshLabels: func(ctx context.Context) {
				if worker == nil {
					return
				}
				if _, rerr := worker.RefreshAndUpsertLabels(ctx); rerr != nil {
					log.Debug("ci-rehearsal label refresh after bounce failed", slog.String("error", rerr.Error()))
				}
			},
			Logger: log,
		})
		if err != nil {
			return nil, fmt.Errorf("daemon: init ci-rehearsal runner: %w", err)
		}
	}
	if ciRunner != nil {
		ciSteps, err := cirehearsal.Steps(ciRunner)
		if err != nil {
			return nil, err
		}
		steps = append(steps, ciSteps...)
	}
	baselineName := cfg.Hatchet.EffectiveBaselineName()
	refreshRunner := wopt.BaselineRefresh
	if refreshRunner == nil && len(cfg.Hatchet.BaselineRefreshCommand) > 0 && (cfg.Backend == "" || cfg.Backend == config.BackendSmolvm) && strings.TrimSpace(cfg.WorkerID) != "" && strings.TrimSpace(cfg.DeployEnv) != "" {
		refreshRunner, err = cirehearsal.NewRefreshRunner(cirehearsal.RefreshRunnerConfig{
			WorkerID:     cfg.WorkerID,
			DeployEnv:    cfg.DeployEnv,
			BaselineName: baselineName,
			Command:      slices.Clone(cfg.Hatchet.BaselineRefreshCommand),
			Labels: func() hatchet.WorkerLabels {
				if worker != nil {
					if fresh, rerr := worker.RefreshLabels(); rerr == nil {
						return fresh
					}
					return worker.Labels()
				}
				return hatchet.WorkerLabels{}
			},
			SetBaselineState: func(ctx context.Context, name, state string) error {
				if worker == nil {
					return nil
				}
				return worker.SetBaselineState(ctx, name, state)
			},
			RefreshAndUpsert: func(ctx context.Context) (hatchet.WorkerLabels, error) {
				if worker == nil {
					return hatchet.WorkerLabels{}, nil
				}
				return worker.RefreshAndUpsertLabels(ctx)
			},
			MinDiskGiB: int(cfg.SmallestJob.DiskGiB),
			LogSink: func(ctx context.Context, taskRunExternalID, message string) {
				if worker == nil {
					return
				}
				if perr := worker.Services().PutLog(ctx, taskRunExternalID, message); perr != nil {
					log.Debug("warm-baseline-refresh live PutLog skipped", slog.String("error", perr.Error()))
				}
			},
			Logger: log,
		})
		if err != nil {
			return nil, fmt.Errorf("daemon: init warm-baseline-refresh runner: %w", err)
		}
	}
	if refreshRunner != nil {
		refreshSteps, err := cirehearsal.RefreshSteps(refreshRunner)
		if err != nil {
			return nil, err
		}
		steps = append(steps, refreshSteps...)
	}
	orphanGC := wopt.OrphanGC
	if orphanGC == nil && len(cfg.Hatchet.OrphanGCCommand) > 0 {
		var interval time.Duration
		if cfg.Hatchet.OrphanGCInterval.Seconds > 0 {
			interval = time.Duration(cfg.Hatchet.OrphanGCInterval.Nanoseconds())
		}
		orphanGC, err = NewOrphanGCLoop(OrphanGCOptions{
			Command:  slices.Clone(cfg.Hatchet.OrphanGCCommand),
			Interval: interval,
			Log:      log.With(slog.String("component", "orphan-gc")),
		})
		if err != nil {
			return nil, fmt.Errorf("daemon: init orphan GC loop: %w", err)
		}
	}
	if wopt.Steward != nil {
		steps = append(steps, wopt.Steward.Steps()...)
	}
	registry := hatchet.NewRegistry()
	if err := registry.Register(steps...); err != nil {
		return nil, err
	}
	worker, err = hatchet.NewWorker(hatchet.Options{
		Config:       cfg,
		Registry:     registry,
		Deliverables: deliverables,
		Probe:        wopt.Probe,
		Log:          log,
		TLS:          tlsConfig,
		DialOptions:  wopt.DialOptions,
	})
	if err != nil {
		return nil, err
	}
	if wopt.Steward != nil {
		wopt.Steward.BindWorker(worker)
	}
	backendLabel := "smolvm"
	if cfg.Backend == config.BackendK8sSandbox {
		backendLabel = "gvisor"
	}
	return &HatchetRuntime{
		Deliverables:    deliverables,
		Engineering:     adapter,
		Interactive:     intMgr,
		Checkpoints:     ckptStore,
		MachineFactory:  opt.MachineFactory,
		Steward:         wopt.Steward,
		CIRehearsal:     ciRunner,
		BaselineRefresh: refreshRunner,
		OrphanGC:        orphanGC,
		Worker:          worker,
		Steps:           steps,
		deployEnv:       strings.TrimSpace(cfg.DeployEnv),
		backend:         backendLabel,
		baselineName:    baselineName,
		log:             log,
	}, nil
}

// Run runs the worker until ctx ends.
func (r *HatchetRuntime) Run(ctx context.Context) error {
	if r.Worker == nil {
		return ErrNoHatchetWorker
	}
	if r.Steward != nil && r.Steward.RegisterOnStart() {
		if _, err := r.Steward.RegisterWorkflowsOnWorker(ctx, r.Worker); err != nil {
			return err
		}
	}
	if r.deployEnv != "" {
		if r.Engineering != nil {
			if err := r.registerCoreWorkflow(ctx, hatchet.EngineeringWorkflowName, func(svc *hatchet.Services) error {
				_, err := hatchet.RegisterEngineeringWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
			if r.backend != "" {
				wfName := hatchet.EngineeringWorkflowNameForBackend(r.backend)
				if err := r.registerCoreWorkflow(ctx, wfName, func(svc *hatchet.Services) error {
					_, err := hatchet.RegisterEngineeringWorkflowForBackend(ctx, svc, r.deployEnv, r.backend)
					return err
				}); err != nil {
					return err
				}
			}
			if err := r.registerCoreWorkflow(ctx, hatchet.ResearchWorkflowName, func(svc *hatchet.Services) error {
				_, err := hatchet.RegisterResearchWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
			if r.backend != "" {
				wfName := hatchet.ResearchWorkflowNameForBackend(r.backend)
				if err := r.registerCoreWorkflow(ctx, wfName, func(svc *hatchet.Services) error {
					_, err := hatchet.RegisterResearchWorkflowForBackend(ctx, svc, r.deployEnv, r.backend)
					return err
				}); err != nil {
					return err
				}
			}
		}
		if r.Interactive != nil {
			if err := r.registerCoreWorkflow(ctx, interactive.ActionSandboxLease, func(svc *hatchet.Services) error {
				_, err := interactive.RegisterWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
			if r.backend != "" {
				wfName := interactive.WorkflowNameForBackend(r.backend)
				if err := r.registerCoreWorkflow(ctx, wfName, func(svc *hatchet.Services) error {
					_, err := interactive.RegisterWorkflowForBackend(ctx, svc, r.deployEnv, r.backend)
					return err
				}); err != nil {
					return err
				}
			}
		}
		if r.CIRehearsal != nil {
			if err := r.registerCoreWorkflow(ctx, cirehearsal.WorkflowName, func(svc *hatchet.Services) error {
				_, err := cirehearsal.RegisterWorkflow(ctx, svc, r.deployEnv, "", r.baselineName, "")
				return err
			}); err != nil {
				return err
			}
		}
		if r.BaselineRefresh != nil {
			if err := r.registerCoreWorkflow(ctx, cirehearsal.RefreshWorkflowName, func(svc *hatchet.Services) error {
				_, err := cirehearsal.RegisterRefreshWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
		}
	}
	var gcDone chan struct{}
	var stopGC context.CancelFunc
	if r.OrphanGC != nil {
		var gcCtx context.Context
		gcCtx, stopGC = context.WithCancel(ctx)
		gcDone = make(chan struct{})
		go func() {
			defer close(gcDone)
			r.OrphanGC.Run(gcCtx)
		}()
	}
	err := r.Worker.Run(ctx)
	if stopGC != nil {
		stopGC()
		<-gcDone
	}
	return err
}

func (r *HatchetRuntime) registerCoreWorkflow(ctx context.Context, workflowName string, registerFn func(*hatchet.Services) error) error {
	if r.Worker.Conn() == nil {
		if err := r.Worker.Connect(ctx); err != nil {
			return err
		}
	}
	if err := registerFn(r.Worker.Services()); err != nil {
		if status.Code(err) == codes.Unimplemented {
			if r.log != nil {
				r.log.Warn("hatchet engine does not implement AdminService.PutWorkflow; skipping workflow registration",
					slog.String("workflow", workflowName))
			}
			return nil
		}
		return fmt.Errorf("daemon: register %s workflow: %w", workflowName, err)
	}
	if r.log != nil {
		r.log.Info("registered workflow with hatchet",
			slog.String("deploy_env", r.deployEnv),
			slog.String("workflow", workflowName))
	}
	return nil
}

// hatchetTokenFile is where a host script leaves the Hatchet tenant token
// when a deployment names no Hatchet block.
var hatchetTokenFile = config.DefaultHatchetTokenFile // #nosec G101 -- a path, not a credential

// HatchetTokenFilePath is the token path HatchetConfigured reads.
func HatchetTokenFilePath() string { return hatchetTokenFile }

// SetHatchetTokenFile is HatchetTokenFilePath's setter, for tests.
func SetHatchetTokenFile(path string) { hatchetTokenFile = path }

// HatchetConfigured returns cfg with Hatchet enabled when a host prepared a
// Hatchet token for this worker's deploy_env and cfg names no Hatchet block;
// cfg unchanged otherwise.
func HatchetConfigured(cfg config.Config, stat func(string) (os.FileInfo, error)) config.Config {
	if cfg.Hatchet != nil || cfg.DeployEnv == "" {
		return cfg
	}
	info, err := stat(hatchetTokenFile)
	if err != nil || info == nil || info.IsDir() {
		return cfg
	}
	next := cfg
	h := &config.Hatchet{TokenFile: hatchetTokenFile}
	if err := h.Normalize(next.ControlPlane.URL, cfg.DeployEnv); err != nil {
		return cfg
	}
	next.Hatchet = h
	return next
}

// NewDefaultHatchetRuntime wires the full production Hatchet runtime with real
// collaborators: shared ao-control bundle & cross-worker checkpoint storage,
// MachineFactory bound to the configured smolvm or k8s-sandbox backend,
// pkg/workclass resolver, GatewayAdversarialReviewer, egress-routed GitHub SCM
// and PRDiffInspector (zero host-local /etc/worker-daemon/github-token),
// neutral REST CIGate (zero gh CLI shelling or sortie-* git notes), real
// interactive SandboxLeaser/ACPBrokerStarter/ControlPlaneCallbacks, and
// workspace.WebDAVProvider (files://). It returns nil, nil when cfg names no
// Hatchet.
func NewDefaultHatchetRuntime(cfg config.Config, tlsConfig *tls.Config, log *slog.Logger) (*HatchetRuntime, error) {
	return NewDefaultHatchetRuntimeWithBackend(cfg, nil, tlsConfig, log)
}

// NewDefaultHatchetRuntimeWithBackend builds NewDefaultHatchetRuntime using an
// already-initialized machine.Backend when non-nil, or constructs the backend
// configured by cfg.Backend ("smolvm" or "k8s-sandbox").
func NewDefaultHatchetRuntimeWithBackend(cfg config.Config, backend machine.Backend, tlsConfig *tls.Config, log *slog.Logger) (*HatchetRuntime, error) {
	if cfg.Hatchet == nil {
		return nil, nil
	}
	if log == nil {
		log = slog.Default()
	}
	var err error
	if tlsConfig == nil {
		if tlsConfig, err = cp.TLSConfig(cfg.ControlPlane.TLS); err != nil {
			return nil, err
		}
	}
	if backend == nil {
		backend, err = buildDefaultMachineBackend(cfg, log)
		if err != nil {
			return nil, fmt.Errorf("daemon: init hatchet machine backend: %w", err)
		}
	}
	cpHTTP := cp.HTTPClient(tlsConfig)
	wsRoot := filepath.Join(cfg.StateDir, "workspaces")
	controlTok := resolveControlTokenFile(cfg)

	bundleClient := &cp.BundleClient{
		BaseURL:        cmp.Or(cfg.Hatchet.BundlesURL, cfg.ControlPlane.URL),
		HTTP:           cpHTTP,
		TokenFile:      controlTok,
		IdentityHeader: cfg.ControlPlane.IdentityHeader,
		WorkerID:       cfg.WorkerID,
		TenantID:       cfg.Hatchet.TenantID,
	}
	bundles := &engineering.ControlPlaneBundles{Client: bundleClient}

	workClasses, err := engineering.NewCatalogWorkClassResolver(cfg.Hatchet.WorkClassOverlay)
	if err != nil {
		return nil, fmt.Errorf("daemon: init workclass resolver: %w", err)
	}

	var gwURL string
	if cfg.Hatchet.ACPGateway != nil {
		gwURL = cfg.Hatchet.ACPGateway.URL
	}
	reviewer := &engineering.GatewayAdversarialReviewer{
		BaseURL:   cmp.Or(cfg.Hatchet.ReviewGatewayURL, cfg.Hatchet.EgressURL, gwURL, cfg.ControlPlane.URL),
		TokenFile: controlTok,
		HTTP:      cpHTTP,
	}

	scm, err := buildHatchetSCM(cfg, tlsConfig, cpHTTP, wsRoot, controlTok)
	if err != nil {
		return nil, fmt.Errorf("daemon: init GitHub SCM: %w", err)
	}
	gates := &engineering.CIGate{
		SCM:     scm,
		RepoDir: wsRoot,
	}
	machineFactory := defaultHatchetMachineFactory(cfg, backend)
	ckptStore, err := defaultCheckpointStore(cfg, cpHTTP, log)
	if err != nil {
		return nil, err
	}

	wopt := HatchetWorkerOptions{
		TLS:         tlsConfig,
		Log:         log,
		Backend:     backend,
		Checkpoints: ckptStore,
	}
	stewardRunner, err := LoadStewardRunner(cfg, tlsConfig, log)
	if err != nil {
		return nil, err
	}
	wopt.Steward = stewardRunner
	return NewHatchetRuntimeWith(cfg, EngineeringOptions{
		WorkspaceRoot:  wsRoot,
		Bundles:        bundles,
		MachineFactory: machineFactory,
		Gates:          gates,
		SCM:            scm,
		WorkClasses:    workClasses,
		Reviewer:       reviewer,
		Diffs:          scm,
	}, wopt)
}

// HTTPClient returns the daemon's HTTP client for a TLS configuration.
func HTTPClient(tlsConfig *tls.Config) *http.Client { return cp.HTTPClient(tlsConfig) }

// startHatchet builds the runtime this daemon's Hatchet configuration names
// and starts its Hatchet worker, stopping it with ctx. It is
// only called when the configuration enables Hatchet.
func (d *Daemon) startHatchet(ctx context.Context) error {
	factory := d.HatchetRuntimeFactory
	if factory == nil {
		factory = func(cfg config.Config) (*HatchetRuntime, error) {
			return NewDefaultHatchetRuntimeWithBackend(cfg, d.backend, d.tls, d.log)
		}
	}
	r, err := factory(d.cfg)
	if err != nil {
		return errors.Join(errors.New("daemon: hatchet"), err)
	}
	if r == nil {
		return nil
	}
	d.setHatchet(r)
	d.wg.Go(func() {
		backoff := time.Second
		for {
			err := r.Run(ctx)
			if err == nil || ctx.Err() != nil {
				return
			}
			d.log.Error("hatchet worker stopped; retrying",
				slog.String("error", err.Error()),
				slog.Duration("in", backoff))
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(2*backoff, 30*time.Second)
		}
	})
	return nil
}

// HatchetRuntime is the daemon's Hatchet worker, or nil when the
// configuration leaves Hatchet unset.
func (d *Daemon) HatchetRuntime() *HatchetRuntime {
	d.hatchetMu.Lock()
	defer d.hatchetMu.Unlock()
	return d.hatchet
}

// setHatchet records the runtime.
func (d *Daemon) setHatchet(r *HatchetRuntime) {
	d.hatchetMu.Lock()
	d.hatchet = r
	d.hatchetMu.Unlock()
}

// ErrNoHatchetWorker is a Hatchet runtime that was built with no worker.
var ErrNoHatchetWorker = errors.New("daemon: the hatchet runtime has no worker")

func buildHatchetSCM(cfg config.Config, tlsConfig *tls.Config, cpHTTP *http.Client, wsRoot, controlTok string) (*engineering.GitHubSCM, error) {
	forgeAPI := strings.TrimRight(strings.TrimSpace(cfg.Hatchet.ForgeAPIURL), "/")
	forgeGit := strings.TrimRight(strings.TrimSpace(cfg.Hatchet.ForgeGitURL), "/")
	tokFile := strings.TrimSpace(cfg.Hatchet.ForgeTokenFile)

	// Only unauthenticated plain-HTTP local test fixtures (e.g. in-cluster
	// http://fake-git:8091) bypass Control Plane Egress. All HTTPS forges—both
	// github.com and self-hosted forges—route strictly through Egress +
	// Credential Proxy with zero raw worker forge credentials.
	if isLocalPlainHTTPForge(forgeAPI, forgeGit) {
		if tokFile != "" {
			return nil, errors.New("daemon: hatchet.forge_token_file is forbidden; route credentialed forges through Control Plane Egress + Credential Proxy")
		}
		apiURL := cmp.Or(forgeAPI, forgeGit)
		gitURL := cmp.Or(forgeGit, forgeAPI)
		return engineering.NewDirectGitHubSCM(engineering.DirectGitHubConfig{
			API:            apiURL,
			GitBaseURL:     gitURL,
			AllowAnonymous: true,
			WorkspaceRoot:  wsRoot,
			Timeout:        30 * time.Second,
		})
	}
	if tokFile != "" {
		return nil, errors.New("daemon: hatchet.forge_token_file raw worker forge token bypass is forbidden; use Control Plane Egress + Credential Proxy")
	}

	egressSCMConfig := engineering.EgressGitHubConfig{
		EgressProxyURL: cfg.Hatchet.EgressURL,
		EgressTLS:      tlsConfig,
		WorkspaceRoot:  wsRoot,
		API:            forgeAPI,
		Timeout:        30 * time.Second,
	}
	if forgeGit != "" {
		egressSCMConfig.Remote = func(repository string) string {
			return forgeGit + "/" + strings.TrimPrefix(repository, "/") + ".git"
		}
	}
	if strings.TrimSpace(cfg.ControlPlane.URL) != "" && strings.TrimSpace(controlTok) != "" {
		minter := &engineering.ControlPlaneEgressTokenMinter{
			BaseURL:        cfg.ControlPlane.URL,
			HTTP:           cpHTTP,
			TokenFile:      controlTok,
			IdentityHeader: cfg.ControlPlane.IdentityHeader,
			WorkerID:       cfg.WorkerID,
			TenantID:       cfg.Hatchet.TenantID,
		}
		egressSCMConfig.TokenFunc = minter.TokenForContext
	} else {
		egressSCMConfig.TokenFile = controlTok
	}
	return engineering.NewEgressGitHubSCM(egressSCMConfig)
}

func isLocalPlainHTTPForge(apiURL, gitURL string) bool {
	if apiURL == "" && gitURL == "" {
		return false
	}
	if apiURL != "" && !isPlainHTTPURL(apiURL) {
		return false
	}
	if gitURL != "" && !isPlainHTTPURL(gitURL) {
		return false
	}
	return true
}

func isPlainHTTPURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	return err == nil && strings.EqualFold(u.Scheme, "http")
}

func resolveControlTokenFile(cfg config.Config) string {
	if cfg.Hatchet == nil {
		return ""
	}
	var acpTok string
	if cfg.Hatchet.ACPGateway != nil {
		acpTok = cfg.Hatchet.ACPGateway.TokenFile
	}
	return cmp.Or(cfg.Hatchet.ControlTokenFile, acpTok, cfg.Hatchet.TokenFile)
}

func buildDefaultMachineBackend(cfg config.Config, log *slog.Logger) (machine.Backend, error) {
	switch cfg.Backend {
	case "", config.BackendSmolvm:
		cg := cfg.CgroupSettings()
		return &machine.Smolvm{
			Binary: cfg.Smolvm.Binary,
			Cgroup: &machine.Cgroup{
				Slice:          cg.Slice,
				CPUWeight:      cg.CPUWeight,
				IOWeight:       cg.IOWeight,
				Nice:           cg.Nice,
				OOMScoreAdjust: cg.OOMScoreAdjust,
				MemoryHighPct:  cg.MemoryHighPct,
			},
			Log: log,
		}, nil
	case config.BackendK8sSandbox:
		return NewK8sSandboxBackend(cfg, InClusterBackendOptions{})
	default:
		return nil, fmt.Errorf("unknown backend %q", cfg.Backend)
	}
}

func defaultPackForConfig(cfg config.Config) string {
	if cfg.Backend == config.BackendK8sSandbox {
		return cfg.K8sSandboxSettings().Image
	}
	if len(cfg.Smolvm.Packs) > 0 {
		keys := make([]string, 0, len(cfg.Smolvm.Packs))
		for k := range cfg.Smolvm.Packs {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		return cfg.Smolvm.Packs[keys[0]]
	}
	return ""
}

func defaultCgroupForConfig(cfg config.Config) *machine.Cgroup {
	cg := cfg.CgroupSettings()
	return &machine.Cgroup{
		Slice:          cg.Slice,
		CPUWeight:      cg.CPUWeight,
		IOWeight:       cg.IOWeight,
		Nice:           cg.Nice,
		OOMScoreAdjust: cg.OOMScoreAdjust,
		MemoryHighPct:  cg.MemoryHighPct,
	}
}

var hatchetMachineSeq atomic.Uint64

func defaultHatchetMachineFactory(cfg config.Config, backend machine.Backend) func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error) {
	if backend == nil {
		return nil
	}
	prefix := cmp.Or(cfg.MachinePrefix, config.DefaultMachinePrefix)
	defaultPack := defaultPackForConfig(cfg)
	cg := defaultCgroupForConfig(cfg)
	return func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error) {
		seq := hatchetMachineSeq.Add(1)
		id := cmp.Or(spec.StoryID, ws.WorkstreamID, ws.RunID, "step")
		name := fmt.Sprintf("%s%s-%d", prefix, sanitizeMachineSegment(id), seq)
		labels := map[string]string{
			machine.LabelJob: id,
		}
		if cfg.WorkerID != "" {
			labels[machine.LabelWorker] = cfg.WorkerID
		}
		mspec := machine.Spec{
			Name:    name,
			Pack:    defaultPack,
			User:    cfg.Smolvm.User,
			CPUs:    2,
			MemMiB:  2048,
			DiskGiB: 20,
			Labels:  labels,
			Cgroup:  cg,
		}
		m, err := backend.Create(ctx, mspec)
		if err != nil {
			return nil, nil, fmt.Errorf("daemon: create %s machine for %s: %w", backend.Name(), id, err)
		}
		cleanup := func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_ = m.Stop(cleanCtx)
			_ = m.Delete(cleanCtx)
		}
		return m, cleanup, nil
	}
}

func sanitizeMachineSegment(s string) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < 32; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "job"
	}
	return strings.ToLower(out)
}

func defaultCheckpointStore(cfg config.Config, cpHTTP *http.Client, log *slog.Logger) (workspace.CheckpointStore, error) {
	baseURL := ""
	defaultTenantID := ""
	if cfg.Hatchet != nil {
		baseURL = cmp.Or(cfg.Hatchet.BundlesURL, cfg.ControlPlane.URL)
		defaultTenantID = strings.TrimSpace(cfg.Hatchet.TenantID)
	} else {
		baseURL = cfg.ControlPlane.URL
	}
	baseURL = strings.TrimSpace(baseURL)
	tokFile := strings.TrimSpace(resolveControlTokenFile(cfg))

	switch {
	case baseURL != "" && tokFile != "":
		return &workspace.HTTPCheckpointStore{
			Client: &cp.BundleClient{
				BaseURL:        baseURL,
				HTTP:           cpHTTP,
				TokenFile:      tokFile,
				IdentityHeader: cfg.ControlPlane.IdentityHeader,
				WorkerID:       cfg.WorkerID,
				TenantID:       defaultTenantID,
			},
			TenantID: defaultTenantID,
		}, nil
	case baseURL != "" && tokFile == "":
		if log != nil {
			log.Error("distributed checkpoint store URL configured without control token; refusing silent local-disk downgrade",
				slog.String("bundles_url", baseURL),
			)
		}
		return nil, fmt.Errorf("daemon: distributed checkpoint store URL %q requires a control token (refusing silent node-local fallback)", baseURL)
	case baseURL == "" && tokFile != "":
		if log != nil {
			log.Error("control token configured without distributed checkpoint store URL; refusing silent local-disk downgrade")
		}
		return nil, errors.New("daemon: control token configured without distributed checkpoint store URL (refusing silent node-local fallback)")
	default:
		// Explicit single-node local mode (neither remote Control Plane/Bundles URL nor token configured).
		return &workspace.DirCheckpointStore{
			Dir: filepath.Join(cfg.StateDir, "interactive-checkpoints"),
		}, nil
	}
}

func defaultInteractiveLeaseManager(cfg config.Config, backend machine.Backend, ckptStore workspace.CheckpointStore, cpHTTP *http.Client, log *slog.Logger) (*interactive.LeaseManager, error) {
	controlTok := resolveControlTokenFile(cfg)
	var egressURL, acpURL, defaultTenantID, webdavPrefix string
	webdavBase := cfg.ControlPlane.URL
	if cfg.Hatchet != nil {
		egressURL = cfg.Hatchet.EgressURL
		defaultTenantID = strings.TrimSpace(cfg.Hatchet.TenantID)
		webdavBase = cmp.Or(cfg.Hatchet.WebDAVURL, cfg.ControlPlane.URL)
		webdavPrefix = cfg.Hatchet.WebDAVSpacePrefix
		if cfg.Hatchet.ACPGateway != nil {
			acpURL = cfg.Hatchet.ACPGateway.URL
		}
	}

	tokenMinter := &cp.TokenMinter{
		BaseURL:        cfg.ControlPlane.URL,
		HTTP:           cpHTTP,
		TokenFile:      controlTok,
		IdentityHeader: cfg.ControlPlane.IdentityHeader,
		WorkerID:       cfg.WorkerID,
		TenantID:       defaultTenantID,
	}

	gitCfg := workspace.GitProviderConfig{
		Checkpoints:    ckptStore,
		EgressProxyURL: egressURL,
		RequireEgress:  strings.TrimSpace(egressURL) != "",
	}
	if strings.TrimSpace(cfg.ControlPlane.URL) != "" && strings.TrimSpace(controlTok) != "" {
		gitCfg.EgressTokenFunc = func(ctx context.Context, spec workspace.GitSpec, binding workspace.Binding) (string, error) {
			resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
				TenantID:   cmp.Or(strings.TrimSpace(binding.TenantID), defaultTenantID),
				Job:        "git-" + sanitizeMachineSegment(cmp.Or(binding.SessionID, spec.RepoPath())),
				Attempt:    1,
				Flow:       "egress",
				Principal:  strings.TrimSpace(binding.Principal),
				SessionID:  strings.TrimSpace(binding.SessionID),
				TTLSeconds: 900,
			})
			if merr != nil {
				return "", merr
			}
			return resp.Token, nil
		}
	}

	providers := []workspace.WorkspaceProvider{
		workspace.NewGitProvider(gitCfg),
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: ckptStore}),
	}
	if strings.TrimSpace(webdavBase) != "" {
		webdavTokenSource := workspace.TokenFunc(func(ctx context.Context, spec workspace.FilesSpec, mode workspace.Mode) (secret.Token, error) {
			resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
				TenantID:   cmp.Or(cp.TenantIDFromContext(ctx), defaultTenantID),
				Job:        "webdav-" + sanitizeMachineSegment(spec.Space),
				Attempt:    1,
				Flow:       "webdav",
				TTLSeconds: 900,
			})
			if merr != nil {
				return secret.Token{}, merr
			}
			return secret.New(resp.Token), nil
		})
		webdavProv, err := workspace.NewWebDAVProvider(workspace.WebDAVConfig{
			BaseURL:         webdavBase,
			SpacePathPrefix: webdavPrefix,
			HTTPClient:      cpHTTP,
			TokenSource:     webdavTokenSource,
			Logger:          log,
		})
		if err != nil {
			return nil, fmt.Errorf("daemon: init WebDAV workspace provider: %w", err)
		}
		providers = append(providers, webdavProv)
	}
	wsReg := workspace.NewRegistry(providers...)

	var (
		leaser interactive.SandboxLeaser
		broker interactive.BrokerStarter
	)
	if backend != nil {
		bl, err := interactive.NewBackendSandboxLeaser(interactive.BackendLeaserConfig{
			Backend:       backend,
			WorkerID:      cfg.WorkerID,
			MachinePrefix: cmp.Or(cfg.MachinePrefix, config.DefaultMachinePrefix) + "int-",
			DefaultPack:   defaultPackForConfig(cfg),
			PackResolver:  cfg.Smolvm.Pack,
			User:          cfg.Smolvm.User,
			Cgroup:        defaultCgroupForConfig(cfg),
		})
		if err != nil {
			return nil, fmt.Errorf("daemon: init interactive sandbox leaser: %w", err)
		}
		leaser = bl
		listenAddr := "127.0.0.1:7700"
		if cfg.Backend == config.BackendK8sSandbox {
			listenAddr = "0.0.0.0:7700"
		}
		broker = interactive.NewACPBrokerStarter(interactive.ACPBrokerConfig{
			MachineLookup:   bl.Machine,
			ListenAddr:      listenAddr,
			ControlPlaneURL: cfg.ControlPlane.URL,
			EgressURL:       egressURL,
			ACPURL:          acpURL,
			SessionTokenFunc: func(ctx context.Context, spec interactive.BrokerSpec) (string, error) {
				resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
					TenantID:     cmp.Or(strings.TrimSpace(spec.TenantID), defaultTenantID),
					Job:          "interactive-" + sanitizeMachineSegment(spec.SessionID),
					Attempt:      1,
					Flow:         "session",
					WorkstreamID: cmp.Or(strings.TrimSpace(spec.WorkstreamID), strings.TrimSpace(spec.SessionID)),
					WorkClass:    strings.TrimSpace(spec.Workclass),
					Principal:    strings.TrimSpace(spec.Principal),
					SessionID:    strings.TrimSpace(spec.SessionID),
					SessionMode:  cmp.Or(strings.TrimSpace(spec.SessionMode), interactive.SessionModeInteractive),
					AllowedMCP:   []string{"romcp"},
					TTLSeconds:   900,
				})
				if merr != nil {
					return "", merr
				}
				return resp.Token, nil
			},
			Log: log,
		})
	}
	var callbacks interactive.LeaseCallbacks
	if strings.TrimSpace(cfg.ControlPlane.URL) != "" {
		callbacks = interactive.NewControlPlaneCallbacks(interactive.ControlPlaneCallbacksConfig{
			BaseURL:        cfg.ControlPlane.URL,
			HTTP:           cpHTTP,
			TokenFile:      controlTok,
			IdentityHeader: cfg.ControlPlane.IdentityHeader,
			WorkerID:       cfg.WorkerID,
			Log:            log,
		})
	}
	return interactive.NewLeaseManager(interactive.ManagerConfig{
		WorkerID:      cfg.WorkerID,
		WorkspaceRoot: filepath.Join(cfg.StateDir, "interactive-workspaces"),
		Workspaces:    wsReg,
		Leaser:        leaser,
		Broker:        broker,
		Callbacks:     callbacks,
		Log:           log,
	}), nil
}

func defaultHatchetSessions(cfg config.Config, tlsConfig *tls.Config, machineFactory func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error), bundles engineering.BundleFetcher) engineering.SessionExecutor {
	var exportFn func(ctx context.Context, spec engineering.StorySpec, root, branch string) (string, error)
	if cpBundles, ok := bundles.(*engineering.ControlPlaneBundles); ok && cpBundles != nil {
		exportFn = func(ctx context.Context, spec engineering.StorySpec, root, branch string) (string, error) {
			gw := &engineering.GitWorkspaces{Root: filepath.Dir(root)}
			tmpBundle := filepath.Join(filepath.Dir(root), fmt.Sprintf("export-%s-%d.bundle", sanitizeMachineSegment(spec.StoryID), hatchetMachineSeq.Add(1)))
			defer func() { _ = os.Remove(tmpBundle) }()
			if err := gw.Export(ctx, root, branch, tmpBundle); err != nil {
				return "", err
			}
			return cpBundles.UploadSnapshot(ctx, engineering.WorkstreamKey{
				WorkstreamID: spec.StoryID,
				Branch:       branch,
			}, spec.StoryID, tmpBundle)
		}
	}
	if cfg.Hatchet == nil || cfg.Hatchet.ACPGateway == nil {
		return &engineering.SandboxExecutor{Export: exportFn}
	}
	gw := cfg.Hatchet.ACPGateway
	ks := cfg.K8sSandboxSettings()
	mode := gw.SandboxMode
	if mode == "" && cfg.Backend == config.BackendK8sSandbox && (ks.SandboxRegisterURL != "" || strings.HasPrefix(gw.URL, "http://")) {
		mode = protocol.SandboxTunnelModeHTTP
	}
	sandboxURL := gw.SandboxURL
	if sandboxURL == "" && mode == protocol.SandboxTunnelModeHTTP {
		sandboxURL = ks.SandboxRegisterURL
	}
	return &engineering.ACPGatewayExecutor{
		GatewayURL:      gw.URL,
		SandboxURL:      sandboxURL,
		TokenFile:       gw.TokenFile,
		TLS:             tlsConfig,
		HTTPClient:      cp.HTTPClient(tlsConfig),
		IdentityHeader:  cfg.ControlPlane.IdentityHeader,
		WorkerID:        cfg.WorkerID,
		Policy:          gw.Policy,
		SandboxMode:     mode,
		ListenAddr:      gw.ListenAddr,
		AdvertiseHost:   cmp.Or(gw.AdvertiseHost, ks.ForwarderHost),
		FallbackCommand: append([]string(nil), gw.FallbackCommand...),
		MachineFactory:  machineFactory,
		Export:          exportFn,
	}
}
