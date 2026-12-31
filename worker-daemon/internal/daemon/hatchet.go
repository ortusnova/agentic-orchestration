package daemon

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/cirehearsal"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/content"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/ops"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/support"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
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
	// Content is the concrete content deliverable adapter.
	Content *content.Adapter
	// Support is the concrete support deliverable adapter.
	Support *support.Adapter
	// Ops is the concrete ops deliverable adapter.
	Ops *ops.Adapter
	// FabricRegistry holds the Track 4 pluggable SandboxRuntime registry.
	FabricRegistry *fabric.RuntimeRegistry
	// FabricCache holds the Track 4 L1/L2 TieredCache (local reflink/LRU + HTTP CAS).
	FabricCache *fabric.TieredCache
	// FabricJobs exposes the Track 4 in-process ComputeJob runner backed by FabricRegistry.
	FabricJobs *InProcessJobClient
	// FabricExecutor exposes the deliverable compute-fabric job executor backed by FabricJobs.
	FabricExecutor *deliverable.FabricExecutor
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
	// Transport replaces the worker's transport options, for an in-process test.
	Transport *hatchet.DialConfig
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
	// Content optionally overrides the registered content Deliverable Adapter.
	Content *content.Adapter
	// Support optionally overrides the registered support Deliverable Adapter.
	Support *support.Adapter
	// Ops optionally overrides the registered ops Deliverable Adapter.
	Ops *ops.Adapter
	// RunningJobs optionally overrides live ResourceMeter running-job sampling
	// for Hatchet headroom deduction.
	RunningJobs func(ctx context.Context) []hostinfo.Job
	// PressureGate optionally supplies a shared PSI + swap-in hysteresis gate.
	PressureGate *hostinfo.PressureGate
	// OnPressureYield optionally checkpoints active steps on sustained PSI yield.
	OnPressureYield func(ctx context.Context, taskRunID, reason string) string
	// Telemetry optionally overrides the shared Control-Plane-forwarded OTLP recorder.
	Telemetry cp.SpanRecorder
	// FabricRegistry optionally supplies a pre-built Track 4 RuntimeRegistry.
	FabricRegistry *fabric.RuntimeRegistry
	// FabricCache optionally supplies a pre-built Track 4 TieredCache.
	FabricCache *fabric.TieredCache
	// FabricJobs optionally supplies a pre-built Track 4 InProcessJobClient.
	FabricJobs *InProcessJobClient
	// BaseContext optionally binds runtime-owned fabric jobs to a parent
	// daemon lifecycle shutdown context.
	BaseContext context.Context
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
	baseCtx := wopt.BaseContext
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return newHatchetRuntimeWithContext(baseCtx, cfg, opt, wopt)
}

func newHatchetRuntimeWithContext(baseCtx context.Context, cfg config.Config, opt EngineeringOptions, wopt HatchetWorkerOptions) (*HatchetRuntime, error) {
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

	telemetryRecorder := wopt.Telemetry
	if telemetryRecorder == nil && strings.TrimSpace(cfg.ControlPlane.URL) != "" {
		controlTok := resolveControlTokenFile(cfg)
		if strings.TrimSpace(controlTok) != "" {
			telemetryRecorder = &cp.OTLPExporter{
				ControlPlaneURL: cfg.ControlPlane.URL,
				TokenFile:       controlTok,
				IdentityHeader:  cfg.ControlPlane.IdentityHeader,
				WorkerID:        cfg.WorkerID,
				TenantID:        cfg.Hatchet.TenantID,
				DeployEnv:       cfg.DeployEnv,
				HTTP:            cpHTTP,
				Log:             log.With(slog.String("component", "telemetry")),
			}
		}
	}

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
		Telemetry:   telemetryRecorder,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		return nil, err
	}
	steps, err := engineering.Steps(deliverables)
	if err != nil {
		return nil, err
	}

	// Only register content, support, and ops Deliverable Adapters & Hatchet
	// workflows when they are explicitly configured with real collaborators,
	// and never let bare ops steps clobber Steward when Steward owns
	// ops-triage / ops-repair.
	contentAdapter := wopt.Content
	if contentAdapter != nil {
		if contentAdapter.Telemetry == nil {
			contentAdapter.Telemetry = telemetryRecorder
		}
		if contentAdapter.Approvals == nil && strings.TrimSpace(cfg.ControlPlane.URL) != "" {
			cpApprovals, aerr := content.NewControlPlaneApprovalStore(content.ControlPlaneApprovalStoreConfig{
				BaseURL:        cfg.ControlPlane.URL,
				TokenFile:      resolveControlTokenFile(cfg),
				IdentityHeader: cfg.ControlPlane.IdentityHeader,
				WorkerID:       cfg.WorkerID,
				TenantID:       cfg.Hatchet.TenantID,
				HTTPClient:     cpHTTP,
			})
			if aerr != nil {
				return nil, fmt.Errorf("daemon: init content approval store: %w", aerr)
			}
			contentAdapter.Approvals = cpApprovals
		}
		if err := deliverables.Register(contentAdapter); err != nil {
			return nil, err
		}
		contentSteps, err := content.Steps(deliverables)
		if err != nil {
			return nil, err
		}
		steps = append(steps, contentSteps...)
	}
	supportAdapter := wopt.Support
	if supportAdapter != nil {
		if supportAdapter.Telemetry == nil && telemetryRecorder != nil {
			supportAdapter.Telemetry = &support.CPSpanRecorderAdapter{Recorder: telemetryRecorder}
		}
		if err := deliverables.Register(supportAdapter); err != nil {
			return nil, err
		}
		supportSteps, err := support.Steps(deliverables)
		if err != nil {
			return nil, err
		}
		steps = append(steps, supportSteps...)
	}
	opsAdapter := wopt.Ops
	if opsAdapter != nil && wopt.Steward == nil {
		if opsAdapter.Telemetry == nil && telemetryRecorder != nil {
			opsAdapter.Telemetry = &ops.CPSpanRecorderAdapter{Recorder: telemetryRecorder}
		}
		if err := deliverables.Register(opsAdapter); err != nil {
			return nil, err
		}
		opsTriageSteps, err := ops.TriageSteps(deliverables)
		if err != nil {
			return nil, err
		}
		opsRepairSteps, err := ops.RepairSteps(deliverables)
		if err != nil {
			return nil, err
		}
		steps = append(steps, opsTriageSteps...)
		steps = append(steps, opsRepairSteps...)
	} else if wopt.Steward != nil {
		// Steward owns ops-triage / ops-repair; never register competing ops workflow definitions.
		opsAdapter = nil
	}

	// Wire Track 4 Compute Fabric: RuntimeRegistry, TieredCache (L1 reflink/LRU + optional L2),
	// and InProcessJobClient.
	fabricReg := wopt.FabricRegistry
	fabricCache := wopt.FabricCache
	fabricJobs := wopt.FabricJobs
	if fabricReg == nil || fabricCache == nil || fabricJobs == nil {
		builtReg, builtCache, builtJobs, err := buildFabricComponents(baseCtx, cfg, wopt.Backend, cpHTTP, log)
		if err != nil {
			return nil, err
		}
		if fabricReg == nil {
			fabricReg = builtReg
		}
		if fabricCache == nil {
			fabricCache = builtCache
		}
		if fabricJobs == nil {
			fabricJobs = builtJobs
		} else if builtJobs != nil {
			_ = builtJobs.Close(baseCtx)
		}
	}

	var fabricExec *deliverable.FabricExecutor
	if fabricJobs != nil {
		fabricExec, err = deliverable.NewFabricExecutor(fabricJobs, 0)
		if err != nil {
			return nil, fmt.Errorf("daemon: init fabric executor: %w", err)
		}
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
					if fresh, _, rerr := worker.RefreshLabelsWithPressure(baseCtx); rerr == nil {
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
			Telemetry: telemetryRecorder,
			Logger:    log,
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
					if fresh, _, rerr := worker.RefreshLabelsWithPressure(baseCtx); rerr == nil {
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
	onPressureYield := wopt.OnPressureYield
	if onPressureYield == nil && intMgr != nil {
		onPressureYield = defaultPressureYieldCallback(intMgr, log)
	}
	worker, err = hatchet.NewWorkerWithContext(baseCtx, hatchet.Options{
		Config:          cfg,
		Registry:        registry,
		Probe:           wopt.Probe,
		Log:             log,
		TLS:             tlsConfig,
		Transport:       wopt.Transport,
		RunningJobs:     wopt.RunningJobs,
		PressureGate:    wopt.PressureGate,
		OnPressureYield: onPressureYield,
		Telemetry:       telemetryRecorder,
	})
	if err != nil {
		return nil, err
	}
	if wopt.Steward != nil {
		wopt.Steward.BindWorker(worker)
		if fabricExec != nil {
			if berr := wopt.Steward.BindFabric(fabricExec); berr != nil {
				return nil, fmt.Errorf("daemon: bind fabric executor to steward: %w", berr)
			}
		}
	}
	backendLabel := "smolvm"
	if cfg.Backend == config.BackendK8sSandbox {
		backendLabel = "gvisor"
	}
	return &HatchetRuntime{
		Deliverables:    deliverables,
		Engineering:     adapter,
		Content:         contentAdapter,
		Support:         supportAdapter,
		Ops:             opsAdapter,
		FabricRegistry:  fabricReg,
		FabricCache:     fabricCache,
		FabricJobs:      fabricJobs,
		FabricExecutor:  fabricExec,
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
			if err := r.registerCoreWorkflow(ctx, engineering.WorkflowName, func(svc *hatchet.Services) error {
				_, err := engineering.RegisterWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
			if r.backend != "" {
				wfName := engineering.WorkflowNameForBackend(r.backend)
				if err := r.registerCoreWorkflow(ctx, wfName, func(svc *hatchet.Services) error {
					_, err := engineering.RegisterWorkflowForBackend(ctx, svc, r.deployEnv, r.backend)
					return err
				}); err != nil {
					return err
				}
			}
			if err := r.registerCoreWorkflow(ctx, engineering.ResearchWorkflowName, func(svc *hatchet.Services) error {
				_, err := engineering.RegisterResearchWorkflow(ctx, svc, r.deployEnv)
				return err
			}); err != nil {
				return err
			}
			if r.backend != "" {
				wfName := engineering.ResearchWorkflowNameForBackend(r.backend)
				if err := r.registerCoreWorkflow(ctx, wfName, func(svc *hatchet.Services) error {
					_, err := engineering.RegisterResearchWorkflowForBackend(ctx, svc, r.deployEnv, r.backend)
					return err
				}); err != nil {
					return err
				}
			}
		}
		if r.Content != nil {
			if err := r.registerCoreWorkflow(ctx, content.WorkflowName, func(svc *hatchet.Services) error {
				return content.RegisterWorkflow(ctx, svc)
			}); err != nil {
				return err
			}
		}
		if r.Support != nil {
			if err := r.registerCoreWorkflow(ctx, support.WorkflowSupport, func(svc *hatchet.Services) error {
				return support.RegisterWorkflows(ctx, svc)
			}); err != nil {
				return err
			}
		}
		if r.Ops != nil && r.Steward == nil {
			if err := r.registerCoreWorkflow(ctx, ops.WorkflowTriage, func(svc *hatchet.Services) error {
				return ops.RegisterWorkflows(ctx, svc)
			}); err != nil {
				return err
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
	if ctx.Err() != nil {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		_ = r.Close(closeCtx)
		closeCancel()
	}
	return err
}

// Close shuts down runtime-owned resources (such as the in-process compute
// fabric job client), draining active jobs until ctx expires.
func (r *HatchetRuntime) Close(ctx context.Context) error {
	if r == nil || r.FabricJobs == nil {
		return nil
	}
	if err := r.FabricJobs.Close(ctx); err != nil {
		if r.log != nil {
			r.log.Warn("fabric in-process job client shutdown incomplete", slog.String("error", err.Error()))
		}
		return err
	}
	return nil
}

func (r *HatchetRuntime) registerCoreWorkflow(ctx context.Context, workflowName string, registerFn func(*hatchet.Services) error) error {
	if !r.Worker.Connected() {
		if err := r.Worker.Connect(ctx); err != nil {
			return err
		}
	}
	if err := registerFn(r.Worker.Services()); err != nil {
		if hatchet.IsUnimplemented(err) {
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
// neutral REST CIGate (zero gh CLI shelling or legacy git notes), real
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
	return newDefaultHatchetRuntimeWithBackendAndContext(context.Background(), cfg, backend, tlsConfig, log)
}

func newDefaultHatchetRuntimeWithBackendAndContext(baseCtx context.Context, cfg config.Config, backend machine.Backend, tlsConfig *tls.Config, log *slog.Logger) (*HatchetRuntime, error) {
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
	tokenMinter := newHatchetTokenMinter(cfg, cpHTTP, controlTok)

	bundleClient := &cp.BundleClient{
		BaseURL:        cmp.Or(cfg.Hatchet.BundlesURL, cfg.ControlPlane.URL),
		HTTP:           cpHTTP,
		TokenFunc:      newMintedTokenFunc(tokenMinter, cfg.Hatchet.TenantID, cfg.WorkerID, "bundles", "bundle-"),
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
		BaseURL:        cmp.Or(cfg.Hatchet.ReviewGatewayURL, cfg.Hatchet.EgressURL, gwURL, cfg.ControlPlane.URL),
		IdentityHeader: cfg.ControlPlane.IdentityHeader,
		WorkerID:       cfg.WorkerID,
		HTTP:           cpHTTP,
	}
	if tokenMinter != nil {
		defaultTenant := strings.TrimSpace(cfg.Hatchet.TenantID)
		reviewer.TokenFunc = func(ctx context.Context, req engineering.AdversarialReviewRequest) (string, error) {
			attempt := max(1, req.Attempt)
			resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
				TenantID:     cmp.Or(strings.TrimSpace(req.TenantID), cp.TenantIDFromContext(ctx), defaultTenant),
				Job:          "review-" + sanitizeMachineSegment(cmp.Or(req.StoryID, req.WorkstreamID, req.RunID, cfg.WorkerID)),
				Attempt:      uint64(attempt), // #nosec G115 -- max(1, req.Attempt) is always positive
				Flow:         "egress",
				WorkstreamID: strings.TrimSpace(req.WorkstreamID),
				WorkClass:    strings.TrimSpace(req.WorkClassID),
				TTLSeconds:   300,
			})
			if merr != nil {
				return "", merr
			}
			return resp.Token.Expose(), nil
		}
	}

	scm, err := buildHatchetSCM(cfg, tlsConfig, cpHTTP, wsRoot, controlTok)
	if err != nil {
		return nil, fmt.Errorf("daemon: init GitHub SCM: %w", err)
	}
	gates := &engineering.CIGate{
		SCM:     scm,
		RepoDir: wsRoot,
	}
	tracker := newHatchetMachineTracker()
	trackedBackend := wrapTrackingBackend(backend, tracker)
	probe := &hostinfo.Sampler{
		Slice:            cfg.CgroupSettings().Slice,
		PackDir:          cfg.Smolvm.PackDir,
		ConfiguredPacks:  cfg.Smolvm.Packs,
		DisableBaselines: cfg.Backend == config.BackendK8sSandbox,
	}
	fabricReg, fabricCache, fabricJobs, err := buildFabricComponents(baseCtx, cfg, trackedBackend, cpHTTP, log)
	if err != nil {
		return nil, err
	}
	bundles.Cache = fabricCache
	machineFactory := defaultHatchetMachineFactory(cfg, trackedBackend, fabricReg, probe, tracker)
	ckptStore, err := defaultCheckpointStore(cfg, cpHTTP, log)
	if err != nil {
		return nil, err
	}

	wopt := HatchetWorkerOptions{
		TLS:            tlsConfig,
		Log:            log,
		Backend:        trackedBackend,
		Checkpoints:    ckptStore,
		Probe:          probe,
		RunningJobs:    tracker.RunningJobs,
		FabricRegistry: fabricReg,
		FabricCache:    fabricCache,
		FabricJobs:     fabricJobs,
		BaseContext:    baseCtx,
	}
	stewardRunner, err := LoadStewardRunnerWithContext(baseCtx, cfg, tlsConfig, log)
	if err != nil {
		return nil, err
	}
	wopt.Steward = stewardRunner
	return newHatchetRuntimeWithContext(baseCtx, cfg, EngineeringOptions{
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
			return newDefaultHatchetRuntimeWithBackendAndContext(ctx, cfg, d.backend, d.tls, d.log)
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
		defer func() {
			closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_ = r.Close(closeCtx)
			closeCancel()
		}()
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
	if strings.TrimSpace(cfg.ControlPlane.URL) == "" || strings.TrimSpace(controlTok) == "" {
		return nil, errors.New("daemon: control_plane.url and control token are required to mint scoped egress SCM tokens (refusing raw token_file fallback)")
	}
	minter := &engineering.ControlPlaneEgressTokenMinter{
		BaseURL:        cfg.ControlPlane.URL,
		HTTP:           cpHTTP,
		TokenFile:      controlTok,
		IdentityHeader: cfg.ControlPlane.IdentityHeader,
		WorkerID:       cfg.WorkerID,
		TenantID:       cfg.Hatchet.TenantID,
	}
	egressSCMConfig.TokenFunc = minter.TokenForContext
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

const defaultLocalCASMaxBytes int64 = 2 << 30 // 2 GiB bounded LRU cache

type trackedHatchetMachine struct {
	machine machine.Machine
	cpus    int
	memMiB  int
	diskGiB int
}

type hatchetMachineTracker struct {
	mu       sync.Mutex
	machines map[string]trackedHatchetMachine
}

func newHatchetMachineTracker() *hatchetMachineTracker {
	return &hatchetMachineTracker{
		machines: make(map[string]trackedHatchetMachine),
	}
}

func (t *hatchetMachineTracker) Track(name string, m machine.Machine, cpus, memMiB, diskGiB int) {
	if t == nil || m == nil {
		return
	}
	t.mu.Lock()
	t.machines[name] = trackedHatchetMachine{
		machine: m,
		cpus:    cpus,
		memMiB:  memMiB,
		diskGiB: diskGiB,
	}
	t.mu.Unlock()
}

func (t *hatchetMachineTracker) Untrack(name string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.machines, name)
	t.mu.Unlock()
}

// RunningJobs samples live machine.ResourceMeter RSS/CPU/Disk stats from all
// active Hatchet sandboxes so Hatchet headroom reflects real consumption.
func (t *hatchetMachineTracker) RunningJobs(ctx context.Context) []hostinfo.Job {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	snap := make([]trackedHatchetMachine, 0, len(t.machines))
	for _, tm := range t.machines {
		snap = append(snap, tm)
	}
	t.mu.Unlock()

	if len(snap) == 0 {
		return nil
	}
	out := make([]hostinfo.Job, 0, len(snap))
	for _, tm := range snap {
		rj := hostinfo.Job{
			AllocatedCPU: float64(tm.cpus),
			MinMemGiB:    float64(tm.memMiB) / 1024.0,
			MinDiskGiB:   float64(tm.diskGiB),
		}
		if meter, ok := tm.machine.(machine.ResourceMeter); ok {
			sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			stats, err := meter.ResourceStats(sctx)
			cancel()
			if err == nil {
				if stats.CPUUsage > rj.AllocatedCPU {
					rj.AllocatedCPU = stats.CPUUsage
				}
				if stats.RSSBytes > 0 {
					rj.ActualRSSGiB = float64(stats.RSSBytes) / float64(hostinfo.GiB)
				}
				if stats.DiskBytes > 0 {
					rj.ActualDiskGiB = float64(stats.DiskBytes) / float64(hostinfo.GiB)
				}
			}
		}
		out = append(out, rj)
	}
	return out
}

func buildFabricComponents(baseCtx context.Context, cfg config.Config, backend machine.Backend, cpHTTP *http.Client, log *slog.Logger) (*fabric.RuntimeRegistry, *fabric.TieredCache, *InProcessJobClient, error) {
	var (
		smolvmBackend machine.Backend
		k8sBackend    machine.Backend
	)
	if backend != nil {
		if cfg.Backend == config.BackendK8sSandbox || backend.Name() == config.BackendK8sSandbox {
			k8sBackend = backend
		} else {
			smolvmBackend = backend
		}
	}
	nestedKVM := cfg.Smolvm.Nested == nil || *cfg.Smolvm.Nested
	reg, err := machine.NewDefaultRuntimeRegistry(smolvmBackend, k8sBackend, nestedKVM)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("daemon: init fabric runtime registry: %w", err)
	}

	var tieredCache *fabric.TieredCache
	if strings.TrimSpace(cfg.StateDir) != "" {
		l1, l1Err := machine.NewLocalFSCacheWithLimit(filepath.Join(cfg.StateDir, "cas-cache"), defaultLocalCASMaxBytes)
		if l1Err != nil {
			return nil, nil, nil, fmt.Errorf("daemon: init local CAS cache: %w", l1Err)
		}
		var l2 fabric.CacheStore
		casURL := ""
		if cfg.Hatchet != nil {
			casURL = strings.TrimSpace(cfg.Hatchet.CASCacheURL)
		}
		if casURL != "" {
			controlTok := strings.TrimSpace(resolveControlTokenFile(cfg))
			var tokFunc func(context.Context) (string, error)
			if controlTok != "" {
				tokFunc = func(context.Context) (string, error) {
					b, rerr := os.ReadFile(controlTok) // #nosec G304 -- operator-configured control token path
					if rerr != nil {
						return "", rerr
					}
					tok := strings.TrimSpace(string(b))
					clear(b)
					if tok == "" {
						return "", fmt.Errorf("daemon: control token file %s is empty", controlTok)
					}
					return tok, nil
				}
			}
			httpCache, l2Err := machine.NewHTTPCache(machine.HTTPCacheConfig{
				BaseURL:   casURL,
				TokenFunc: tokFunc,
				Client:    cpHTTP,
			})
			if l2Err != nil {
				return nil, nil, nil, fmt.Errorf("daemon: init remote L2 CAS cache: %w", l2Err)
			}
			l2 = httpCache
		}
		tieredCache = &fabric.TieredCache{L1: l1, L2: l2}
	}

	var jobClient *InProcessJobClient
	if len(reg.Kinds()) > 0 {
		jc, jcErr := NewInProcessJobClientWithContext(baseCtx, InProcessJobClientConfig{
			Registry:    reg,
			WorkerID:    cfg.WorkerID,
			BaseContext: baseCtx,
		})
		if jcErr != nil {
			return nil, nil, nil, fmt.Errorf("daemon: init fabric InProcessJobClient: %w", jcErr)
		}
		jobClient = jc
	}
	_ = log
	return reg, tieredCache, jobClient, nil
}

func resolveHatchetMachineSizing(ctx context.Context, cfg config.Config, ws deliverable.WorkstreamContext, probe hostinfo.Probe, tracker *hatchetMachineTracker) (cpus, memMiB, diskGiB int) {
	cpus = max(2, int(math.Ceil(cfg.SmallestJob.CPU)))
	memMiB = max(2048, int(math.Ceil(cfg.SmallestJob.MemGiB*1024)))
	diskGiB = max(20, int(math.Ceil(cfg.SmallestJob.DiskGiB)))

	if v, ok := parsePositiveLabelInt(ws.Labels, "cpu", "min_cpu", "cpus"); ok {
		cpus = v
	}
	if v, ok := parsePositiveLabelInt(ws.Labels, "mem_mib"); ok {
		memMiB = v
	} else if v, ok := parsePositiveLabelInt(ws.Labels, "mem_gib", "min_mem_gib"); ok {
		memMiB = v * 1024
	}
	if v, ok := parsePositiveLabelInt(ws.Labels, "disk_gib", "min_disk_gib"); ok {
		diskGiB = v
	}

	if probe != nil {
		if snap, err := probe.Snapshot(cfg.DiskPath); err == nil {
			res := hostinfo.Reserve{
				CPU:     cfg.ReserveCPU(snap.CPUs),
				MemGiB:  cfg.ReserveMemFor(snap.MemTotalGiB),
				DiskGiB: cfg.FloorDiskFor(snap.DiskTotalGiB),
			}
			var running []hostinfo.Job
			if tracker != nil {
				running = tracker.RunningJobs(ctx)
			}
			h := snap.Headroom(res, running)
			if availCPU := int(math.Floor(h.CPU)); availCPU > 0 && cpus > availCPU {
				cpus = availCPU
			}
			if availMemMiB := int(math.Floor(h.MemGiB * 1024)); availMemMiB > 0 && memMiB > availMemMiB {
				memMiB = availMemMiB
			}
			if availDiskGiB := int(math.Floor(h.DiskGiB)); availDiskGiB > 0 && diskGiB > availDiskGiB {
				diskGiB = availDiskGiB
			}
		}
	}
	return max(1, cpus), max(512, memMiB), max(1, diskGiB)
}

func parsePositiveLabelInt(labels map[string]string, keys ...string) (int, bool) {
	for _, k := range keys {
		raw := strings.TrimSpace(labels[k])
		if raw == "" {
			continue
		}
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n, true
		}
	}
	return 0, false
}

func defaultHatchetMachineFactory(cfg config.Config, backend machine.Backend, fabricReg *fabric.RuntimeRegistry, probe hostinfo.Probe, tracker *hatchetMachineTracker) func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error) {
	if backend == nil && (fabricReg == nil || len(fabricReg.Kinds()) == 0) {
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
		if strings.TrimSpace(ws.TenantID) != "" {
			labels["ao.tenant_id"] = strings.TrimSpace(ws.TenantID)
		}
		cpus, memMiB, diskGiB := resolveHatchetMachineSizing(ctx, cfg, ws, probe, tracker)

		// Route live sandbox provisioning through Track 4 fabric.RuntimeRegistry
		// when registered so all capability selection & runtime adaptation flows
		// through the canonical fabric SandboxRuntime contract.
		if fabricReg != nil && len(fabricReg.Kinds()) > 0 {
			var fabricCG *fabric.SandboxCgroup
			if cg != nil {
				fabricCG = &fabric.SandboxCgroup{
					Slice:          cg.Slice,
					CPUWeight:      cg.CPUWeight,
					IOWeight:       cg.IOWeight,
					Nice:           cg.Nice,
					OOMScoreAdjust: cg.OOMScoreAdjust,
					MemoryHighPct:  cg.MemoryHighPct,
					MemTotalBytes:  cg.MemTotalBytes,
				}
			}
			var preferred fabric.SandboxBackendKind
			if cfg.Backend != "" {
				preferred = fabric.SandboxBackendKind(cfg.Backend)
			}
			rt, rerr := fabricReg.Resolve(preferred, false)
			if rerr != nil {
				return nil, nil, fmt.Errorf("daemon: select fabric runtime for %s: %w", id, rerr)
			}
			handle, cerr := rt.Provision(ctx, fabric.SandboxCreateSpec{
				Name:        name,
				PackOrImage: defaultPack,
				User:        cfg.Smolvm.User,
				Resources: fabric.ComputeResources{
					VCPUs:     cpus,
					MemoryMiB: memMiB,
					DiskMiB:   diskGiB * 1024,
				},
				Labels: labels,
				Cgroup: fabricCG,
			})
			if cerr != nil {
				return nil, nil, fmt.Errorf("daemon: create %s fabric sandbox for %s: %w", rt.Capabilities().Kind, id, cerr)
			}
			m, ok := machine.UnwrapMachine(handle)
			if !ok {
				m = &fabricHandleMachine{handle: handle}
			}
			tracker.Track(name, m, cpus, memMiB, diskGiB)
			cleanup := func() {
				tracker.Untrack(name)
				cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
				defer cancel()
				_ = handle.Stop(cleanCtx)
				_ = handle.Destroy(cleanCtx)
			}
			return m, cleanup, nil
		}

		mspec := machine.Spec{
			Name:    name,
			Pack:    defaultPack,
			User:    cfg.Smolvm.User,
			CPUs:    cpus,
			MemMiB:  memMiB,
			DiskGiB: diskGiB,
			Labels:  labels,
			Cgroup:  cg,
		}
		m, err := backend.Create(ctx, mspec)
		if err != nil {
			return nil, nil, fmt.Errorf("daemon: create %s machine for %s: %w", backend.Name(), id, err)
		}
		tracker.Track(name, m, cpus, memMiB, diskGiB)
		cleanup := func() {
			tracker.Untrack(name)
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			defer cancel()
			_ = m.Stop(cleanCtx)
			_ = m.Delete(cleanCtx)
		}
		return m, cleanup, nil
	}
}

// trackingBackend wraps any machine.Backend so every sandbox provisioned across
// engineering (via FabricRegistry), interactive leases, and ci-rehearsal is
// registered in hatchetMachineTracker for live ResourceMeter headroom deduction.
type trackingBackend struct {
	inner   machine.Backend
	tracker *hatchetMachineTracker
}

func wrapTrackingBackend(b machine.Backend, tracker *hatchetMachineTracker) machine.Backend {
	if b == nil || tracker == nil {
		return b
	}
	if tb, ok := b.(*trackingBackend); ok && tb.tracker == tracker {
		return b
	}
	return &trackingBackend{inner: b, tracker: tracker}
}

func (b *trackingBackend) Name() string                        { return b.inner.Name() }
func (b *trackingBackend) Available(ctx context.Context) error { return b.inner.Available(ctx) }

func (b *trackingBackend) Create(ctx context.Context, spec machine.Spec) (machine.Machine, error) {
	m, err := b.inner.Create(ctx, spec)
	if err != nil {
		return nil, err
	}
	name := cmp.Or(m.Name(), spec.Name)
	b.tracker.Track(name, m, spec.CPUs, spec.MemMiB, spec.DiskGiB)
	return &trackedMachine{inner: m, name: name, tracker: b.tracker}, nil
}

func (b *trackingBackend) Reopen(ctx context.Context, spec machine.Spec) (machine.Machine, error) {
	ro, ok := b.inner.(machine.Reopener)
	if !ok {
		return nil, nil
	}
	m, err := ro.Reopen(ctx, spec)
	if err != nil || m == nil {
		return m, err
	}
	name := cmp.Or(m.Name(), spec.Name)
	b.tracker.Track(name, m, spec.CPUs, spec.MemMiB, spec.DiskGiB)
	return &trackedMachine{inner: m, name: name, tracker: b.tracker}, nil
}

func (b *trackingBackend) List(ctx context.Context) ([]machine.Listed, error) {
	l, ok := b.inner.(machine.Lister)
	if !ok {
		return nil, nil
	}
	return l.List(ctx)
}

type trackedMachine struct {
	inner   machine.Machine
	name    string
	tracker *hatchetMachineTracker
}

func (m *trackedMachine) Name() string { return m.inner.Name() }
func (m *trackedMachine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	return m.inner.Exec(ctx, e)
}
func (m *trackedMachine) GuestAddr(forward string) string { return m.inner.GuestAddr(forward) }
func (m *trackedMachine) Stop(ctx context.Context) error {
	m.tracker.Untrack(m.name)
	return m.inner.Stop(ctx)
}
func (m *trackedMachine) Delete(ctx context.Context) error {
	m.tracker.Untrack(m.name)
	return m.inner.Delete(ctx)
}
func (m *trackedMachine) ResourceStats(ctx context.Context) (machine.ResourceStats, error) {
	if meter, ok := m.inner.(machine.ResourceMeter); ok {
		return meter.ResourceStats(ctx)
	}
	return machine.ResourceStats{}, nil
}
func (m *trackedMachine) PodIP(ctx context.Context) (string, error) {
	if ipProv, ok := m.inner.(interface {
		PodIP(context.Context) (string, error)
	}); ok {
		return ipProv.PodIP(ctx)
	}
	return "", nil
}
func (m *trackedMachine) SyncMountFromGuest(ctx context.Context, hostDir, guestPath string) error {
	if syncer, ok := m.inner.(interface {
		SyncMountFromGuest(ctx context.Context, hostDir, guestPath string) error
	}); ok {
		return syncer.SyncMountFromGuest(ctx, hostDir, guestPath)
	}
	return nil
}

type fabricHandleMachine struct {
	handle fabric.SandboxHandle
}

func (m *fabricHandleMachine) Name() string                     { return m.handle.ID() }
func (m *fabricHandleMachine) GuestAddr(string) string          { return "" }
func (m *fabricHandleMachine) Stop(ctx context.Context) error   { return m.handle.Stop(ctx) }
func (m *fabricHandleMachine) Delete(ctx context.Context) error { return m.handle.Destroy(ctx) }
func (m *fabricHandleMachine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	env := make(map[string]string, len(e.Env))
	for _, kv := range e.Env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			env[k] = v
		}
	}
	return m.handle.Exec(ctx, fabric.SandboxExecSpec{
		Command: e.Argv,
		WorkDir: e.Workdir,
		Env:     env,
		Stdin:   e.Stdin,
		Stdout:  e.Stdout,
		Stderr:  e.Stderr,
	})
}

func defaultPressureYieldCallback(intMgr *interactive.LeaseManager, log *slog.Logger) func(ctx context.Context, taskRunID, reason string) string {
	return func(ctx context.Context, taskRunID, reason string) string {
		if intMgr == nil {
			return ""
		}
		ids := intMgr.ActiveSessionIDs()
		if len(ids) == 0 {
			return ""
		}
		ckptCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		var firstRef string
		for _, sid := range ids {
			ref, _, err := intMgr.Checkpoint(ckptCtx, sid, true)
			if err != nil {
				if log != nil {
					log.Warn("pressure yield interactive checkpoint failed",
						slog.String("session_id", sid),
						slog.String("task_run_id", taskRunID),
						slog.String("reason", reason),
						slog.String("error", err.Error()),
					)
				}
				continue
			}
			if firstRef == "" && strings.TrimSpace(ref) != "" {
				firstRef = strings.TrimSpace(ref)
			}
		}
		return firstRef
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
		tokenMinter := newHatchetTokenMinter(cfg, cpHTTP, tokFile)
		return &workspace.HTTPCheckpointStore{
			Client: &cp.BundleClient{
				BaseURL:        baseURL,
				HTTP:           cpHTTP,
				TokenFunc:      newMintedTokenFunc(tokenMinter, defaultTenantID, cfg.WorkerID, "checkpoints", "ckpt-"),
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
				Forge:      cp.NewForgeRepoGrant(spec.RepoPath(), binding.Mode == workspace.ModeReadWrite),
			})
			if merr != nil {
				return "", merr
			}
			return resp.Token.Expose(), nil
		}
	}

	providers := []workspace.WorkspaceProvider{
		workspace.NewGitProvider(gitCfg),
		workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: ckptStore}),
	}
	if cfg.Backend == config.BackendSmolvm && cfg.LocalCoW != nil && len(cfg.LocalCoW.AllowedRoots) > 0 {
		providers = append(providers, workspace.NewLocalCoWProvider(workspace.LocalCoWProviderConfig{
			AllowedRoots: cfg.LocalCoW.AllowedRoots,
		}))
		log.Info("enabled Tier 2 local:// Copy-on-Write workspace provider",
			slog.String("local_cow_host", cfg.LocalCoW.HostID),
			slog.Int("allowed_roots", len(cfg.LocalCoW.AllowedRoots)),
		)
	}
	if strings.TrimSpace(webdavBase) != "" {
		webdavTokenSource := workspace.TokenFunc(func(ctx context.Context, spec workspace.FilesSpec, mode workspace.Mode) (secret.Secret, error) {
			meta := workspace.BindingMetaFromContext(ctx)
			resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
				TenantID:    cmp.Or(cp.TenantIDFromContext(ctx), defaultTenantID),
				Job:         "webdav-" + sanitizeMachineSegment(spec.Space),
				Attempt:     1,
				Flow:        "webdav",
				Principal:   meta.Principal,
				SessionID:   meta.SessionID,
				SessionMode: string(mode),
				TTLSeconds:  900,
			})
			if merr != nil {
				return secret.Secret{}, merr
			}
			return resp.Token, nil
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
			ReadyProbe:      interactive.DefaultTCPReadyProbe,
			ControlPlaneURL: cfg.ControlPlane.URL,
			EgressURL:       egressURL,
			ACPURL:          acpURL,
			SessionTokenFunc: func(ctx context.Context, spec interactive.BrokerSpec) (string, error) {
				var forgeGrant *cp.ForgeGrant
				if len(spec.ForgeRepos) > 0 {
					repos := make([]cp.ForgeRepoGrant, 0, len(spec.ForgeRepos))
					for _, fr := range spec.ForgeRepos {
						repo := strings.TrimSpace(fr.Repository)
						if repo == "" {
							continue
						}
						access := strings.ToLower(strings.TrimSpace(fr.Access))
						var write bool
						switch access {
						case "read":
							write = false
						case "write":
							write = true
						default:
							return "", fmt.Errorf("daemon: invalid forge_repos access %q for %s (want read or write)", fr.Access, repo)
						}
						if fg := cp.NewForgeRepoGrant(repo, write); fg != nil && len(fg.Repositories) > 0 {
							if write {
								fg.Repositories[0].Permissions["issues"] = "write"
							} else {
								fg.Repositories[0].Permissions["issues"] = "read"
							}
							repos = append(repos, fg.Repositories[0])
						}
					}
					if len(repos) > 0 {
						forgeGrant = &cp.ForgeGrant{Repositories: repos}
					}
				}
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
					Forge:        forgeGrant,
				})
				if merr != nil {
					return "", merr
				}
				return resp.Token.Expose(), nil
			},
			Log: log,
		})
	}
	var callbacks interactive.LeaseCallbacks
	if strings.TrimSpace(cfg.ControlPlane.URL) != "" {
		cbCfg := interactive.ControlPlaneCallbacksConfig{
			BaseURL:        cfg.ControlPlane.URL,
			HTTP:           cpHTTP,
			IdentityHeader: cfg.ControlPlane.IdentityHeader,
			WorkerID:       cfg.WorkerID,
			Log:            log,
		}
		if strings.TrimSpace(controlTok) != "" {
			cbCfg.SessionTokenFunc = func(ctx context.Context, sessionID, workstreamID, tenantID, principal string) (string, error) {
				resp, merr := tokenMinter.Mint(ctx, cp.TokenMintRequest{
					TenantID:     cmp.Or(strings.TrimSpace(tenantID), defaultTenantID),
					Job:          "interactive-" + sanitizeMachineSegment(sessionID),
					Attempt:      1,
					Flow:         "session",
					WorkstreamID: cmp.Or(strings.TrimSpace(workstreamID), strings.TrimSpace(sessionID)),
					Principal:    cmp.Or(strings.TrimSpace(principal), "worker:"+cmp.Or(strings.TrimSpace(cfg.WorkerID), "worker-daemon")),
					SessionID:    strings.TrimSpace(sessionID),
					SessionMode:  interactive.SessionModeInteractive,
					TTLSeconds:   900,
				})
				if merr != nil {
					return "", merr
				}
				return resp.Token.Expose(), nil
			}
		}
		callbacks = interactive.NewControlPlaneCallbacks(cbCfg)
	}
	var intTelemetry cp.SpanRecorder
	if strings.TrimSpace(cfg.ControlPlane.URL) != "" && strings.TrimSpace(controlTok) != "" {
		intTelemetry = &cp.OTLPExporter{
			ControlPlaneURL: cfg.ControlPlane.URL,
			TokenFile:       controlTok,
			IdentityHeader:  cfg.ControlPlane.IdentityHeader,
			WorkerID:        cfg.WorkerID,
			TenantID:        defaultTenantID,
			DeployEnv:       cfg.DeployEnv,
			HTTP:            cpHTTP,
			Log:             log.With(slog.String("component", "telemetry")),
		}
	}
	return interactive.NewLeaseManager(interactive.ManagerConfig{
		WorkerID:      cfg.WorkerID,
		WorkspaceRoot: filepath.Join(cfg.StateDir, "interactive-workspaces"),
		Workspaces:    wsReg,
		Leaser:        leaser,
		Broker:        broker,
		Callbacks:     callbacks,
		Telemetry:     intTelemetry,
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
		TenantID:        cfg.Hatchet.TenantID,
		Policy:          gw.Policy,
		SandboxMode:     mode,
		ListenAddr:      gw.ListenAddr,
		AdvertiseHost:   cmp.Or(gw.AdvertiseHost, ks.ForwarderHost),
		FallbackCommand: append([]string(nil), gw.FallbackCommand...),
		MachineFactory:  machineFactory,
		Export:          exportFn,
	}
}

func newHatchetTokenMinter(cfg config.Config, cpHTTP *http.Client, controlTok string) *cp.TokenMinter {
	var defaultTenantID, bundlesURL string
	if cfg.Hatchet != nil {
		defaultTenantID = strings.TrimSpace(cfg.Hatchet.TenantID)
		bundlesURL = strings.TrimSpace(cfg.Hatchet.BundlesURL)
	}
	baseURL := cmp.Or(strings.TrimSpace(cfg.ControlPlane.URL), bundlesURL)
	if baseURL == "" || strings.TrimSpace(controlTok) == "" {
		return nil
	}
	return &cp.TokenMinter{
		BaseURL:        baseURL,
		HTTP:           cpHTTP,
		TokenFile:      controlTok,
		IdentityHeader: cfg.ControlPlane.IdentityHeader,
		WorkerID:       cfg.WorkerID,
		TenantID:       defaultTenantID,
	}
}

func newMintedTokenFunc(minter *cp.TokenMinter, defaultTenantID, workerID, flow, jobPrefix string) func(ctx context.Context) (string, error) {
	if minter == nil {
		return nil
	}
	job := jobPrefix + sanitizeMachineSegment(cmp.Or(strings.TrimSpace(workerID), "worker"))
	fallbackTenant := strings.TrimSpace(defaultTenantID)
	return func(ctx context.Context) (string, error) {
		resp, err := minter.Mint(ctx, cp.TokenMintRequest{
			TenantID:   cmp.Or(cp.TenantIDFromContext(ctx), fallbackTenant),
			Job:        job,
			Attempt:    1,
			Flow:       flow,
			TTLSeconds: 300,
		})
		if err != nil {
			return "", err
		}
		return resp.Token.Expose(), nil
	}
}
