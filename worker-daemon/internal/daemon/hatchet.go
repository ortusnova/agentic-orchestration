package daemon

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable/engineering"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/interactive"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/workspace"
)

// HatchetRuntime binds the Deliverable Adapter registry, the concrete
// engineering runtime, interactive sandbox lease manager, and optional steward
// workflows (such as release-steward) to the Hatchet worker. A daemon whose
// configuration names no Hatchet leaves it nil, and its Sortie polling runs
// exactly as before.
type HatchetRuntime struct {
	// Deliverables holds every adapter a step may run.
	Deliverables *deliverable.Registry
	// Engineering is the concrete engineering adapter.
	Engineering *engineering.Adapter
	// Interactive manages interactive:sandbox-lease Hatchet workflow runs.
	Interactive *interactive.LeaseManager
	// ReleaseSteward is the optional release-steward workflow registered on
	// this worker when configured.
	ReleaseSteward *releasesteward.Workflow
	// Worker is the Hatchet worker.
	Worker *hatchet.Worker
	// Steps are the actions the worker registers.
	Steps []hatchet.Step
}

// EngineeringOptions are the runtime's services; the caller sets what its
// deployment has.
type EngineeringOptions struct {
	// PlanStore is the signed plan-decisions-in-git checkout.
	PlanStore *engineering.PlanStore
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
	// ReleaseSteward optionally registers the release-steward workflow steps
	// on this Hatchet worker alongside the engineering steps.
	ReleaseSteward *releasesteward.Workflow
	// Interactive optionally overrides the default interactive:sandbox-lease
	// LeaseManager registered on this Hatchet worker.
	Interactive *interactive.LeaseManager
}

// HatchetRuntimeFactory builds a daemon's Hatchet runtime from its
// configuration. A test supplies one that dials an in-process engine; the
// daemon's own builds NewDefaultHatchetRuntime.
type HatchetRuntimeFactory func(cfg config.Config) (*HatchetRuntime, error)

// NewHatchetRuntime wires the Deliverable Adapter registry and the
// engineering adapter for cfg, and builds the Hatchet worker when cfg
// enables it. It returns nil, nil when cfg names no Hatchet: Sortie polling
// then runs unchanged.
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
	if opt.PlanStore == nil {
		opt.PlanStore = &engineering.PlanStore{Dir: filepath.Join(cfg.StateDir, "plan-store")}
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
	sessions := opt.Sessions
	if sessions == nil {
		sessions = defaultHatchetSessions(cfg, tlsConfig, opt.MachineFactory)
	}
	adapter := &engineering.Adapter{
		Decisions:  opt.PlanStore,
		Workspaces: &engineering.GitWorkspaces{Root: opt.WorkspaceRoot, Bundles: opt.Bundles},
		Sessions:   sessions,
		Gates:      opt.Gates,
		SCM:        opt.SCM,
	}
	deliverables := deliverable.NewRegistry()
	if err := deliverables.Register(adapter); err != nil {
		return nil, err
	}
	steps, err := hatchet.EngineerSteps(deliverables)
	if err != nil {
		return nil, err
	}
	intMgr := wopt.Interactive
	if intMgr == nil {
		ckptStore := &workspace.DirCheckpointStore{
			Dir: filepath.Join(cfg.StateDir, "interactive-checkpoints"),
		}
		wsReg := workspace.NewRegistry(
			workspace.NewGitProvider(workspace.GitProviderConfig{Checkpoints: ckptStore}),
			workspace.NewScratchProvider(workspace.ScratchProviderConfig{Checkpoints: ckptStore}),
		)
		intMgr = interactive.NewLeaseManager(interactive.ManagerConfig{
			WorkerID:      cfg.WorkerID,
			WorkspaceRoot: filepath.Join(cfg.StateDir, "interactive-workspaces"),
			Workspaces:    wsReg,
			Log:           log,
		})
	}
	intStep, err := interactive.Step(intMgr)
	if err != nil {
		return nil, err
	}
	steps = append(steps, intStep)
	if wopt.ReleaseSteward != nil {
		rsSteps, rerr := releasesteward.Steps(wopt.ReleaseSteward)
		if rerr != nil {
			return nil, rerr
		}
		steps = append(steps, rsSteps...)
	}
	registry := hatchet.NewRegistry()
	if err := registry.Register(steps...); err != nil {
		return nil, err
	}
	worker, err := hatchet.NewWorker(hatchet.Options{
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
	return &HatchetRuntime{
		Deliverables:   deliverables,
		Engineering:    adapter,
		Interactive:    intMgr,
		ReleaseSteward: wopt.ReleaseSteward,
		Worker:         worker,
		Steps:          steps,
	}, nil
}

// Run runs the worker until ctx ends.
func (r *HatchetRuntime) Run(ctx context.Context) error {
	if r.Worker == nil {
		return ErrNoHatchetWorker
	}
	return r.Worker.Run(ctx)
}

// hatchetTokenFile is where a host script leaves the Hatchet tenant token
// when a deployment names no Hatchet block.
var hatchetTokenFile = config.DefaultHatchetTokenFile // #nosec G101 -- a path, not a credential

// HatchetTokenFilePath is the token path HatchetConfigured reads.
func HatchetTokenFilePath() string { return hatchetTokenFile }

// SetHatchetTokenFile is HatchetTokenFilePath's setter, for tests.
func SetHatchetTokenFile(path string) { hatchetTokenFile = path }

// githubTokenFile is where the worker host keeps its GitHub token.
var githubTokenFile = "/etc/worker-daemon/github-token" // #nosec G101 -- a path, not a credential

// GitHubTokenFilePath is the GitHub token path used by NewDefaultHatchetRuntime.
func GitHubTokenFilePath() string { return githubTokenFile }

// SetGitHubTokenFile is GitHubTokenFilePath's setter, for tests.
func SetGitHubTokenFile(path string) { githubTokenFile = path }

// HatchetConfigured returns cfg with Hatchet enabled when a host prepared a
// Hatchet token for this worker's deploy_env and cfg names no Hatchet block;
// cfg unchanged otherwise, so a host without Hatchet keeps Sortie polling
// alone.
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

// NewDefaultHatchetRuntime wires the runtime an operator command uses: the
// plan store and workspace root under state_dir, GitHub delivery through the
// host's token (never copied into state_dir and never sharing Pomerium mTLS
// client certificates), and gh for gate evidence. It is nil, nil when cfg
// names no Hatchet.
func NewDefaultHatchetRuntime(cfg config.Config, tlsConfig *tls.Config, log *slog.Logger) (*HatchetRuntime, error) {
	if cfg.Hatchet == nil {
		return nil, nil
	}
	wsRoot := filepath.Join(cfg.StateDir, "workspaces")
	scm := engineering.NewGitHubSCM(githubTokenFile, &http.Client{Timeout: 30 * time.Second})
	scm.WorkspaceRoot = wsRoot
	wopt := HatchetWorkerOptions{TLS: tlsConfig, Log: log}
	if cfg.Hatchet.ReleaseStewardConfig != "" {
		rsCfg, err := releasesteward.LoadConfigFile(cfg.Hatchet.ReleaseStewardConfig)
		if err != nil {
			return nil, fmt.Errorf("daemon: load release_steward_config: %w", err)
		}
		if rsCfg.DeployEnv != cfg.DeployEnv {
			return nil, fmt.Errorf("daemon: release_steward_config deploy_env %q does not match worker deploy_env %q", rsCfg.DeployEnv, cfg.DeployEnv)
		}
		rsTLS := tlsConfig
		if rsTLS == nil {
			if rsTLS, err = cp.TLSConfig(cfg.ControlPlane.TLS); err != nil {
				return nil, err
			}
		}
		wf, err := releasesteward.NewFromConfig(rsCfg, cp.HTTPClient(rsTLS), log)
		if err != nil {
			return nil, fmt.Errorf("daemon: init release-steward workflow: %w", err)
		}
		wopt.ReleaseSteward = wf
	}
	return NewHatchetRuntimeWith(cfg, EngineeringOptions{
		PlanStore:     &engineering.PlanStore{Dir: filepath.Join(cfg.StateDir, "plan-store")},
		WorkspaceRoot: wsRoot,
		Gates:         &engineering.CIGate{},
		SCM:           scm,
	}, wopt)
}

// HTTPClient returns the daemon's HTTP client for a TLS configuration.
func HTTPClient(tlsConfig *tls.Config) *http.Client { return cp.HTTPClient(tlsConfig) }

// startHatchet builds the runtime this daemon's Hatchet configuration names
// and starts its worker beside Sortie polling, stopping it with ctx. It is
// only called when the configuration enables Hatchet.
func (d *Daemon) startHatchet(ctx context.Context) error {
	factory := d.HatchetRuntimeFactory
	if factory == nil {
		factory = func(cfg config.Config) (*HatchetRuntime, error) {
			return NewDefaultHatchetRuntime(cfg, d.tls, d.log)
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
		if err := r.Run(ctx); err != nil && ctx.Err() == nil {
			d.log.Error("hatchet worker stopped", slog.String("error", err.Error()))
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

func defaultHatchetSessions(cfg config.Config, tlsConfig *tls.Config, machineFactory func(ctx context.Context, ws deliverable.WorkstreamContext, spec engineering.StorySpec, space deliverable.Workspace) (machine.Machine, func(), error)) engineering.SessionExecutor {
	if cfg.Hatchet == nil || cfg.Hatchet.ACPGateway == nil {
		return &engineering.SandboxExecutor{}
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
	}
}
