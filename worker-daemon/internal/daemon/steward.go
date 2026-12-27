package daemon

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"

	"github.com/ortusnova/agentic-orchestration/pkg/workclass"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/releasesteward"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/steward"
)

// LoadStewardRunner builds the unified steward workflow runner configured on
// cfg.Hatchet (with SkipWorkerInit so HatchetRuntime owns the single Hatchet
// worker connection). Returns nil, nil when no steward config is set.
func LoadStewardRunner(cfg config.Config, tlsConfig *tls.Config, log *slog.Logger) (*steward.Runner, error) {
	return LoadStewardRunnerWithContext(context.Background(), cfg, tlsConfig, log)
}

// LoadStewardRunnerWithContext builds the unified steward workflow runner,
// propagating ctx to runner initialization.
func LoadStewardRunnerWithContext(ctx context.Context, cfg config.Config, tlsConfig *tls.Config, log *slog.Logger) (*steward.Runner, error) {
	if cfg.Hatchet == nil {
		return nil, nil
	}
	h := cfg.Hatchet
	if h.StewardWorkflowsConfig == "" && h.ReleaseStewardConfig == "" {
		return nil, nil
	}

	var (
		rcfg steward.RunnerConfig
		err  error
	)
	if h.StewardWorkflowsConfig != "" {
		rcfg, err = steward.LoadRunnerConfigFiles(
			h.StewardWorkflowsConfig,
			h.ReleaseStewardConfig,
			h.StewardWorkClassesConfig,
			h.StewardDryRun,
		)
		if err != nil {
			return nil, fmt.Errorf("daemon: load steward_workflows_config: %w", err)
		}
		if rcfg.Workflows.DeployEnv != cfg.DeployEnv {
			return nil, fmt.Errorf("daemon: steward_workflows_config deploy_env %q does not match worker deploy_env %q", rcfg.Workflows.DeployEnv, cfg.DeployEnv)
		}
		if rcfg.Workflows.WorkerID == "" {
			rcfg.Workflows.WorkerID = cfg.WorkerID
		}
		if rcfg.Workflows.StateDir == "" {
			rcfg.Workflows.StateDir = cfg.StateDir
		}
		if h.StewardRegisterWorkflows {
			rcfg.Workflows.RegisterOnStart = true
		}
		rcfg.Roles = h.StewardRoles
	} else {
		rsCfg, lerr := releasesteward.LoadConfigFile(h.ReleaseStewardConfig)
		if lerr != nil {
			return nil, fmt.Errorf("daemon: load release_steward_config: %w", lerr)
		}
		if rsCfg.DeployEnv != cfg.DeployEnv {
			return nil, fmt.Errorf("daemon: release_steward_config deploy_env %q does not match worker deploy_env %q", rsCfg.DeployEnv, cfg.DeployEnv)
		}
		var wc *workclass.Catalog
		if h.StewardWorkClassesConfig != "" {
			wc, lerr = workclass.LoadOverlay(h.StewardWorkClassesConfig)
			if lerr != nil {
				return nil, fmt.Errorf("daemon: load steward_workclasses_config: %w", lerr)
			}
		}
		enabled := true
		rcfg = steward.RunnerConfig{
			Workflows: steward.WorkflowsFileConfig{
				DeployEnv:       cfg.DeployEnv,
				WorkerID:        cfg.WorkerID,
				StateDir:        cfg.StateDir,
				DryRun:          h.StewardDryRun,
				RegisterOnStart: h.StewardRegisterWorkflows,
				Workflows: map[string]steward.WorkflowToggle{
					steward.WorkflowReleaseSteward: {Enabled: &enabled},
				},
			},
			ReleaseSteward: &rsCfg,
			WorkClasses:    wc,
			Roles:          h.StewardRoles,
			ForceDryRun:    h.StewardDryRun,
		}
	}

	stTLS := tlsConfig
	if stTLS == nil {
		if stTLS, err = cp.TLSConfig(cfg.ControlPlane.TLS); err != nil {
			return nil, err
		}
	}
	runner, err := steward.NewRunnerWithContext(ctx, rcfg, steward.RunnerDependencies{
		HTTPClient:     cp.HTTPClient(stTLS),
		TLS:            stTLS,
		Log:            log,
		SkipWorkerInit: true,
	})
	if err != nil {
		return nil, fmt.Errorf("daemon: init steward workflows: %w", err)
	}
	return runner, nil
}
