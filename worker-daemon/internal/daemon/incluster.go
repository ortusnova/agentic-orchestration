package daemon

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// InClusterBackendOptions configures building a Kubernetes agent-sandbox
// backend for in-cluster ServiceAccount or explicitly configured auth.
type InClusterBackendOptions struct {
	// InClusterPaths optionally overrides standard Kubernetes in-cluster
	// ServiceAccount env vars and file paths (for tests using
	// k8ssandbox.LoadInClusterConfigFrom). When zero, k8ssandbox.LoadInClusterConfig
	// is called directly.
	InClusterPaths k8ssandbox.InClusterPaths
	// PollInterval optionally overrides the sandbox readiness polling interval.
	PollInterval time.Duration
}

// InClusterDaemonOptions configures constructing a zero-host-credential
// in-cluster k8s-sandbox daemon.
type InClusterDaemonOptions struct {
	// Getenv overrides os.Getenv when resolving POD_IP and CAPABILITY_NESTED.
	Getenv func(string) string
	// Backend configures Kubernetes ServiceAccount discovery and polling.
	Backend InClusterBackendOptions
	// Probe overrides host sampling; nil uses hostinfo.Sampler.
	Probe hostinfo.Probe
	// Log receives daemon diagnostics; nil uses slog.Default().
	Log *slog.Logger
	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
	// YieldHook optionally checkpoints sandboxes under pressure.
	YieldHook YieldHook
}

// NewK8sSandboxBackend constructs a Kubernetes agent-sandbox backend from cfg.
// When neither k8s_sandbox.api_server nor k8s_sandbox.kubeconfig is configured,
// it authenticates via the pod's in-cluster Kubernetes ServiceAccount
// (k8ssandbox.LoadInClusterConfig / LoadInClusterConfigFrom).
func NewK8sSandboxBackend(cfg config.Config, opt InClusterBackendOptions) (*k8ssandbox.Backend, error) {
	if cfg.Backend != config.BackendK8sSandbox {
		return nil, fmt.Errorf("daemon: k8s-sandbox backend requested for backend %q", cfg.Backend)
	}
	kcfg := cfg.K8sSandboxSettings()
	var (
		clientCfg k8ssandbox.ClientConfig
		err       error
	)
	switch {
	case kcfg.APIServer != "":
		clientCfg = k8ssandbox.ClientConfig{
			APIServer:       kcfg.APIServer,
			CAFile:          kcfg.TLS.CAFile,
			CertFile:        kcfg.TLS.CertFile,
			KeyFile:         kcfg.TLS.KeyFile,
			ServerName:      kcfg.TLS.ServerName,
			BearerTokenFile: kcfg.TokenFile,
			Namespace:       kcfg.Namespace,
		}
	case kcfg.Kubeconfig != "":
		clientCfg, err = k8ssandbox.LoadKubeconfig(kcfg.Kubeconfig)
		if err != nil {
			return nil, err
		}
	default:
		if opt.InClusterPaths == (k8ssandbox.InClusterPaths{}) {
			clientCfg, err = k8ssandbox.LoadInClusterConfig()
		} else {
			clientCfg, err = k8ssandbox.LoadInClusterConfigFrom(opt.InClusterPaths)
		}
		if err != nil {
			return nil, err
		}
	}
	var runAsUser, runAsGroup int64
	if kcfg.RunAsUser != nil {
		runAsUser = *kcfg.RunAsUser
	}
	if kcfg.RunAsGroup != nil {
		runAsGroup = *kcfg.RunAsGroup
	}
	return k8ssandbox.New(k8ssandbox.Options{
		ClientConfig:   clientCfg,
		Namespace:      kcfg.Namespace,
		Template:       kcfg.Template,
		WarmPool:       kcfg.WarmPool,
		Image:          kcfg.Image,
		ContainerName:  kcfg.ContainerName,
		WorkerID:       cfg.WorkerID,
		RunAsUser:      runAsUser,
		RunAsGroup:     runAsGroup,
		RuntimeClass:   kcfg.RuntimeClass,
		ReadyTimeout:   time.Duration(kcfg.ReadyTimeout.Nanoseconds()),
		PollInterval:   opt.PollInterval,
		ForwarderHost:  kcfg.ForwarderHost,
		ForwarderAddrs: kcfg.ForwarderAddrs,
	})
}

// NewInClusterK8sSandboxDaemon validates zero-host-credential in-cluster
// configuration (resolving POD_IP into forwarder_host and enforcing
// CAPABILITY_NESTED=false), initializes the k8s-sandbox backend via the
// in-cluster ServiceAccount, and returns a Daemon ready to dial cluster-internal
// ao-control and acp-gateway with zero host TLS certs or static credentials.
func NewInClusterK8sSandboxDaemon(cfg config.Config, opt InClusterDaemonOptions) (*Daemon, error) {
	resolved, err := config.ApplyInClusterEnv(cfg, opt.Getenv)
	if err != nil {
		return nil, err
	}
	if !resolved.IsInClusterK8sSandbox() {
		return nil, fmt.Errorf("daemon: in-cluster k8s-sandbox mode requires backend %q with neither k8s_sandbox.api_server nor k8s_sandbox.kubeconfig set", config.BackendK8sSandbox)
	}
	if err := resolved.ValidateZeroHostCredentials(); err != nil {
		return nil, err
	}
	backend, err := NewK8sSandboxBackend(resolved, opt.Backend)
	if err != nil {
		return nil, err
	}
	return New(Options{
		Config:    resolved,
		Probe:     opt.Probe,
		Backend:   backend,
		Log:       opt.Log,
		Now:       opt.Now,
		YieldHook: opt.YieldHook,
	})
}

// validateSandboxTunnelOffer checks incoming ACP gateway sandbox parameters,
// taking the worker's configured k8s_sandbox.sandbox_register_url into account
// for cluster-internal HTTP registration.
func (d *Daemon) validateSandboxTunnelOffer(o *protocol.Offer) error {
	var k8sRegisterURL string
	if d.isK8sSandbox() {
		k8sRegisterURL = d.cfg.K8sSandboxSettings().SandboxRegisterURL
	}
	return validateSandboxTunnelOfferWith(o, k8sRegisterURL)
}
