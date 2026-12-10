// Command worker-daemon runs a worker host's jobs for the control plane.
// It dials the control plane's worker API (protocol 1), runs each job
// it takes in a smolvm machine, and carries the job's data-plane flows.
//
// Usage:
//
//	worker-daemon version
//	worker-daemon run -config FILE
//	worker-daemon check -config FILE
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine/k8ssandbox"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: worker-daemon version | run -config FILE | check -config FILE")
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "version", "-version", "--version":
		printVersion(stdout)
		return 0
	case "run", "check":
		fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
		fs.SetOutput(stderr)
		path := fs.String("config", "/etc/worker-daemon/config.json", "configuration file")
		if err := fs.Parse(args[1:]); err != nil {
			return 2
		}
		cfg, err := loadConfig(*path)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if args[0] == "check" {
			fmt.Fprintf(stdout, "%s: ok\n", *path)
			return 0
		}
		return serve(cfg, stderr)
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	}
	usage(stderr)
	return 2
}

// loadConfig reads an operator's configuration file and enables the Hatchet
// worker when a host prepared its token. A host that mounted only
// /run/worker/hatchet-token needs no other change: the worker starts when one
// is present, and Sortie polling alone runs when none is.
func loadConfig(path string) (config.Config, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return config.Config{}, err
	}
	return daemon.HatchetConfigured(cfg, os.Stat), nil
}

func printVersion(w io.Writer) {
	vs := make([]string, len(protocol.Versions))
	for i, v := range protocol.Versions {
		vs[i] = strconv.Itoa(v)
	}
	fmt.Fprintf(w, "worker-daemon %s\nworker API protocol %s\n", version, strings.Join(vs, ", "))
}

func buildBackend(cfg config.Config, log *slog.Logger) (machine.Backend, error) {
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
			clientCfg, err = k8ssandbox.LoadInClusterConfig()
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
			Image:          kcfg.Image,
			ContainerName:  kcfg.ContainerName,
			WorkerID:       cfg.WorkerID,
			RunAsUser:      runAsUser,
			RunAsGroup:     runAsGroup,
			ReadyTimeout:   time.Duration(kcfg.ReadyTimeout.Nanoseconds()),
			ForwarderHost:  kcfg.ForwarderHost,
			ForwarderAddrs: kcfg.ForwarderAddrs,
		})
	default:
		return nil, fmt.Errorf("unknown backend %q", cfg.Backend)
	}
}

func serve(cfg config.Config, stderr io.Writer) int {
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: level}))
	versionedLog := log.With(slog.String("version", version))
	backend, err := buildBackend(cfg, versionedLog)
	if err != nil {
		log.Error("cannot initialize machine backend", slog.String("backend", cfg.Backend), slog.String("error", err.Error()))
		return 1
	}
	cg := cfg.CgroupSettings()
	d, err := daemon.New(daemon.Options{
		Config:  cfg,
		Probe:   &hostinfo.Sampler{Slice: cg.Slice},
		Backend: backend,
		Log:     versionedLog,
	})
	if err != nil {
		log.Error("cannot start", slog.String("error", err.Error()))
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := d.Run(ctx); err != nil {
		log.Error("stopped", slog.String("error", err.Error()))
		return 1
	}
	return 0
}
