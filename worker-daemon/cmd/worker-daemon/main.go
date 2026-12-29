// Command worker-daemon runs a worker host's jobs and steward workflows for
// the control plane. It connects outbound to Hatchet (v1 gRPC) and ao-control,
// runs each job in a smolvm or k8s-sandbox environment, carries the job's
// data-plane flows, and registers configured steward workflows (ops-triage,
// ops-repair, release-steward, spec-steward, planner-steward).
//
// Usage:
//
//	worker-daemon version
//	worker-daemon run -config FILE [-workflows FILE] [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] [-register-workflows]
//	worker-daemon check -config FILE [-workflows FILE] [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run]
//	worker-daemon check -workflows FILE [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run]
//	worker-daemon run -workflows FILE [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] [-register-workflows]
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/config"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/daemon"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/protocol"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/steward"
)

const defaultStewardWorkflowsPath = "/etc/worker-daemon/steward-workflows.yaml"

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func usage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "usage: worker-daemon version | configure [flags] | run -config FILE | check -config FILE | check -workflows FILE [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] | run -workflows FILE [-release-steward FILE] [-workclasses FILE] [-steward-roles ROLES] [-dry-run] [-register-workflows]")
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
	case "configure":
		return runConfigure(args[1:], stdout, stderr)
	case "run", "check":
		fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
		fs.SetOutput(stderr)

		defaultWorkflows := firstEnv("STEWARD_WORKFLOWS_FILE", "STEWARD_WORKFLOWS")
		defaultRelease := firstEnv("STEWARD_RELEASE_CONFIG_FILE", "STEWARD_RELEASE_CONFIG")
		defaultWorkClasses := firstEnv("STEWARD_WORKCLASSES_FILE", "STEWARD_WORKCLASSES")
		defaultRoles := strings.TrimSpace(os.Getenv("STEWARD_ROLES"))
		defaultDryRun := parseBoolEnv("STEWARD_DRY_RUN")
		defaultRegister := parseBoolEnv("STEWARD_REGISTER_WORKFLOWS")

		configPath := fs.String("config", "/etc/worker-daemon/config.json", "configuration file")
		workflowsPath := fs.String("workflows", defaultWorkflows, "path to steward-workflows.yaml")
		releasePath := fs.String("release-steward", defaultRelease, "optional path to release-steward.json")
		workClassesPath := fs.String("workclasses", defaultWorkClasses, "optional path to workclasses.json")
		stewardRoles := fs.String("steward-roles", defaultRoles, "optional comma-separated steward workflow roles")
		dryRun := fs.Bool("dry-run", defaultDryRun, "force dry_run: true across all steward workflows")
		registerWorkflows := fs.Bool("register-workflows", defaultRegister, "register steward workflow definitions via Hatchet AdminService on startup")
		if err := fs.Parse(args[1:]); err != nil {
			return 2
		}

		visited := map[string]bool{}
		fs.Visit(func(f *flag.Flag) {
			visited[f.Name] = true
		})

		hasStewardFlag := visited["workflows"] ||
			visited["release-steward"] ||
			visited["workclasses"] ||
			visited["steward-roles"] ||
			visited["dry-run"] ||
			visited["register-workflows"]
		hasStewardEnv := defaultWorkflows != ""

		// Standalone steward mode runs configured steward workflows without a
		// sandbox execution config file.
		if !visited["config"] && (hasStewardFlag || hasStewardEnv) {
			wfPath := *workflowsPath
			if !visited["workflows"] && wfPath == "" {
				wfPath = defaultStewardWorkflowsPath
			}
			return runSteward(
				args[0],
				wfPath,
				*releasePath,
				*workClassesPath,
				parseRoles(*stewardRoles),
				*dryRun,
				*registerWorkflows,
				stdout,
				stderr,
			)
		}

		cfg, err := loadConfig(*configPath)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		if hasStewardFlag {
			if err := applyStewardFlags(&cfg, visited, *workflowsPath, *releasePath, *workClassesPath, parseRoles(*stewardRoles), *dryRun, *registerWorkflows); err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 1
			}
		}
		if args[0] == "check" {
			if cfg.Hatchet != nil && (cfg.Hatchet.StewardWorkflowsConfig != "" || cfg.Hatchet.ReleaseStewardConfig != "") {
				if _, err := daemon.LoadStewardRunner(cfg, nil, slog.New(slog.DiscardHandler)); err != nil {
					_, _ = fmt.Fprintln(stderr, err)
					return 1
				}
			}
			_, _ = fmt.Fprintf(stdout, "%s: ok\n", *configPath)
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

func runSteward(mode, workflowsPath, releasePath, workClassesPath string, roles []string, dryRun, registerWorkflows bool, stdout, stderr io.Writer) int {
	cfg, err := steward.LoadRunnerConfigFiles(workflowsPath, releasePath, workClassesPath, dryRun)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	cfg.Roles = roles
	if registerWorkflows {
		cfg.Workflows.RegisterOnStart = true
	}
	log := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	deps := steward.RunnerDependencies{
		Log:            log,
		SkipWorkerInit: mode == "check",
	}
	runner, err := steward.NewRunner(cfg, deps)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	if mode == "check" {
		summary := map[string]any{
			"status":          "ok",
			"deploy_env":      cfg.Workflows.DeployEnv,
			"worker_id":       cfg.Workflows.WorkerID,
			"dry_run":         cfg.Workflows.DryRun || cfg.ForceDryRun,
			"workflows":       runner.Workflows(),
			"actions":         runner.ActionNames(),
			"protected_paths": runner.ProtectedPaths(),
		}
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(summary); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("starting worker-daemon steward mode",
		slog.String("version", version),
		slog.String("deploy_env", cfg.Workflows.DeployEnv),
		slog.String("worker_id", cfg.Workflows.WorkerID),
		slog.Any("workflows", runner.Workflows()),
		slog.Int("actions", len(runner.ActionNames())),
		slog.Bool("register_on_start", cfg.Workflows.RegisterOnStart),
		slog.Bool("dry_run", cfg.Workflows.DryRun || cfg.ForceDryRun),
	)
	if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func applyStewardFlags(cfg *config.Config, visited map[string]bool, workflowsPath, releasePath, workClassesPath string, roles []string, dryRun, registerWorkflows bool) error {
	if cfg.Hatchet == nil {
		return fmt.Errorf("steward flags require hatchet configuration in config file")
	}
	if visited["workflows"] {
		abs, err := absPathIfSet(workflowsPath)
		if err != nil {
			return err
		}
		cfg.Hatchet.StewardWorkflowsConfig = abs
	}
	if visited["release-steward"] {
		abs, err := absPathIfSet(releasePath)
		if err != nil {
			return err
		}
		cfg.Hatchet.ReleaseStewardConfig = abs
	}
	if visited["workclasses"] {
		abs, err := absPathIfSet(workClassesPath)
		if err != nil {
			return err
		}
		cfg.Hatchet.StewardWorkClassesConfig = abs
	}
	if visited["steward-roles"] {
		cfg.Hatchet.StewardRoles = roles
	}
	if visited["dry-run"] {
		cfg.Hatchet.StewardDryRun = dryRun
	}
	if visited["register-workflows"] {
		cfg.Hatchet.StewardRegisterWorkflows = registerWorkflows
	}
	return cfg.Hatchet.Normalize(cfg.ControlPlane.URL, cfg.DeployEnv)
}

func absPathIfSet(p string) (string, error) {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return "", nil
	}
	return filepath.Abs(trimmed)
}

func firstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func parseBoolEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func parseRoles(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// loadConfig reads an operator's configuration file and enables the Hatchet
// worker when a host prepared its token. A host that mounted only
// /run/worker/hatchet-token needs no other change: the Hatchet worker starts
// automatically when the token file is present.
func loadConfig(path string) (config.Config, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return config.Config{}, err
	}
	cfg, err = config.ApplyInClusterEnv(cfg, os.Getenv)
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
	_, _ = fmt.Fprintf(w, "worker-daemon %s\nworker API protocol %s\n", version, strings.Join(vs, ", "))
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
		return daemon.NewK8sSandboxBackend(cfg, daemon.InClusterBackendOptions{})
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

func runConfigure(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("configure", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "", "target worker.json path")
	workerID := fs.String("worker-id", "", "worker identity name")
	deployEnv := fs.String("deploy-env", "prod", "worker deploy environment (e.g. prod, dev)")
	stateRoot := fs.String("state-root", "", "absolute worker state root directory")
	cpURL := fs.String("control-plane-url", "", "control plane HTTPS URL")
	hatchetTenantID := fs.String("hatchet-tenant-id", "", "optional Hatchet tenant UUID")
	smolvmBinary := fs.String("smolvm-binary", "smolvm", "smolvm binary path")
	baselineName := fs.String("baseline-name", "ci-base", "warm baseline name")
	baselineCompatHash := fs.String("baseline-compat-hash", "", "optional baseline storage compat hash")
	ciRehearsalJSON := fs.String("ci-rehearsal-cmd", "", "optional JSON string array for ci_rehearsal_command")
	baselineRefreshJSON := fs.String("baseline-refresh-cmd", "", "optional JSON string array for baseline_refresh_command")
	orphanGCJSON := fs.String("orphan-gc-cmd", "", "optional JSON string array for orphan_gc_command")
	runSlots := fs.Int("run-slots", 0, "explicit run_slots override (when passed)")
	smallestMem := fs.Int("smallest-job-mem-gib", 18, "explicit smallest_job.mem_gib override (when passed)")
	dryRun := fs.Bool("dry-run", false, "print merged worker.json to stdout without writing")
	renderSystemd := fs.Bool("render-systemd", false, "print canonical systemd user service unit to stdout and exit")
	binaryPath := fs.String("binary-path", "", "binary path for -render-systemd (defaults to <state-root>/bin/worker-daemon)")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	root := strings.TrimRight(strings.TrimSpace(*stateRoot), "/")
	cfgFile := strings.TrimSpace(*configPath)
	if cfgFile == "" && root != "" {
		cfgFile = filepath.Join(root, "worker.json")
	}

	if *renderSystemd {
		if root == "" {
			_, _ = fmt.Fprintln(stderr, "configure: -state-root is required for -render-systemd")
			return 2
		}
		bin := strings.TrimSpace(*binaryPath)
		if bin == "" {
			bin = filepath.Join(root, "bin", "worker-daemon")
		}
		_, _ = io.WriteString(stdout, config.RenderSystemdUnit(strings.TrimSpace(*deployEnv), filepath.Dir(bin), bin, cfgFile))
		return 0
	}

	parseCmdJSON := func(name, raw string) ([]string, error) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return nil, nil
		}
		var out []string
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return nil, fmt.Errorf("configure: invalid -%s JSON string array: %w", name, err)
		}
		return out, nil
	}
	ciCmd, err := parseCmdJSON("ci-rehearsal-cmd", *ciRehearsalJSON)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}
	refreshCmd, err := parseCmdJSON("baseline-refresh-cmd", *baselineRefreshJSON)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}
	orphanCmd, err := parseCmdJSON("orphan-gc-cmd", *orphanGCJSON)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}

	opts := config.ConfigureOptions{
		WorkerID:               *workerID,
		DeployEnv:              *deployEnv,
		StateRoot:              root,
		ControlPlaneURL:        *cpURL,
		HatchetTenantID:        *hatchetTenantID,
		SmolvmBinary:           *smolvmBinary,
		BaselineName:           *baselineName,
		BaselineCompatHash:     *baselineCompatHash,
		CIRehearsalCommand:     ciCmd,
		BaselineRefreshCommand: refreshCmd,
		OrphanGCCommand:        orphanCmd,
	}
	if visited["run-slots"] {
		v := *runSlots
		opts.RunSlots = &v
	}
	if visited["smallest-job-mem-gib"] {
		v := *smallestMem
		opts.SmallestJobMemGiB = &v
	}

	var existing []byte
	if cfgFile != "" {
		if b, rerr := os.ReadFile(cfgFile); rerr == nil { // #nosec G304 -- operator-specified config path
			existing = b
		} else if !os.IsNotExist(rerr) {
			_, _ = fmt.Fprintf(stderr, "configure: read %s: %v\n", cfgFile, rerr)
			return 1
		}
	}

	rendered, err := config.ConfigureJSON(existing, opts)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if *dryRun {
		_, _ = stdout.Write(rendered)
		return 0
	}
	if cfgFile == "" {
		_, _ = fmt.Fprintln(stderr, "configure: -config or -state-root is required when not using -dry-run")
		return 2
	}
	if err := config.WriteConfigAtomic(cfgFile, rendered); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s: configured and validated\n", cfgFile)
	return 0
}
