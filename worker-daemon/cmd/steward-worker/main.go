// Command steward-worker runs the disjoint Hatchet steward worker registering
// ops-triage, ops-repair, release-steward, spec-steward, and planner-steward
// from steward-workflows.yaml, release-steward.json, and workclasses.json.
//
// Usage:
//
//	steward-worker version
//	steward-worker check -workflows FILE [-release-steward FILE] [-workclasses FILE] [-dry-run]
//	steward-worker run -workflows FILE [-release-steward FILE] [-workclasses FILE] [-dry-run]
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
	"strings"
	"syscall"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/steward"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: steward-worker version | check -workflows FILE [-release-steward FILE] [-workclasses FILE] [-dry-run] | run -workflows FILE [-release-steward FILE] [-workclasses FILE] [-dry-run]")
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "version", "-version", "--version":
		fmt.Fprintf(stdout, "steward-worker %s\n", version)
		return 0
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	case "check", "run":
		fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
		fs.SetOutput(stderr)
		defaultWorkflows := envOrDefault("STEWARD_WORKFLOWS_FILE", "/etc/steward-worker/steward-workflows.yaml")
		defaultRelease := os.Getenv("STEWARD_RELEASE_CONFIG_FILE")
		defaultWorkClasses := os.Getenv("STEWARD_WORKCLASSES_FILE")
		defaultDryRun := parseBoolEnv("STEWARD_DRY_RUN")

		workflowsPath := fs.String("workflows", defaultWorkflows, "path to steward-workflows.yaml")
		releasePath := fs.String("release-steward", defaultRelease, "optional path to release-steward.json")
		workClassesPath := fs.String("workclasses", defaultWorkClasses, "optional path to workclasses.json")
		dryRun := fs.Bool("dry-run", defaultDryRun, "force dry_run: true across all steward workflows")
		registerWorkflows := fs.Bool("register-workflows", false, "register workflow definitions via Hatchet AdminService on startup")
		if err := fs.Parse(args[1:]); err != nil {
			return 2
		}

		cfg, err := steward.LoadRunnerConfigFiles(*workflowsPath, *releasePath, *workClassesPath, *dryRun)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		log := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
		deps := steward.RunnerDependencies{
			Log:            log,
			SkipWorkerInit: args[0] == "check",
		}
		runner, err := steward.NewRunner(cfg, deps)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}

		if args[0] == "check" {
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
				fmt.Fprintln(stderr, err)
				return 1
			}
			return 0
		}

		ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		if (*registerWorkflows || cfg.Workflows.RegisterOnStart) && runner.Worker() != nil {
			log.Info("steward-worker configured to register workflows with Hatchet",
				slog.Any("workflows", runner.Workflows()),
				slog.Bool("dry_run", cfg.Workflows.DryRun || cfg.ForceDryRun),
			)
		}
		log.Info("starting steward-worker",
			slog.String("version", version),
			slog.String("deploy_env", cfg.Workflows.DeployEnv),
			slog.String("worker_id", cfg.Workflows.WorkerID),
			slog.Any("workflows", runner.Workflows()),
			slog.Int("actions", len(runner.ActionNames())),
			slog.Bool("dry_run", cfg.Workflows.DryRun || cfg.ForceDryRun),
		)
		if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	default:
		usage(stderr)
		return 2
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseBoolEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}
