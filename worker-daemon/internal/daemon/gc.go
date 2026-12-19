package daemon

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// DefaultOrphanGCInterval is how often worker-daemon invokes the configured
// deployment-agnostic orphan_gc_command in-process (retiring external systemd
// sandbox-reaper timers).
const DefaultOrphanGCInterval = 5 * time.Minute

// DefaultOrphanGCTimeout bounds one orphan GC command invocation.
const DefaultOrphanGCTimeout = 2 * time.Minute

// OrphanGCOptions configure the in-process orphan sandbox GC loop.
type OrphanGCOptions struct {
	// Command is the operator-configured absolute argv (hatchet.orphan_gc_command).
	Command []string
	// Interval is how often Command runs (defaults to DefaultOrphanGCInterval).
	Interval time.Duration
	// Timeout bounds one invocation (defaults to DefaultOrphanGCTimeout).
	Timeout time.Duration
	// RunImmediately triggers one GC pass right after startup before waiting for the first tick.
	RunImmediately bool
	// Exec optionally overrides os/exec execution for deterministic unit tests.
	Exec func(ctx context.Context, argv, env []string) (stdout, stderr string, exitCode int, err error)
	// Log receives structured GC diagnostics.
	Log *slog.Logger
}

// OrphanGCLoop periodically invokes the configured deployment-agnostic
// orphan_gc_command in-process with single-flight execution and clean context
// cancellation on daemon shutdown.
type OrphanGCLoop struct {
	command        []string
	interval       time.Duration
	timeout        time.Duration
	runImmediately bool
	execFn         func(ctx context.Context, argv, env []string) (stdout, stderr string, exitCode int, err error)
	log            *slog.Logger

	mu      sync.Mutex
	running bool
}

// NewOrphanGCLoop validates opt and builds an OrphanGCLoop. Returns nil, nil
// when opt.Command is empty (GC disabled).
func NewOrphanGCLoop(opt OrphanGCOptions) (*OrphanGCLoop, error) {
	if len(opt.Command) == 0 {
		return nil, nil
	}
	if !filepath.IsAbs(strings.TrimSpace(opt.Command[0])) {
		return nil, errors.New("daemon: orphan_gc_command[0] must be an absolute path")
	}
	interval := opt.Interval
	if interval <= 0 {
		interval = DefaultOrphanGCInterval
	}
	timeout := opt.Timeout
	if timeout <= 0 {
		timeout = DefaultOrphanGCTimeout
	}
	log := opt.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	execFn := opt.Exec
	if execFn == nil {
		execFn = runOrphanGCCommand
	}
	return &OrphanGCLoop{
		command:        slices.Clone(opt.Command),
		interval:       interval,
		timeout:        timeout,
		runImmediately: opt.RunImmediately,
		execFn:         execFn,
		log:            log,
	}, nil
}

// Run ticks until ctx is cancelled, waiting for any in-flight invocation to
// exit cleanly before returning.
func (g *OrphanGCLoop) Run(ctx context.Context) {
	if g == nil {
		return
	}
	if g.runImmediately && ctx.Err() == nil {
		g.runOnce(ctx)
	}
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			g.runOnce(ctx)
		}
	}
}

func (g *OrphanGCLoop) runOnce(ctx context.Context) {
	g.mu.Lock()
	if g.running {
		g.mu.Unlock()
		return
	}
	g.running = true
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.running = false
		g.mu.Unlock()
	}()

	runCtx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	stdout, stderr, exitCode, err := g.execFn(runCtx, slices.Clone(g.command), sanitizedOrphanGCEnv())
	if ctx.Err() != nil {
		return
	}
	if err != nil || exitCode != 0 {
		g.log.Warn("in-process orphan GC command failed",
			slog.Int("exit_code", exitCode),
			slog.Any("error", err),
			slog.String("stderr", strings.TrimSpace(stderr)),
			slog.String("stdout", strings.TrimSpace(stdout)))
		return
	}
	if out := strings.TrimSpace(stdout); out != "" {
		g.log.Info("in-process orphan GC tick completed", slog.String("output", out))
	}
}

func sanitizedOrphanGCEnv() []string {
	var env []string
	for _, entry := range os.Environ() {
		k, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		upper := strings.ToUpper(strings.TrimSpace(k))
		if upper == "ENV" || upper == "METAL_SOPS_IDENTITY" || upper == "SOPS_AGE_KEY_FILE" || upper == "HOMELAB_YUBIKEY_STAND_IN" || strings.Contains(upper, "METAL_SOPS") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, "ENV=vm")
	return env
}

func runOrphanGCCommand(ctx context.Context, argv, env []string) (string, string, int, error) {
	if len(argv) == 0 {
		return "", "", -1, errors.New("daemon: empty orphan_gc_command")
	}
	// #nosec G204 -- argv[0] is an operator-configured absolute path from worker.json validated by config.Hatchet.Normalize.
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	cmd.WaitDelay = 15 * time.Second
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err := cmd.Run()
	if err == nil {
		return stdoutBuf.String(), stderrBuf.String(), 0, nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return stdoutBuf.String(), stderrBuf.String(), exitErr.ExitCode(), nil
	}
	return stdoutBuf.String(), stderrBuf.String(), -1, err
}
