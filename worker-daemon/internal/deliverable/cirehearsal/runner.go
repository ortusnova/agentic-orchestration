package cirehearsal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ortusnova/agentic-orchestration/pkg/secret"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/cp"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/deliverable"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hostinfo"
	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// AttemptTokenRequest asks control-plane for a scoped attempt token bound to
// the ci-rehearsal run and target repository.
type AttemptTokenRequest struct {
	WorkstreamID string
	Repository   string
	PRNumber     int
	HeadSHA      string
	Flow         string
}

// AttemptToken is an opaque attempt credential returned by control-plane.
type AttemptToken struct {
	Token     secret.Secret
	ExpiresAt time.Time
}

// AttemptTokenAcquirer acquires a short-lived attempt token from control-plane
// so sandbox egress authenticates cleanly with zero host-local static tokens.
type AttemptTokenAcquirer interface {
	AcquireAttemptToken(ctx context.Context, req AttemptTokenRequest) (AttemptToken, error)
}

// EgressPolicyResolver resolves the sandbox virtio-net / egress allowlist for
// a repository. Returning a non-nil Network enforces --block-private plus
// explicit deny CIDRs and allowed host patterns (never unfiltered --net).
type EgressPolicyResolver interface {
	ResolveRepoEgress(ctx context.Context, repo string) (*machine.Network, error)
}

// CheckRunReporter optionally reports the structured rehearsal outcome back to
// control-plane/GitHub Check Runs.
type CheckRunReporter interface {
	ReportCheckRun(ctx context.Context, result RehearsalResult) error
}

// RunnerConfig configures a worker-daemon ci-rehearsal Runner.
type RunnerConfig struct {
	// WorkerID identifies this worker-daemon host in results and machine labels.
	WorkerID string
	// DeployEnv is this worker's deploy_env for strict isolation.
	DeployEnv string
	// Labels returns this worker's live capability, pack, baseline, and PSI
	// pressure labels for defense-in-depth capability verification.
	Labels func() hatchet.WorkerLabels
	// Backend provisions isolated CoW smolvm sandboxes (required unless
	// HostCommand or FabricExecutor is set).
	Backend machine.Backend
	// FabricExecutor optionally routes isolated compute execution through the
	// least-privilege compute-fabric JobClient contract when neither HostCommand
	// nor a direct machine.Backend is configured.
	FabricExecutor *deliverable.FabricExecutor
	// HostCommand optionally delegates rehearsal execution to a deployment-provided
	// host script (e.g. a CoW smolvm warm-vm rehearsal wrapper) invoked with
	// sanitized ENV=vm environment variables and zero metal credentials.
	HostCommand []string
	// HostExec optionally overrides os/exec execution of HostCommand for tests.
	HostExec func(ctx context.Context, argv, env []string) (stdout, stderr string, exitCode int, err error)
	// PackPaths maps pack names (e.g., "homelab.smolmachine") to host pack files.
	PackPaths map[string]string
	// Cache configures the five fast-vm-sandboxes acceleration levers.
	Cache CacheConfig
	// Tokens optionally acquires per-attempt egress tokens from control-plane.
	Tokens AttemptTokenAcquirer
	// Egress optionally resolves repository-scoped egress policy.
	Egress EgressPolicyResolver
	// Reporter optionally pushes structured results to Check Run reporting.
	Reporter CheckRunReporter
	// LogSink optionally receives batched live stdout/stderr log chunks while a
	// rehearsal executes (e.g. forwarded to Hatchet EventsService.PutLog).
	LogSink func(ctx context.Context, taskRunExternalID, message string)
	// OnRefreshLabels optionally triggers an immediate label refresh and
	// UpsertWorkerLabels push (e.g., after an exit 75 bounce caused by local
	// baseline eviction) so Hatchet observes updated baseline state right away.
	OnRefreshLabels func(ctx context.Context)
	// Cgroup optionally overrides the back-seat cgroup v2 slice for unified PSI
	// resource accounting (defaults to machine.DefaultCgroup()).
	Cgroup *machine.Cgroup
	// GuestUser defaults to DefaultGuestUser ("builder").
	GuestUser string
	// CPUs, MemMiB, and DiskGiB size the CoW smolvm sandbox.
	CPUs    int
	MemMiB  int
	DiskGiB int
	// MinCPU, MinMemGiB, and MinDiskGiB declare optional fail-fast local
	// headroom thresholds checked against live worker labels right before
	// launching a VM rehearsal. When the worker lacks immediate headroom, it
	// rejects immediately with hatchet.ErrCapacityUnavailable so Hatchet routes
	// the task elsewhere instead of queueing on this worker.
	MinCPU     int
	MinMemGiB  int
	MinDiskGiB int
	// CapacityCheck optionally runs an additional fail-fast host capacity probe
	// before invoking HostCommand or Backend.Create. Returning any error
	// bounces the task back to Hatchet as hatchet.ErrCapacityUnavailable.
	CapacityCheck func(ctx context.Context) error
	// RunURLBase optionally formats RunURL when not provided in input.
	RunURLBase string
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
	// Telemetry optionally records correlated OTLP spans forwarded via Control Plane.
	Telemetry cp.SpanRecorder
	// Logger receives structured diagnostics (never logs tokens).
	Logger *slog.Logger
}

// Runner executes Hatchet ci-rehearsal steps inside isolated CoW smolvm
// sandboxes while enforcing capability matching, fail-closed ENV=vm isolation,
// and all five fast-vm-sandboxes caches.
type Runner struct {
	cfg   RunnerConfig
	cache CacheConfig
	nowFn func() time.Time
	log   *slog.Logger
}

// NewRunner validates cfg and builds a ready ci-rehearsal Runner.
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if strings.TrimSpace(cfg.WorkerID) == "" {
		return nil, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.DeployEnv) == "" {
		return nil, fmt.Errorf("%w: deploy_env is required", ErrInvalidInput)
	}
	if cfg.Backend == nil && len(cfg.HostCommand) == 0 && cfg.FabricExecutor == nil {
		return nil, fmt.Errorf("%w: machine backend, host_command, or fabric executor is required", ErrInvalidInput)
	}
	if len(cfg.HostCommand) > 0 && !filepath.IsAbs(strings.TrimSpace(cfg.HostCommand[0])) {
		return nil, fmt.Errorf("%w: host_command[0] must be an absolute path", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.GuestUser) == "" {
		cfg.GuestUser = DefaultGuestUser
	}
	if cfg.Cgroup == nil {
		def := machine.DefaultCgroup()
		cfg.Cgroup = &def
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	cache := cfg.Cache.Resolve()
	if err := validateCachePathsNoMetal(cache); err != nil {
		return nil, err
	}
	return &Runner{
		cfg:   cfg,
		cache: cache,
		nowFn: nowFn,
		log:   log,
	}, nil
}

// Execute validates capabilities and ENV=vm boundaries, performs defense-in-depth
// path classification, provisions an isolated CoW smolvm sandbox with all five
// fast-vm-sandboxes acceleration levers, and returns a structured RehearsalResult.
func (r *Runner) Execute(ctx context.Context, in RehearsalInput) (out RehearsalResult, retErr error) {
	start := r.nowFn()
	defer func() {
		if r.cfg.Telemetry != nil {
			sp := cp.OTLPSpan{
				ServiceName:  "worker-daemon",
				ScopeName:    "worker-daemon/deliverable/cirehearsal",
				Name:         "ci-rehearsal.run_rehearsal",
				TenantID:     in.TenantID,
				WorkstreamID: in.WorkstreamID,
				JobID:        in.TaskRunExternalID,
				Attempt:      1,
				DeployEnv:    in.DeployEnv,
				StartTime:    start.UTC(),
				EndTime:      r.nowFn().UTC(),
				Status:       "ok",
				Attributes: []cp.OTLPAttribute{
					cp.StrAttr("cirehearsal.repository", in.Repository),
					cp.IntAttr("cirehearsal.pr_number", int64(in.PRNumber)),
					cp.StrAttr("cirehearsal.conclusion", out.Conclusion),
				},
			}
			if retErr != nil {
				sp.Status = "error"
				sp.ErrorMessage = retErr.Error()
			}
			r.cfg.Telemetry.RecordSpan(ctx, sp)
		}
	}()
	if err := in.Validate(); err != nil {
		return RehearsalResult{}, fmt.Errorf("%w: %w", hatchet.ErrNonRetryable, err)
	}

	req := StepRequirements(in.DeployEnv, in.Pack, in.Baseline, in.BaselineCompatHash)
	req.WorkstreamID = in.WorkstreamID

	// Defense-in-depth capability & PSI pressure verification on the worker:
	// a worker lacking homelab.smolmachine, ci-master, or nested=true refuses
	// permanently (ErrStepRefused, ShouldNotRetry=true), whereas a transient
	// pressure-gate or headroom shortfall bounces immediately back to Hatchet
	// (ErrCapacityUnavailable, ShouldNotRetry=false) so another worker runs it.
	var workerLabels hatchet.WorkerLabels
	hasLabels := false
	if r.cfg.Labels != nil {
		workerLabels = r.cfg.Labels()
		hasLabels = true
		match := hatchet.Match(workerLabels, req)
		if !match.Allowed {
			if isTransientMatchRefusal(match) {
				r.log.Warn("bouncing ci-rehearsal back to hatchet: worker lacks immediate capacity",
					slog.String("worker_id", r.cfg.WorkerID),
					slog.String("reason", match.Reason))
				return RehearsalResult{}, capacityBounceErr(match.Reason)
			}
			return RehearsalResult{}, fmt.Errorf("%w: %s", hatchet.ErrStepRefused, match.Reason)
		}
	}

	// Defense-in-depth docs/specs-only short-circuit when changed files are
	// explicitly supplied and ALL of them are docs/specs-only. Empty list fails
	// closed and proceeds with full rehearsal.
	if len(in.ChangedFiles) > 0 {
		cls := ClassifyChangedPaths(in.ChangedFiles)
		if !cls.NeedsRehearsal {
			dur := r.nowFn().Sub(start)
			res := RehearsalResult{
				Conclusion:      ConclusionSuccess,
				Summary:         cls.Summary,
				RunURL:          r.resolveRunURL(in),
				Duration:        dur,
				DurationMS:      dur.Milliseconds(),
				WorkerID:        r.cfg.WorkerID,
				SkippedDocsOnly: true,
				CheckRunID:      in.CheckRunID,
				Repository:      in.Repository,
				PRNumber:        in.PRNumber,
				HeadSHA:         in.HeadSHA,
				ExitCode:        0,
			}
			if r.cfg.Reporter != nil {
				if repErr := r.reportCheckRun(ctx, res); repErr != nil {
					return res, fmt.Errorf("cirehearsal: report docs-only check run: %w", repErr)
				}
			}
			return res, nil
		}
	}

	baselineHash, err := r.resolveBaselineHash(in.Baseline, in.BaselineCompatHash, workerLabels, hasLabels)
	if err != nil {
		return RehearsalResult{}, fmt.Errorf("%w: %w", hatchet.ErrNonRetryable, err)
	}

	// If the dispatcher requested a specific repo-wide target_os_layer_hash and
	// this worker's local ci-base OS hash does not match (for example during a
	// rolling baseline refresh window), bounce with retryable
	// ErrCapacityUnavailable (NEVER permanent ErrStepRefused) so Hatchet
	// re-routes onto a fresh worker without failing the PR.
	if in.TargetOSLayerHash != "" {
		haveOS := r.resolveBaselineOSHash(in.Baseline, workerLabels, hasLabels)
		if haveOS != in.TargetOSLayerHash {
			reason := fmt.Sprintf("worker %s baseline %q os_layer_hash=%q != target %q",
				r.cfg.WorkerID, in.Baseline, haveOS, in.TargetOSLayerHash)
			r.log.Warn("bouncing ci-rehearsal back to hatchet: baseline os_layer_hash mismatch",
				slog.String("worker_id", r.cfg.WorkerID),
				slog.String("baseline", in.Baseline),
				slog.String("have_os_hash", haveOS),
				slog.String("target_os_hash", in.TargetOSLayerHash))
			return RehearsalResult{}, capacityBounceErr(reason)
		}
	}

	// Pre-flight immediate local capacity admission BEFORE launching a VM or
	// host rehearsal script: workers never queue locally; if the host cannot
	// fit a rehearsal VM right now, bounce immediately back to Hatchet.
	if capErr := r.checkImmediateCapacity(ctx, workerLabels, hasLabels); capErr != nil {
		r.log.Warn("bouncing ci-rehearsal back to hatchet before launch: insufficient local capacity",
			slog.String("worker_id", r.cfg.WorkerID),
			slog.String("reason", capErr.Error()))
		return RehearsalResult{}, capErr
	}

	if len(r.cfg.HostCommand) > 0 {
		return r.executeHostCommand(ctx, start, in, baselineHash)
	}

	packPath := strings.TrimSpace(r.cfg.PackPaths[in.Pack])
	if packPath == "" {
		return RehearsalResult{}, fmt.Errorf("%w: %w: %q", hatchet.ErrNonRetryable, ErrMissingPack, in.Pack)
	}

	if r.cfg.Backend == nil && r.cfg.FabricExecutor != nil {
		return r.executeViaFabric(ctx, start, in, packPath, baselineHash)
	}

	attemptToken := strings.TrimSpace(in.AttemptToken.Expose())
	if attemptToken == "" && r.cfg.Tokens != nil {
		tok, terr := r.cfg.Tokens.AcquireAttemptToken(ctx, AttemptTokenRequest{
			WorkstreamID: in.WorkstreamID,
			Repository:   in.Repository,
			PRNumber:     in.PRNumber,
			HeadSHA:      in.HeadSHA,
			Flow:         "egress",
		})
		if terr != nil {
			return RehearsalResult{}, fmt.Errorf("cirehearsal: acquire attempt token: %w", terr)
		}
		attemptToken = strings.TrimSpace(tok.Token.Expose())
		if attemptToken == "" {
			return RehearsalResult{}, errors.New("cirehearsal: attempt token acquirer returned empty token")
		}
	}

	var egressNet *machine.Network
	if r.cfg.Egress != nil {
		egressNet, err = r.cfg.Egress.ResolveRepoEgress(ctx, in.Repository)
		if err != nil {
			return RehearsalResult{}, fmt.Errorf("cirehearsal: resolve repo egress policy: %w", err)
		}
	} else if len(in.EgressHosts) > 0 {
		egressNet = defaultRepoNetwork(in.EgressHosts)
	}

	timeout := DefaultTimeout
	if in.TimeoutSeconds > 0 {
		timeout = time.Duration(in.TimeoutSeconds) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	spec, execSpec, levers := r.buildSandboxPlan(in, packPath, baselineHash, attemptToken, egressNet)

	m, err := r.cfg.Backend.Create(runCtx, spec)
	if err != nil {
		if errors.Is(err, hatchet.ErrCapacityUnavailable) {
			return RehearsalResult{}, capacityBounceErr(err.Error())
		}
		return r.finalizeFailure(ctx, start, in, baselineHash, levers, -1, fmt.Errorf("%w: create CoW smolvm sandbox: %w", hatchet.ErrNonRetryable, err))
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cleanupCancel()
		_ = m.Stop(cleanupCtx)
		_ = m.Delete(cleanupCtx)
	}()

	var stdoutBuf, stderrBuf bytes.Buffer
	execSpec.Stdout = &stdoutBuf
	execSpec.Stderr = &stderrBuf

	exitCode, execErr := m.Exec(runCtx, execSpec)
	dur := r.nowFn().Sub(start)

	res := RehearsalResult{
		RunURL:       r.resolveRunURL(in),
		Duration:     dur,
		DurationMS:   dur.Milliseconds(),
		WorkerID:     r.cfg.WorkerID,
		BaselineHash: baselineHash,
		CheckRunID:   in.CheckRunID,
		Repository:   in.Repository,
		PRNumber:     in.PRNumber,
		HeadSHA:      in.HeadSHA,
		ExitCode:     exitCode,
		CacheLevers:  levers,
		DetailsText:  formatLogDetails(stdoutBuf.String(), stderrBuf.String()),
	}

	if execErr != nil || exitCode != 0 {
		res.Conclusion = ConclusionFailure
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			res.Error = fmt.Sprintf("rehearsal timed out after %s (exit=%d)", timeout, exitCode)
			res.Summary = fmt.Sprintf("warm-vm rehearsal timed out on %s after %s (exit=%d)", r.cfg.WorkerID, timeout, exitCode)
		} else if execErr != nil {
			res.Error = execErr.Error()
			res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d): %s", r.cfg.WorkerID, exitCode, execErr.Error())
		} else {
			tail := tailOutput(stderrBuf.String(), stdoutBuf.String())
			res.Error = fmt.Sprintf("rehearsal exited with status %d", exitCode)
			if tail != "" {
				res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d): %s", r.cfg.WorkerID, exitCode, tail)
			} else {
				res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d)", r.cfg.WorkerID, exitCode)
			}
		}
	} else {
		res.Conclusion = ConclusionSuccess
		res.Summary = fmt.Sprintf("warm-vm rehearsal passed on %s (baseline %s=%s, %d fast-vm-sandboxes levers, %s).",
			r.cfg.WorkerID, in.Baseline, baselineHash, len(levers), dur.Round(time.Millisecond))
	}

	r.log.Info("completed ci-rehearsal execution",
		slog.String("repo", in.Repository),
		slog.Int("pr_number", in.PRNumber),
		slog.String("head_sha", in.HeadSHA),
		slog.String("conclusion", res.Conclusion),
		slog.Int("exit_code", res.ExitCode),
		slog.String("baseline_hash", res.BaselineHash),
	)

	if r.cfg.Reporter != nil {
		if repErr := r.reportCheckRun(ctx, res); repErr != nil {
			return res, fmt.Errorf("cirehearsal: report check run outcome: %w", repErr)
		}
	}
	return res, nil
}

func (r *Runner) executeViaFabric(ctx context.Context, start time.Time, in RehearsalInput, packPath, baselineHash string) (RehearsalResult, error) {
	timeout := DefaultTimeout
	if in.TimeoutSeconds > 0 {
		timeout = time.Duration(in.TimeoutSeconds) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	_, execSpec, levers := r.buildSandboxPlan(in, packPath, baselineHash, "", nil)
	envMap := make(map[string]string, len(execSpec.Env))
	for _, kv := range execSpec.Env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	wsID := in.WorkstreamID
	if wsID == "" {
		wsID = fmt.Sprintf("ci-%s-pr%d-%s", hatchet.NormalizeLabelSlug(in.Repository), in.PRNumber, shortSHA(in.HeadSHA))
	}
	ws := deliverable.WorkstreamContext{
		TenantID:     in.TenantID,
		WorkstreamID: wsID,
		RunID:        wsID,
		Deliverable:  WorkflowName,
		DeployEnv:    in.DeployEnv,
		WorkerID:     r.cfg.WorkerID,
		Attempt:      1,
	}
	jobStatus, execErr := r.cfg.FabricExecutor.ExecuteForWorkstream(runCtx, ws, fabric.ComputeJobSpec{
		IdempotencyKey: fmt.Sprintf("ci-rehearsal:%s:%s", in.Repository, in.HeadSHA),
		WorkstreamID:   wsID,
		TenantID:       in.TenantID,
		Backend:        fabric.BackendSmolVM,
		PackOrImage:    packPath,
		Command:        slices.Clone(execSpec.Argv),
		Env:            envMap,
		Resources: fabric.ComputeResources{
			VCPUs:       r.cfg.CPUs,
			MemoryMiB:   r.cfg.MemMiB,
			DiskMiB:     r.cfg.DiskGiB * 1024,
			TimeoutSecs: int(timeout.Seconds()),
			NestedKVM:   true,
		},
	})
	dur := r.nowFn().Sub(start)
	res := RehearsalResult{
		RunURL:       r.resolveRunURL(in),
		Duration:     dur,
		DurationMS:   dur.Milliseconds(),
		WorkerID:     r.cfg.WorkerID,
		BaselineHash: baselineHash,
		CheckRunID:   in.CheckRunID,
		Repository:   in.Repository,
		PRNumber:     in.PRNumber,
		HeadSHA:      in.HeadSHA,
		ExitCode:     jobStatus.ExitCode,
		CacheLevers:  append(slices.Clone(levers), "compute_fabric"),
		DetailsText:  formatLogDetails(jobStatus.StdoutTail, jobStatus.StderrTail),
	}
	if execErr != nil || jobStatus.State != fabric.JobStateSucceeded || jobStatus.ExitCode != 0 {
		res.Conclusion = ConclusionFailure
		switch {
		case errors.Is(runCtx.Err(), context.DeadlineExceeded):
			res.Error = fmt.Sprintf("rehearsal timed out after %s (exit=%d)", timeout, jobStatus.ExitCode)
		case execErr != nil:
			res.Error = execErr.Error()
		case strings.TrimSpace(jobStatus.Error) != "":
			res.Error = strings.TrimSpace(jobStatus.Error)
		default:
			res.Error = fmt.Sprintf("rehearsal exited with status %d", jobStatus.ExitCode)
		}
		res.Summary = fmt.Sprintf("fabric rehearsal failed on %s: %s", r.cfg.WorkerID, res.Error)
	} else {
		res.Conclusion = ConclusionSuccess
		res.Summary = fmt.Sprintf("fabric rehearsal passed on %s (job %s, baseline %s=%s, %s).",
			r.cfg.WorkerID, jobStatus.JobID, in.Baseline, baselineHash, dur.Round(time.Millisecond))
	}
	if r.cfg.Reporter != nil {
		if repErr := r.reportCheckRun(ctx, res); repErr != nil {
			return res, fmt.Errorf("cirehearsal: report check run outcome: %w", repErr)
		}
	}
	return res, nil
}

func (r *Runner) executeHostCommand(ctx context.Context, start time.Time, in RehearsalInput, baselineHash string) (RehearsalResult, error) {
	timeout := DefaultTimeout
	if in.TimeoutSeconds > 0 {
		timeout = time.Duration(in.TimeoutSeconds) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Inherit host PATH/HOME/etc. while stripping every metal credential or
	// stand-in variable and forcing ENV=vm fail-closed.
	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		upper := strings.ToUpper(strings.TrimSpace(k))
		if upper == "ENV" || upper == "METAL_SOPS_IDENTITY" || upper == "SOPS_AGE_KEY_FILE" || upper == "HOMELAB_YUBIKEY_STAND_IN" || strings.Contains(upper, "METAL_SOPS") {
			continue
		}
		envMap[k] = v
	}
	envMap["ENV"] = TargetEnvVM
	envMap["CI_REHEARSAL"] = "1"
	envMap["CI_REPOSITORY"] = in.Repository
	envMap["CI_PR_NUMBER"] = strconv.Itoa(in.PRNumber)
	envMap["CI_HEAD_SHA"] = in.HeadSHA
	envMap["VMHOST_BASELINE"] = in.Baseline
	envMap["VMHOST_BASELINE_COMPAT_HASH"] = baselineHash
	if in.TargetOSLayerHash != "" {
		envMap["TARGET_OS_LAYER_HASH"] = in.TargetOSLayerHash
	}
	if in.WorkstreamID != "" {
		envMap["CI_WORKSTREAM_ID"] = in.WorkstreamID
	}
	if in.BaseRef != "" {
		envMap["CI_BASE_REF"] = in.BaseRef
	}
	if in.HeadRef != "" {
		envMap["CI_HEAD_REF"] = in.HeadRef
	}
	if len(in.ChangedFiles) > 0 {
		envMap["CI_CHANGED_FILES"] = strings.Join(in.ChangedFiles, "\n")
	}
	for _, k := range slices.Sorted(maps.Keys(in.ExtraEnv)) {
		if strings.EqualFold(k, "ENV") {
			continue
		}
		envMap[k] = in.ExtraEnv[k]
	}
	envMap["ENV"] = TargetEnvVM

	envSlice := make([]string, 0, len(envMap))
	for _, k := range slices.Sorted(maps.Keys(envMap)) {
		envSlice = append(envSlice, k+"="+envMap[k])
	}

	argv := slices.Clone(r.cfg.HostCommand)
	var (
		stdoutStr, stderrStr string
		exitCode             int
		execErr              error
	)
	if r.cfg.HostExec != nil {
		stdoutStr, stderrStr, exitCode, execErr = r.cfg.HostExec(runCtx, argv, envSlice)
	} else {
		var streamer *liveLogStreamer
		if r.cfg.LogSink != nil && strings.TrimSpace(in.TaskRunExternalID) != "" {
			streamer = newLiveLogStreamer(runCtx, in.TaskRunExternalID, r.cfg.LogSink)
			defer streamer.Close()
		}
		stdoutStr, stderrStr, exitCode, execErr = runHostExec(runCtx, argv, envSlice, streamer)
	}
	if execErr == nil && exitCode == ExitCodeCapacityUnavailable {
		if r.cfg.OnRefreshLabels != nil {
			r.cfg.OnRefreshLabels(context.WithoutCancel(ctx))
		}
		tail := tailOutput(stderrStr, stdoutStr)
		reason := fmt.Sprintf("host %s cannot fit rehearsal VM right now (exit %d)", r.cfg.WorkerID, exitCode)
		if tail != "" {
			reason = reason + ": " + tail
		}
		r.log.Warn("bouncing ci-rehearsal back to hatchet: host script reported capacity unavailable",
			slog.String("worker_id", r.cfg.WorkerID),
			slog.Int("exit_code", exitCode),
			slog.String("reason", reason))
		return RehearsalResult{}, capacityBounceErr(reason)
	}
	dur := r.nowFn().Sub(start)
	levers := []string{"from_baseline:" + in.Baseline, "host_rehearsal_runner"}

	res := RehearsalResult{
		RunURL:       r.resolveRunURL(in),
		Duration:     dur,
		DurationMS:   dur.Milliseconds(),
		WorkerID:     r.cfg.WorkerID,
		BaselineHash: baselineHash,
		CheckRunID:   in.CheckRunID,
		Repository:   in.Repository,
		PRNumber:     in.PRNumber,
		HeadSHA:      in.HeadSHA,
		ExitCode:     exitCode,
		CacheLevers:  levers,
		DetailsText:  formatLogDetails(stdoutStr, stderrStr),
	}
	if execErr != nil || exitCode != 0 {
		res.Conclusion = ConclusionFailure
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			res.Error = fmt.Sprintf("rehearsal timed out after %s (exit=%d)", timeout, exitCode)
			res.Summary = fmt.Sprintf("warm-vm rehearsal timed out on %s after %s (exit=%d)", r.cfg.WorkerID, timeout, exitCode)
		} else if execErr != nil {
			res.Error = execErr.Error()
			res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d): %s", r.cfg.WorkerID, exitCode, execErr.Error())
		} else {
			tail := tailOutput(stderrStr, stdoutStr)
			res.Error = fmt.Sprintf("rehearsal exited with status %d", exitCode)
			if tail != "" {
				res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d): %s", r.cfg.WorkerID, exitCode, tail)
			} else {
				res.Summary = fmt.Sprintf("warm-vm rehearsal failed on %s (exit=%d)", r.cfg.WorkerID, exitCode)
			}
		}
	} else {
		res.Conclusion = ConclusionSuccess
		res.Summary = fmt.Sprintf("warm-vm rehearsal passed on %s (baseline %s=%s, %s).",
			r.cfg.WorkerID, in.Baseline, baselineHash, dur.Round(time.Millisecond))
	}

	r.log.Info("completed ci-rehearsal host execution",
		slog.String("repo", in.Repository),
		slog.Int("pr_number", in.PRNumber),
		slog.String("head_sha", in.HeadSHA),
		slog.String("conclusion", res.Conclusion),
		slog.Int("exit_code", res.ExitCode),
		slog.String("baseline_hash", res.BaselineHash),
	)

	if r.cfg.Reporter != nil {
		if repErr := r.reportCheckRun(ctx, res); repErr != nil {
			return res, fmt.Errorf("cirehearsal: report check run outcome: %w", repErr)
		}
	}
	return res, nil
}

func runHostExec(ctx context.Context, argv, env []string, streamer io.Writer) (string, string, int, error) {
	if len(argv) == 0 {
		return "", "", -1, errors.New("cirehearsal: empty host command")
	}
	// #nosec G204 -- argv[0] is an operator-configured absolute path from worker.json validated by config.Hatchet.Normalize.
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = env
	// Run in its own process group and deliver SIGTERM on cancellation so the
	// host runner's EXIT/TERM trap can stop and purge any smolvm sandbox cleanly.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	cmd.WaitDelay = 30 * time.Second
	var stdoutBuf, stderrBuf bytes.Buffer
	if streamer != nil {
		cmd.Stdout = io.MultiWriter(&stdoutBuf, streamer)
		cmd.Stderr = io.MultiWriter(&stderrBuf, streamer)
	} else {
		cmd.Stdout = &stdoutBuf
		cmd.Stderr = &stderrBuf
	}
	err := cmd.Run()
	if err == nil {
		return stdoutBuf.String(), stderrBuf.String(), 0, nil
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return stdoutBuf.String(), stderrBuf.String(), exitErr.ExitCode(), nil
	}
	return stdoutBuf.String(), stderrBuf.String(), -1, err
}

const (
	liveLogFlushBytes    = 4096
	liveLogFlushInterval = 2 * time.Second
)

// liveLogStreamer batches stdout/stderr lines and forwards them best-effort to
// a LogSink (e.g. Hatchet EventsService.PutLog) so operators see live progress
// without spamming gRPC on every line or blocking command execution.
type liveLogStreamer struct {
	ctx    context.Context
	taskID string
	sink   func(ctx context.Context, taskRunExternalID, message string)

	mu        sync.Mutex
	buf       bytes.Buffer
	lastFlush time.Time
	closed    bool
}

func newLiveLogStreamer(ctx context.Context, taskID string, sink func(ctx context.Context, taskRunExternalID, message string)) *liveLogStreamer {
	return &liveLogStreamer{
		ctx:       ctx,
		taskID:    taskID,
		sink:      sink,
		lastFlush: time.Now(),
	}
}

func (s *liveLogStreamer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	var chunk string
	s.mu.Lock()
	if !s.closed {
		_, _ = s.buf.Write(p)
		if s.buf.Len() >= liveLogFlushBytes || (bytes.Contains(p, []byte{'\n'}) && time.Since(s.lastFlush) >= liveLogFlushInterval) {
			chunk = s.drainCompleteLinesLocked()
		}
	}
	s.mu.Unlock()
	if chunk != "" {
		s.sink(s.ctx, s.taskID, chunk)
	}
	return len(p), nil
}

func (s *liveLogStreamer) drainCompleteLinesLocked() string {
	b := s.buf.Bytes()
	idx := bytes.LastIndexByte(b, '\n')
	if idx < 0 {
		if len(b) < liveLogFlushBytes {
			return ""
		}
		out := strings.TrimRight(string(b), "\r\n")
		s.buf.Reset()
		s.lastFlush = time.Now()
		return out
	}
	out := strings.TrimRight(string(b[:idx+1]), "\r\n")
	s.buf.Next(idx + 1)
	s.lastFlush = time.Now()
	return out
}

func (s *liveLogStreamer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	rem := strings.TrimRight(s.buf.String(), "\r\n")
	s.buf.Reset()
	s.mu.Unlock()
	if rem != "" {
		s.sink(context.WithoutCancel(s.ctx), s.taskID, rem)
	}
}

func (r *Runner) finalizeFailure(ctx context.Context, start time.Time, in RehearsalInput, baselineHash string, levers []string, exitCode int, cause error) (RehearsalResult, error) {
	dur := r.nowFn().Sub(start)
	res := RehearsalResult{
		Conclusion:   ConclusionFailure,
		Summary:      fmt.Sprintf("warm-vm rehearsal failed on %s: %s", r.cfg.WorkerID, cause.Error()),
		RunURL:       r.resolveRunURL(in),
		Duration:     dur,
		DurationMS:   dur.Milliseconds(),
		WorkerID:     r.cfg.WorkerID,
		BaselineHash: baselineHash,
		CheckRunID:   in.CheckRunID,
		Repository:   in.Repository,
		PRNumber:     in.PRNumber,
		HeadSHA:      in.HeadSHA,
		ExitCode:     exitCode,
		CacheLevers:  levers,
		Error:        cause.Error(),
	}
	if r.cfg.Reporter != nil {
		_ = r.reportCheckRun(ctx, res)
	}
	return res, cause
}

// reportCheckRun reports the terminal rehearsal result using a bounded detached
// context so timeout/SIGTERM cancellation of the step ctx never prevents the
// GitHub Check Run from transitioning out of in_progress.
func (r *Runner) reportCheckRun(ctx context.Context, res RehearsalResult) error {
	if r.cfg.Reporter == nil {
		return nil
	}
	repCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	return r.cfg.Reporter.ReportCheckRun(repCtx, res)
}

func (r *Runner) resolveBaselineOSHash(name string, labels hatchet.WorkerLabels, hasLabels bool) string {
	if hasLabels {
		if h := labels.BaselineOSHash(name); h != "" {
			return h
		}
	}
	if r.cache.BaselinesDir != "" {
		for _, b := range hostinfo.DiscoverBaselines(r.cache.BaselinesDir) {
			if b.Name == name && strings.TrimSpace(b.OSLayerHash) != "" {
				return strings.TrimSpace(b.OSLayerHash)
			}
		}
	}
	return ""
}

func (r *Runner) resolveBaselineHash(name, wantHash string, labels hatchet.WorkerLabels, hasLabels bool) (string, error) {
	if hasLabels && len(labels.Baselines) > 0 {
		if have, ok := labels.Baselines[name]; ok && strings.TrimSpace(have) != "" {
			have = strings.TrimSpace(have)
			if wantHash != "" && have != wantHash {
				return "", fmt.Errorf("%w: baseline %q hash %q != %q", ErrBaselineMismatch, name, have, wantHash)
			}
			return have, nil
		}
	}
	if r.cache.BaselinesDir != "" {
		for _, b := range hostinfo.DiscoverBaselines(r.cache.BaselinesDir) {
			if b.Name == name {
				have := b.LabelValue()
				if wantHash != "" && have != wantHash {
					return "", fmt.Errorf("%w: baseline %q hash %q != %q", ErrBaselineMismatch, name, have, wantHash)
				}
				return have, nil
			}
		}
	}
	return "", fmt.Errorf("%w: warm baseline %q not found on worker %s", ErrBaselineMismatch, name, r.cfg.WorkerID)
}

func (r *Runner) buildSandboxPlan(in RehearsalInput, packPath, baselineHash, attemptToken string, egressNet *machine.Network) (machine.Spec, machine.Exec, []string) {
	jobID := in.WorkstreamID
	if jobID == "" {
		jobID = fmt.Sprintf("ci-%s-pr%d-%s", hatchet.NormalizeLabelSlug(in.Repository), in.PRNumber, shortSHA(in.HeadSHA))
	}
	machineName := sanitizeMachineName(jobID)

	var mounts []machine.Mount
	var levers []string
	envMap := map[string]string{
		"ENV":                         TargetEnvVM,
		"CI_REHEARSAL":                "1",
		"IS_SANDBOX":                  "1",
		"CI_REPOSITORY":               in.Repository,
		"CI_PR_NUMBER":                strconv.Itoa(in.PRNumber),
		"CI_HEAD_SHA":                 in.HeadSHA,
		"VMHOST_CACHE":                GuestVMHostCacheDir,
		"VMHOST_BASELINE":             in.Baseline,
		"VMHOST_BASELINE_COMPAT_HASH": baselineHash,
	}
	if in.BaseRef != "" {
		envMap["CI_BASE_REF"] = in.BaseRef
	}
	if in.HeadRef != "" {
		envMap["CI_HEAD_REF"] = in.HeadRef
	}
	if attemptToken != "" {
		envMap["ORTUS_ATTEMPT_TOKEN"] = attemptToken
	}

	// Lever 1: Warm baseline CoW (--from-baseline=ci-master + storage_compat_hash).
	if r.cache.BaselinesDir != "" {
		mounts = append(mounts, machine.Mount{
			Host:     r.cache.BaselinesDir,
			Guest:    GuestBaselinesDir,
			ReadOnly: true,
		})
		envMap["VMHOST_BASELINES_DIR"] = GuestBaselinesDir
	}
	levers = append(levers, "from_baseline:"+in.Baseline)

	// Lever 2: Golden seed-vm CoW disk cache ($VMHOST_CACHE/seed-golden).
	if r.cache.SeedGoldenDir != "" {
		mounts = append(mounts, machine.Mount{
			Host:  r.cache.SeedGoldenDir,
			Guest: GuestSeedGoldenDir,
		})
		envMap["VMHOST_SEED_GOLDEN_DIR"] = GuestSeedGoldenDir
		levers = append(levers, "seed_golden_cow")
	}

	// Lever 3: Sparse raw + cache=unsafe nested VM disks.
	if !r.cache.DisableSparseRawUnsafeCache {
		envMap["VMHOST_DISK_FORMAT"] = "raw"
		envMap["VMHOST_QEMU_CACHE"] = "unsafe"
		envMap["VMHOST_NESTED_SPARSE_RAW"] = "1"
		levers = append(levers, "sparse_raw_cache_unsafe")
	}

	// Lever 4: flock-serialized Nix binary cache ($VMHOST_CACHE/nix-binary-cache).
	if r.cache.NixBinaryCacheDir != "" {
		mounts = append(mounts, machine.Mount{
			Host:  r.cache.NixBinaryCacheDir,
			Guest: GuestNixBinaryCache,
		})
		envMap["VMHOST_NIX_BINARY_CACHE"] = GuestNixBinaryCache
		if !r.cache.DisableNixCacheFlock {
			envMap["VMHOST_NIX_CACHE_FLOCK"] = "1"
			levers = append(levers, "nix_binary_cache_flock")
		} else {
			levers = append(levers, "nix_binary_cache")
		}
	}

	// Lever 5: SANDBOX_REGISTRY_CACHE mirror/cache.
	if r.cache.RegistryCache != "" {
		if isLocalPath(r.cache.RegistryCache) {
			mounts = append(mounts, machine.Mount{
				Host:  filepath.Clean(r.cache.RegistryCache),
				Guest: GuestRegistryCacheDir,
			})
			envMap["SANDBOX_REGISTRY_CACHE"] = GuestRegistryCacheDir
			envMap["VMHOST_REGISTRY_CACHE"] = GuestRegistryCacheDir
		} else {
			envMap["SANDBOX_REGISTRY_CACHE"] = r.cache.RegistryCache
			envMap["VMHOST_REGISTRY_CACHE"] = r.cache.RegistryCache
		}
		levers = append(levers, "sandbox_registry_cache")
	}

	// Apply validated ExtraEnv while guaranteeing ENV=vm can never be overwritten.
	for _, k := range slices.Sorted(maps.Keys(in.ExtraEnv)) {
		if strings.EqualFold(k, "ENV") {
			continue
		}
		envMap[k] = in.ExtraEnv[k]
	}
	envMap["ENV"] = TargetEnvVM

	envSlice := make([]string, 0, len(envMap))
	for _, k := range slices.Sorted(maps.Keys(envMap)) {
		envSlice = append(envSlice, k+"="+envMap[k])
	}

	argv := slices.Clone(in.RehearsalCommand)
	if len(argv) == 0 {
		argv = []string{
			"scripts/vmhost/rehearse.sh",
			"--env=" + TargetEnvVM,
			"--from-baseline=" + in.Baseline,
			"--compat-hash=" + baselineHash,
			"--head-sha=" + in.HeadSHA,
		}
	}

	spec := machine.Spec{
		Name:    machineName,
		Pack:    packPath,
		User:    r.cfg.GuestUser,
		CPUs:    r.cfg.CPUs,
		MemMiB:  r.cfg.MemMiB,
		DiskGiB: r.cfg.DiskGiB,
		Nested:  true,
		Mounts:  mounts,
		Network: egressNet,
		Cgroup:  r.cfg.Cgroup,
		Labels: map[string]string{
			machine.LabelJob:    jobID,
			machine.LabelWorker: r.cfg.WorkerID,
			"ci.workflow":       WorkflowName,
			"ci.target_env":     TargetEnvVM,
			"ci.baseline":       in.Baseline,
		},
	}

	execSpec := machine.Exec{
		Argv:    argv,
		Env:     envSlice,
		Workdir: machine.GuestWorkspace,
	}
	return spec, execSpec, levers
}

func (r *Runner) resolveRunURL(in RehearsalInput) string {
	if u := strings.TrimSpace(in.RunURL); u != "" {
		return u
	}
	if base := strings.TrimRight(strings.TrimSpace(r.cfg.RunURLBase), "/"); base != "" && in.WorkstreamID != "" {
		return base + "/workflow-runs/" + url.PathEscape(in.WorkstreamID)
	}
	return ""
}

func defaultRepoNetwork(hosts []string) *machine.Network {
	return &machine.Network{
		Hosts: slices.Clone(hosts),
		Deny: []string{
			"10.0.0.0/8",
			"172.16.0.0/12",
			"192.168.0.0/16",
			"169.254.0.0/16",
			"100.64.0.0/10",
			"fc00::/7",
			"fe80::/10",
		},
	}
}

func validateCachePathsNoMetal(c CacheConfig) error {
	for _, pair := range []struct {
		name string
		val  string
	}{
		{"vmhost_cache", c.VMHostCacheDir},
		{"baselines_dir", c.BaselinesDir},
		{"seed_golden_dir", c.SeedGoldenDir},
		{"nix_binary_cache_dir", c.NixBinaryCacheDir},
		{"registry_cache", c.RegistryCache},
	} {
		lv := strings.ToLower(pair.val)
		if strings.Contains(lv, "metal-sops") || strings.Contains(lv, "metal_sops") {
			return fmt.Errorf("%w: cache config %s references forbidden metal credentials", ErrForbiddenMetalAccess, pair.name)
		}
	}
	return nil
}

func isLocalPath(v string) bool {
	if strings.HasPrefix(v, "http://") || strings.HasPrefix(v, "https://") {
		return false
	}
	return strings.HasPrefix(v, "/")
}

func sanitizeMachineName(raw string) string {
	var b strings.Builder
	for i := range len(raw) {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
		if b.Len() >= 48 {
			break
		}
	}
	out := strings.Trim(strings.ToLower(b.String()), "-")
	if out == "" {
		return "ci-rehearsal"
	}
	return out
}

func shortSHA(sha string) string {
	if len(sha) <= 12 {
		return sha
	}
	return sha[:12]
}

const maxDetailsLogBytes = 16 * 1024

func tailString(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxBytes {
		return s
	}
	return "...(truncated)\n" + s[len(s)-maxBytes:]
}

func formatLogDetails(stdout, stderr string) string {
	var b strings.Builder
	if out := tailString(stdout, maxDetailsLogBytes); out != "" {
		b.WriteString("### stdout (tail)\n```text\n")
		b.WriteString(out)
		b.WriteString("\n```")
	}
	if errOut := tailString(stderr, maxDetailsLogBytes); errOut != "" {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString("### stderr (tail)\n```text\n")
		b.WriteString(errOut)
		b.WriteString("\n```")
	}
	return b.String()
}

func tailOutput(stderr, stdout string) string {
	errText := strings.TrimSpace(stderr)
	outText := strings.TrimSpace(stdout)
	// When an EXIT trap logs only sandbox cleanup to stderr, prefer stdout if present.
	if errText == "" || (outText != "" && strings.Contains(errText, "purging sandbox in ") && !strings.Contains(errText, "\n")) {
		if outText != "" {
			if len(outText) > 240 {
				return outText[len(outText)-240:]
			}
			return outText
		}
	}
	text := errText
	if text == "" {
		text = outText
	}
	if len(text) > 240 {
		return text[len(text)-240:]
	}
	return text
}

func capacityBounceErr(reason string) error {
	return &deliverable.RetryAfterError{
		After: DefaultCapacityRetryAfter,
		Err:   fmt.Errorf("%w: %s", hatchet.ErrCapacityUnavailable, reason),
	}
}

func isTransientMatchRefusal(res hatchet.MatchResult) bool {
	if len(res.Refusals) == 0 {
		return false
	}
	for _, r := range res.Refusals {
		if r.Kind != hatchet.RefusalPressure && r.Kind != hatchet.RefusalResource {
			return false
		}
	}
	return true
}

func (r *Runner) checkImmediateCapacity(ctx context.Context, labels hatchet.WorkerLabels, hasLabels bool) error {
	if hasLabels {
		if !labels.PressureGateOpen {
			reason := labels.DeferralReason
			if reason == "" {
				reason = "pressure_gate_closed"
			}
			return capacityBounceErr(fmt.Sprintf("worker %s pressure gate closed (%s)", r.cfg.WorkerID, reason))
		}
		if r.cfg.MinCPU > 0 && labels.CPU < r.cfg.MinCPU {
			return capacityBounceErr(fmt.Sprintf("worker %s insufficient free cpu: have=%d need=%d", r.cfg.WorkerID, labels.CPU, r.cfg.MinCPU))
		}
		if r.cfg.MinMemGiB > 0 && labels.MemGiB < r.cfg.MinMemGiB {
			return capacityBounceErr(fmt.Sprintf("worker %s insufficient free mem_gib: have=%d need=%d", r.cfg.WorkerID, labels.MemGiB, r.cfg.MinMemGiB))
		}
		if r.cfg.MinDiskGiB > 0 && labels.DiskGiB < r.cfg.MinDiskGiB {
			return capacityBounceErr(fmt.Sprintf("worker %s insufficient free disk_gib: have=%d need=%d", r.cfg.WorkerID, labels.DiskGiB, r.cfg.MinDiskGiB))
		}
	}
	if r.cfg.CapacityCheck != nil {
		if err := r.cfg.CapacityCheck(ctx); err != nil {
			return capacityBounceErr(fmt.Sprintf("worker %s capacity probe failed: %v", r.cfg.WorkerID, err))
		}
	}
	return nil
}
