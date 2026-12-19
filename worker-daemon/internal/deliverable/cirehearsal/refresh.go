package cirehearsal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchet"
	v1 "github.com/ortusnova/agentic-orchestration/worker-daemon/internal/hatchetprotocol/engine/v1"
)

const (
	// RefreshWorkflowName is the first-class Hatchet workflow name for
	// worker-coordinated warm baseline refreshes.
	RefreshWorkflowName = "warm-baseline-refresh"

	// StepRefreshBaseline is the single Hatchet task readable ID for
	// warm-baseline-refresh.
	StepRefreshBaseline = "refresh_baseline"

	// RefreshDefaultTimeout bounds one warm baseline refresh execution.
	RefreshDefaultTimeout = 90 * time.Minute

	// RefreshDefaultMinMemGiB ensures a worker has sufficient free RAM headroom
	// before booting a heavy nested-VM baseline rebuild so two 28 GiB VMs never
	// co-schedule on the same worker host.
	RefreshDefaultMinMemGiB = 28

	// RefreshModeBuild builds the warm baseline locally (and publishes to S3).
	RefreshModeBuild = "build"
	// RefreshModePull pulls a compat-matched warm baseline from S3 without a cold build.
	RefreshModePull = "pull"
)

// RefreshActionName returns the Hatchet action ID for a warm-baseline-refresh
// step, e.g. "warm-baseline-refresh:refresh_baseline".
func RefreshActionName(step string) string { return hatchet.Action(RefreshWorkflowName, step) }

// RefreshInput is the Hatchet step payload for warm-baseline-refresh:refresh_baseline.
type RefreshInput struct {
	DeployEnv         string `json:"deploy_env"`
	WorkerID          string `json:"worker_id,omitempty"`
	TargetOSLayerHash string `json:"target_os_layer_hash"`
	Baseline          string `json:"baseline,omitempty"`
	Mode              string `json:"mode,omitempty"`
	Force             bool   `json:"force,omitempty"`
	TimeoutSeconds    int    `json:"timeout_seconds,omitempty"`
	TaskRunExternalID string `json:"task_run_external_id,omitempty"`
}

// Validate normalizes and validates a RefreshInput.
func (in *RefreshInput) Validate(defaultBaseline string) error {
	if in == nil {
		return fmt.Errorf("%w: refresh input is nil", ErrInvalidInput)
	}
	in.DeployEnv = strings.TrimSpace(in.DeployEnv)
	if in.DeployEnv == "" {
		return fmt.Errorf("%w: deploy_env is required", ErrInvalidInput)
	}
	in.WorkerID = strings.TrimSpace(in.WorkerID)
	in.TargetOSLayerHash = strings.TrimSpace(in.TargetOSLayerHash)
	if in.TargetOSLayerHash == "" {
		return fmt.Errorf("%w: target_os_layer_hash is required", ErrInvalidInput)
	}
	in.Baseline = strings.TrimSpace(in.Baseline)
	if in.Baseline == "" {
		if strings.TrimSpace(defaultBaseline) != "" {
			in.Baseline = strings.TrimSpace(defaultBaseline)
		} else {
			in.Baseline = DefaultBaseline
		}
	}
	if hatchet.BaselineLabelKey(in.Baseline) == "" {
		return fmt.Errorf("%w: invalid baseline %q", ErrInvalidInput, in.Baseline)
	}
	in.Mode = strings.ToLower(strings.TrimSpace(in.Mode))
	switch in.Mode {
	case "", RefreshModeBuild, RefreshModePull:
	default:
		return fmt.Errorf("%w: invalid refresh mode %q (expected %q, %q, or empty)", ErrInvalidInput, in.Mode, RefreshModeBuild, RefreshModePull)
	}
	return nil
}

// RefreshResult is the structured outcome returned by warm-baseline-refresh.
type RefreshResult struct {
	Success           bool   `json:"success"`
	WorkerID          string `json:"worker_id"`
	Baseline          string `json:"baseline"`
	TargetOSLayerHash string `json:"target_os_layer_hash"`
	OSLayerHash       string `json:"os_layer_hash,omitempty"`
	StorageCompatHash string `json:"storage_compat_hash,omitempty"`
	Mode              string `json:"mode,omitempty"`
	DurationMS        int64  `json:"duration_ms"`
	Summary           string `json:"summary"`
	DetailsText       string `json:"details_text,omitempty"`
	Error             string `json:"error,omitempty"`
}

// RefreshRunnerConfig configures a deployment-agnostic warm-baseline-refresh
// runner executing inside a real worker-daemon Hatchet slot.
type RefreshRunnerConfig struct {
	WorkerID     string
	DeployEnv    string
	BaselineName string
	// Command is the deployment-configured absolute argv (from
	// hatchet.baseline_refresh_command in worker.json).
	Command []string
	// Labels returns this worker's live capability, headroom, and baseline labels.
	Labels func() hatchet.WorkerLabels
	// SetBaselineState flips baseline_<slug>_state immediately via UpsertWorkerLabels.
	SetBaselineState func(ctx context.Context, name, state string) error
	// RefreshAndUpsert re-reads disk baseline.json and pushes updated labels via UpsertWorkerLabels.
	RefreshAndUpsert func(ctx context.Context) (hatchet.WorkerLabels, error)
	// MinMemGiB enforces host RAM headroom before starting a heavy VM refresh
	// (defaults to RefreshDefaultMinMemGiB when zero; set < 0 to disable in tests).
	MinMemGiB int
	// MinDiskGiB optionally enforces minimum free disk headroom.
	MinDiskGiB int
	// CapacityCheck optionally runs an extra host capacity probe before refresh.
	CapacityCheck func(ctx context.Context) error
	// Exec optionally overrides host command execution for unit tests.
	Exec func(ctx context.Context, argv, env []string) (stdout, stderr string, exitCode int, err error)
	// LogSink optionally streams live stdout/stderr chunks to Hatchet PutLog.
	LogSink func(ctx context.Context, taskRunExternalID, message string)
	// Now optionally overrides the clock for tests.
	Now    func() time.Time
	Logger *slog.Logger
}

// RefreshRunner executes warm-baseline-refresh steps inside a real worker slot,
// keeping agentic-orchestration 100% deployment-agnostic by delegating the
// actual baseline build/pull to the operator-configured Command.
type RefreshRunner struct {
	cfg   RefreshRunnerConfig
	nowFn func() time.Time
	log   *slog.Logger

	mu     sync.Mutex
	active map[string]bool
}

// NewRefreshRunner validates cfg and constructs a RefreshRunner.
func NewRefreshRunner(cfg RefreshRunnerConfig) (*RefreshRunner, error) {
	if strings.TrimSpace(cfg.WorkerID) == "" {
		return nil, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.DeployEnv) == "" {
		return nil, fmt.Errorf("%w: deploy_env is required", ErrInvalidInput)
	}
	if len(cfg.Command) == 0 || !filepath.IsAbs(strings.TrimSpace(cfg.Command[0])) {
		return nil, fmt.Errorf("%w: baseline_refresh_command[0] must be an absolute path", ErrInvalidInput)
	}
	if strings.TrimSpace(cfg.BaselineName) == "" {
		cfg.BaselineName = DefaultBaseline
	}
	if cfg.MinMemGiB == 0 {
		cfg.MinMemGiB = RefreshDefaultMinMemGiB
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &RefreshRunner{
		cfg:    cfg,
		nowFn:  nowFn,
		log:    log,
		active: map[string]bool{},
	}, nil
}

// Execute runs warm-baseline-refresh inside a real worker slot:
//  1. Validates deploy_env and optional worker_id target.
//  2. Verifies host RAM headroom and pressure gate so two heavy VMs never co-schedule.
//  3. Immediately flips baseline_<slug>_state="warming" via UpsertWorkerLabels.
//  4. Executes the deployment-configured BaselineRefreshCommand with sanitized ENV=vm env.
//  5. Always clears the "warming" override and re-publishes disk-discovered labels on exit.
func (r *RefreshRunner) Execute(ctx context.Context, in RefreshInput) (RefreshResult, error) {
	start := r.nowFn()
	if err := in.Validate(r.cfg.BaselineName); err != nil {
		return RefreshResult{}, fmt.Errorf("%w: %w", hatchet.ErrNonRetryable, err)
	}
	if in.DeployEnv != r.cfg.DeployEnv {
		return RefreshResult{}, fmt.Errorf("%w: deploy_env mismatch (worker=%q step=%q)", hatchet.ErrStepRefused, r.cfg.DeployEnv, in.DeployEnv)
	}
	if in.WorkerID != "" && in.WorkerID != r.cfg.WorkerID {
		return RefreshResult{}, capacityBounceErr(fmt.Sprintf("warm-baseline-refresh targeted worker %q, not %q", in.WorkerID, r.cfg.WorkerID))
	}

	if r.cfg.Labels != nil {
		labels := r.cfg.Labels()
		if !labels.Nested || labels.Backend != hatchet.BackendSmolvm {
			return RefreshResult{}, fmt.Errorf("%w: worker %s is not a nested smolvm worker", hatchet.ErrStepRefused, r.cfg.WorkerID)
		}
		if !labels.PressureGateOpen {
			reason := labels.DeferralReason
			if reason == "" {
				reason = "pressure_gate_closed"
			}
			return RefreshResult{}, capacityBounceErr(fmt.Sprintf("worker %s pressure gate closed (%s)", r.cfg.WorkerID, reason))
		}
		// Pull-only refreshes stream an archive to disk without booting a 28 GiB VM,
		// so only enforce the heavy VM RAM floor for build/default refreshes.
		if in.Mode != RefreshModePull && r.cfg.MinMemGiB > 0 && labels.MemGiB < r.cfg.MinMemGiB {
			return RefreshResult{}, capacityBounceErr(fmt.Sprintf("worker %s lacks RAM headroom for warm-baseline-refresh: have=%dGiB need=%dGiB",
				r.cfg.WorkerID, labels.MemGiB, r.cfg.MinMemGiB))
		}
		if r.cfg.MinDiskGiB > 0 && labels.DiskGiB < r.cfg.MinDiskGiB {
			return RefreshResult{}, capacityBounceErr(fmt.Sprintf("worker %s lacks disk headroom for warm-baseline-refresh: have=%dGiB need=%dGiB",
				r.cfg.WorkerID, labels.DiskGiB, r.cfg.MinDiskGiB))
		}
	}
	if r.cfg.CapacityCheck != nil {
		if err := r.cfg.CapacityCheck(ctx); err != nil {
			return RefreshResult{}, capacityBounceErr(fmt.Sprintf("worker %s capacity probe failed: %v", r.cfg.WorkerID, err))
		}
	}

	// Per-baseline in-process single-flight guard: on multi-slot workers (e.g.
	// slots=2), a second concurrent warm-baseline-refresh for the same baseline
	// bounces immediately with retryable ErrCapacityUnavailable WITHOUT touching
	// or clearing the active slot's "warming" label.
	r.mu.Lock()
	if r.active[in.Baseline] {
		r.mu.Unlock()
		return RefreshResult{}, capacityBounceErr(fmt.Sprintf("worker %s already running warm-baseline-refresh for %q", r.cfg.WorkerID, in.Baseline))
	}
	r.active[in.Baseline] = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.active, in.Baseline)
		r.mu.Unlock()
	}()

	// Immediately flip baseline_<slug>_state="warming" via UpsertWorkerLabels so
	// Hatchet stops routing PR ci-rehearsal jobs onto this worker during refresh.
	if r.cfg.SetBaselineState != nil {
		if err := r.cfg.SetBaselineState(ctx, in.Baseline, hatchet.BaselineStateWarming); err != nil {
			r.log.Warn("failed to upsert warming baseline state before refresh",
				slog.String("worker_id", r.cfg.WorkerID),
				slog.String("baseline", in.Baseline),
				slog.String("error", err.Error()))
		}
		defer func() {
			bgCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			_ = r.cfg.SetBaselineState(bgCtx, in.Baseline, "")
			if r.cfg.RefreshAndUpsert != nil {
				_, _ = r.cfg.RefreshAndUpsert(bgCtx)
			}
		}()
	}

	timeout := RefreshDefaultTimeout
	if in.TimeoutSeconds > 0 {
		timeout = time.Duration(in.TimeoutSeconds) * time.Second
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	envSlice := buildSanitizedRefreshEnv(r.cfg.WorkerID, in)
	argv := slices.Clone(r.cfg.Command)

	var (
		stdoutStr, stderrStr string
		exitCode             int
		execErr              error
	)
	if r.cfg.Exec != nil {
		stdoutStr, stderrStr, exitCode, execErr = r.cfg.Exec(runCtx, argv, envSlice)
	} else {
		var streamer *liveLogStreamer
		if r.cfg.LogSink != nil && strings.TrimSpace(in.TaskRunExternalID) != "" {
			streamer = newLiveLogStreamer(runCtx, in.TaskRunExternalID, r.cfg.LogSink)
			defer streamer.Close()
		}
		stdoutStr, stderrStr, exitCode, execErr = runHostExec(runCtx, argv, envSlice, streamer)
	}

	if execErr == nil && exitCode == ExitCodeCapacityUnavailable {
		tail := tailOutput(stderrStr, stdoutStr)
		reason := fmt.Sprintf("worker %s lacks immediate capacity for baseline refresh (exit %d)", r.cfg.WorkerID, exitCode)
		if tail != "" {
			reason = reason + ": " + tail
		}
		return RefreshResult{}, capacityBounceErr(reason)
	}

	dur := r.nowFn().Sub(start)
	res := RefreshResult{
		WorkerID:          r.cfg.WorkerID,
		Baseline:          in.Baseline,
		TargetOSLayerHash: in.TargetOSLayerHash,
		Mode:              in.Mode,
		DurationMS:        dur.Milliseconds(),
		DetailsText:       formatLogDetails(stdoutStr, stderrStr),
	}

	if execErr != nil || exitCode != 0 {
		res.Success = false
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			res.Error = fmt.Sprintf("warm-baseline-refresh timed out after %s (exit=%d)", timeout, exitCode)
		} else if execErr != nil {
			res.Error = execErr.Error()
		} else {
			tail := tailOutput(stderrStr, stdoutStr)
			if tail != "" {
				res.Error = fmt.Sprintf("baseline refresh exited with status %d: %s", exitCode, tail)
			} else {
				res.Error = fmt.Sprintf("baseline refresh exited with status %d", exitCode)
			}
		}
		res.Summary = fmt.Sprintf("warm-baseline-refresh failed on %s: %s", r.cfg.WorkerID, res.Error)
		return res, fmt.Errorf("%w: %s", hatchet.ErrNonRetryable, res.Error)
	}

	if r.cfg.RefreshAndUpsert != nil {
		bgCtx, bgCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		if r.cfg.SetBaselineState != nil {
			_ = r.cfg.SetBaselineState(bgCtx, in.Baseline, "")
		}
		updated, uerr := r.cfg.RefreshAndUpsert(bgCtx)
		bgCancel()
		if uerr == nil {
			res.OSLayerHash = updated.BaselineOSHash(in.Baseline)
			res.StorageCompatHash = updated.BaselineCompatHash(in.Baseline)
		}
		if res.OSLayerHash == "" {
			res.Success = false
			res.Error = fmt.Sprintf("baseline %q still missing os_layer_hash after refresh command exited 0", in.Baseline)
			res.Summary = fmt.Sprintf("warm-baseline-refresh failed on %s: %s", r.cfg.WorkerID, res.Error)
			return res, fmt.Errorf("%w: %s", hatchet.ErrNonRetryable, res.Error)
		}
	}

	res.Success = true
	res.Summary = fmt.Sprintf("refreshed baseline %s on %s (os=%s compat=%s, %s)",
		in.Baseline, r.cfg.WorkerID, res.OSLayerHash, res.StorageCompatHash, dur.Round(time.Millisecond))
	r.log.Info("completed warm-baseline-refresh",
		slog.String("worker_id", r.cfg.WorkerID),
		slog.String("baseline", in.Baseline),
		slog.String("os_layer_hash", res.OSLayerHash),
		slog.String("storage_compat_hash", res.StorageCompatHash),
		slog.Int64("duration_ms", res.DurationMS))
	return res, nil
}

func buildSanitizedRefreshEnv(workerID string, in RefreshInput) []string {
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
	envMap["VMHOST_BASELINE"] = in.Baseline
	envMap["TARGET_OS_LAYER_HASH"] = in.TargetOSLayerHash
	envMap["CI_WORKER_ID"] = workerID
	if in.Mode != "" {
		envMap["BASELINE_REFRESH_MODE"] = in.Mode
	}
	if in.Force {
		envMap["BASELINE_REFRESH_FORCE"] = "1"
	} else {
		envMap["BASELINE_REFRESH_FORCE"] = "0"
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+envMap[k])
	}
	return out
}

// RefreshSteps returns the Hatchet step handlers for workflow "warm-baseline-refresh".
func RefreshSteps(runner *RefreshRunner) ([]hatchet.Step, error) {
	if runner == nil {
		return nil, errors.New("cirehearsal: refresh runner is required")
	}
	return []hatchet.Step{
		{
			Name:        RefreshActionName(StepRefreshBaseline),
			Deliverable: RefreshWorkflowName,
			Step:        StepRefreshBaseline,
			Run: func(ctx context.Context, in hatchet.StepInput) (any, error) {
				req, err := decodeRefreshInput(in, runner.cfg.DeployEnv, runner.cfg.BaselineName)
				if err != nil {
					return nil, err
				}
				return runner.Execute(ctx, req)
			},
		},
	}, nil
}

// RefreshWorkflowDefinition constructs the Hatchet v1 workflow declaration for
// "warm-baseline-refresh" with server-side single-flight concurrency per
// (deploy_env, worker_id, target_os_layer_hash) so HA ao-control replicas and
// manual triggers never stack duplicate refreshes on the same worker.
func RefreshWorkflowDefinition(deployEnv string) (*v1.CreateWorkflowVersionRequest, error) {
	env := strings.TrimSpace(deployEnv)
	if env == "" {
		return nil, fmt.Errorf("%w: deploy_env is required for refresh workflow definition", ErrInvalidInput)
	}
	req := hatchet.StepRequirements{
		DeployEnv: env,
		Nested:    true,
		Backend:   hatchet.BackendSmolvm,
	}
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	// Remove pressure_gate_open=true hard requirement? Keep it so Hatchet does
	// not schedule heavy 28 GiB baseline rebuilds onto a critically stalled host.
	maxRuns := int32(1)
	cancelNewest := v1.ConcurrencyLimitStrategy_CANCEL_NEWEST
	concKey := fmt.Sprintf("'%s:' + input.worker_id + ':' + input.target_os_layer_hash", env)
	scheduleTimeout := DefaultScheduleTimeout
	backoffFactor := DefaultBackoffFactor
	backoffMaxSeconds := DefaultBackoffMaxSeconds

	return &v1.CreateWorkflowVersionRequest{
		Name:          RefreshWorkflowName,
		Description:   "Slot-bounded worker-coordinated warm nested-VM baseline refresh with server-side single-flight deduplication.",
		EventTriggers: []string{"ci.baseline.refresh.requested"},
		ConcurrencyArr: []*v1.Concurrency{
			{
				Expression:    concKey,
				MaxRuns:       &maxRuns,
				LimitStrategy: &cancelNewest,
			},
		},
		Tasks: []*v1.CreateTaskOpts{
			{
				ReadableId:        StepRefreshBaseline,
				Action:            RefreshActionName(StepRefreshBaseline),
				Timeout:           "90m",
				ScheduleTimeout:   &scheduleTimeout,
				Retries:           2,
				BackoffFactor:     &backoffFactor,
				BackoffMaxSeconds: &backoffMaxSeconds,
				WorkerLabels:      req.DesiredWorkerLabels(),
			},
		},
	}, nil
}

// RegisterRefreshWorkflow publishes warm-baseline-refresh via v1.AdminService.PutWorkflow.
func RegisterRefreshWorkflow(ctx context.Context, svc *hatchet.Services, deployEnv string) (*v1.CreateWorkflowVersionResponse, error) {
	if svc == nil {
		return nil, errors.New("cirehearsal: hatchet services is required")
	}
	def, err := RefreshWorkflowDefinition(deployEnv)
	if err != nil {
		return nil, err
	}
	admin, err := svc.AdminService()
	if err != nil {
		return nil, err
	}
	return admin.PutWorkflow(ctx, def)
}

func decodeRefreshInput(in hatchet.StepInput, defaultDeployEnv, defaultBaseline string) (RefreshInput, error) {
	var req RefreshInput
	source := in.Payload
	if nested, ok := in.Payload["input"].(map[string]any); ok && len(nested) > 0 {
		source = nested
	}
	if len(source) > 0 {
		raw, err := json.Marshal(source)
		if err != nil {
			return RefreshInput{}, fmt.Errorf("cirehearsal: marshal refresh payload: %w", err)
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return RefreshInput{}, fmt.Errorf("cirehearsal: decode refresh payload: %w", err)
		}
	}
	if req.DeployEnv == "" {
		req.DeployEnv = in.Requirements.DeployEnv
	}
	if req.DeployEnv == "" {
		req.DeployEnv = defaultDeployEnv
	}
	if req.Baseline == "" {
		req.Baseline = defaultBaseline
	}
	if req.TaskRunExternalID == "" {
		req.TaskRunExternalID = in.TaskRunExternalID
	}
	return req, nil
}
