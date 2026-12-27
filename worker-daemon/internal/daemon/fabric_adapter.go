package daemon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/fabric"
)

const (
	// DefaultInProcessMaxLogBytes bounds per-stream (stdout/stderr) tail capture
	// when ComputeResources.MaxLogBytes is unset.
	DefaultInProcessMaxLogBytes int64 = 64 << 10 // 64 KiB
	// DefaultInProcessCleanupTimeout bounds sandbox Stop and Destroy calls.
	DefaultInProcessCleanupTimeout = 15 * time.Second
	// DefaultMaxRetainedTerminalJobs caps how many completed jobs (and their
	// idempotency-key mappings) are retained in memory before oldest terminal
	// entries are evicted.
	DefaultMaxRetainedTerminalJobs = 256
)

// ErrInProcessJobNotFound is returned when GetJobStatus or CancelJob references
// an unknown job ID.
var ErrInProcessJobNotFound = errors.New("daemon: fabric job not found")

// ErrInProcessClientClosed is returned when SubmitJob is called after Close.
var ErrInProcessClientClosed = errors.New("daemon: fabric job client is closed")

// InProcessJobClientConfig configures an InProcessJobClient backed by a local
// fabric.RuntimeRegistry.
type InProcessJobClientConfig struct {
	Registry       *fabric.RuntimeRegistry
	WorkerID       string
	DefaultMaxLogs int64
	CleanupTimeout time.Duration
	// MaxRetainedTerminalJobs bounds how many terminal jobs remain in memory
	// before oldest terminal jobs (and their idempotency entries) are evicted.
	// Zero defaults to DefaultMaxRetainedTerminalJobs.
	MaxRetainedTerminalJobs int
	// BaseContext optionally binds all submitted jobs to a parent daemon/client
	// lifecycle shutdown context. When nil, a cancellable background lifecycle
	// context owned by Close is used.
	BaseContext context.Context
	Now         func() time.Time
}

// InProcessJobClient implements fabric.JobClient in-process by resolving a
// fabric.SandboxRuntime from RuntimeRegistry, provisioning a SandboxHandle,
// executing the command with bounded stdout/stderr tail capture, and reliably
// stopping and destroying the sandbox on every exit path.
type InProcessJobClient struct {
	registry            *fabric.RuntimeRegistry
	workerID            string
	defaultMaxLogs      int64
	cleanupTimeout      time.Duration
	maxRetainedTerminal int
	now                 func() time.Time

	lifeCtx       context.Context
	lifeCancel    context.CancelFunc
	stopLifeWatch func() bool
	wg            sync.WaitGroup

	seq atomic.Uint64

	mu            sync.Mutex
	closed        bool
	jobs          map[string]*inProcessJob
	idem          map[string]string
	terminalOrder []string
}

var _ fabric.JobClient = (*InProcessJobClient)(nil)

type inProcessJob struct {
	id               string
	idemKey          string
	createdAt        time.Time
	status           fabric.JobStatus
	stdout           *boundedTailBuffer
	stderr           *boundedTailBuffer
	cancel           context.CancelFunc
	canceled         bool
	cancelReason     string
	terminalRecorded bool
	done             chan struct{}
}

// NewInProcessJobClient validates cfg fail-closed and constructs an
// InProcessJobClient.
func NewInProcessJobClient(cfg InProcessJobClientConfig) (*InProcessJobClient, error) {
	baseCtx := cfg.BaseContext
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return NewInProcessJobClientWithContext(baseCtx, cfg)
}

// NewInProcessJobClientWithContext validates cfg fail-closed and constructs an
// InProcessJobClient bound to baseCtx.
func NewInProcessJobClientWithContext(baseCtx context.Context, cfg InProcessJobClientConfig) (*InProcessJobClient, error) {
	if cfg.Registry == nil {
		return nil, errors.New("daemon: fabric runtime registry is required")
	}
	if cfg.DefaultMaxLogs < 0 {
		return nil, errors.New("daemon: default max logs must be non-negative")
	}
	if cfg.CleanupTimeout < 0 {
		return nil, errors.New("daemon: cleanup timeout must be non-negative")
	}
	if cfg.MaxRetainedTerminalJobs < 0 {
		return nil, errors.New("daemon: max retained terminal jobs must be non-negative")
	}

	maxLogs := cfg.DefaultMaxLogs
	if maxLogs == 0 {
		maxLogs = DefaultInProcessMaxLogBytes
	}
	cleanupTimeout := cfg.CleanupTimeout
	if cleanupTimeout == 0 {
		cleanupTimeout = DefaultInProcessCleanupTimeout
	}
	maxRetained := cfg.MaxRetainedTerminalJobs
	if maxRetained == 0 {
		maxRetained = DefaultMaxRetainedTerminalJobs
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	workerID := strings.TrimSpace(cfg.WorkerID)
	if workerID == "" {
		workerID = "in-process"
	}

	lifeCtx, lifeCancel := context.WithCancel(baseCtx)

	client := &InProcessJobClient{
		registry:            cfg.Registry,
		workerID:            workerID,
		defaultMaxLogs:      maxLogs,
		cleanupTimeout:      cleanupTimeout,
		maxRetainedTerminal: maxRetained,
		now:                 nowFn,
		lifeCtx:             lifeCtx,
		lifeCancel:          lifeCancel,
		jobs:                make(map[string]*inProcessJob),
		idem:                make(map[string]string),
	}
	client.stopLifeWatch = context.AfterFunc(lifeCtx, client.cancelAllActive)
	return client, nil
}

func (c *InProcessJobClient) cancelAllActive() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, job := range c.jobs {
		if !job.status.State.IsTerminal() && job.cancel != nil {
			job.cancel()
		}
	}
}

// SubmitJob validates spec fail-closed, resolves a matching SandboxRuntime from
// the registry, registers the job, and launches isolated execution asynchronously.
func (c *InProcessJobClient) SubmitJob(ctx context.Context, spec fabric.ComputeJobSpec) (fabric.JobReceipt, error) {
	if c == nil {
		return fabric.JobReceipt{}, errors.New("daemon: nil InProcessJobClient")
	}
	if err := spec.Validate(); err != nil {
		return fabric.JobReceipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return fabric.JobReceipt{}, err
	}

	rt, err := c.registry.Resolve(spec.Backend, spec.Resources.NestedKVM)
	if err != nil {
		return fabric.JobReceipt{}, err
	}

	idemKey := strings.TrimSpace(spec.IdempotencyKey)
	c.mu.Lock()
	if c.closed || c.lifeCtx.Err() != nil {
		c.mu.Unlock()
		return fabric.JobReceipt{}, ErrInProcessClientClosed
	}
	if idemKey != "" {
		if existingID, ok := c.idem[idemKey]; ok {
			if existing, exists := c.jobs[existingID]; exists {
				receipt := fabric.JobReceipt{
					JobID:     existing.id,
					State:     existing.status.State,
					WorkerID:  existing.status.WorkerID,
					Backend:   existing.status.Backend,
					CreatedAt: existing.createdAt,
				}
				c.mu.Unlock()
				return receipt, nil
			}
		}
	}
	c.mu.Unlock()

	createdAt := c.now().UTC()
	jobID := fmt.Sprintf("job-%d-%06d", createdAt.UnixNano(), c.seq.Add(1))

	maxLogs := c.defaultMaxLogs
	if spec.Resources.MaxLogBytes > 0 {
		maxLogs = spec.Resources.MaxLogBytes
	}

	baseRunCtx := context.WithoutCancel(ctx)
	var runCtx context.Context
	var cancelRun context.CancelFunc
	if spec.Resources.TimeoutSecs > 0 {
		runCtx, cancelRun = context.WithTimeout(baseRunCtx, time.Duration(spec.Resources.TimeoutSecs)*time.Second)
	} else {
		runCtx, cancelRun = context.WithCancel(baseRunCtx)
	}

	// Defensively clone spec inputs before handing to the background goroutine.
	specCopy := spec
	specCopy.Command = slices.Clone(spec.Command)
	specCopy.Env = maps.Clone(spec.Env)
	specCopy.Labels = maps.Clone(spec.Labels)

	backendName := string(rt.Kind())
	job := &inProcessJob{
		id:        jobID,
		idemKey:   idemKey,
		createdAt: createdAt,
		status: fabric.JobStatus{
			JobID:    jobID,
			State:    fabric.JobStateQueued,
			WorkerID: c.workerID,
			Backend:  backendName,
		},
		stdout: newBoundedTailBuffer(maxLogs),
		stderr: newBoundedTailBuffer(maxLogs),
		cancel: cancelRun,
		done:   make(chan struct{}),
	}

	c.mu.Lock()
	if c.closed || c.lifeCtx.Err() != nil {
		c.mu.Unlock()
		cancelRun()
		return fabric.JobReceipt{}, ErrInProcessClientClosed
	}
	if idemKey != "" {
		if existingID, ok := c.idem[idemKey]; ok {
			if existing, exists := c.jobs[existingID]; exists {
				receipt := fabric.JobReceipt{
					JobID:     existing.id,
					State:     existing.status.State,
					WorkerID:  existing.status.WorkerID,
					Backend:   existing.status.Backend,
					CreatedAt: existing.createdAt,
				}
				c.mu.Unlock()
				cancelRun()
				return receipt, nil
			}
		}
		c.idem[idemKey] = jobID
	}
	c.jobs[jobID] = job
	c.wg.Add(1)
	c.mu.Unlock()

	go c.runJob(job, rt, specCopy, runCtx, cancelRun)

	return fabric.JobReceipt{
		JobID:     jobID,
		State:     fabric.JobStateQueued,
		WorkerID:  c.workerID,
		Backend:   backendName,
		CreatedAt: createdAt,
	}, nil
}

// GetJobStatus returns a race-free snapshot of the job's current status.
func (c *InProcessJobClient) GetJobStatus(ctx context.Context, jobID string) (fabric.JobStatus, error) {
	if c == nil {
		return fabric.JobStatus{}, errors.New("daemon: nil InProcessJobClient")
	}
	if err := ctx.Err(); err != nil {
		return fabric.JobStatus{}, err
	}
	if strings.TrimSpace(jobID) == "" {
		return fabric.JobStatus{}, errors.New("daemon: job_id is required")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	job, ok := c.jobs[jobID]
	if !ok {
		return fabric.JobStatus{}, fmt.Errorf("%w: %q", ErrInProcessJobNotFound, jobID)
	}
	out := job.status
	if !out.State.IsTerminal() {
		out.StdoutTail = job.stdout.String()
		out.StderrTail = job.stderr.String()
	}
	if out.StartedAt != nil {
		t := *out.StartedAt
		out.StartedAt = &t
	}
	if out.FinishedAt != nil {
		t := *out.FinishedAt
		out.FinishedAt = &t
	}
	if out.Metadata != nil {
		out.Metadata = maps.Clone(out.Metadata)
	}
	return out, nil
}

// CancelJob requests cancellation of a queued or running job. Canceling a job
// that is already terminal is a no-op.
func (c *InProcessJobClient) CancelJob(ctx context.Context, jobID string, reason string) error {
	if c == nil {
		return errors.New("daemon: nil InProcessJobClient")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(jobID) == "" {
		return errors.New("daemon: job_id is required")
	}

	c.mu.Lock()
	job, ok := c.jobs[jobID]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("%w: %q", ErrInProcessJobNotFound, jobID)
	}
	if job.status.State.IsTerminal() {
		c.mu.Unlock()
		return nil
	}
	job.canceled = true
	if trimmed := strings.TrimSpace(reason); trimmed != "" {
		job.cancelReason = trimmed
	}
	cancelFn := job.cancel
	c.mu.Unlock()

	if cancelFn != nil {
		cancelFn()
	}
	return nil
}

// Close cancels all active jobs and waits for their sandbox cleanup goroutines
// to finish or for ctx to expire.
func (c *InProcessJobClient) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.closed = true
	for _, job := range c.jobs {
		if !job.status.State.IsTerminal() {
			job.canceled = true
			if job.cancelReason == "" {
				job.cancelReason = "client closed"
			}
			if job.cancel != nil {
				job.cancel()
			}
		}
	}
	lifeCancel := c.lifeCancel
	stopWatch := c.stopLifeWatch
	c.mu.Unlock()

	if stopWatch != nil {
		stopWatch()
	}
	if lifeCancel != nil {
		lifeCancel()
	}

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		timer := time.NewTimer(c.cleanupTimeout)
		defer timer.Stop()
		select {
		case <-done:
			return nil
		case <-timer.C:
			return context.DeadlineExceeded
		}
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *InProcessJobClient) runJob(
	job *inProcessJob,
	rt fabric.SandboxRuntime,
	spec fabric.ComputeJobSpec,
	runCtx context.Context,
	cancelRun context.CancelFunc,
) {
	defer c.wg.Done()
	defer close(job.done)
	defer cancelRun()
	defer func() {
		if r := recover(); r != nil {
			c.finishJob(job, 1, fmt.Errorf("daemon: panic executing fabric job: %v", r), nil, runCtx, spec.Resources.TimeoutSecs)
		}
	}()

	c.mu.Lock()
	if job.canceled {
		finished := c.now().UTC()
		job.status.State = fabric.JobStateCanceled
		job.status.FinishedAt = &finished
		job.status.Error = cancelErrorMessage(job.cancelReason, nil)
		c.recordTerminalLocked(job)
		c.mu.Unlock()
		return
	}
	started := c.now().UTC()
	job.status.State = fabric.JobStateRunning
	job.status.StartedAt = &started
	c.mu.Unlock()

	createSpec := fabric.SandboxCreateSpec{
		Name:        job.id,
		PackOrImage: spec.PackOrImage,
		Nested:      spec.Resources.NestedKVM,
		Resources:   spec.Resources,
		Env:         maps.Clone(spec.Env),
		Labels:      maps.Clone(spec.Labels),
	}

	handle, err := rt.Provision(runCtx, createSpec)
	if err != nil {
		c.finishJob(job, 0, err, nil, runCtx, spec.Resources.TimeoutSecs)
		return
	}
	if handle == nil {
		c.finishJob(job, 0, errors.New("daemon: sandbox runtime returned nil handle"), nil, runCtx, spec.Resources.TimeoutSecs)
		return
	}

	cleanedUp := false
	defer func() {
		if !cleanedUp {
			_ = c.cleanupSandbox(runCtx, handle)
		}
	}()

	execSpec := fabric.SandboxExecSpec{
		Command: slices.Clone(spec.Command),
		Env:     maps.Clone(spec.Env),
		Stdout:  job.stdout,
		Stderr:  job.stderr,
	}
	exitCode, execErr := handle.Exec(runCtx, execSpec)

	// Run Stop and Destroy strictly before publishing the terminal JobState so
	// callers observing a terminal state are guaranteed cleanup has completed.
	cleanupErr := c.cleanupSandbox(runCtx, handle)
	cleanedUp = true

	c.finishJob(job, exitCode, execErr, cleanupErr, runCtx, spec.Resources.TimeoutSecs)
}

func (c *InProcessJobClient) cleanupSandbox(ctx context.Context, handle fabric.SandboxHandle) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cleanupTimeout)
	defer cancel()
	stopErr := handle.Stop(cleanupCtx)
	destroyErr := handle.Destroy(cleanupCtx)
	return errors.Join(stopErr, destroyErr)
}

func (c *InProcessJobClient) finishJob(
	job *inProcessJob,
	exitCode int,
	execErr error,
	cleanupErr error,
	runCtx context.Context,
	timeoutSecs int,
) {
	stdoutTail := job.stdout.String()
	stderrTail := job.stderr.String()
	finished := c.now().UTC()

	c.mu.Lock()
	defer c.mu.Unlock()

	job.status.ExitCode = exitCode
	job.status.StdoutTail = stdoutTail
	job.status.StderrTail = stderrTail
	job.status.FinishedAt = &finished

	if cleanupErr != nil {
		if job.status.Metadata == nil {
			job.status.Metadata = make(map[string]string)
		}
		job.status.Metadata["cleanup_error"] = cleanupErr.Error()
	}

	switch {
	case job.canceled:
		job.status.State = fabric.JobStateCanceled
		job.status.Error = cancelErrorMessage(job.cancelReason, execErr)
	case errors.Is(runCtx.Err(), context.DeadlineExceeded):
		job.status.State = fabric.JobStateFailed
		job.status.Error = fmt.Sprintf("job timed out after %ds", timeoutSecs)
	case execErr != nil:
		job.status.State = fabric.JobStateFailed
		job.status.Error = execErr.Error()
	case exitCode != 0:
		job.status.State = fabric.JobStateFailed
		job.status.Error = fmt.Sprintf("command exited with code %d", exitCode)
	default:
		job.status.State = fabric.JobStateSucceeded
	}
	c.recordTerminalLocked(job)
}

func (c *InProcessJobClient) recordTerminalLocked(job *inProcessJob) {
	if job == nil || job.terminalRecorded {
		return
	}
	job.terminalRecorded = true
	c.terminalOrder = append(c.terminalOrder, job.id)
	for len(c.terminalOrder) > c.maxRetainedTerminal {
		evictID := c.terminalOrder[0]
		c.terminalOrder[0] = ""
		c.terminalOrder = c.terminalOrder[1:]
		if evicted, ok := c.jobs[evictID]; ok && evicted.status.State.IsTerminal() {
			delete(c.jobs, evictID)
			if evicted.idemKey != "" && c.idem[evicted.idemKey] == evictID {
				delete(c.idem, evicted.idemKey)
			}
		}
	}
	if cap(c.terminalOrder) > 2*c.maxRetainedTerminal && len(c.terminalOrder) <= c.maxRetainedTerminal {
		c.terminalOrder = append([]string(nil), c.terminalOrder...)
	}
}

func cancelErrorMessage(reason string, execErr error) string {
	if reason != "" {
		return reason
	}
	if execErr != nil {
		return execErr.Error()
	}
	return "job canceled"
}

// boundedTailBuffer retains at most limit trailing bytes written to it.
type boundedTailBuffer struct {
	mu    sync.Mutex
	limit int
	buf   []byte
}

func newBoundedTailBuffer(limit int64) *boundedTailBuffer {
	capped := max(int(min(limit, int64(16<<20))), 0)
	return &boundedTailBuffer{limit: capped}
}

func (b *boundedTailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n := len(p)
	if b.limit <= 0 || n == 0 {
		return n, nil
	}
	if n >= b.limit {
		b.buf = append(b.buf[:0], p[n-b.limit:]...)
		return n, nil
	}
	overflow := len(b.buf) + n - b.limit
	if overflow > 0 {
		copy(b.buf, b.buf[overflow:])
		b.buf = b.buf[:len(b.buf)-overflow]
	}
	b.buf = append(b.buf, p...)
	return n, nil
}

func (b *boundedTailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}
