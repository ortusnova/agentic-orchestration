package cirehearsal

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	maxTriggerRequestBytes = 64 << 10
	maxSummaryListFiles    = 25
)

// RepoConfig configures outbound PR polling and rehearsal routing for one
// GitHub repository.
type RepoConfig struct {
	// Repository is the GitHub "owner/repo" slug.
	Repository string
	// Pack is the required smolvm pack (defaults to DefaultPackName).
	Pack string
	// Baseline is the required fast-vm-sandboxes warm baseline (defaults to DefaultBaselineName).
	Baseline string
	// BaselineCompatHash optionally pins an exact storage_compat_hash on baseline_<slug>.
	BaselineCompatHash string
	// BoundaryPaths optionally scopes warm-vm rehearsals for this repository to
	// PRs modifying at least one matching glob path (supports **, *, ?, and
	// {a,b} braces). Empty fails closed and requires rehearsal for all non-docs
	// files. PRs touching zero BoundaryPaths complete warm-vm immediately with
	// conclusion "success" and title SkippedOutsideBoundaryTitle.
	BoundaryPaths []string
	// Timeout overrides PollerConfig.RehearsalTimeout for this repository.
	Timeout time.Duration
	// IncludeDrafts polls draft pull requests when true; defaults to false.
	IncludeDrafts bool
}

// PollLocker serializes outbound PollOnce sweeps across HA control-plane
// replicas so at most one replica polls GitHub PRs and dispatches warm-vm
// rehearsals at a time.
//
// TryLock returns (release, true, nil) when the lock is acquired, (nil, false, nil)
// when another replica currently holds the lock, or a non-nil error if the lock
// backend failed (in which case PollOnce fails closed and skips the sweep).
type PollLocker interface {
	TryLock(ctx context.Context) (release func(), acquired bool, err error)
}

// PollerConfig configures the outbound GitHub PR poller and authenticated
// internal POST /api/v1/ci/rehearse trigger handler.
type PollerConfig struct {
	// DeployEnv is the target Hatchet deploy_env (required; fail-closed).
	DeployEnv string
	// Repositories is the allowlist of repositories polled outbound and
	// accepted by POST /api/v1/ci/rehearse.
	Repositories []RepoConfig
	// PollInterval controls the outbound polling cadence (defaults to 20s).
	PollInterval time.Duration
	// RehearsalTimeout bounds waiting for a dispatched rehearsal (defaults to 75m).
	RehearsalTimeout time.Duration
	// ProgressInterval throttles intermediate GitHub Check Run progress updates
	// while a rehearsal is in_progress (defaults to DefaultProgressUpdateInterval).
	ProgressInterval time.Duration
	// GitHub performs outbound GitHub App API operations (required).
	GitHub GitHubClient
	// Dispatcher triggers Hatchet ci-rehearsal workflows (required).
	Dispatcher WorkflowDispatcher
	// WorkerLister optionally inspects online Hatchet workers via
	// GET /api/v1/tenants/{tenant}/worker. Defaults to Dispatcher if it
	// implements WorkerLister.
	WorkerLister WorkerLister
	// RefreshDispatcher optionally triggers warm-baseline-refresh workflows.
	// Defaults to Dispatcher if it implements BaselineRefreshDispatcher.
	RefreshDispatcher BaselineRefreshDispatcher
	// BaselineName names the canonical warm baseline coordinated across nested
	// workers (defaults to DefaultBaselineName, "ci-base").
	BaselineName string
	// BaselineHashRepo, BaselineHashRef, and BaselineHashPath configure the
	// deployment-supplied GitHub file publishing the canonical 16-hex
	// target_os_layer_hash (read with If-None-Match ETag caching). Empty
	// disables OS-hash baseline gating.
	BaselineHashRepo string
	BaselineHashRef  string
	BaselineHashPath string
	// MaxRefreshFailures sets the per-target_os_layer_hash consecutive refresh
	// failure circuit breaker limit (defaults to DefaultMaxRefreshFailures = 2).
	MaxRefreshFailures int
	// Waiter optionally waits for a dispatched workflow to finish and updates
	// the GitHub Check Run with its terminal conclusion (failing closed on
	// timeout or error).
	Waiter WorkflowWaiter
	// Locker optionally coordinates outbound PollOnce sweeps across multiple HA
	// control-plane replicas (e.g., via a PostgreSQL session advisory lock).
	Locker PollLocker
	// AsyncWait runs Waiter in a background goroutine per dispatched PR so
	// concurrent warm-vm rehearsals are dispatched without head-of-line blocking.
	AsyncWait bool
	// ControlTokens supplies one or more bearer secrets authenticating
	// POST /api/v1/ci/rehearse callers (matching control-plane/internal/tokens).
	ControlTokens []string
	// ControlTokenFile optionally loads an additional internal bearer secret.
	ControlTokenFile string
	// Now optionally overrides the clock for deterministic tests.
	Now func() time.Time
	// Logger optionally logs structured audit events.
	Logger *slog.Logger
}

type dedupKey struct {
	Repo     string
	PRNumber int
	HeadSHA  string
	Approved bool
}

// PRResult records the outcome of evaluating one pull request head SHA.
type PRResult struct {
	Repository             string            `json:"repository"`
	PRNumber               int               `json:"pr_number"`
	HeadSHA                string            `json:"head_sha"`
	Deduplicated           bool              `json:"deduplicated,omitempty"`
	SkippedDocsOnly        bool              `json:"skipped_docs_only,omitempty"`
	SkippedOutsideBoundary bool              `json:"skipped_outside_boundary,omitempty"`
	WaitingForBaseline     bool              `json:"waiting_for_baseline,omitempty"`
	Dispatched             bool              `json:"dispatched,omitempty"`
	Classification         Classification    `json:"classification"`
	CheckRun               CheckRun          `json:"check_run"`
	Receipt                DispatchReceipt   `json:"receipt,omitempty"`
	Outcome                *RehearsalOutcome `json:"outcome,omitempty"`
}

// PollReport summarizes one outbound PollOnce sweep across configured repos.
type PollReport struct {
	Results []PRResult `json:"results,omitempty"`
	Errors  []string   `json:"errors,omitempty"`
}

// TriggerRequest is the JSON payload accepted by authenticated internal
// POST /api/v1/ci/rehearse.
type TriggerRequest struct {
	Repository string `json:"repository"`
	PRNumber   int    `json:"pr_number"`
	HeadSHA    string `json:"head_sha"`
	BaseRef    string `json:"base_ref,omitempty"`
	HeadRef    string `json:"head_ref,omitempty"`
	Force      bool   `json:"force,omitempty"`
}

// Poller runs outbound GitHub App PR polling (zero public webhook listener)
// and serves the authenticated internal POST /api/v1/ci/rehearse endpoint.
type Poller struct {
	deployEnv          string
	repos              map[string]RepoConfig
	repoOrder          []string
	pollInterval       time.Duration
	rehearsalTimeout   time.Duration
	progressInterval   time.Duration
	gh                 GitHubClient
	dispatcher         WorkflowDispatcher
	workerLister       WorkerLister
	refreshDispatcher  BaselineRefreshDispatcher
	baselineName       string
	baselineHashRepo   string
	baselineHashRef    string
	baselineHashPath   string
	maxRefreshFailures int
	waiter             WorkflowWaiter
	locker             PollLocker
	asyncWait          bool
	controlDigests     [][sha256.Size]byte
	nowFn              func() time.Time
	log                *slog.Logger

	mu          sync.Mutex
	seen        map[dedupKey]time.Time
	activeWaits map[string]struct{}

	baselineMu           sync.Mutex
	baselineHashETag     string
	baselineTargetOSHash string
	refreshInFlight      map[refreshFlightKey]time.Time
	refreshBreakers      map[string]hashBreakerState

	lifeCtx    context.Context
	lifeCancel context.CancelFunc
	bgMu       sync.Mutex
	bgClosed   bool
	bgWG       sync.WaitGroup
}

// NewPoller validates cfg and returns a ready Poller.
func NewPoller(cfg PollerConfig) (*Poller, error) {
	deployEnv := strings.TrimSpace(cfg.DeployEnv)
	if deployEnv == "" {
		return nil, fmt.Errorf("%w: deploy_env is required", ErrInvalidConfig)
	}
	if cfg.GitHub == nil {
		return nil, fmt.Errorf("%w: github client is required", ErrInvalidConfig)
	}
	if cfg.Dispatcher == nil {
		return nil, fmt.Errorf("%w: hatchet dispatcher is required", ErrInvalidConfig)
	}

	baselineName := strings.TrimSpace(cfg.BaselineName)
	if baselineName == "" {
		baselineName = DefaultBaselineName
	}
	if BaselineLabelKey(baselineName) == "" {
		return nil, fmt.Errorf("%w: invalid baseline_name %q", ErrInvalidConfig, baselineName)
	}

	baselineHashRepo := strings.TrimSpace(cfg.BaselineHashRepo)
	baselineHashRef := strings.TrimSpace(cfg.BaselineHashRef)
	baselineHashPath := strings.TrimSpace(cfg.BaselineHashPath)
	if baselineHashRepo != "" || baselineHashPath != "" {
		if baselineHashRepo == "" || baselineHashPath == "" {
			return nil, fmt.Errorf("%w: baseline_hash_repo and baseline_hash_path must be configured together", ErrInvalidConfig)
		}
		o, r, err := SplitGitHubRepo(baselineHashRepo)
		if err != nil {
			return nil, fmt.Errorf("%w: baseline_hash_repo: %w", ErrInvalidConfig, err)
		}
		baselineHashRepo = o + "/" + r
		if _, ok := cleanRepoRelPath(baselineHashPath); !ok {
			return nil, fmt.Errorf("%w: invalid baseline_hash_path %q", ErrInvalidConfig, baselineHashPath)
		}
	}

	maxRefreshFailures := cfg.MaxRefreshFailures
	if maxRefreshFailures <= 0 {
		maxRefreshFailures = DefaultMaxRefreshFailures
	}

	workerLister := cfg.WorkerLister
	if workerLister == nil {
		if wl, ok := cfg.Dispatcher.(WorkerLister); ok {
			workerLister = wl
		}
	}
	refreshDisp := cfg.RefreshDispatcher
	if refreshDisp == nil {
		if rd, ok := cfg.Dispatcher.(BaselineRefreshDispatcher); ok {
			refreshDisp = rd
		}
	}

	repos := make(map[string]RepoConfig, len(cfg.Repositories))
	order := make([]string, 0, len(cfg.Repositories))
	for i, rc := range cfg.Repositories {
		owner, repo, err := SplitGitHubRepo(rc.Repository)
		if err != nil {
			return nil, fmt.Errorf("%w: repositories[%d]: %w", ErrInvalidConfig, i, err)
		}
		key := owner + "/" + repo
		if _, dup := repos[key]; dup {
			return nil, fmt.Errorf("%w: duplicate repository %q", ErrInvalidConfig, key)
		}
		rc.Repository = key
		if strings.TrimSpace(rc.Pack) == "" {
			rc.Pack = DefaultPackName
		}
		if PackLabelKey(rc.Pack) == "" {
			return nil, fmt.Errorf("%w: repositories[%d]: invalid pack %q", ErrInvalidConfig, i, rc.Pack)
		}
		if strings.TrimSpace(rc.Baseline) == "" {
			rc.Baseline = baselineName
		}
		if BaselineLabelKey(rc.Baseline) == "" {
			return nil, fmt.Errorf("%w: repositories[%d]: invalid baseline %q", ErrInvalidConfig, i, rc.Baseline)
		}
		rc.BaselineCompatHash = strings.TrimSpace(rc.BaselineCompatHash)
		rc.BoundaryPaths = slices.Clone(rc.BoundaryPaths)
		repos[key] = rc
		order = append(order, key)
	}

	var digests [][sha256.Size]byte
	for _, raw := range cfg.ControlTokens {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			digests = append(digests, sha256.Sum256([]byte(trimmed)))
		}
	}
	if path := strings.TrimSpace(cfg.ControlTokenFile); path != "" {
		b, err := os.ReadFile(path) // #nosec G304 -- operator-configured control token file
		if err != nil {
			return nil, fmt.Errorf("cirehearsal: read control_token_file: %w", err)
		}
		tok := strings.TrimSpace(string(b))
		if tok == "" {
			return nil, fmt.Errorf("%w: control_token_file %s is empty", ErrInvalidConfig, path)
		}
		digests = append(digests, sha256.Sum256([]byte(tok)))
	}

	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultPollInterval
	}
	rehearsalTimeout := cfg.RehearsalTimeout
	if rehearsalTimeout <= 0 {
		rehearsalTimeout = DefaultRehearsalTimeout
	}
	progressInterval := cfg.ProgressInterval
	if progressInterval <= 0 {
		progressInterval = DefaultProgressUpdateInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	lifeCtx, lifeCancel := context.WithCancel(context.Background())

	return &Poller{
		deployEnv:          deployEnv,
		repos:              repos,
		repoOrder:          order,
		pollInterval:       pollInterval,
		rehearsalTimeout:   rehearsalTimeout,
		progressInterval:   progressInterval,
		gh:                 cfg.GitHub,
		dispatcher:         cfg.Dispatcher,
		workerLister:       workerLister,
		refreshDispatcher:  refreshDisp,
		baselineName:       baselineName,
		baselineHashRepo:   baselineHashRepo,
		baselineHashRef:    baselineHashRef,
		baselineHashPath:   baselineHashPath,
		maxRefreshFailures: maxRefreshFailures,
		waiter:             cfg.Waiter,
		locker:             cfg.Locker,
		asyncWait:          cfg.AsyncWait,
		controlDigests:     digests,
		nowFn:              nowFn,
		log:                log,
		seen:               map[dedupKey]time.Time{},
		activeWaits:        map[string]struct{}{},
		refreshInFlight:    map[refreshFlightKey]time.Time{},
		refreshBreakers:    map[string]hashBreakerState{},
		lifeCtx:            lifeCtx,
		lifeCancel:         lifeCancel,
	}, nil
}

// Close cancels all in-flight asynchronous waiters spawned by the Poller and
// waits for them to exit cleanly.
func (p *Poller) Close() {
	if p == nil {
		return
	}
	p.bgMu.Lock()
	p.bgClosed = true
	p.bgMu.Unlock()
	if p.lifeCancel != nil {
		p.lifeCancel()
	}
	p.bgWG.Wait()
}

// Wait blocks until all currently spawned asynchronous waiters exit.
func (p *Poller) Wait() {
	if p == nil {
		return
	}
	p.bgWG.Wait()
}

func (p *Poller) spawnBackground(task string, fn func(ctx context.Context)) bool {
	p.bgMu.Lock()
	if p.bgClosed || p.lifeCtx == nil || p.lifeCtx.Err() != nil {
		p.bgMu.Unlock()
		return false
	}
	p.bgWG.Add(1)
	p.bgMu.Unlock()

	go func() {
		defer p.bgWG.Done()
		defer func() {
			if rec := recover(); rec != nil {
				p.log.Error("cirehearsal: panic recovered in background waiter",
					slog.String("task", task),
					slog.Any("panic", rec),
				)
			}
		}()
		fn(p.lifeCtx)
	}()
	return true
}

// RegisterRoutes mounts POST /api/v1/ci/rehearse behind constant-time bearer
// authentication (ready to mount in ao-control --role=control).
func (p *Poller) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle(PathRehearse, p.AuthMiddleware(http.HandlerFunc(p.handleRehearse)))
}

// ServeHTTP serves ONLY the authenticated internal trigger route.
func (p *Poller) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != PathRehearse {
		http.NotFound(w, r)
		return
	}
	p.AuthMiddleware(http.HandlerFunc(p.handleRehearse)).ServeHTTP(w, r)
}

// AuthMiddleware enforces constant-time SHA-256 internal bearer token auth.
// When no control tokens are configured, all HTTP requests fail closed with 401.
func (p *Poller) AuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := bearerToken(r.Header.Get("Authorization"))
		if !p.authorized(tok) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="control-plane"`)
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "control bearer token required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p *Poller) authorized(tok string) bool {
	if tok == "" || len(p.controlDigests) == 0 {
		return false
	}
	got := sha256.Sum256([]byte(tok))
	matched := 0
	for _, want := range p.controlDigests {
		matched |= subtle.ConstantTimeCompare(got[:], want[:])
	}
	return matched == 1
}

// Run polls configured repositories outbound on PollInterval until ctx ends,
// then cancels and drains any in-flight asynchronous waiters.
func (p *Poller) Run(ctx context.Context) error {
	defer p.Close()
	_ = p.PollOnce(ctx)
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = p.PollOnce(ctx)
		}
	}
}

// PollOnce runs one outbound polling sweep across all configured repositories.
// When a PollLocker is configured, PollOnce acquires it before polling GitHub
// and skips the sweep if another HA replica holds the lock (failing closed on
// lock backend errors).
func (p *Poller) PollOnce(ctx context.Context) PollReport {
	var report PollReport
	if p.locker != nil {
		release, acquired, err := p.locker.TryLock(ctx)
		if err != nil {
			p.log.Warn("outbound PR poll lock acquisition failed; skipping sweep",
				slog.String("error", err.Error()),
			)
			report.Errors = append(report.Errors, fmt.Sprintf("poll lock: %v", err))
			return report
		}
		if !acquired {
			return report
		}
		if release != nil {
			defer release()
		}
	}
	var coord BaselineCoordStatus
	if p.baselineCoordEnabled() {
		var coordErr error
		coord, coordErr = p.coordinateBaselines(ctx)
		if coordErr != nil {
			p.log.Warn("baseline freshness coordination failed",
				slog.String("error", coordErr.Error()))
			report.Errors = append(report.Errors, fmt.Sprintf("baseline coordination: %v", coordErr))
		}
	}
	for _, repoKey := range p.repoOrder {
		rc := p.repos[repoKey]
		prs, err := p.gh.ListOpenPullRequests(ctx, rc.Repository)
		if err != nil {
			p.log.Warn("outbound PR poll failed",
				slog.String("repo", rc.Repository),
				slog.String("error", err.Error()),
			)
			report.Errors = append(report.Errors, fmt.Sprintf("%s: %v", rc.Repository, err))
			continue
		}

		active := make(map[dedupKey]struct{}, len(prs))
		for _, pr := range prs {
			if pr.Draft && !rc.IncludeDrafts {
				continue
			}
			sha, err := ValidateCommitSHA(pr.HeadSHA)
			if err != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("%s#%d: %v", rc.Repository, pr.Number, err))
				continue
			}
			pr.HeadSHA = sha
			approved := hasAnyApprovalLabel(pr)
			active[dedupKey{Repo: rc.Repository, PRNumber: pr.Number, HeadSHA: sha, Approved: false}] = struct{}{}
			if approved {
				active[dedupKey{Repo: rc.Repository, PRNumber: pr.Number, HeadSHA: sha, Approved: true}] = struct{}{}
			}

			res, err := p.processPRWithCoord(ctx, rc, pr, "poller", false, coord)
			if err != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("%s#%d@%s: %v", rc.Repository, pr.Number, shortSHA(sha), err))
			}
			if !res.Deduplicated {
				report.Results = append(report.Results, res)
			}
		}
		p.pruneClosedRepoKeys(rc.Repository, active)
	}
	return report
}

// Trigger evaluates and dispatches a rehearsal for an explicitly requested
// configured repository, PR number, and head SHA.
func (p *Poller) Trigger(ctx context.Context, req TriggerRequest) (PRResult, error) {
	owner, repo, err := SplitGitHubRepo(req.Repository)
	if err != nil {
		return PRResult{}, err
	}
	repoKey := owner + "/" + repo
	rc, ok := p.repos[repoKey]
	if !ok {
		return PRResult{}, fmt.Errorf("%w: %s", ErrRepoNotConfigured, repoKey)
	}
	if req.PRNumber <= 0 {
		return PRResult{}, fmt.Errorf("%w: pr_number must be positive", ErrInvalidRequest)
	}
	sha, err := ValidateCommitSHA(req.HeadSHA)
	if err != nil {
		return PRResult{}, err
	}
	pr := PullRequest{
		Number:  req.PRNumber,
		HeadSHA: sha,
		BaseRef: strings.TrimSpace(req.BaseRef),
		HeadRef: strings.TrimSpace(req.HeadRef),
	}
	var coord BaselineCoordStatus
	if p.baselineCoordEnabled() {
		if req.Force {
			p.ResetRefreshCircuitBreaker("")
		}
		var coordErr error
		coord, coordErr = p.coordinateBaselines(ctx)
		if coordErr != nil {
			p.log.Warn("baseline freshness coordination failed during API trigger",
				slog.String("error", coordErr.Error()))
		}
	}
	return p.processPRWithCoord(ctx, rc, pr, "api", req.Force, coord)
}

func (p *Poller) claim(key dedupKey, force bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !force {
		if _, exists := p.seen[key]; exists {
			return false
		}
	}
	p.seen[key] = p.nowFn().UTC()
	return true
}

func (p *Poller) unclaim(key dedupKey) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.seen, key)
}

func (p *Poller) claimWait(workflowRunID string) bool {
	id := strings.TrimSpace(workflowRunID)
	if id == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.activeWaits[id]; exists {
		return false
	}
	p.activeWaits[id] = struct{}{}
	return true
}

func (p *Poller) releaseWait(workflowRunID string) {
	id := strings.TrimSpace(workflowRunID)
	if id == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.activeWaits, id)
}

func (p *Poller) pruneClosedRepoKeys(repo string, active map[dedupKey]struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k := range p.seen {
		if k.Repo != repo {
			continue
		}
		if _, stillActive := active[k]; !stillActive {
			delete(p.seen, k)
		}
	}
}

func (p *Poller) processPRWithCoord(ctx context.Context, rc RepoConfig, pr PullRequest, requestedBy string, force bool, coord BaselineCoordStatus) (PRResult, error) {
	approved := hasAnyApprovalLabel(pr)
	key := dedupKey{Repo: rc.Repository, PRNumber: pr.Number, HeadSHA: pr.HeadSHA, Approved: approved}
	res := PRResult{
		Repository: rc.Repository,
		PRNumber:   pr.Number,
		HeadSHA:    pr.HeadSHA,
	}
	if !p.claim(key, force) {
		res.Deduplicated = true
		return res, nil
	}

	var existingWarmingCR *CheckRun
	if !force {
		if lister, ok := p.gh.(CheckRunLister); ok {
			existing, listErr := lister.ListCheckRuns(ctx, rc.Repository, pr.HeadSHA, CheckRunName)
			if listErr != nil {
				// Transient lookup failure: unclaim so the next sweep retries
				// instead of either permanently skipping or creating a duplicate.
				p.unclaim(key)
				return res, fmt.Errorf("cirehearsal: list existing check runs: %w", listErr)
			}
			if len(existing) > 0 {
				if warmCR, isWarming := findWarmingQueuedCheckRun(existing); isWarming && coord.Enabled {
					// A previous sweep parked this PR in queued state while ci-base warmed.
					existingWarmingCR = &warmCR
				} else if !shouldRedispatchOnApproval(existing, approved) {
					latest := latestCheckRun(existing)
					if latest.Status == CheckStatusInProgress &&
						strings.TrimSpace(latest.ExternalID) != "" &&
						p.waiter != nil &&
						p.claimWait(latest.ExternalID) {
						adoptedReceipt := DispatchReceipt{
							WorkflowRunID: strings.TrimSpace(latest.ExternalID),
							RunURL:        strings.TrimSpace(latest.DetailsURL),
							Accepted:      true,
						}
						res.CheckRun = latest
						res.Receipt = adoptedReceipt
						p.log.Info("adopted orphaned in_progress warm-vm check run",
							slog.String("repo", rc.Repository),
							slog.Int("pr_number", pr.Number),
							slog.String("head_sha", pr.HeadSHA),
							slog.Int64("check_run_id", latest.ID),
							slog.String("workflow_run_id", adoptedReceipt.WorkflowRunID),
						)
						timeout := rc.Timeout
						if timeout <= 0 {
							timeout = p.rehearsalTimeout
						}
						if p.asyncWait {
							repo := rc.Repository
							checkRunID := latest.ID
							r := adoptedReceipt
							waitTimeout := timeout
							hasApproval := approved
							if !p.spawnBackground("adopted_rehearsal_wait", func(waitCtx context.Context) {
								defer p.releaseWait(r.WorkflowRunID)
								if _, _, wErr := p.awaitAndComplete(waitCtx, repo, checkRunID, r, waitTimeout, hasApproval); wErr != nil {
									p.log.Warn("adopted ci rehearsal background wait completed with error",
										slog.String("repo", repo),
										slog.Int64("check_run_id", checkRunID),
										slog.String("workflow_run_id", r.WorkflowRunID),
										slog.String("error", wErr.Error()),
									)
								}
							}) {
								p.releaseWait(r.WorkflowRunID)
							}
							return res, nil
						}
						defer p.releaseWait(adoptedReceipt.WorkflowRunID)
						completedCR, outcome, waitErr := p.awaitAndComplete(ctx, rc.Repository, latest.ID, adoptedReceipt, timeout, approved)
						if completedCR.ID != 0 {
							res.CheckRun = completedCR
						}
						res.Outcome = &outcome
						if waitErr != nil {
							return res, waitErr
						}
						return res, nil
					}
					res.Deduplicated = true
					res.CheckRun = latest
					return res, nil
				}
			}
		}
	}

	files, err := p.gh.ListPullRequestFiles(ctx, rc.Repository, pr.Number)
	if err != nil {
		now := p.nowFn().UTC()
		failCR, _ := p.gh.CreateCheckRun(ctx, rc.Repository, CheckRunRequest{
			Name:        CheckRunName,
			HeadSHA:     pr.HeadSHA,
			Status:      CheckStatusCompleted,
			Conclusion:  ConclusionFailure,
			CompletedAt: &now,
			Output: &CheckRunOutput{
				Title:   "warm-vm rehearsal failed closed",
				Summary: fmt.Sprintf("Failed to fetch changed files for PR #%d; refusing to skip warm-vm rehearsal.", pr.Number),
				Text:    fmt.Sprintf("Error fetching PR files: `%s`", err.Error()),
			},
		})
		res.CheckRun = failCR
		return res, fmt.Errorf("cirehearsal: fetch changed files: %w", err)
	}

	cls := ClassifyChangedFilesWithBoundary(files, rc.BoundaryPaths)
	res.Classification = cls

	if !cls.NeedsRehearsal {
		now := p.nowFn().UTC()
		title := "warm-vm skipped (docs/specs only)"
		text := formatDocsOnlyText(cls.DocsOnlyFiles)
		if cls.Reason == "outside_boundary_paths" {
			title = SkippedOutsideBoundaryTitle
			text = formatOutsideBoundaryText(cls.RuntimeFiles, rc.BoundaryPaths)
		}
		cr, crErr := p.gh.CreateCheckRun(ctx, rc.Repository, CheckRunRequest{
			Name:        CheckRunName,
			HeadSHA:     pr.HeadSHA,
			Status:      CheckStatusCompleted,
			Conclusion:  ConclusionSuccess,
			StartedAt:   &now,
			CompletedAt: &now,
			Output: &CheckRunOutput{
				Title:   title,
				Summary: cls.Summary,
				Text:    text,
			},
		})
		if crErr != nil {
			return res, fmt.Errorf("cirehearsal: create skipped check run: %w", crErr)
		}
		if cls.Reason == "outside_boundary_paths" {
			res.SkippedOutsideBoundary = true
		} else {
			res.SkippedDocsOnly = true
		}
		res.CheckRun = cr
		p.log.Info("skipped warm-vm check without worker dispatch",
			slog.String("repo", rc.Repository),
			slog.Int("pr_number", pr.Number),
			slog.String("head_sha", pr.HeadSHA),
			slog.String("reason", cls.Reason),
			slog.Int64("check_run_id", cr.ID),
		)
		return res, nil
	}

	// Baseline freshness gate when OS-hash coordination is configured:
	// - Circuit breaker tripped -> fail closed on PR Check Run until hash advances or operator retries.
	// - Zero online workers match target_os_layer_hash + fresh -> hold dispatch and report "Warming ci-base..." on queued Check Run.
	if coord.Enabled && coord.TargetOSHash != "" {
		if coord.CircuitTripped {
			now := p.nowFn().UTC()
			failReq := CheckRunRequest{
				Name:        CheckRunName,
				HeadSHA:     pr.HeadSHA,
				Status:      CheckStatusCompleted,
				Conclusion:  ConclusionFailure,
				CompletedAt: &now,
				Output: &CheckRunOutput{
					Title:   fmt.Sprintf("warm-vm blocked: %s refresh failed", rc.Baseline),
					Summary: fmt.Sprintf("Baseline %q failed consecutive refreshes for target_os_layer_hash `%s`; failing closed.", rc.Baseline, coord.TargetOSHash),
					Text:    fmt.Sprintf("Refresh circuit breaker tripped after %d consecutive failures for `%s`.\n\nLast error: `%s`", p.maxRefreshFailures, coord.TargetOSHash, coord.CircuitError),
				},
			}
			var failCR CheckRun
			var failErr error
			if existingWarmingCR != nil {
				failCR, failErr = p.gh.UpdateCheckRun(ctx, rc.Repository, existingWarmingCR.ID, failReq)
			} else {
				failCR, failErr = p.gh.CreateCheckRun(ctx, rc.Repository, failReq)
			}
			if failErr == nil {
				res.CheckRun = failCR
			}
			return res, fmt.Errorf("cirehearsal: baseline refresh circuit breaker tripped for %s: %s", coord.TargetOSHash, coord.CircuitError)
		}

		if !coord.HasFreshWorker {
			// Hold PR ci-rehearsal dispatch until >=1 online worker advertises
			// baseline_<slug>_os == target_os_layer_hash && state == "fresh".
			p.unclaim(key)
			startedAt := p.nowFn().UTC()
			warmTitle := fmt.Sprintf("Warming %s to %s...", rc.Baseline, shortSHA(coord.TargetOSHash))
			warmSummary := fmt.Sprintf("Waiting for an online nested worker with fresh `%s` at `os_layer_hash=%s` before dispatching `ci-rehearsal`.", rc.Baseline, coord.TargetOSHash)
			warmText := fmt.Sprintf("- **Baseline:** `%s`\n- **Target OS hash:** `%s`\n- **Online nested workers:** `%d`\n\n%s",
				rc.Baseline, coord.TargetOSHash, coord.OnlineWorkerCount, warmingBaselineMarker(coord.TargetOSHash))
			warmReq := CheckRunRequest{
				Name:      CheckRunName,
				HeadSHA:   pr.HeadSHA,
				Status:    CheckStatusQueued,
				StartedAt: &startedAt,
				Output: &CheckRunOutput{
					Title:   warmTitle,
					Summary: warmSummary,
					Text:    warmText,
				},
			}
			var warmCR CheckRun
			var warmErr error
			if existingWarmingCR != nil {
				warmCR, warmErr = p.gh.UpdateCheckRun(ctx, rc.Repository, existingWarmingCR.ID, warmReq)
			} else {
				warmCR, warmErr = p.gh.CreateCheckRun(ctx, rc.Repository, warmReq)
			}
			if warmErr != nil {
				return res, fmt.Errorf("cirehearsal: update warming check run: %w", warmErr)
			}
			res.WaitingForBaseline = true
			res.CheckRun = warmCR
			return res, nil
		}
	}

	desired, err := BuildDesiredWorkerLabels(p.deployEnv, rc.Pack, rc.Baseline, rc.BaselineCompatHash)
	if err != nil {
		return res, err
	}

	startedAt := p.nowFn().UTC()
	queuedText := appendApprovalMarker(formatQueuedText(cls.RuntimeFiles, desired), approved)
	var queuedCR CheckRun
	if existingWarmingCR != nil {
		queuedCR, err = p.gh.UpdateCheckRun(ctx, rc.Repository, existingWarmingCR.ID, CheckRunRequest{
			Name:   CheckRunName,
			Status: CheckStatusQueued,
			Output: &CheckRunOutput{
				Title:   "warm-vm rehearsal queued",
				Summary: cls.Summary,
				Text:    queuedText,
			},
		})
	} else {
		queuedCR, err = p.gh.CreateCheckRun(ctx, rc.Repository, CheckRunRequest{
			Name:      CheckRunName,
			HeadSHA:   pr.HeadSHA,
			Status:    CheckStatusQueued,
			StartedAt: &startedAt,
			Output: &CheckRunOutput{
				Title:   "warm-vm rehearsal queued",
				Summary: cls.Summary,
				Text:    queuedText,
			},
		})
	}
	if err != nil {
		return res, fmt.Errorf("cirehearsal: create queued check run: %w", err)
	}
	res.CheckRun = queuedCR

	timeout := rc.Timeout
	if timeout <= 0 {
		timeout = p.rehearsalTimeout
	}

	changedNames := make([]string, 0, len(files))
	for _, f := range files {
		if name := strings.TrimSpace(f.Filename); name != "" {
			changedNames = append(changedNames, name)
		}
	}

	workstreamID := fmt.Sprintf("ci-%s-pr%d-%s", NormalizeLabelSlug(rc.Repository), pr.Number, shortSHA(pr.HeadSHA))
	dispatchReq := DispatchRequest{
		Repository:          rc.Repository,
		PRNumber:            pr.Number,
		HeadSHA:             pr.HeadSHA,
		BaseRef:             pr.BaseRef,
		HeadRef:             pr.HeadRef,
		CheckRunID:          queuedCR.ID,
		DeployEnv:           p.deployEnv,
		Pack:                rc.Pack,
		Baseline:            rc.Baseline,
		BaselineCompatHash:  rc.BaselineCompatHash,
		TargetOSLayerHash:   coord.TargetOSHash,
		ChangedFiles:        changedNames,
		WorkstreamID:        workstreamID,
		DesiredWorkerLabels: desired,
		RequestedBy:         requestedBy,
		Timeout:             timeout,
	}

	receipt, dispatchErr := p.dispatcher.DispatchCIRehearsal(ctx, dispatchReq)
	if dispatchErr != nil || !receipt.Accepted {
		if dispatchErr == nil {
			dispatchErr = errors.New("hatchet dispatcher rejected ci-rehearsal request")
		}
		completedAt := p.nowFn().UTC()
		failedCR, _ := p.gh.UpdateCheckRun(ctx, rc.Repository, queuedCR.ID, CheckRunRequest{
			Name:        CheckRunName,
			Status:      CheckStatusCompleted,
			Conclusion:  ConclusionFailure,
			CompletedAt: &completedAt,
			Output: &CheckRunOutput{
				Title:   "warm-vm rehearsal dispatch failed",
				Summary: "Failed to dispatch Hatchet ci-rehearsal workflow; failing closed.",
				Text:    fmt.Sprintf("Dispatch error: `%s`", dispatchErr.Error()),
			},
		})
		if failedCR.ID != 0 {
			res.CheckRun = failedCR
		}
		return res, fmt.Errorf("cirehearsal: dispatch workflow: %w", dispatchErr)
	}

	res.Dispatched = true
	res.Receipt = receipt

	inProgCR, err := p.gh.UpdateCheckRun(ctx, rc.Repository, queuedCR.ID, CheckRunRequest{
		Name:       CheckRunName,
		Status:     CheckStatusInProgress,
		DetailsURL: receipt.RunURL,
		ExternalID: receipt.WorkflowRunID,
		Output: &CheckRunOutput{
			Title:   "warm-vm rehearsal in progress",
			Summary: fmt.Sprintf("Dispatched Hatchet workflow `%s` (run `%s`).", WorkflowName, receipt.WorkflowRunID),
			Text:    queuedText,
		},
	})
	if err == nil && inProgCR.ID != 0 {
		res.CheckRun = inProgCR
	}

	if p.waiter != nil {
		claimed := p.claimWait(receipt.WorkflowRunID)
		if p.asyncWait {
			repo := rc.Repository
			checkRunID := queuedCR.ID
			r := receipt
			waitTimeout := timeout
			hasApproval := approved
			release := claimed
			if !p.spawnBackground("rehearsal_wait", func(waitCtx context.Context) {
				if release {
					defer p.releaseWait(r.WorkflowRunID)
				}
				if _, _, wErr := p.awaitAndComplete(waitCtx, repo, checkRunID, r, waitTimeout, hasApproval); wErr != nil {
					p.log.Warn("ci rehearsal background wait completed with error",
						slog.String("repo", repo),
						slog.Int64("check_run_id", checkRunID),
						slog.String("workflow_run_id", r.WorkflowRunID),
						slog.String("error", wErr.Error()),
					)
				}
			}) && release {
				p.releaseWait(r.WorkflowRunID)
			}
			return res, nil
		}
		if claimed {
			defer p.releaseWait(receipt.WorkflowRunID)
		}
		completedCR, outcome, waitErr := p.awaitAndComplete(ctx, rc.Repository, queuedCR.ID, receipt, timeout, approved)
		if completedCR.ID != 0 {
			res.CheckRun = completedCR
		}
		res.Outcome = &outcome
		if waitErr != nil {
			return res, waitErr
		}
	}

	return res, nil
}

func (p *Poller) awaitAndComplete(
	ctx context.Context,
	repo string,
	checkRunID int64,
	receipt DispatchReceipt,
	timeout time.Duration,
	approved bool,
) (CheckRun, RehearsalOutcome, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	var (
		outcome RehearsalOutcome
		waitErr error
	)
	if pw, ok := p.waiter.(WorkflowProgressWaiter); ok {
		var (
			lastUpdate time.Time
			lastStatus string
			lastWorker string
			lastLogLen int
		)
		outcome, waitErr = pw.WaitCIRehearsalWithProgress(waitCtx, receipt.WorkflowRunID, func(prog RehearsalProgress) {
			now := p.nowFn().UTC()
			changed := prog.Status != lastStatus || prog.WorkerID != lastWorker || len(prog.LogTail) != lastLogLen
			if !lastUpdate.IsZero() && now.Sub(lastUpdate) < p.progressInterval && prog.Status == lastStatus && prog.WorkerID == lastWorker {
				return
			}
			if !changed && !lastUpdate.IsZero() && now.Sub(lastUpdate) < p.progressInterval {
				return
			}
			lastUpdate = now
			lastStatus = prog.Status
			lastWorker = prog.WorkerID
			lastLogLen = len(prog.LogTail)

			title, summary, text := formatProgressOutput(receipt, prog, approved)
			updCtx, updCancel := context.WithTimeout(waitCtx, 10*time.Second)
			_, _ = p.gh.UpdateCheckRun(updCtx, repo, checkRunID, CheckRunRequest{
				Name:       CheckRunName,
				Status:     CheckStatusInProgress,
				DetailsURL: firstNonEmpty(strings.TrimSpace(prog.RunURL), receipt.RunURL),
				ExternalID: receipt.WorkflowRunID,
				Output: &CheckRunOutput{
					Title:   title,
					Summary: summary,
					Text:    text,
				},
			})
			updCancel()
		})
	} else {
		outcome, waitErr = p.waiter.WaitCIRehearsal(waitCtx, receipt.WorkflowRunID)
	}
	cancel()

	if waitErr != nil {
		// If the parent/lifecycle context was cancelled (e.g., pod shutdown or
		// Poller.Close), return immediately without marking the GitHub Check Run
		// failed so a restarted pod or another HA replica can adopt the still-
		// running Hatchet rehearsal and shutdown drains promptly.
		if ctx.Err() != nil {
			return CheckRun{}, RehearsalOutcome{}, fmt.Errorf("cirehearsal: wait for workflow %s cancelled: %w", receipt.WorkflowRunID, ctx.Err())
		}
		reason := waitErr.Error()
		title := "warm-vm rehearsal failed"
		summary := "Hatchet ci-rehearsal failed; failing closed."
		if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
			title = "warm-vm rehearsal timed out"
			summary = fmt.Sprintf("Hatchet ci-rehearsal timed out after %s; failing closed.", timeout)
		}
		outcome = RehearsalOutcome{
			Conclusion:  ConclusionFailure,
			Summary:     summary,
			DetailsText: appendApprovalMarker(fmt.Sprintf("Workflow run `%s` error: `%s`", receipt.WorkflowRunID, reason), approved),
			RunURL:      firstNonEmpty(outcome.RunURL, receipt.RunURL),
			Error:       reason,
		}
		repCtx, repCancel := context.WithTimeout(ctx, 30*time.Second)
		completedCR, _ := p.CompleteCheckRun(repCtx, repo, checkRunID, title, outcome)
		repCancel()
		return completedCR, outcome, fmt.Errorf("cirehearsal: wait for workflow %s: %w", receipt.WorkflowRunID, waitErr)
	}

	if outcome.RunURL == "" {
		outcome.RunURL = receipt.RunURL
	}
	outcome.DetailsText = appendApprovalMarker(outcome.DetailsText, approved)
	title := "warm-vm rehearsal passed"
	if outcome.Conclusion != ConclusionSuccess {
		outcome.Conclusion = ConclusionFailure
		title = "warm-vm rehearsal failed"
	}
	completedCR, compErr := p.CompleteCheckRun(ctx, repo, checkRunID, title, outcome)
	if compErr != nil {
		return completedCR, outcome, fmt.Errorf("cirehearsal: finalize check run: %w", compErr)
	}
	return completedCR, outcome, nil
}

// CompleteCheckRun finalizes an in-flight warm-vm Check Run from a worker
// RehearsalOutcome, failing closed on any conclusion other than "success".
func (p *Poller) CompleteCheckRun(ctx context.Context, repo string, checkRunID int64, title string, outcome RehearsalOutcome) (CheckRun, error) {
	conclusion := ConclusionFailure
	if strings.EqualFold(strings.TrimSpace(outcome.Conclusion), ConclusionSuccess) && strings.TrimSpace(outcome.Error) == "" {
		conclusion = ConclusionSuccess
	}
	if strings.TrimSpace(title) == "" {
		if conclusion == ConclusionSuccess {
			title = "warm-vm rehearsal passed"
		} else {
			title = "warm-vm rehearsal failed"
		}
	}
	summary := strings.TrimSpace(outcome.Summary)
	if summary == "" {
		if conclusion == ConclusionSuccess {
			summary = "CoW smolvm warm-vm rehearsal passed."
		} else {
			summary = "CoW smolvm warm-vm rehearsal failed."
		}
	}
	now := p.nowFn().UTC()
	return p.gh.UpdateCheckRun(ctx, repo, checkRunID, CheckRunRequest{
		Name:        CheckRunName,
		Status:      CheckStatusCompleted,
		Conclusion:  conclusion,
		DetailsURL:  strings.TrimSpace(outcome.RunURL),
		CompletedAt: &now,
		Output: &CheckRunOutput{
			Title:   title,
			Summary: summary,
			Text:    formatOutcomeText(outcome),
		},
	})
}

func (p *Poller) handleRehearse(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	defer func() { _ = r.Body.Close() }()

	var req TriggerRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, maxTriggerRequestBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "unexpected trailing JSON data")
		return
	}

	res, err := p.Trigger(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidRequest), errors.Is(err, ErrRepoNotConfigured):
			writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
		default:
			p.log.Error("rehearsal trigger failed", slog.String("error", err.Error()))
			writeJSONError(w, http.StatusBadGateway, "rehearsal_failed", "rehearsal trigger failed")
		}
		return
	}

	status := http.StatusAccepted
	if res.SkippedDocsOnly || res.SkippedOutsideBoundary || res.Deduplicated || res.Outcome != nil {
		status = http.StatusOK
	}
	writeJSON(w, status, res)
}

func bearerToken(hdr string) string {
	scheme, tok, ok := strings.Cut(strings.TrimSpace(hdr), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(tok)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{
		"error":   code,
		"message": msg,
	})
}

func shortSHA(sha string) string {
	if len(sha) <= 12 {
		return sha
	}
	return sha[:12]
}

func formatOutsideBoundaryText(files, boundaryPaths []string) string {
	var b strings.Builder
	b.WriteString("No configured deployment/integration boundary paths changed; covered by `Portable E2E (kind)` with zero nested-VM jobs queued.\n\n")
	if len(files) > 0 {
		b.WriteString("### Changed Files (Outside BoundaryPaths)\n")
		limit := min(len(files), maxSummaryListFiles)
		for _, f := range files[:limit] {
			b.WriteString("- `")
			b.WriteString(f)
			b.WriteString("`\n")
		}
		if len(files) > limit {
			fmt.Fprintf(&b, "- ... and %d more file(s)\n", len(files)-limit)
		}
		b.WriteString("\n")
	}
	if len(boundaryPaths) > 0 {
		b.WriteString("### Configured BoundaryPaths\n")
		for _, p := range boundaryPaths {
			b.WriteString("- `")
			b.WriteString(p)
			b.WriteString("`\n")
		}
	}
	return b.String()
}

func formatDocsOnlyText(files []string) string {
	var b strings.Builder
	b.WriteString("No runtime, manifest, workflow, or infrastructure files changed; zero worker jobs were queued.\n\n")
	b.WriteString("### Docs/Specs Files\n")
	limit := min(len(files), maxSummaryListFiles)
	for _, f := range files[:limit] {
		b.WriteString("- `")
		b.WriteString(f)
		b.WriteString("`\n")
	}
	if len(files) > limit {
		fmt.Fprintf(&b, "- ... and %d more file(s)\n", len(files)-limit)
	}
	return b.String()
}

func formatQueuedText(runtimeFiles []string, desired map[string]DesiredLabel) string {
	var b strings.Builder
	if len(runtimeFiles) > 0 {
		b.WriteString("### Runtime / Infrastructure Files\n")
		limit := min(len(runtimeFiles), maxSummaryListFiles)
		for _, f := range runtimeFiles[:limit] {
			b.WriteString("- `")
			b.WriteString(f)
			b.WriteString("`\n")
		}
		if len(runtimeFiles) > limit {
			fmt.Fprintf(&b, "- ... and %d more file(s)\n", len(runtimeFiles)-limit)
		}
		b.WriteString("\n")
	}
	b.WriteString("### Hatchet DesiredWorkerLabels\n")
	keys := make([]string, 0, len(desired))
	for k := range desired {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		lbl := desired[k]
		val := ""
		if lbl.StrValue != nil {
			val = *lbl.StrValue
		} else if lbl.IntValue != nil {
			val = fmt.Sprintf("%d", *lbl.IntValue)
		}
		fmt.Fprintf(&b, "- `%s` %s `%s`\n", k, lbl.Comparator, val)
	}
	return b.String()
}

func formatOutcomeText(o RehearsalOutcome) string {
	var b strings.Builder
	if o.WorkerID != "" {
		fmt.Fprintf(&b, "- **Worker:** `%s`\n", o.WorkerID)
	}
	if o.BaselineHash != "" {
		fmt.Fprintf(&b, "- **Baseline compat hash:** `%s`\n", o.BaselineHash)
	}
	if o.Duration > 0 {
		fmt.Fprintf(&b, "- **Duration:** `%s`\n", o.Duration.Round(time.Millisecond))
	}
	if o.RunURL != "" {
		fmt.Fprintf(&b, "- **Run URL:** %s\n", o.RunURL)
	}
	if o.DetailsText != "" {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString(o.DetailsText)
	}
	if o.Error != "" && !strings.Contains(o.DetailsText, o.Error) {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		fmt.Fprintf(&b, "Error: `%s`", o.Error)
	}
	return b.String()
}

func latestCheckRun(runs []CheckRun) CheckRun {
	best := runs[0]
	for _, r := range runs[1:] {
		if r.ID > best.ID {
			best = r
		}
	}
	return best
}

func hasAnyApprovalLabel(pr PullRequest) bool {
	return pr.HasLabel(ApprovalLabel) || pr.HasLabel(ArchApprovalLabel)
}

// shouldRedispatchOnApproval returns true when a PR carries ApprovalLabel or
// ArchApprovalLabel, no warm-vm Check Run is currently active, the latest
// Check Run failed, and none of the existing Check Runs on this head SHA
// already ran after approval was applied.
func shouldRedispatchOnApproval(existing []CheckRun, approved bool) bool {
	if !approved || len(existing) == 0 {
		return false
	}
	for _, r := range existing {
		if r.Status == CheckStatusQueued || r.Status == CheckStatusInProgress {
			return false
		}
		if r.Output != nil && (strings.Contains(r.Output.Text, ApprovalLabelMarker) || strings.Contains(r.Output.Text, ArchApprovalLabelMarker)) {
			return false
		}
	}
	latest := latestCheckRun(existing)
	return latest.Status == CheckStatusCompleted && latest.Conclusion == ConclusionFailure
}

func appendApprovalMarker(text string, approved bool) string {
	if !approved || strings.Contains(text, ApprovalLabelMarker) {
		return text
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Sprintf("- **Approval labels:** `%s`\n%s", ApprovalLabel, ApprovalLabelMarker)
	}
	return strings.TrimRight(text, "\n") + fmt.Sprintf("\n\n- **Approval labels:** `%s`\n%s", ApprovalLabel, ApprovalLabelMarker)
}

func formatProgressOutput(receipt DispatchReceipt, prog RehearsalProgress, approved bool) (title, summary, text string) {
	status := strings.ToLower(strings.TrimSpace(prog.Status))
	if status == "" {
		status = "running"
	}
	elapsed := prog.Elapsed.Round(time.Second)
	switch {
	case prog.WorkerID != "" && elapsed > 0:
		title = fmt.Sprintf("warm-vm rehearsal %s (%s on %s)", status, elapsed, prog.WorkerID)
	case prog.WorkerID != "":
		title = fmt.Sprintf("warm-vm rehearsal %s (on %s)", status, prog.WorkerID)
	case elapsed > 0:
		title = fmt.Sprintf("warm-vm rehearsal %s (%s)", status, elapsed)
	default:
		title = fmt.Sprintf("warm-vm rehearsal %s", status)
	}
	summary = fmt.Sprintf("Hatchet workflow `%s` (`%s`) is `%s`.", WorkflowName, receipt.WorkflowRunID, strings.ToUpper(status))
	if prog.WorkerID != "" {
		summary = fmt.Sprintf("Hatchet workflow `%s` (`%s`) is `%s` on `%s` (%s elapsed).", WorkflowName, receipt.WorkflowRunID, strings.ToUpper(status), prog.WorkerID, elapsed)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "- **Status:** `%s`\n", strings.ToUpper(status))
	fmt.Fprintf(&b, "- **Workflow run:** `%s`\n", receipt.WorkflowRunID)
	if prog.WorkerID != "" {
		fmt.Fprintf(&b, "- **Worker:** `%s`\n", prog.WorkerID)
	}
	if elapsed > 0 {
		fmt.Fprintf(&b, "- **Elapsed:** `%s`\n", elapsed)
	}
	if u := firstNonEmpty(strings.TrimSpace(prog.RunURL), receipt.RunURL); u != "" {
		fmt.Fprintf(&b, "- **Run URL:** %s\n", u)
	}
	if tail := strings.TrimSpace(prog.LogTail); tail != "" {
		b.WriteString("\n### Live log (tail)\n```text\n")
		b.WriteString(tail)
		b.WriteString("\n```\n")
	}
	return title, summary, appendApprovalMarker(b.String(), approved)
}
